mod cache;
mod catalog_budget;
mod catalog_result;
mod http;
mod mcp;
pub mod policy;
mod search;
mod session;
mod stdio;
mod tool;
mod tree;

use std::borrow::Cow;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use serde_json::{Map, Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::cache::{Cache, FetchTime};
use crate::tree::{Kind, MIME, Node, Tree};

pub use policy::{CommandPolicy, Decision, Policy, ToolCall};
pub use search::run as search_script;
pub use session::{Server, Sessions, parse_mount};
pub use tool::input as tool_input;

pub const ROOT: u64 = tree::ROOT;
pub const MAX_TOOL_INPUT: usize = 8 * 1024 * 1024;
const MAX_OBSERVED_MIME_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FsError {
    NotFound,
    NotDirectory,
    IsDirectory,
    BadHandle,
    NoAttribute,
    NotTool,
    TooManyOpenFiles,
    SnapshotBudget,
    Io,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileKind {
    Directory,
    File,
}

impl FileKind {
    fn of(node: &Node) -> Self {
        match node.entry.kind {
            Kind::Directory => Self::Directory,
            _ => Self::File,
        }
    }
}

pub struct Attr {
    pub ino: u64,
    pub size: u64,
    pub perm: u16,
    pub kind: FileKind,
    pub nlink: u32,
    pub timestamp: SystemTime,
    pub modified: SystemTime,
}

pub struct DirEntry<'a> {
    pub name: &'a str,
    pub ino: u64,
    pub kind: FileKind,
    pub next_offset: usize,
}

pub struct Opened {
    pub fh: u64,
    pub immutable: bool,
}

pub struct ReadBytes {
    file: Arc<OpenFile>,
    range: Range<usize>,
}

impl AsRef<[u8]> for ReadBytes {
    fn as_ref(&self) -> &[u8] {
        &self.file.bytes[self.range.clone()]
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ToolStatus {
    Json,
    Error,
    Text,
}

pub struct ToolOutput {
    /// Compact JSON, including the encoded string for verbatim text.
    pub bytes: Vec<u8>,
    pub status: ToolStatus,
}

struct OpenFile {
    ino: u64,
    bytes: Arc<[u8]>,
    modified: SystemTime,
    _handle: Option<OwnedSemaphorePermit>,
    _snapshot: Option<OwnedSemaphorePermit>,
}

/// Optional limits for adapters serving untrusted filesystem clients.
pub struct OpenLimits {
    pub handles: usize,
    pub snapshot_bytes: usize,
}

struct OpenBudget {
    handles: Arc<Semaphore>,
    snapshots: Arc<Semaphore>,
}

struct ObservedResource {
    size: u64,
    mime: Option<String>,
    digest: [u8; 32],
    fetched: FetchTime,
    modified: SystemTime,
}

#[derive(Default)]
struct Handles {
    open: HashMap<u64, Arc<OpenFile>>,
    // Attributes remain available after the cached bytes are evicted.
    observed: HashMap<u64, ObservedResource>,
    observed_mime_bytes: usize,
}

impl Handles {
    fn observe(
        &mut self,
        ino: u64,
        mut resource: ObservedResource,
        limit_mime: bool,
    ) -> SystemTime {
        let previous = self.observed.get(&ino);
        if let Some(previous) = previous {
            let unchanged = previous.digest == resource.digest;
            // An in-flight fetch can finish after a newer one if invalidation
            // detached its cache slot. Give it a snapshot without rolling back stat.
            if previous.fetched.started > resource.fetched.started {
                return if unchanged {
                    previous.modified
                } else {
                    resource.fetched.timestamp
                };
            }
            resource.modified = if unchanged {
                previous.modified
            } else {
                resource
                    .fetched
                    .timestamp
                    .max(previous.modified + Duration::from_nanos(1))
            };
        }
        self.observed_mime_bytes -= previous
            .and_then(|entry| entry.mime.as_ref())
            .map_or(0, String::capacity);
        if limit_mime
            && self.observed_mime_bytes + resource.mime.as_ref().map_or(0, String::capacity)
                > MAX_OBSERVED_MIME_BYTES
        {
            resource.mime = None;
        }
        self.observed_mime_bytes += resource.mime.as_ref().map_or(0, String::capacity);
        let modified = resource.modified;
        self.observed.insert(ino, resource);
        modified
    }
}

struct Backend {
    name: Option<String>,
    client: mcp::Client,
    cache: Cache,
}

/// Split a leading `--policy-command PROGRAM` from mount arguments.
pub fn split_policy_command(
    args: &[std::ffi::OsString],
) -> anyhow::Result<(Option<std::path::PathBuf>, &[std::ffi::OsString])> {
    match args {
        [flag, program, rest @ ..] if flag == "--policy-command" => {
            anyhow::ensure!(!program.is_empty(), "--policy-command requires a program");
            Ok((Some(program.into()), rest))
        }
        [flag] if flag == "--policy-command" => {
            anyhow::bail!("--policy-command requires a program")
        }
        _ => Ok((None, args)),
    }
}

/// A policy command that cannot see any of the mount's bearer tokens.
pub fn command_policy(program: std::path::PathBuf, servers: &[Server]) -> Arc<dyn Policy> {
    Arc::new(CommandPolicy::new(program).hide_env(servers.iter().filter_map(Server::token_env)))
}

/// A frozen MCP namespace with live clients, cached resource reads and open handles.
pub struct Vfs {
    tree: Tree,
    backends: Vec<Backend>,
    handles: Mutex<Handles>,
    open_budget: Option<OpenBudget>,
    policy: Option<Arc<dyn Policy>>,
    next: AtomicU64,
    mounted: SystemTime,
}

impl Vfs {
    /// Discover the namespace, embed the helper path and apply any open-file limits.
    pub async fn connect(
        servers: Vec<Server>,
        helper: &Path,
        limits: Option<OpenLimits>,
    ) -> anyhow::Result<(Arc<Self>, Sessions)> {
        Self::connect_with_policy(servers, helper, limits, None).await
    }

    /// Like [`Vfs::connect`], and ask `policy` before every tool call.
    pub async fn connect_with_policy(
        servers: Vec<Server>,
        helper: &Path,
        limits: Option<OpenLimits>,
        policy: Option<Arc<dyn Policy>>,
    ) -> anyhow::Result<(Arc<Self>, Sessions)> {
        // Backends keep the order of `servers`.
        let names: Vec<_> = servers
            .iter()
            .map(|server| server.name().map(str::to_owned))
            .collect();
        let open_budget = if let Some(limits) = limits {
            anyhow::ensure!(
                limits.handles <= Semaphore::MAX_PERMITS
                    && limits.snapshot_bytes <= Semaphore::MAX_PERMITS,
                "open limits exceed semaphore capacity"
            );
            Some(OpenBudget {
                handles: Arc::new(Semaphore::new(limits.handles)),
                snapshots: Arc::new(Semaphore::new(limits.snapshot_bytes)),
            })
        } else {
            None
        };
        let (tree, sessions) = session::start_servers(servers, helper).await?;
        let backends = sessions
            .0
            .iter()
            .zip(names)
            .map(|(service, name)| Backend {
                name,
                client: service.peer().clone(),
                cache: service.service().clone(),
            })
            .collect();
        let vfs = Self {
            tree,
            backends,
            handles: Mutex::default(),
            open_budget,
            policy,
            next: AtomicU64::new(1),
            mounted: SystemTime::now(),
        };
        Ok((Arc::new(vfs), sessions))
    }

    fn node(&self, ino: u64) -> Result<&Node, FsError> {
        self.tree.node(ino).ok_or(FsError::NotFound)
    }

    pub fn lookup(&self, parent: u64, name: &OsStr) -> Result<Attr, FsError> {
        let dir = self.node(parent)?;
        if FileKind::of(dir) != FileKind::Directory {
            return Err(FsError::NotDirectory);
        }
        let ino = match name.to_str() {
            Some(".") => parent,
            Some("..") => dir.parent,
            Some(name) => dir.child(name).ok_or(FsError::NotFound)?,
            None => return Err(FsError::NotFound),
        };
        self.attr(ino, None)
    }

    pub fn attr(&self, ino: u64, fh: Option<u64>) -> Result<Attr, FsError> {
        let node = self.node(ino)?;
        let (perm, size, modified) = match &node.entry.kind {
            Kind::Directory => (0o500, 0, self.mounted),
            Kind::Tool(tool) => (0o500, tool.script.len() as u64, self.mounted),
            Kind::Search(script) => (0o500, script.len() as u64, self.mounted),
            Kind::Resource(_) => {
                let handles = self.handles.lock().unwrap();
                let (size, modified) = fh
                    .and_then(|id| handles.open.get(&id))
                    .filter(|file| file.ino == ino)
                    .map(|file| (file.bytes.len() as u64, file.modified))
                    .or_else(|| {
                        handles
                            .observed
                            .get(&ino)
                            .map(|entry| (entry.size, entry.modified))
                    })
                    .unwrap_or((node.entry.size, self.mounted));
                (0o400, size, modified)
            }
        };
        Ok(Attr {
            ino,
            size,
            perm,
            kind: FileKind::of(node),
            nlink: node.nlink,
            timestamp: self.mounted,
            modified,
        })
    }

    pub fn readdir(
        &self,
        ino: u64,
        offset: usize,
    ) -> Result<impl Iterator<Item = DirEntry<'_>>, FsError> {
        let dir = self.node(ino)?;
        if FileKind::of(dir) != FileKind::Directory {
            return Err(FsError::NotDirectory);
        }
        Ok([(".", ino), ("..", dir.parent)]
            .into_iter()
            .skip(offset)
            .chain(
                dir.children
                    .iter()
                    .skip(offset.saturating_sub(2))
                    .map(|(name, child)| (name.as_str(), *child)),
            )
            .enumerate()
            .map(move |(index, (name, ino))| DirEntry {
                name,
                ino,
                kind: FileKind::of(self.tree.node(ino).unwrap()),
                next_offset: offset + index + 1,
            }))
    }

    pub async fn open(&self, ino: u64) -> Result<Opened, FsError> {
        let node = self.node(ino)?;
        if matches!(node.entry.kind, Kind::Directory) {
            return Err(FsError::IsDirectory);
        }
        let handle = self
            .open_budget
            .as_ref()
            .map(|budget| {
                budget
                    .handles
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| FsError::TooManyOpenFiles)
            })
            .transpose()?;
        let (bytes, metadata) = match &node.entry.kind {
            Kind::Directory => unreachable!(),
            Kind::Tool(tool) => (tool.script.clone(), None),
            Kind::Search(script) => (script.clone(), None),
            Kind::Resource(resource) => {
                let backend = &self.backends[node.server];
                let data = backend
                    .cache
                    .read(&backend.client, resource)
                    .await
                    .map_err(|e| {
                        eprintln!("mcpfs: resources/read: {e:#}");
                        FsError::Io
                    })?;
                (data.bytes, Some((data.mime, data.digest, data.fetched)))
            }
        };
        // The catalog already owns script bytes. Charge each resource snapshot,
        // including shared cache hits, so cache eviction cannot increase this budget.
        let snapshot = self
            .open_budget
            .as_ref()
            .filter(|_| metadata.is_some() && !bytes.is_empty())
            .map(|budget| {
                let size = u32::try_from(bytes.len()).map_err(|_| FsError::SnapshotBudget)?;
                budget
                    .snapshots
                    .clone()
                    .try_acquire_many_owned(size)
                    .map_err(|_| FsError::SnapshotBudget)
            })
            .transpose()?;
        let fh = self.next.fetch_add(1, Ordering::Relaxed);
        let immutable = metadata.is_none();
        let mut handles = self.handles.lock().unwrap();
        let modified = if let Some((mime, digest, fetched)) = metadata {
            handles.observe(
                ino,
                ObservedResource {
                    size: bytes.len() as u64,
                    mime,
                    digest,
                    fetched,
                    modified: self.mounted,
                },
                self.open_budget.is_some(),
            )
        } else {
            self.mounted
        };
        handles.open.insert(
            fh,
            Arc::new(OpenFile {
                ino,
                bytes,
                modified,
                _handle: handle,
                _snapshot: snapshot,
            }),
        );
        Ok(Opened { fh, immutable })
    }

    pub fn read(&self, ino: u64, fh: u64, offset: u64, size: u32) -> Result<ReadBytes, FsError> {
        let file = self
            .handles
            .lock()
            .unwrap()
            .open
            .get(&fh)
            .filter(|file| file.ino == ino)
            .cloned()
            .ok_or(FsError::BadHandle)?;
        let start = usize::try_from(offset)
            .unwrap_or(usize::MAX)
            .min(file.bytes.len());
        let end = start.saturating_add(size as usize).min(file.bytes.len());
        Ok(ReadBytes {
            file,
            range: start..end,
        })
    }

    pub fn release(&self, ino: u64, fh: u64) -> bool {
        let file = {
            let mut handles = self.handles.lock().unwrap();
            if !handles.open.get(&fh).is_some_and(|file| file.ino == ino) {
                return false;
            }
            handles.open.remove(&fh)
        };
        file.is_some()
    }

    pub fn clear_handles(&self) {
        let open = std::mem::take(&mut self.handles.lock().unwrap().open);
        drop(open);
    }

    pub fn getxattr(&self, ino: u64, name: &OsStr) -> Result<Cow<'_, [u8]>, FsError> {
        let node = self.node(ino)?;
        if name == MIME
            && let Some(mime) = self
                .handles
                .lock()
                .unwrap()
                .observed
                .get(&ino)
                .and_then(|entry| entry.mime.clone())
        {
            return Ok(Cow::Owned(mime.into_bytes()));
        }
        name.to_str()
            .and_then(|name| node.entry.attrs.get(name))
            .map(|bytes| Cow::Borrowed(bytes.as_slice()))
            .ok_or(FsError::NoAttribute)
    }

    pub fn listxattr(&self, ino: u64) -> Result<Vec<&'static str>, FsError> {
        let node = self.node(ino)?;
        let mut names: Vec<_> = node.entry.attrs.keys().copied().collect();
        if !node.entry.attrs.contains_key(MIME)
            && self
                .handles
                .lock()
                .unwrap()
                .observed
                .get(&ino)
                .is_some_and(|entry| entry.mime.is_some())
        {
            names.push(MIME);
        }
        Ok(names)
    }

    pub fn validate_tool(&self, ino: u64, fh: u64) -> Result<(), FsError> {
        if !matches!(
            self.tree.node(ino).map(|node| &node.entry.kind),
            Some(Kind::Tool(_))
        ) {
            return Err(FsError::NotTool);
        }
        let handles = self.handles.lock().unwrap();
        if !handles.open.get(&fh).is_some_and(|file| file.ino == ino) {
            return Err(FsError::BadHandle);
        }
        Ok(())
    }

    pub async fn invoke(
        &self,
        ino: u64,
        fh: u64,
        arguments: Map<String, Value>,
    ) -> Result<ToolOutput, FsError> {
        self.validate_tool(ino, fh)?;
        let node = self.node(ino)?;
        let Kind::Tool(tool) = &node.entry.kind else {
            return Err(FsError::NotTool);
        };
        let backend = &self.backends[node.server];
        if let Some(policy) = &self.policy {
            let call = ToolCall {
                server: backend.name.as_deref(),
                tool: &tool.name,
                arguments: &arguments,
            };
            if let Decision::Deny(reason) = policy.check(&call).await {
                // Nothing was sent, so the cache stays valid.
                let error = json!({"error": {"message": format!("denied by policy: {reason}")}});
                return Ok(ToolOutput {
                    bytes: serde_json::to_vec(&error).unwrap(),
                    status: ToolStatus::Error,
                });
            }
        }
        let result = mcp::call(&backend.client, &tool.name, arguments).await;
        // A failed tool call may also have changed remote state.
        backend.cache.clear();
        Ok(result.unwrap_or_else(|error| ToolOutput {
            bytes: serde_json::to_vec(&json!({"error": {"message": error.to_string()}})).unwrap(),
            status: ToolStatus::Error,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Instant, UNIX_EPOCH};

    use super::*;

    #[test]
    fn older_fetch_cannot_rollback_resource_attributes() {
        let started = Instant::now();
        let resource = |ordinal: u8| {
            let age = Duration::from_secs(u64::from(ordinal));
            ObservedResource {
                size: u64::from(ordinal),
                mime: None,
                digest: [ordinal; 32],
                fetched: FetchTime {
                    started: started + age,
                    timestamp: UNIX_EPOCH + age,
                },
                modified: UNIX_EPOCH,
            }
        };
        let mut handles = Handles::default();
        let ino = ROOT + 1;
        handles.observe(ino, resource(0), false);
        let latest = handles.observe(ino, resource(2), false);
        let detached = handles.observe(ino, resource(1), false);
        assert!(detached < latest);
        assert_eq!(handles.observed[&ino].modified, latest);
        assert_eq!(handles.observed[&ino].size, 2);
    }

    /// Allows one tool and records every call it is asked about.
    struct OnlyTool {
        allowed: &'static str,
        seen: Mutex<Vec<(Option<String>, String)>>,
    }

    impl Policy for OnlyTool {
        fn check<'a>(&'a self, call: &'a ToolCall<'a>) -> futures::future::BoxFuture<'a, Decision> {
            self.seen
                .lock()
                .unwrap()
                .push((call.server.map(str::to_owned), call.tool.to_owned()));
            let decision = if call.tool == self.allowed {
                Decision::Allow
            } else {
                Decision::Deny(format!("{} is not allowed", call.tool))
            };
            Box::pin(std::future::ready(decision))
        }
    }

    #[tokio::test]
    async fn policy_runs_before_every_tool_call_and_denied_calls_never_leave() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("calls");
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("../tests/mcp_server.py");
        let args: Vec<std::ffi::OsString> = vec![
            "/mount".into(),
            "--server".into(),
            "kax".into(),
            "stdio://".into(),
            "--command".into(),
            "python3".into(),
            fixture.into(),
            "--call-log".into(),
            log.clone().into(),
        ];
        let (_, servers) = parse_mount(&args).unwrap();
        let policy = Arc::new(OnlyTool {
            allowed: "lookup",
            seen: Mutex::default(),
        });
        let (vfs, sessions) =
            Vfs::connect_with_policy(servers, Path::new("mcpfs"), None, Some(policy.clone()))
                .await
                .unwrap();
        let tools = vfs.lookup(ROOT, OsStr::new("kax")).unwrap().ino;
        let tools = vfs.lookup(tools, OsStr::new("tools")).unwrap().ino;
        let run = async |name: &str| {
            let ino = vfs.lookup(tools, OsStr::new(name)).unwrap().ino;
            let fh = vfs.open(ino).await.unwrap().fh;
            let args: Map<String, Value> = serde_json::from_str(r#"{"foo":1}"#).unwrap();
            vfs.invoke(ino, fh, args).await.unwrap()
        };

        let denied = run("do_stuff").await;
        assert_eq!(denied.status, ToolStatus::Error);
        assert_eq!(
            String::from_utf8(denied.bytes).unwrap(),
            r#"{"error":{"message":"denied by policy: do_stuff is not allowed"}}"#
        );
        let allowed = run("lookup").await;
        assert_eq!(allowed.status, ToolStatus::Json);
        assert_eq!(allowed.bytes, br#"{"foo":1}"#);

        assert_eq!(
            *policy.seen.lock().unwrap(),
            [
                (Some("kax".into()), "do_stuff".into()),
                (Some("kax".into()), "lookup".into())
            ]
        );
        // Only the allowed call reached the server.
        assert_eq!(std::fs::read_to_string(&log).unwrap(), "lookup\n");
        sessions.shutdown().await.unwrap();
    }

    #[test]
    fn policy_command_is_split_from_mount_arguments() {
        let args: Vec<std::ffi::OsString> = [
            "--policy-command",
            "/usr/bin/check",
            "https://x/mcp",
            "/mnt",
        ]
        .map(Into::into)
        .to_vec();
        let (program, rest) = split_policy_command(&args).unwrap();
        assert_eq!(program.unwrap(), std::path::Path::new("/usr/bin/check"));
        assert_eq!(rest, &args[2..]);
        assert!(split_policy_command(&args[..1]).is_err());
        assert_eq!(split_policy_command(&args[2..]).unwrap().0, None);
    }
}
