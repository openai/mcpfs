mod cache;
mod catalog_budget;
mod catalog_result;
mod http;
mod mcp;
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

pub use search::run as search_script;
pub use session::{MountOptions, Server, Sessions, parse_mount};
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
    client: mcp::Client,
    cache: Cache,
}

/// A frozen MCP namespace with live clients, cached resource reads and open handles.
pub struct Vfs {
    tree: Tree,
    backends: Vec<Backend>,
    handles: Mutex<Handles>,
    open_budget: Option<OpenBudget>,
    next: AtomicU64,
    mounted: SystemTime,
}

impl Vfs {
    /// Discover the namespace, embed the helper path and apply any open-file limits.
    pub async fn connect(
        servers: Vec<Server>,
        helper: &Path,
        limits: Option<OpenLimits>,
        options: MountOptions,
    ) -> anyhow::Result<(Arc<Self>, Sessions)> {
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
        let (tree, sessions) = session::start_servers(servers, helper, options).await?;
        let backends = sessions
            .0
            .iter()
            .map(|service| Backend {
                client: service.peer().clone(),
                cache: service.service().clone(),
            })
            .collect();
        let vfs = Self {
            tree,
            backends,
            handles: Mutex::default(),
            open_budget,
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
            Kind::Static(bytes) => (0o400, bytes.len() as u64, self.mounted),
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
            Kind::Static(bytes) => (bytes.clone(), None),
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
    use std::ffi::OsString;
    use std::time::{Instant, UNIX_EPOCH};

    use super::*;

    fn fixture_script() -> OsString {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../tests/mcp_server.py")
            .into()
    }

    fn lookup_path(vfs: &Vfs, path: &str) -> Result<Attr, FsError> {
        let mut attr = vfs.attr(ROOT, None)?;
        for part in path.split('/') {
            attr = vfs.lookup(attr.ino, OsStr::new(part))?;
        }
        Ok(attr)
    }

    async fn read_all(vfs: &Vfs, ino: u64) -> Vec<u8> {
        let opened = vfs.open(ino).await.unwrap();
        let attr = vfs.attr(ino, Some(opened.fh)).unwrap();
        let bytes = vfs
            .read(ino, opened.fh, 0, u32::try_from(attr.size).unwrap())
            .unwrap()
            .as_ref()
            .to_vec();
        assert!(vfs.release(ino, opened.fh));
        bytes
    }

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

    #[tokio::test]
    async fn partial_mount_degrades_failed_server_and_keeps_healthy_backend() {
        let script = fixture_script();
        // Place the failing server BEFORE the healthy server to verify backend index alignment.
        let mut fail_fast_args: Vec<OsString> = [
            "/mount",
            "--server",
            "broken",
            "bad://unsupported",
            "--server",
            "healthy",
            "stdio://",
            "--command",
            "python3",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        fail_fast_args.push(script.clone());
        fail_fast_args.push("--modern".into());

        // Default mode (allow_partial_mount = false) fails fast.
        let (_, servers, options) = parse_mount(&fail_fast_args).unwrap();
        assert!(!options.allow_partial_mount);
        let err = Vfs::connect(servers, Path::new("mcpfs"), None, options)
            .await
            .err()
            .expect("default multi-server mount must fail fast");
        assert!(format!("{err:#}").contains("connecting to broken"));

        // With --allow-partial-mount, healthy server mounts and broken server exposes error.txt.
        let mut partial_args: Vec<OsString> = [
            "/mount",
            "--allow-partial-mount",
            "--server",
            "broken",
            "bad://unsupported",
            "--server",
            "tools",
            "bad://also-unsupported",
            "--server",
            "healthy",
            "stdio://",
            "--command",
            "python3",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        partial_args.push(script);
        partial_args.push("--modern".into());

        let (_, servers, options) = parse_mount(&partial_args).unwrap();
        assert!(options.allow_partial_mount);
        let (vfs, sessions) = Vfs::connect(servers, Path::new("mcpfs"), None, options)
            .await
            .expect("partial mount should succeed with one healthy server");

        // Degraded server directory contains a read-only error.txt with root cause.
        let broken_dir = lookup_path(&vfs, "broken").unwrap();
        assert_eq!(broken_dir.kind, FileKind::Directory);
        let error_attr = lookup_path(&vfs, "broken/error.txt").unwrap();
        assert_eq!(error_attr.kind, FileKind::File);
        assert_eq!(error_attr.perm, 0o400);
        assert!(error_attr.size > 0);
        assert_eq!(
            vfs.getxattr(error_attr.ino, OsStr::new(tree::MIME))
                .unwrap()
                .as_ref(),
            b"text/plain"
        );
        let error_text = String::from_utf8(read_all(&vfs, error_attr.ino).await).unwrap();
        assert!(error_text.contains("connecting to broken"));
        assert!(error_text.contains("expected an http(s) endpoint or stdio://"));
        assert!(error_text.ends_with('\n'));

        // Reserved server name ("tools") does not collide with merged tools/ directory.
        let reserved_error = lookup_path(&vfs, "~server-tools/error.txt").unwrap();
        let reserved_text = String::from_utf8(read_all(&vfs, reserved_error.ino).await).unwrap();
        assert!(reserved_text.contains("connecting to tools"));

        // Healthy server's tools and resources work via both merged and per-server paths
        // (verifying backend index 0 matches sessions.0[0] despite failed servers ahead of it).
        let tool_attr = lookup_path(&vfs, "tools/do_stuff").unwrap();
        assert_eq!(
            tool_attr.ino,
            lookup_path(&vfs, "healthy/tools/do_stuff").unwrap().ino
        );
        let opened = vfs.open(tool_attr.ino).await.unwrap();
        let output = vfs
            .invoke(tool_attr.ino, opened.fh, Map::new())
            .await
            .unwrap();
        assert_eq!(output.status, ToolStatus::Json);
        assert_eq!(output.bytes, b"{}");
        assert!(vfs.release(tool_attr.ino, opened.fh));

        let skill_attr = lookup_path(&vfs, "skills/org/demo/SKILL.md").unwrap();
        let skill_bytes = read_all(&vfs, skill_attr.ino).await;
        assert!(skill_bytes.starts_with(b"---"));

        // Search script is present and indexes the healthy server.
        let search_attr = lookup_path(&vfs, "search").unwrap();
        let search_script = String::from_utf8(read_all(&vfs, search_attr.ino).await).unwrap();
        assert!(search_script.contains("tools/do_stuff"));

        sessions.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn partial_mount_fails_when_all_servers_fail() {
        let args = [
            "/mount",
            "--allow-partial-mount",
            "--server",
            "first",
            "bad://one",
            "--server",
            "second",
            "bad://two",
        ]
        .map(OsString::from);
        let (_, servers, options) = parse_mount(&args).unwrap();
        let err = Vfs::connect(servers, Path::new("mcpfs"), None, options)
            .await
            .err()
            .expect("mount must fail when every server fails");
        let message = format!("{err:#}");
        assert!(message.contains("all MCP servers failed to start"));
        assert!(message.contains("first"));
        assert!(message.contains("second"));
    }
}
