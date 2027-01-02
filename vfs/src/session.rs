use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, anyhow, bail, ensure};
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;

use crate::cache::Cache;
use crate::{mcp, tree};

const LEGACY_TOKEN_ENV: &str = "MCPFS_BEARER_TOKEN";

pub struct Server {
    name: Option<String>,
    uri: String,
    resources: Vec<String>,
    token_env: Option<String>,
    reconnect_stdio: bool,
    command: Vec<OsString>,
}

impl Server {
    fn parse(name: Option<String>, uri: &OsStr, mut options: &[OsString]) -> Result<Self> {
        let uri = uri.to_str().context("server URI must be UTF-8")?.into();
        let command_flag = if name.is_some() { "--command" } else { "--" };
        let mut server = Self {
            name,
            uri,
            resources: Vec::new(),
            token_env: None,
            reconnect_stdio: false,
            command: Vec::new(),
        };
        while !options.is_empty() {
            match options {
                [flag, value, tail @ ..] if flag == "--resource" => {
                    let resource = value.to_str().context("resource URI must be UTF-8")?;
                    server.resources.push(resource.into());
                    options = tail;
                }
                [flag, tail @ ..] if flag == "--reconnect-stdio" => {
                    ensure!(
                        server.uri == "stdio://",
                        "--reconnect-stdio is only valid for stdio://"
                    );
                    ensure!(!server.reconnect_stdio, "duplicate --reconnect-stdio");
                    server.reconnect_stdio = true;
                    options = tail;
                }
                [flag, value, tail @ ..]
                    if flag == "--bearer-token-env" && server.name.is_some() =>
                {
                    ensure!(
                        server.uri != "stdio://",
                        "--bearer-token-env is only valid for HTTP servers"
                    );
                    ensure!(server.token_env.is_none(), "duplicate --bearer-token-env");
                    let env = value
                        .to_str()
                        .context("environment variable name must be UTF-8")?;
                    ensure!(
                        !env.is_empty() && !env.contains(['=', '\0']),
                        "invalid bearer token environment variable name"
                    );
                    server.token_env = Some(env.into());
                    options = tail;
                }
                [flag, command @ ..] if flag == command_flag => {
                    ensure!(
                        !command.is_empty() || server.name.is_none(),
                        "--command requires a program"
                    );
                    server.command = command.to_vec();
                    break;
                }
                _ => bail!("expected MCP server options"),
            }
        }
        if server.name.is_some() {
            if server.uri == "stdio://" {
                ensure!(
                    !server.command.is_empty(),
                    "stdio:// requires --command PROGRAM [ARGS...]"
                );
            } else {
                ensure!(
                    server.command.is_empty(),
                    "--command is only valid for stdio://"
                );
            }
        }
        Ok(server)
    }

    fn bearer_token(&self) -> Result<Option<String>> {
        if let Some(env) = &self.token_env {
            let token =
                std::env::var(env).with_context(|| format!("reading bearer token from {env}"))?;
            ensure!(
                !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic()),
                "invalid bearer token in {env}"
            );
            Ok(Some(token))
        } else if self.name.is_none() && self.uri != "stdio://" {
            Ok(std::env::var(LEGACY_TOKEN_ENV).ok())
        } else {
            Ok(None)
        }
    }
}

pub fn parse_mount(args: &[OsString]) -> Result<(&Path, Vec<Server>)> {
    match args {
        [mount, flag, specs @ ..] if flag == "--server" => {
            let mut names = HashSet::new();
            let mut servers = Vec::new();
            for spec in specs.split(|arg| arg == "--server") {
                let [name, uri, options @ ..] = spec else {
                    bail!("--server requires NAME and URI");
                };
                let name = name.to_str().context("server name must be UTF-8")?;
                ensure!(!name.is_empty(), "server name must not be empty");
                ensure!(names.insert(name), "duplicate server name {name}");
                servers.push(Server::parse(Some(name.into()), uri, options)?);
            }
            Ok((Path::new(mount), servers))
        }
        [uri, mount, options @ ..] => {
            Ok((Path::new(mount), vec![Server::parse(None, uri, options)?]))
        }
        _ => bail!("expected MCP server options"),
    }
}

struct StdioReconnect {
    command: Vec<OsString>,
    token_envs: Arc<[String]>,
}

pub(crate) struct BackendSlot {
    session: RwLock<Option<mcp::Session>>,
    reconnect: Option<StdioReconnect>,
    reconnect_lock: Mutex<()>,
    shutting_down: AtomicBool,
}

impl BackendSlot {
    fn new(session: mcp::Session, reconnect: Option<StdioReconnect>) -> Arc<Self> {
        Arc::new(Self {
            session: RwLock::new(Some(session)),
            reconnect,
            reconnect_lock: Mutex::new(()),
            shutting_down: AtomicBool::new(false),
        })
    }

    pub(crate) fn current(&self) -> Option<(mcp::Client, Cache)> {
        self.session
            .read()
            .unwrap()
            .as_ref()
            .map(|session| (session.peer().clone(), session.service().clone()))
    }

    pub(crate) fn can_reconnect(&self) -> bool {
        self.reconnect.is_some()
    }

    fn watch_resources(&self) {
        if let Some(session) = self.session.read().unwrap().as_ref() {
            mcp::watch_resources(session);
        }
    }

    pub(crate) async fn ensure_connected(&self) -> Result<(mcp::Client, Cache)> {
        if let Some((client, cache)) = self.current()
            && !client.is_transport_closed()
        {
            return Ok((client, cache));
        }
        let Some(cfg) = &self.reconnect else {
            return self.current().ok_or_else(|| anyhow!("MCP session closed"));
        };
        let _guard = self.reconnect_lock.lock().await;
        ensure!(
            !self.shutting_down.load(Ordering::Acquire),
            "MCP session is shutting down"
        );
        if let Some((client, cache)) = self.current()
            && !client.is_transport_closed()
        {
            return Ok((client, cache));
        }
        let session = mcp::connect("stdio://", &cfg.command, None, &cfg.token_envs)
            .await
            .context("reconnecting stdio MCP server")?;
        mcp::watch_resources(&session);
        let pair = (session.peer().clone(), session.service().clone());
        let old = self.session.write().unwrap().replace(session);
        if let Some(old) = old {
            let _ = old.cancel().await;
        }
        Ok(pair)
    }

    async fn shutdown(self: Arc<Self>) -> Result<()> {
        self.shutting_down.store(true, Ordering::Release);
        let _guard = self.reconnect_lock.lock().await;
        let session = self.session.write().unwrap().take();
        if let Some(session) = session {
            session.cancel().await?;
        }
        Ok(())
    }
}

struct StartupFailure {
    error: anyhow::Error,
    service: Option<Box<mcp::Session>>,
}

async fn start_server(
    server: Server,
    token: Option<String>,
    token_envs: Arc<[String]>,
    mut cancelled: watch::Receiver<()>,
    helper: &Path,
    paths: tree::Paths,
) -> Result<(Option<String>, tree::Tree, Arc<BackendSlot>), StartupFailure> {
    let label = server.name.as_deref().unwrap_or("MCP server");
    let connect = mcp::connect(&server.uri, &server.command, token.as_deref(), &token_envs);
    let service = tokio::select! {
        biased;
        _ = cancelled.changed() => Err(anyhow!("startup cancelled")),
        result = connect => result.with_context(|| format!("connecting to {label}")),
    }
    .map_err(|error| StartupFailure {
        error,
        service: None,
    })?;
    let discover = async {
        tokio::time::timeout(
            mcp::TIMEOUT,
            mcp::catalog(service.peer(), &server.resources, helper, paths),
        )
        .await?
    };
    let tree = tokio::select! {
        biased;
        _ = cancelled.changed() => Err(anyhow!("startup cancelled")),
        result = discover => result.with_context(|| format!("discovering {label}")),
    };
    match tree {
        Ok(tree) => {
            let reconnect = server.reconnect_stdio.then_some(StdioReconnect {
                command: server.command,
                token_envs,
            });
            Ok((server.name, tree, BackendSlot::new(service, reconnect)))
        }
        Err(error) => Err(StartupFailure {
            error,
            service: Some(Box::new(service)),
        }),
    }
}

/// Keeps the MCP clients and their resource watchers alive for a mounted VFS.
pub struct Sessions(pub(crate) Vec<Arc<BackendSlot>>);

impl Sessions {
    pub async fn shutdown(self) -> Result<()> {
        stop_slots(self.0).await
    }
}

async fn stop_sessions(services: Vec<mcp::Session>) -> Result<()> {
    let mut pending = JoinSet::new();
    for service in services {
        pending.spawn(service.cancel());
    }
    let mut stopped = Ok(());
    while let Some(result) = pending.join_next().await {
        stopped = stopped.and(result.and_then(|result| result).map(|_| ()));
    }
    stopped.context("closing MCP sessions")
}

async fn stop_slots(slots: Vec<Arc<BackendSlot>>) -> Result<()> {
    let mut pending = JoinSet::new();
    for slot in slots {
        pending.spawn(slot.shutdown());
    }
    let mut stopped = Ok(());
    while let Some(result) = pending.join_next().await {
        stopped = stopped.and(result.map_err(anyhow::Error::from).and_then(|r| r));
    }
    stopped.context("closing MCP sessions")
}

pub(crate) async fn start_servers(
    servers: Vec<Server>,
    helper: &Path,
) -> Result<(tree::Tree, Sessions)> {
    ensure!(!servers.is_empty(), "at least one MCP server is required");
    ensure!(
        servers.len() == 1 || servers.iter().all(|server| server.name.is_some()),
        "multiple MCP servers require names"
    );
    let paths = tree::Paths::for_mount(servers.len(), servers[0].name.is_some())?;
    let helper: Arc<Path> = Arc::from(helper);
    let tokens: Vec<_> = servers
        .iter()
        .map(Server::bearer_token)
        .collect::<Result<_>>()?;
    // The transport also removes the legacy global key from stdio children.
    let token_envs: Arc<[String]> = servers
        .iter()
        .filter_map(|server| server.token_env.clone())
        .collect();
    let (cancel, cancelled) = watch::channel(());
    let mut pending = JoinSet::new();
    for (index, ((server, token), paths)) in servers.into_iter().zip(tokens).zip(paths).enumerate()
    {
        let token_envs = token_envs.clone();
        let cancelled = cancelled.clone();
        let helper = helper.clone();
        pending.spawn(async move {
            (
                index,
                start_server(server, token, token_envs, cancelled, &helper, paths).await,
            )
        });
    }
    let mut started = Vec::new();
    let mut failure = None;
    let mut incomplete = Vec::new();
    while let Some(result) = pending.join_next().await {
        let error = match result {
            Ok((index, Ok(server))) => {
                started.push((index, server));
                continue;
            }
            Ok((_, Err(StartupFailure { error, service }))) => {
                incomplete.extend(service.map(|service| *service));
                error
            }
            Err(error) => error.into(),
        };
        if failure.is_none() {
            failure = Some(error);
            cancel.send_replace(());
        }
    }
    if let Some(error) = failure {
        let _ = stop_sessions(incomplete).await;
        let _ = stop_slots(started.into_iter().map(|(_, (_, _, slot))| slot).collect()).await;
        return Err(error);
    }
    // The merged tree records each backend by its position in the services slice.
    started.sort_unstable_by_key(|(index, _)| *index);
    let (mut catalogs, slots): (Vec<_>, Vec<_>) = started
        .into_iter()
        .map(|(_, (name, tree, slot))| ((name, tree), slot))
        .unzip();
    let tree = if catalogs.len() == 1 && catalogs[0].0.is_none() {
        Ok(catalogs.pop().unwrap().1)
    } else {
        tree::Tree::merge(
            catalogs
                .into_iter()
                .map(|(name, tree)| (name.expect("server names in a named mount"), tree))
                .collect(),
        )
    };
    let tree = tree.and_then(|mut tree| {
        tree.add_search(&helper)?;
        Ok(tree)
    });
    match tree {
        Ok(tree) => {
            for slot in &slots {
                slot.watch_resources();
            }
            Ok((tree, Sessions(slots)))
        }
        Err(error) => {
            let _ = stop_slots(slots).await;
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_server_cancels_pending_startup() {
        let args = [
            "/mount",
            "--server",
            "unresponsive",
            "stdio://",
            "--command",
            "/bin/sh",
            "-c",
            "while IFS= read -r line; do :; done",
            "--server",
            "invalid",
            "bad://unsupported",
        ]
        .map(OsString::from);
        let (_, servers) = parse_mount(&args).unwrap();
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            start_servers(servers, Path::new("mcpfs")),
        )
        .await
        .expect("failure should cancel the unresponsive peer")
        .err()
        .expect("invalid endpoint must fail");
        assert_eq!(error.to_string(), "connecting to invalid");
    }

    #[test]
    fn mount_options_are_scoped_to_their_server() {
        let args = [
            "/mount",
            "--server",
            "local",
            "stdio://",
            "--resource",
            "file://a",
            "--reconnect-stdio",
            "--command",
            "fixture",
            "--flag",
            "literal",
            "--server",
            "tools",
            "https://example.com/mcp",
            "--bearer-token-env",
            "MCP_REMOTE_TOKEN",
            "--resource",
            "file://b",
        ]
        .map(OsString::from);
        let (mountpoint, servers) = parse_mount(&args).unwrap();
        assert_eq!(mountpoint, Path::new("/mount"));
        let [local, remote] = servers.as_slice() else {
            panic!("expected two servers");
        };
        assert_eq!(local.name.as_deref(), Some("local"));
        assert_eq!(local.uri, "stdio://");
        assert_eq!(local.resources, ["file://a"]);
        assert!(local.reconnect_stdio);
        assert_eq!(local.command, ["fixture", "--flag", "literal"]);
        assert_eq!(remote.name.as_deref(), Some("tools"));
        assert_eq!(remote.uri, "https://example.com/mcp");
        assert_eq!(remote.resources, ["file://b"]);
        assert_eq!(remote.token_env.as_deref(), Some("MCP_REMOTE_TOKEN"));
        assert!(!remote.reconnect_stdio);
        assert!(remote.command.is_empty());
    }

    #[test]
    fn legacy_mount_options_keep_the_single_server_layout() {
        let args = [
            "stdio://",
            "/mount",
            "--resource",
            "file://a",
            "--reconnect-stdio",
            "--",
            "fixture",
        ]
        .map(OsString::from);
        let (mountpoint, servers) = parse_mount(&args).unwrap();
        assert_eq!(mountpoint, Path::new("/mount"));
        assert_eq!(servers[0].name, None);
        assert_eq!(servers[0].resources, ["file://a"]);
        assert!(servers[0].reconnect_stdio);
        assert_eq!(servers[0].command, ["fixture"]);
    }

    #[test]
    fn reconnect_stdio_rejects_http_and_duplicates() {
        let http = ["https://example.com/mcp", "/mount", "--reconnect-stdio"].map(OsString::from);
        assert!(
            parse_mount(&http)
                .err()
                .unwrap()
                .to_string()
                .contains("only valid for stdio://")
        );
        let dup = [
            "stdio://",
            "/mount",
            "--reconnect-stdio",
            "--reconnect-stdio",
            "--",
            "fixture",
        ]
        .map(OsString::from);
        assert!(
            parse_mount(&dup)
                .err()
                .unwrap()
                .to_string()
                .contains("duplicate --reconnect-stdio")
        );
    }

    #[test]
    fn named_mount_rejects_duplicate_names() {
        let args = [
            "/mount",
            "--server",
            "same",
            "https://example.com/mcp",
            "--server",
            "same",
            "https://example.com/mcp",
        ]
        .map(OsString::from);
        assert!(
            parse_mount(&args)
                .err()
                .unwrap()
                .to_string()
                .contains("duplicate server name")
        );
    }
}
