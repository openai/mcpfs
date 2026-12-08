use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::sync::{Arc, Weak};

use anyhow::{Context, Result, anyhow, bail, ensure};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};

use crate::cache::RefreshQueue;
use crate::catalog_budget::CatalogBudget;
use crate::{Vfs, mcp, tree};

const LEGACY_TOKEN_ENV: &str = "MCPFS_BEARER_TOKEN";

pub struct Server {
    name: Option<String>,
    uri: String,
    resources: Vec<String>,
    token_env: Option<String>,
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
            command: Vec::new(),
        };
        while !options.is_empty() {
            match options {
                [flag, value, tail @ ..] if flag == "--resource" => {
                    let resource = value.to_str().context("resource URI must be UTF-8")?;
                    server.resources.push(resource.into());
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

struct StartupFailure {
    error: anyhow::Error,
    service: Option<Box<mcp::Session>>,
}

async fn start_server(
    server: Server,
    token: Option<String>,
    token_envs: &[String],
    mut cancelled: watch::Receiver<()>,
    helper: &Path,
    paths: tree::Paths,
) -> Result<(Option<String>, Vec<String>, tree::Tree, mcp::Session), StartupFailure> {
    let label = server.name.as_deref().unwrap_or("MCP server");
    let connect = mcp::connect(&server.uri, &server.command, token.as_deref(), token_envs);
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
        Ok(tree) => Ok((server.name, server.resources, tree, service)),
        Err(error) => Err(StartupFailure {
            error,
            service: Some(Box::new(service)),
        }),
    }
}

struct ServerCatalog {
    name: Option<String>,
    resources: Vec<String>,
    client: mcp::Client,
    tree: Option<tree::Tree>,
}

pub(crate) struct MountCatalog {
    helper: Arc<Path>,
    named: bool,
    servers: Vec<ServerCatalog>,
}

/// Keeps the MCP clients and their resource watchers alive for a mounted VFS.
pub struct Sessions {
    services: Vec<mcp::Session>,
    shutdown: watch::Sender<bool>,
    refresh: Option<JoinHandle<()>>,
}

impl Sessions {
    pub async fn shutdown(mut self) -> Result<()> {
        let _ = self.shutdown.send(true);
        if let Some(refresh) = self.refresh.take() {
            let _ = refresh.await;
        }
        stop_servers(self.services).await
    }
}

pub(crate) fn spawn_watchers(
    services: Vec<mcp::Session>,
    mount: MountCatalog,
    vfs: Weak<Vfs>,
) -> Sessions {
    let (shutdown, shutdown_rx) = watch::channel(false);
    let queue = RefreshQueue::new(services.len());
    for (index, service) in services.iter().enumerate() {
        service.service().attach_refresh(index, queue.clone());
        mcp::watch_resources(service);
    }
    let refresh = tokio::spawn(refresh_loop(mount, queue, vfs, shutdown_rx));
    Sessions {
        services,
        shutdown,
        refresh: Some(refresh),
    }
}

async fn refresh_loop(
    mut mount: MountCatalog,
    queue: Arc<RefreshQueue>,
    vfs: Weak<Vfs>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        if !queue.has_dirty() {
            tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                _ = queue.notified() => {}
            }
            if !queue.has_dirty() {
                continue;
            }
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = tokio::time::sleep(mcp::WATCH_DEBOUNCE) => {}
        }
        let dirty = queue.take();
        if dirty.is_empty() {
            continue;
        }
        let Some(target) = vfs.upgrade() else {
            break;
        };
        let refreshed = tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            result = refresh_dirty(&mut mount, &dirty) => result,
        };
        if let Some(tree) = refreshed {
            target.replace_tree(Arc::new(tree));
        }
    }
}

async fn refresh_dirty(mount: &mut MountCatalog, dirty: &[usize]) -> Option<tree::Tree> {
    let mut updates = HashMap::new();
    for &index in dirty {
        let server = &mount.servers[index];
        if server.client.is_transport_closed() {
            continue;
        }
        let label = server.name.as_deref().unwrap_or("MCP server");
        let paths = match tree::Paths::for_mount(mount.servers.len(), mount.named) {
            Ok(mut list) => list.pop().unwrap(),
            Err(error) => {
                eprintln!("mcpfs: refreshing {label}: {error:#}");
                continue;
            }
        };
        match tokio::time::timeout(
            mcp::TIMEOUT,
            mcp::catalog(&server.client, &server.resources, &mount.helper, paths),
        )
        .await
        {
            Ok(Ok(tree)) => {
                updates.insert(index, tree);
            }
            Ok(Err(error)) => {
                eprintln!("mcpfs: refreshing {label}: {error:#}");
            }
            Err(_) => {
                eprintln!("mcpfs: refreshing {label}: timed out");
            }
        }
    }
    if updates.is_empty() {
        return None;
    }
    if !mount.named {
        let mut tree = updates.into_values().next().unwrap();
        return match tree.add_search(&mount.helper) {
            Ok(()) => Some(tree),
            Err(error) => {
                eprintln!("mcpfs: rebuilding search index: {error:#}");
                None
            }
        };
    }
    let named_trees = mount
        .servers
        .iter()
        .enumerate()
        .map(|(index, server)| {
            let name = server.name.clone().expect("server names in a named mount");
            let tree = updates
                .get(&index)
                .cloned()
                .or_else(|| server.tree.clone())
                .expect("named server subtree");
            (name, tree)
        })
        .collect();
    match tree::Tree::merge_with_budget(named_trees, CatalogBudget::default()).and_then(
        |mut tree| {
            tree.add_search(&mount.helper)?;
            Ok(tree)
        },
    ) {
        Ok(merged) => {
            for (index, tree) in updates {
                mount.servers[index].tree = Some(tree);
            }
            Some(merged)
        }
        Err(error) => {
            eprintln!("mcpfs: merging refreshed catalog: {error:#}");
            None
        }
    }
}

async fn stop_servers(services: Vec<mcp::Session>) -> Result<()> {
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

pub(crate) async fn start_servers(
    servers: Vec<Server>,
    helper: &Path,
) -> Result<(tree::Tree, MountCatalog, Vec<mcp::Session>)> {
    ensure!(!servers.is_empty(), "at least one MCP server is required");
    let named = servers[0].name.is_some();
    ensure!(
        servers.len() == 1 || servers.iter().all(|server| server.name.is_some()),
        "multiple MCP servers require names"
    );
    let paths = tree::Paths::for_mount(servers.len(), named)?;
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
                start_server(server, token, &token_envs, cancelled, &helper, paths).await,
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
        incomplete.extend(started.into_iter().map(|(_, (_, _, _, service))| service));
        let _ = stop_servers(incomplete).await;
        return Err(error);
    }
    // The merged tree records each backend by its position in the services slice.
    started.sort_unstable_by_key(|(index, _)| *index);
    let mut catalogs = Vec::with_capacity(started.len());
    let mut server_catalogs = Vec::with_capacity(started.len());
    let mut services = Vec::with_capacity(started.len());
    for (_, (name, resources, tree, service)) in started {
        server_catalogs.push(ServerCatalog {
            name: name.clone(),
            resources,
            client: service.peer().clone(),
            tree: named.then(|| tree.clone()),
        });
        catalogs.push((name, tree));
        services.push(service);
    }
    let tree = if !named {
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
        Ok(tree) => Ok((
            tree,
            MountCatalog {
                helper,
                named,
                servers: server_catalogs,
            },
            services,
        )),
        Err(error) => {
            let _ = stop_servers(services).await;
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
        assert_eq!(local.command, ["fixture", "--flag", "literal"]);
        assert_eq!(remote.name.as_deref(), Some("tools"));
        assert_eq!(remote.uri, "https://example.com/mcp");
        assert_eq!(remote.resources, ["file://b"]);
        assert_eq!(remote.token_env.as_deref(), Some("MCP_REMOTE_TOKEN"));
        assert!(remote.command.is_empty());
    }

    #[test]
    fn legacy_mount_options_keep_the_single_server_layout() {
        let args = [
            "stdio://",
            "/mount",
            "--resource",
            "file://a",
            "--",
            "fixture",
        ]
        .map(OsString::from);
        let (mountpoint, servers) = parse_mount(&args).unwrap();
        assert_eq!(mountpoint, Path::new("/mount"));
        assert_eq!(servers[0].name, None);
        assert_eq!(servers[0].resources, ["file://a"]);
        assert_eq!(servers[0].command, ["fixture"]);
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
