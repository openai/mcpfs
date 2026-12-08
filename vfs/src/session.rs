use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail, ensure};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::{mcp, tree};

const LEGACY_TOKEN_ENV: &str = "MCPFS_BEARER_TOKEN";
const ALLOW_PARTIAL_MOUNT: &str = "--allow-partial-mount";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MountOptions {
    pub allow_partial_mount: bool,
}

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
                [flag, ..] if flag == ALLOW_PARTIAL_MOUNT => {
                    if server.name.is_some() {
                        bail!("{ALLOW_PARTIAL_MOUNT} must appear before --server");
                    }
                    bail!("{ALLOW_PARTIAL_MOUNT} is only valid with --server");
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

fn parse_named_servers(specs: &[OsString]) -> Result<Vec<Server>> {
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
    Ok(servers)
}

pub fn parse_mount(args: &[OsString]) -> Result<(&Path, Vec<Server>, MountOptions)> {
    match args {
        [flag, dup, ..] if flag == ALLOW_PARTIAL_MOUNT && dup == ALLOW_PARTIAL_MOUNT => {
            bail!("duplicate {ALLOW_PARTIAL_MOUNT}");
        }
        [flag, _, dup, ..] if flag == ALLOW_PARTIAL_MOUNT && dup == ALLOW_PARTIAL_MOUNT => {
            bail!("duplicate {ALLOW_PARTIAL_MOUNT}");
        }
        [_, flag, dup, ..] if flag == ALLOW_PARTIAL_MOUNT && dup == ALLOW_PARTIAL_MOUNT => {
            bail!("duplicate {ALLOW_PARTIAL_MOUNT}");
        }
        [flag, mount, server_flag, specs @ ..]
            if flag == ALLOW_PARTIAL_MOUNT && server_flag == "--server" =>
        {
            Ok((
                Path::new(mount),
                parse_named_servers(specs)?,
                MountOptions {
                    allow_partial_mount: true,
                },
            ))
        }
        [mount, flag, server_flag, specs @ ..]
            if flag == ALLOW_PARTIAL_MOUNT && server_flag == "--server" =>
        {
            Ok((
                Path::new(mount),
                parse_named_servers(specs)?,
                MountOptions {
                    allow_partial_mount: true,
                },
            ))
        }
        [flag, ..] if flag == ALLOW_PARTIAL_MOUNT => {
            bail!("{ALLOW_PARTIAL_MOUNT} is only valid with --server");
        }
        [_, flag, ..] if flag == ALLOW_PARTIAL_MOUNT => {
            bail!("{ALLOW_PARTIAL_MOUNT} is only valid with --server");
        }
        [mount, flag, specs @ ..] if flag == "--server" => Ok((
            Path::new(mount),
            parse_named_servers(specs)?,
            MountOptions::default(),
        )),
        [uri, mount, options @ ..] => Ok((
            Path::new(mount),
            vec![Server::parse(None, uri, options)?],
            MountOptions::default(),
        )),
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
) -> Result<(Option<String>, tree::Tree, mcp::Session), StartupFailure> {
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
        Ok(tree) => Ok((server.name, tree, service)),
        Err(error) => Err(StartupFailure {
            error,
            service: Some(Box::new(service)),
        }),
    }
}

/// Keeps the MCP clients and their resource watchers alive for a mounted VFS.
pub struct Sessions(pub(crate) Vec<mcp::Session>);

impl Sessions {
    pub async fn shutdown(self) -> Result<()> {
        stop_servers(self.0).await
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
    options: MountOptions,
) -> Result<(tree::Tree, Sessions)> {
    ensure!(!servers.is_empty(), "at least one MCP server is required");
    ensure!(
        servers.len() == 1 || servers.iter().all(|server| server.name.is_some()),
        "multiple MCP servers require names"
    );
    ensure!(
        !options.allow_partial_mount || servers.iter().all(|server| server.name.is_some()),
        "{ALLOW_PARTIAL_MOUNT} requires named servers"
    );
    let paths = tree::Paths::for_mount(servers.len(), servers[0].name.is_some())?;
    let helper: Arc<Path> = Arc::from(helper);
    // The transport also removes the legacy global key from stdio children.
    let token_envs: Arc<[String]> = servers
        .iter()
        .filter_map(|server| server.token_env.clone())
        .collect();
    let mut ready_to_start = Vec::with_capacity(servers.len());
    let mut failures = Vec::new();
    for (index, (server, paths)) in servers.into_iter().zip(paths).enumerate() {
        let name = server.name.clone();
        match server.bearer_token() {
            Ok(token) => ready_to_start.push((index, name, server, token, paths)),
            Err(error) if options.allow_partial_mount => failures.push((index, name, error)),
            Err(error) => return Err(error),
        }
    }
    let (cancel, cancelled) = watch::channel(());
    let mut pending = JoinSet::new();
    for (index, name, server, token, paths) in ready_to_start {
        let token_envs = token_envs.clone();
        let cancelled = cancelled.clone();
        let helper = helper.clone();
        pending.spawn(async move {
            (
                index,
                name,
                start_server(server, token, &token_envs, cancelled, &helper, paths).await,
            )
        });
    }
    let mut started = Vec::new();
    let mut failure = None;
    let mut incomplete = Vec::new();
    while let Some(result) = pending.join_next().await {
        match result {
            Ok((index, _, Ok(server))) => {
                started.push((index, server));
            }
            Ok((index, name, Err(StartupFailure { error, service }))) => {
                incomplete.extend(service.map(|service| *service));
                if options.allow_partial_mount {
                    failures.push((index, name, error));
                } else if failure.is_none() {
                    failure = Some(error);
                    cancel.send_replace(());
                }
            }
            Err(error) => {
                if failure.is_none() {
                    failure = Some(error.into());
                    cancel.send_replace(());
                }
            }
        }
    }
    if let Some(error) = failure {
        incomplete.extend(started.into_iter().map(|(_, (_, _, service))| service));
        let _ = stop_servers(incomplete).await;
        return Err(error);
    }
    if !incomplete.is_empty() {
        let _ = stop_servers(incomplete).await;
    }
    if started.is_empty() {
        failures.sort_unstable_by_key(|(index, _, _)| *index);
        let summary = failures
            .iter()
            .map(|(_, name, error)| {
                let label = name.as_deref().unwrap_or("MCP server");
                format!("{label}: {error:#}")
            })
            .collect::<Vec<_>>()
            .join("; ");
        bail!("all MCP servers failed to start: {summary}");
    }
    // The merged tree records each backend by its position in the services slice.
    started.sort_unstable_by_key(|(index, _)| *index);
    failures.sort_unstable_by_key(|(index, _, _)| *index);
    for (_, name, error) in &failures {
        let label = name.as_deref().unwrap_or("MCP server");
        eprintln!("mcpfs: server {label} failed to start (degraded): {error:#}");
    }
    let (tree, services) = if started.len() == 1 && failures.is_empty() && started[0].1.0.is_none()
    {
        let (_, (_, tree, service)) = started.pop().unwrap();
        (Ok(tree), vec![service])
    } else {
        let mut services = Vec::with_capacity(started.len());
        let mut merged = Vec::with_capacity(started.len() + failures.len());
        for (index, (name, tree, service)) in started {
            services.push(service);
            merged.push((
                index,
                tree::MergedServer::Ready {
                    name: name.expect("server names in a named mount"),
                    tree,
                },
            ));
        }
        for (index, name, error) in failures {
            merged.push((
                index,
                tree::MergedServer::Failed {
                    name: name.expect("server names in a named mount"),
                    error: format!("{error:#}"),
                },
            ));
        }
        merged.sort_unstable_by_key(|(index, _)| *index);
        let tree = tree::Tree::merge(merged.into_iter().map(|(_, entry)| entry).collect());
        (tree, services)
    };
    let tree = tree.and_then(|mut tree| {
        tree.add_search(&helper)?;
        Ok(tree)
    });
    match tree {
        Ok(tree) => {
            for service in &services {
                mcp::watch_resources(service);
            }
            Ok((tree, Sessions(services)))
        }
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
        let (_, servers, options) = parse_mount(&args).unwrap();
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            start_servers(servers, Path::new("mcpfs"), options),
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
        let (mountpoint, servers, options) = parse_mount(&args).unwrap();
        assert_eq!(mountpoint, Path::new("/mount"));
        assert!(!options.allow_partial_mount);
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
        let (mountpoint, servers, options) = parse_mount(&args).unwrap();
        assert_eq!(mountpoint, Path::new("/mount"));
        assert!(!options.allow_partial_mount);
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

    #[test]
    fn allow_partial_mount_parses_before_or_after_mountpoint() {
        for args in [
            [
                "/mount",
                "--allow-partial-mount",
                "--server",
                "a",
                "https://a.example/mcp",
                "--server",
                "b",
                "https://b.example/mcp",
            ],
            [
                "--allow-partial-mount",
                "/mount",
                "--server",
                "a",
                "https://a.example/mcp",
                "--server",
                "b",
                "https://b.example/mcp",
            ],
        ] {
            let args = args.map(OsString::from);
            let (mountpoint, servers, options) = parse_mount(&args).unwrap();
            assert_eq!(mountpoint, Path::new("/mount"));
            assert!(options.allow_partial_mount);
            assert_eq!(servers.len(), 2);
            assert_eq!(servers[0].name.as_deref(), Some("a"));
            assert_eq!(servers[1].name.as_deref(), Some("b"));
        }
    }

    #[test]
    fn allow_partial_mount_rejects_invalid_and_duplicate_usage() {
        let cases: &[(&[&str], &str)] = &[
            (
                &["--allow-partial-mount", "https://example.com/mcp", "/mount"],
                "only valid with --server",
            ),
            (
                &["https://example.com/mcp", "/mount", "--allow-partial-mount"],
                "only valid with --server",
            ),
            (
                &["/mount", "--allow-partial-mount"],
                "only valid with --server",
            ),
            (
                &[
                    "/mount",
                    "--allow-partial-mount",
                    "--allow-partial-mount",
                    "--server",
                    "a",
                    "https://a.example/mcp",
                ],
                "duplicate --allow-partial-mount",
            ),
            (
                &[
                    "--allow-partial-mount",
                    "/mount",
                    "--allow-partial-mount",
                    "--server",
                    "a",
                    "https://a.example/mcp",
                ],
                "duplicate --allow-partial-mount",
            ),
            (
                &[
                    "--allow-partial-mount",
                    "--allow-partial-mount",
                    "/mount",
                    "--server",
                    "a",
                    "https://a.example/mcp",
                ],
                "duplicate --allow-partial-mount",
            ),
            (
                &[
                    "/mount",
                    "--server",
                    "a",
                    "https://a.example/mcp",
                    "--allow-partial-mount",
                ],
                "must appear before --server",
            ),
        ];
        for (raw, expected) in cases {
            let args: Vec<OsString> = raw.iter().map(OsString::from).collect();
            let err = parse_mount(&args).err().unwrap().to_string();
            assert!(
                err.contains(expected),
                "expected {expected:?} in {err:?} for {raw:?}"
            );
        }

        // Literal --allow-partial-mount after --command is passed through to the child.
        let passthrough = [
            "/mount",
            "--server",
            "local",
            "stdio://",
            "--command",
            "fixture",
            "--allow-partial-mount",
        ]
        .map(OsString::from);
        let (_, servers, options) = parse_mount(&passthrough).unwrap();
        assert!(!options.allow_partial_mount);
        assert_eq!(servers[0].command, ["fixture", "--allow-partial-mount"]);
    }
}
