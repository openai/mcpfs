use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail, ensure};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::stdio::StdioEnv;
use crate::{mcp, tree};

const LEGACY_TOKEN_ENV: &str = "MCPFS_BEARER_TOKEN";

pub struct Server {
    name: Option<String>,
    uri: String,
    resources: Vec<String>,
    token_env: Option<String>,
    command: Vec<OsString>,
    env: StdioEnv,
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
            env: StdioEnv::default(),
        };
        while !options.is_empty() {
            if let Some(tail) = server.consume_env(options)? {
                options = tail;
                continue;
            }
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

    /// Parse one stdio environment flag. Returns the unconsumed tail.
    fn consume_env<'a>(&mut self, options: &'a [OsString]) -> Result<Option<&'a [OsString]>> {
        let (flag, tail) = match options {
            [flag, tail @ ..]
                if flag == "--clear-env" || flag == "--env-allow" || flag == "--env" =>
            {
                (flag, tail)
            }
            _ => return Ok(None),
        };
        ensure!(
            self.uri == "stdio://",
            "{} is only valid for stdio://",
            flag.to_string_lossy()
        );
        if flag == "--clear-env" {
            ensure!(!self.env.clear, "duplicate --clear-env");
            self.env.clear = true;
            return Ok(Some(tail));
        }
        let Some((value, tail)) = tail.split_first() else {
            bail!(
                "{} requires {}",
                flag.to_string_lossy(),
                if flag == "--env" {
                    "KEY=VALUE"
                } else {
                    "a name"
                }
            );
        };
        if flag == "--env-allow" {
            self.env.allow_list(value)?;
        } else {
            self.env.assign(value)?;
        }
        Ok(Some(tail))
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
) -> Result<(Option<String>, tree::Tree, mcp::Session), StartupFailure> {
    let label = server.name.as_deref().unwrap_or("MCP server");
    let connect = mcp::connect(
        &server.uri,
        &server.command,
        token.as_deref(),
        token_envs,
        &server.env,
    );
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
    // Every stdio child drops these names. The transport also removes the legacy
    // global key, including when --env or --env-allow names it.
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
        incomplete.extend(started.into_iter().map(|(_, (_, _, service))| service));
        let _ = stop_servers(incomplete).await;
        return Err(error);
    }
    // The merged tree records each backend by its position in the services slice.
    started.sort_unstable_by_key(|(index, _)| *index);
    let (mut catalogs, services): (Vec<_>, Vec<_>) = started
        .into_iter()
        .map(|(_, (name, tree, service))| ((name, tree), service))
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
            "--clear-env",
            "--resource",
            "file://a",
            "--env-allow",
            "FOO, BAR",
            "--env",
            "A=1",
            "--env",
            "B=2=3",
            "--env",
            "A=9",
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
        assert!(local.env.clear);
        assert_eq!(local.env.allow, ["FOO", "BAR"]);
        assert_eq!(
            local.env.set,
            [
                ("A".into(), OsString::from("9")),
                ("B".into(), OsString::from("2=3"))
            ]
        );
        assert_eq!(remote.name.as_deref(), Some("tools"));
        assert_eq!(remote.uri, "https://example.com/mcp");
        assert_eq!(remote.resources, ["file://b"]);
        assert_eq!(remote.token_env.as_deref(), Some("MCP_REMOTE_TOKEN"));
        assert!(remote.command.is_empty());
        assert!(!remote.env.filters());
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
        assert!(!servers[0].env.filters());
        assert!(servers[0].env.set.is_empty());
    }

    #[test]
    fn legacy_mount_accepts_stdio_environment_flags() {
        let args = [
            "stdio://",
            "/mount",
            "--env-allow",
            "DUMMY_API_KEY",
            "--env-allow",
            "OTHER_SECRET",
            "--env",
            "DUMMY_API_KEY=dummy-override",
            "--clear-env",
            "--",
            "fixture",
            "--flag",
        ]
        .map(OsString::from);
        let (_, servers) = parse_mount(&args).unwrap();
        assert!(servers[0].env.clear);
        assert_eq!(servers[0].env.allow, ["DUMMY_API_KEY", "OTHER_SECRET"]);
        assert_eq!(
            servers[0].env.set,
            [("DUMMY_API_KEY".into(), OsString::from("dummy-override"))]
        );
        assert_eq!(servers[0].command, ["fixture", "--flag"]);
    }

    #[test]
    fn environment_flags_are_rejected_outside_stdio() {
        for args in [
            ["https://example.com/mcp", "/mount", "--clear-env"].as_slice(),
            &[
                "/mount",
                "--server",
                "remote",
                "https://example.com/mcp",
                "--env",
                "A=1",
            ],
            &[
                "/mount",
                "--server",
                "remote",
                "https://example.com/mcp",
                "--env-allow",
                "A",
            ],
            &["stdio://", "/mount", "--env"],
            &["stdio://", "/mount", "--env", "NOT_AN_ASSIGNMENT"],
            &["stdio://", "/mount", "--env-allow"],
            &["stdio://", "/mount", "--env-allow", "HAS-DASH"],
            &[
                "stdio://",
                "/mount",
                "--clear-env",
                "--clear-env",
                "--",
                "fixture",
            ],
        ] {
            let args: Vec<_> = args.iter().copied().map(OsString::from).collect();
            assert!(parse_mount(&args).is_err(), "expected {args:?} to fail");
        }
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

    fn fixture_command() -> Vec<OsString> {
        vec![
            "python3".into(),
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../tests/mcp_server.py")
                .into(),
        ]
    }

    fn parent_env() -> Vec<(OsString, OsString)> {
        let path = std::env::var_os("PATH").unwrap_or_else(|| OsString::from("/usr/bin:/bin"));
        vec![
            ("PATH".into(), path),
            ("HOME".into(), "/tmp/mcpfs-test-home".into()),
            ("LANG".into(), "C".into()),
            ("TZ".into(), "UTC".into()),
            ("DUMMY_API_KEY".into(), "dummy-secret".into()),
            ("OTHER_SECRET".into(), "dummy-other".into()),
            ("MCPFS_BEARER_TOKEN".into(), "dummy-token".into()),
            ("SIBLING_TOKEN".into(), "dummy-sibling".into()),
        ]
    }

    fn mount_with(form: &str, flags: &[&str]) -> Vec<OsString> {
        let mut args = Vec::new();
        match form {
            "legacy" => {
                args.extend(["stdio://".into(), "/mount".into()]);
                args.extend(flags.iter().copied().map(OsString::from));
                args.push("--".into());
            }
            "named" => {
                args.extend([
                    "/mount".into(),
                    "--server".into(),
                    "local".into(),
                    "stdio://".into(),
                ]);
                args.extend(flags.iter().copied().map(OsString::from));
                args.push("--command".into());
            }
            "named-with-http" => {
                args.extend([
                    "/mount".into(),
                    "--server".into(),
                    "remote".into(),
                    "https://example.com/mcp".into(),
                    "--bearer-token-env".into(),
                    "SIBLING_TOKEN".into(),
                    "--server".into(),
                    "local".into(),
                    "stdio://".into(),
                ]);
                args.extend(flags.iter().copied().map(OsString::from));
                args.push("--command".into());
            }
            _ => panic!("unknown mount form"),
        }
        args.extend(fixture_command());
        args
    }

    async fn spawn_fixture(
        form: &str,
        flags: &[&str],
        parent: Option<Vec<(OsString, OsString)>>,
    ) -> mcp::Session {
        let args = mount_with(form, flags);
        let (_, servers) = parse_mount(&args).unwrap();
        let token_envs: Vec<_> = servers
            .iter()
            .filter_map(|server| server.token_env.clone())
            .collect();
        let server = servers
            .into_iter()
            .find(|server| server.uri == "stdio://")
            .unwrap();
        if let Some(parent) = parent {
            mcp::connect_with_parent(
                &server.uri,
                &server.command,
                None,
                &token_envs,
                &server.env,
                parent,
            )
            .await
            .unwrap()
        } else {
            mcp::connect(&server.uri, &server.command, None, &token_envs, &server.env)
                .await
                .unwrap()
        }
    }

    async fn read_env(service: &mcp::Session, name: &str) -> serde_json::Value {
        let mut arguments = serde_json::Map::new();
        arguments.insert("name".into(), serde_json::Value::String(name.into()));
        let output = mcp::call(service.peer(), "get-env", arguments)
            .await
            .unwrap();
        assert_eq!(output.status, crate::ToolStatus::Json);
        serde_json::from_slice(&output.bytes).unwrap()
    }

    fn assert_env(value: &serde_json::Value, present: bool, expected: &str) {
        assert_eq!(
            value["present"],
            serde_json::Value::Bool(present),
            "{value}"
        );
        assert_eq!(
            value["value"],
            serde_json::Value::String(expected.into()),
            "{value}"
        );
    }

    #[tokio::test]
    async fn stdio_environment_flags_reach_the_python_fixture() {
        let parent = parent_env();
        let path = parent[0].1.to_str().unwrap().to_owned();

        let service = spawn_fixture("legacy", &["--clear-env"], Some(parent.clone())).await;
        assert_env(&read_env(&service, "DUMMY_API_KEY").await, false, "");
        assert_env(&read_env(&service, "OTHER_SECRET").await, false, "");
        assert_env(&read_env(&service, "TZ").await, false, "");
        assert_env(&read_env(&service, "MCPFS_BEARER_TOKEN").await, false, "");
        assert_env(&read_env(&service, "SIBLING_TOKEN").await, false, "");
        assert_env(
            &read_env(&service, "HOME").await,
            true,
            "/tmp/mcpfs-test-home",
        );
        assert_env(&read_env(&service, "LANG").await, true, "C");
        assert_env(&read_env(&service, "PATH").await, true, &path);
        service.cancel().await.unwrap();

        let service = spawn_fixture(
            "named",
            &[
                "--env-allow",
                "DUMMY_API_KEY,OTHER_SECRET,MCPFS_BEARER_TOKEN",
            ],
            Some(parent.clone()),
        )
        .await;
        assert_env(
            &read_env(&service, "DUMMY_API_KEY").await,
            true,
            "dummy-secret",
        );
        assert_env(
            &read_env(&service, "OTHER_SECRET").await,
            true,
            "dummy-other",
        );
        assert_env(&read_env(&service, "PATH").await, false, "");
        assert_env(&read_env(&service, "HOME").await, false, "");
        assert_env(&read_env(&service, "MCPFS_BEARER_TOKEN").await, false, "");
        service.cancel().await.unwrap();

        let service = spawn_fixture(
            "named",
            &[
                "--env",
                "DUMMY_API_KEY=dummy-override",
                "--env",
                "MCPFS_BEARER_TOKEN=dummy-token",
            ],
            None,
        )
        .await;
        assert_env(
            &read_env(&service, "DUMMY_API_KEY").await,
            true,
            "dummy-override",
        );
        assert_env(&read_env(&service, "MCPFS_BEARER_TOKEN").await, false, "");
        if std::env::var_os("PATH").is_some() {
            assert_eq!(
                read_env(&service, "PATH").await["present"],
                serde_json::Value::Bool(true)
            );
        }
        service.cancel().await.unwrap();

        let service = spawn_fixture(
            "named-with-http",
            &[
                "--clear-env",
                "--env-allow",
                "OTHER_SECRET,SIBLING_TOKEN",
                "--env",
                "DUMMY_API_KEY=dummy-override",
            ],
            Some(parent),
        )
        .await;
        assert_env(
            &read_env(&service, "DUMMY_API_KEY").await,
            true,
            "dummy-override",
        );
        assert_env(
            &read_env(&service, "OTHER_SECRET").await,
            true,
            "dummy-other",
        );
        assert_env(&read_env(&service, "SIBLING_TOKEN").await, false, "");
        assert_env(&read_env(&service, "TZ").await, false, "");
        assert_env(&read_env(&service, "MCPFS_BEARER_TOKEN").await, false, "");
        assert_env(&read_env(&service, "PATH").await, true, &path);
        service.cancel().await.unwrap();
    }
}
