use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::io;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use rmcp::model::{ClientJsonRpcMessage, ServerJsonRpcMessage};
use rmcp::service::{RoleClient, ServiceRole};
use rmcp::transport::{Transport, async_rw::AsyncRwTransport};
use serde_json::Value;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::catalog_result::CatalogRequests;

/// Use the SDK's bounded newline transport with a raw result type so request
/// correlation can select the decoder before the SDK interprets the response.
#[derive(Clone, Copy, Debug)]
struct RawClient;

impl ServiceRole for RawClient {
    type Req = <RoleClient as ServiceRole>::Req;
    type Resp = <RoleClient as ServiceRole>::Resp;
    type Not = <RoleClient as ServiceRole>::Not;
    type PeerReq = <RoleClient as ServiceRole>::PeerReq;
    type PeerResp = Value;
    type PeerNot = <RoleClient as ServiceRole>::PeerNot;
    type InitializeError = <RoleClient as ServiceRole>::InitializeError;
    type Info = <RoleClient as ServiceRole>::Info;
    type PeerInfo = <RoleClient as ServiceRole>::PeerInfo;
    const IS_CLIENT: bool = true;
}

pub(crate) struct StdioTransport {
    child: Child,
    transport: AsyncRwTransport<RawClient, ChildStdout, ChildStdin>,
    catalog: CatalogRequests,
}

impl StdioTransport {
    pub(crate) fn spawn(mut command: Command) -> io::Result<Self> {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let stdout = child.stdout.take().expect("piped child stdout");
        let stdin = child.stdin.take().expect("piped child stdin");
        Ok(Self {
            child,
            transport: AsyncRwTransport::new(stdout, stdin),
            catalog: CatalogRequests::default(),
        })
    }
}

impl Transport<RoleClient> for StdioTransport {
    type Error = io::Error;

    fn send(
        &mut self,
        message: ClientJsonRpcMessage,
    ) -> impl Future<Output = io::Result<()>> + Send + 'static {
        self.catalog.sent(&message);
        self.transport.send(message)
    }

    async fn receive(&mut self) -> Option<ServerJsonRpcMessage> {
        while let Some(message) = self.transport.receive().await {
            match self.catalog.decode(message) {
                Ok(message) => return Some(message),
                Err(error) => {
                    eprintln!("mcpfs: decoding stdio response: {error}");
                }
            }
        }
        None
    }

    async fn close(&mut self) -> io::Result<()> {
        self.transport.close().await?;
        match tokio::time::timeout(Duration::from_secs(3), self.child.wait()).await {
            Ok(status) => status.map(|_| ()),
            Err(_) => self.child.kill().await,
        }
    }
}

/// Variables copied by `--clear-env` when they are set on the parent.
///
/// `LANGUAGE` is the GNU locale list. The `LC_*` names are the POSIX locale
/// categories. Anything else the server needs has to be named with `--env-allow`
/// or set with `--env`.
const SAFE_ENV: &[&str] = &[
    "PATH",
    "HOME",
    "LANG",
    "LANGUAGE",
    "LC_ALL",
    "LC_ADDRESS",
    "LC_COLLATE",
    "LC_CTYPE",
    "LC_IDENTIFICATION",
    "LC_MEASUREMENT",
    "LC_MESSAGES",
    "LC_MONETARY",
    "LC_NAME",
    "LC_NUMERIC",
    "LC_PAPER",
    "LC_TELEPHONE",
    "LC_TIME",
];

const LEGACY_TOKEN_ENV: &str = "MCPFS_BEARER_TOKEN";

/// How a stdio server inherits the mounting process's environment.
///
/// The default copies the parent environment and then removes bearer-token
/// variables. `--clear-env` and `--env-allow` replace that environment instead.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct StdioEnv {
    pub(crate) clear: bool,
    pub(crate) allow: Vec<String>,
    pub(crate) set: Vec<(String, OsString)>,
}

impl StdioEnv {
    pub(crate) fn filters(&self) -> bool {
        self.clear || !self.allow.is_empty()
    }

    pub(crate) fn allow_list(&mut self, value: &OsStr) -> Result<()> {
        let text = value
            .to_str()
            .context("environment variable name must be UTF-8")?;
        for name in text.split(',') {
            let name = name.trim();
            validate_env_name(name)?;
            if !self.allow.iter().any(|existing| existing == name) {
                self.allow.push(name.to_owned());
            }
        }
        Ok(())
    }

    pub(crate) fn assign(&mut self, value: &OsStr) -> Result<()> {
        let text = value.to_str().context("--env assignment must be UTF-8")?;
        let (key, raw) = text.split_once('=').context("--env requires KEY=VALUE")?;
        validate_env_name(key)?;
        let raw = OsString::from(raw);
        if let Some((_, existing)) = self.set.iter_mut().find(|(name, _)| name == key) {
            *existing = raw;
        } else {
            self.set.push((key.to_owned(), raw));
        }
        Ok(())
    }
}

pub(crate) fn validate_env_name(name: &str) -> Result<()> {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        Some(_) => bail!("invalid environment variable name {name}"),
        None => bail!("environment variable name must not be empty"),
    }
    ensure!(
        chars.all(|c| c.is_ascii_alphanumeric() || c == '_'),
        "invalid environment variable name {name}"
    );
    Ok(())
}

/// Child environment derived from a [`StdioEnv`].
///
/// `Inherit` keeps the process environment so an unfiltered mount matches the
/// historical spawn. `Replace` is the full environment after `--clear-env` or
/// `--env-allow`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum StdioChildEnv {
    Inherit {
        assign: Vec<(OsString, OsString)>,
        remove: Vec<OsString>,
    },
    Replace(Vec<(OsString, OsString)>),
}

pub(crate) fn plan_stdio_env(
    policy: &StdioEnv,
    parent: impl IntoIterator<Item = (OsString, OsString)>,
    strip: impl IntoIterator<Item = impl AsRef<OsStr>>,
) -> StdioChildEnv {
    let mut remove = vec![OsString::from(LEGACY_TOKEN_ENV)];
    for name in strip {
        let name = name.as_ref();
        if !remove.iter().any(|existing| existing == name) {
            remove.push(name.to_os_string());
        }
    }
    let stripped = |name: &str| remove.iter().any(|existing| existing == name);

    if !policy.filters() {
        let assign = policy
            .set
            .iter()
            .filter(|(key, _)| !stripped(key))
            .map(|(key, value)| (OsString::from(key), value.clone()))
            .collect();
        return StdioChildEnv::Inherit { assign, remove };
    }

    let parent: Vec<_> = parent.into_iter().collect();
    let mut vars = BTreeMap::new();
    let mut copy = |name: &str| {
        if stripped(name) {
            return;
        }
        if let Some(value) = parent
            .iter()
            .rev()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value)
        {
            vars.insert(OsString::from(name), value.clone());
        }
    };
    if policy.clear {
        for name in SAFE_ENV {
            copy(name);
        }
    }
    for name in &policy.allow {
        copy(name);
    }
    for (key, value) in &policy.set {
        if !stripped(key) {
            vars.insert(OsString::from(key), value.clone());
        }
    }
    StdioChildEnv::Replace(vars.into_iter().collect())
}

pub(crate) fn apply_stdio_env(cmd: &mut Command, plan: &StdioChildEnv) {
    match plan {
        StdioChildEnv::Inherit { assign, remove } => {
            for (key, value) in assign {
                cmd.env(key, value);
            }
            // Removals win over inherited values and over `--env` assignments.
            for name in remove {
                cmd.env_remove(name);
            }
        }
        StdioChildEnv::Replace(vars) => {
            cmd.env_clear();
            cmd.envs(vars.iter().map(|(key, value)| (key, value)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parent(vars: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
        vars.iter()
            .map(|(key, value)| ((*key).into(), (*value).into()))
            .collect()
    }

    fn sample_parent() -> Vec<(OsString, OsString)> {
        parent(&[
            ("PATH", "/usr/bin"),
            ("HOME", "/tmp/mcpfs-test-home"),
            ("LANG", "C"),
            ("TZ", "UTC"),
            ("DUMMY_API_KEY", "dummy-secret"),
            ("OTHER_SECRET", "dummy-other"),
            ("MCPFS_BEARER_TOKEN", "dummy-token"),
            ("SIBLING_TOKEN", "dummy-sibling"),
        ])
    }

    fn materialize(
        plan: &StdioChildEnv,
        parent: &[(OsString, OsString)],
    ) -> BTreeMap<OsString, OsString> {
        match plan {
            StdioChildEnv::Inherit { assign, remove } => {
                let mut vars: BTreeMap<_, _> = parent.iter().cloned().collect();
                for (key, value) in assign {
                    vars.insert(key.clone(), value.clone());
                }
                for name in remove {
                    vars.remove(name);
                }
                vars
            }
            StdioChildEnv::Replace(vars) => vars.iter().cloned().collect(),
        }
    }

    fn value<'a>(vars: &'a BTreeMap<OsString, OsString>, name: &str) -> Option<&'a str> {
        vars.get(OsStr::new(name)).and_then(|value| value.to_str())
    }

    #[test]
    fn names_and_assignments_follow_the_cli_rules() {
        let mut env = StdioEnv::default();
        env.allow_list(OsStr::new("FOO, BAR")).unwrap();
        env.allow_list(OsStr::new("FOO,BAZ")).unwrap();
        env.assign(OsStr::new("A=1")).unwrap();
        env.assign(OsStr::new("B=2=3")).unwrap();
        env.assign(OsStr::new("A=")).unwrap();
        assert_eq!(env.allow, ["FOO", "BAR", "BAZ"]);
        assert_eq!(
            env.set,
            vec![
                ("A".into(), OsString::from("")),
                ("B".into(), OsString::from("2=3")),
            ]
        );
        assert!(env.allow_list(OsStr::new("FOO,")).is_err());
        assert!(env.allow_list(OsStr::new("1BAD")).is_err());
        assert!(env.assign(OsStr::new("NOEQUALS")).is_err());
        assert!(env.assign(OsStr::new("HAS-DASH=1")).is_err());
        assert!(!StdioEnv::default().filters());
        assert!(env.filters());
    }

    #[test]
    fn default_policy_inherits_and_strips_bearer_tokens() {
        let parent = sample_parent();
        let mut policy = StdioEnv::default();
        policy
            .assign(OsStr::new("DUMMY_API_KEY=dummy-override"))
            .unwrap();
        policy
            .assign(OsStr::new("MCPFS_BEARER_TOKEN=dummy-token"))
            .unwrap();
        policy
            .assign(OsStr::new("SIBLING_TOKEN=dummy-set"))
            .unwrap();
        let plan = plan_stdio_env(&policy, parent.clone(), ["SIBLING_TOKEN"]);
        let StdioChildEnv::Inherit { assign, remove } = &plan else {
            panic!("unfiltered mounts must keep the inherited environment");
        };
        assert_eq!(
            assign,
            &vec![(
                OsString::from("DUMMY_API_KEY"),
                OsString::from("dummy-override")
            )]
        );
        assert_eq!(
            remove,
            &vec![
                OsString::from("MCPFS_BEARER_TOKEN"),
                OsString::from("SIBLING_TOKEN")
            ]
        );
        let vars = materialize(&plan, &parent);
        assert_eq!(value(&vars, "DUMMY_API_KEY"), Some("dummy-override"));
        assert_eq!(value(&vars, "OTHER_SECRET"), Some("dummy-other"));
        assert_eq!(value(&vars, "PATH"), Some("/usr/bin"));
        assert_eq!(value(&vars, "MCPFS_BEARER_TOKEN"), None);
        assert_eq!(value(&vars, "SIBLING_TOKEN"), None);
    }

    #[test]
    fn clear_env_keeps_only_the_safe_baseline() {
        let parent = sample_parent();
        let policy = StdioEnv {
            clear: true,
            ..StdioEnv::default()
        };
        let plan = plan_stdio_env(&policy, parent, ["SIBLING_TOKEN"]);
        let vars = materialize(&plan, &[]);
        assert_eq!(
            vars.keys()
                .map(|key| key.to_str().unwrap())
                .collect::<Vec<_>>(),
            ["HOME", "LANG", "PATH"]
        );
        assert_eq!(value(&vars, "HOME"), Some("/tmp/mcpfs-test-home"));
        assert_eq!(value(&vars, "DUMMY_API_KEY"), None);
        assert_eq!(value(&vars, "TZ"), None);
        assert_eq!(value(&vars, "MCPFS_BEARER_TOKEN"), None);
    }

    #[test]
    fn allow_and_assign_select_or_override_parent_values() {
        let mut parent = sample_parent();
        parent.push(("PATH".into(), OsString::from("/later")));
        let mut allow_only = StdioEnv::default();
        allow_only
            .allow_list(OsStr::new("DUMMY_API_KEY, MISSING, MCPFS_BEARER_TOKEN"))
            .unwrap();
        let vars = materialize(
            &plan_stdio_env(&allow_only, parent.clone(), std::iter::empty::<&str>()),
            &[],
        );
        assert_eq!(
            vars.keys()
                .map(|key| key.to_str().unwrap())
                .collect::<Vec<_>>(),
            ["DUMMY_API_KEY"]
        );
        assert_eq!(value(&vars, "DUMMY_API_KEY"), Some("dummy-secret"));
        assert_eq!(value(&vars, "PATH"), None);

        let mut combined = StdioEnv {
            clear: true,
            ..StdioEnv::default()
        };
        combined.allow_list(OsStr::new("OTHER_SECRET")).unwrap();
        combined
            .assign(OsStr::new("DUMMY_API_KEY=dummy-override"))
            .unwrap();
        combined.assign(OsStr::new("PATH=/custom")).unwrap();
        combined
            .assign(OsStr::new("SIBLING_TOKEN=dummy-set"))
            .unwrap();
        let vars = materialize(&plan_stdio_env(&combined, parent, ["SIBLING_TOKEN"]), &[]);
        assert_eq!(value(&vars, "PATH"), Some("/custom"));
        assert_eq!(value(&vars, "HOME"), Some("/tmp/mcpfs-test-home"));
        assert_eq!(value(&vars, "OTHER_SECRET"), Some("dummy-other"));
        assert_eq!(value(&vars, "DUMMY_API_KEY"), Some("dummy-override"));
        assert_eq!(value(&vars, "TZ"), None);
        assert_eq!(value(&vars, "SIBLING_TOKEN"), None);
        assert_eq!(value(&vars, "MCPFS_BEARER_TOKEN"), None);
    }

    #[test]
    fn clear_env_preserves_non_utf8_safe_values() {
        use std::os::unix::ffi::OsStringExt;
        let weird = OsString::from_vec(vec![0xff, 0xfe]);
        let policy = StdioEnv {
            clear: true,
            ..StdioEnv::default()
        };
        let plan = plan_stdio_env(
            &policy,
            vec![(OsString::from("PATH"), weird.clone())],
            std::iter::empty::<&str>(),
        );
        let StdioChildEnv::Replace(vars) = plan else {
            panic!("expected a replacement environment");
        };
        assert_eq!(vars, vec![(OsString::from("PATH"), weird)]);
    }

    #[test]
    fn stripped_safe_names_are_not_copied() {
        let policy = StdioEnv {
            clear: true,
            ..StdioEnv::default()
        };
        let vars = materialize(
            &plan_stdio_env(&policy, sample_parent(), ["HOME", "HOME"]),
            &[],
        );
        assert_eq!(value(&vars, "HOME"), None);
        assert_eq!(value(&vars, "PATH"), Some("/usr/bin"));
    }
}
