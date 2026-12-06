//! A check that runs before every tool call.
//!
//! A mount with a policy asks it about each invocation before any MCP request is sent.
//! A denied call never reaches the server. The policy is fail-closed: an error, a
//! timeout or an unexpected answer denies the call.

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use futures::future::BoxFuture;
use serde_json::{Map, Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Wire version of the JSON document a policy command reads on stdin.
pub const POLICY_PROTOCOL_VERSION: u64 = 1;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_REASON: usize = 512;
const MAX_POLICY_OUTPUT: u64 = 64 * 1024;

/// One tool invocation, as the policy sees it.
pub struct ToolCall<'a> {
    /// The server name in a named mount; `None` for a single unnamed server.
    pub server: Option<&'a str>,
    /// The MCP tool name as the server advertised it.
    pub tool: &'a str,
    pub arguments: &'a Map<String, Value>,
}

impl ToolCall<'_> {
    /// The document sent to a policy command.
    pub fn to_json(&self) -> Value {
        json!({
            "version": POLICY_PROTOCOL_VERSION,
            "event": "tools/call",
            "server": self.server,
            "tool": self.tool,
            "arguments": self.arguments,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Decision {
    Allow,
    /// The reason is shown to the caller in the tool's error output.
    Deny(String),
}

/// Decides whether a tool call may proceed.
pub trait Policy: Send + Sync {
    fn check<'a>(&'a self, call: &'a ToolCall<'a>) -> BoxFuture<'a, Decision>;
}

/// Runs an external program for each tool call.
///
/// The program reads one JSON document (see [`ToolCall::to_json`]) on stdin. Exit status 0
/// allows the call. Any other status denies it, and the first line of stdout, if any, becomes
/// the reason. A program that cannot start, or that runs longer than five seconds, denies.
pub struct CommandPolicy {
    program: PathBuf,
    timeout: Duration,
    hidden_env: Vec<OsString>,
}

impl CommandPolicy {
    pub fn new(program: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            timeout: COMMAND_TIMEOUT,
            hidden_env: vec!["MCPFS_BEARER_TOKEN".into()],
        }
    }

    /// Remove these variables from the program's environment, such as MCP bearer tokens.
    pub fn hide_env<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<OsString>,
    {
        self.hidden_env.extend(names.into_iter().map(Into::into));
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    async fn run(&self, input: Vec<u8>) -> anyhow::Result<Decision> {
        let mut command = tokio::process::Command::new(&self.program);
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        for name in &self.hidden_env {
            command.env_remove(name);
        }
        let mut child = command.spawn()?;
        let mut stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let write = async move {
            // A program may decide without reading its input.
            let _ = stdin.write_all(&input).await;
            drop(stdin);
        };
        let read = async move {
            let mut output = Vec::new();
            stdout
                .take(MAX_POLICY_OUTPUT)
                .read_to_end(&mut output)
                .await?;
            anyhow::Ok(output)
        };
        let (_, output, status) = tokio::join!(write, read, child.wait());
        let (output, status) = (output?, status?);
        if status.success() {
            return Ok(Decision::Allow);
        }
        let reason = String::from_utf8_lossy(&output)
            .lines()
            .next()
            .map(sanitize)
            .filter(|reason| !reason.is_empty())
            .unwrap_or_else(|| format!("policy command exited with {status}"));
        Ok(Decision::Deny(reason))
    }
}

impl Policy for CommandPolicy {
    fn check<'a>(&'a self, call: &'a ToolCall<'a>) -> BoxFuture<'a, Decision> {
        Box::pin(async move {
            let input = match serde_json::to_vec(&call.to_json()) {
                Ok(mut input) => {
                    input.push(b'\n');
                    input
                }
                Err(error) => return Decision::Deny(format!("encoding policy input: {error}")),
            };
            match tokio::time::timeout(self.timeout, self.run(input)).await {
                Ok(Ok(decision)) => decision,
                Ok(Err(error)) => Decision::Deny(format!("policy command failed: {error}")),
                Err(_) => Decision::Deny("policy command timed out".into()),
            }
        })
    }
}

/// Keep printable characters and cap the length of a reason shown to the caller.
fn sanitize(line: &str) -> String {
    let mut reason: String = line
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_REASON)
        .collect();
    reason.truncate(reason.trim_end().len());
    reason
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Write an executable shell script for a test.
    ///
    /// A child process writes it, so no thread of the test binary ever holds a write
    /// descriptor that a concurrently forked child could inherit (exec would fail with ETXTBSY).
    fn write_script(path: &std::path::Path, body: &str) {
        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "cat > \"$1\" && chmod 700 \"$1\"", "sh"])
            .arg(path)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        std::io::Write::write_all(
            &mut child.stdin.take().unwrap(),
            format!("#!/bin/sh\n{body}\n").as_bytes(),
        )
        .unwrap();
        assert!(child.wait().unwrap().success());
    }

    fn script(dir: &tempfile::TempDir, body: &str) -> PathBuf {
        let path = dir.path().join("policy");
        write_script(&path, body);
        path
    }

    async fn decide(policy: &CommandPolicy) -> Decision {
        let arguments: Map<String, Value> = serde_json::from_str(r#"{"q":"x"}"#).unwrap();
        let call = ToolCall {
            server: Some("kax"),
            tool: "list_places",
            arguments: &arguments,
        };
        policy.check(&call).await
    }

    #[tokio::test]
    async fn exit_zero_allows_and_sees_the_call() {
        let dir = tempfile::tempdir().unwrap();
        let seen = dir.path().join("seen.json");
        let program = script(&dir, &format!("cat > '{}'", seen.display()));
        assert_eq!(decide(&CommandPolicy::new(program)).await, Decision::Allow);
        let seen: Value = serde_json::from_slice(&std::fs::read(seen).unwrap()).unwrap();
        assert_eq!(
            seen,
            json!({"version": 1, "event": "tools/call", "server": "kax",
                   "tool": "list_places", "arguments": {"q": "x"}})
        );
    }

    #[tokio::test]
    async fn nonzero_exit_denies_with_the_first_line() {
        let dir = tempfile::tempdir().unwrap();
        let program = script(
            &dir,
            "printf 'no consent\\007 recorded\\nsecond\\n'; exit 3",
        );
        assert_eq!(
            decide(&CommandPolicy::new(program)).await,
            Decision::Deny("no consent recorded".into())
        );
    }

    #[tokio::test]
    async fn silent_denial_names_the_status() {
        let dir = tempfile::tempdir().unwrap();
        let program = script(&dir, "exit 1");
        let Decision::Deny(reason) = decide(&CommandPolicy::new(program)).await else {
            panic!("expected a denial");
        };
        assert!(reason.contains("exit status: 1"), "{reason}");
    }

    #[tokio::test]
    async fn missing_program_and_timeout_deny() {
        let dir = tempfile::tempdir().unwrap();
        let missing = CommandPolicy::new(dir.path().join("absent"));
        assert!(matches!(decide(&missing).await, Decision::Deny(_)));
        let slow =
            CommandPolicy::new(script(&dir, "sleep 5")).with_timeout(Duration::from_millis(200));
        assert_eq!(
            decide(&slow).await,
            Decision::Deny("policy command timed out".into())
        );
    }

    #[tokio::test]
    async fn bearer_tokens_are_hidden_from_the_program() {
        let dir = tempfile::tempdir().unwrap();
        let program = script(
            &dir,
            "test -z \"$MCPFS_BEARER_TOKEN\" && test -z \"$MCPFS_POLICY_TEST_TOKEN\"",
        );
        // SAFETY: this variable is unique to this test and read only by its child process.
        unsafe {
            std::env::set_var("MCPFS_POLICY_TEST_TOKEN", "secret");
        }
        let policy = CommandPolicy::new(program).hide_env(["MCPFS_POLICY_TEST_TOKEN"]);
        assert_eq!(decide(&policy).await, Decision::Allow);
    }
}
