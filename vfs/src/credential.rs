//! Bearer tokens from an external credential helper.
//!
//! Instead of a fixed token read once at mount time, a server can name a program that
//! prints a token. mcpfs runs it on first use, caches the token until it expires, and runs
//! it again after expiry or after the server answers 401. A mount no longer has to be
//! remounted when its token is replaced.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use serde_json::Value;
use tokio::io::AsyncReadExt;
use tokio::sync::Mutex;

const HELPER_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a bare token (no `expires_in`) is reused before the helper runs again.
const DEFAULT_LIFETIME: Duration = Duration::from_secs(300);
/// Refresh this long before an advertised expiry.
const EXPIRY_MARGIN: Duration = Duration::from_secs(10);
const MAX_HELPER_OUTPUT: u64 = 64 * 1024;

struct Cached {
    token: String,
    until: Instant,
}

/// Runs a credential helper and caches its token.
///
/// The helper takes no arguments and reads nothing. It prints either the token alone, or a
/// JSON object `{"token": "...", "expires_in": SECONDS}`. A nonzero exit is an error.
pub struct TokenCommand {
    program: PathBuf,
    cached: Mutex<Option<Cached>>,
}

impl TokenCommand {
    pub fn new(program: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            cached: Mutex::new(None),
        }
    }

    /// The current token, running the helper if none is cached or it has expired.
    pub(crate) async fn token(&self) -> Result<String> {
        let mut cached = self.cached.lock().await;
        if let Some(entry) = cached.as_ref()
            && Instant::now() < entry.until
        {
            return Ok(entry.token.clone());
        }
        let (token, lifetime) = tokio::time::timeout(HELPER_TIMEOUT, self.run())
            .await
            .context("credential helper timed out")??;
        *cached = Some(Cached {
            token: token.clone(),
            until: Instant::now() + lifetime,
        });
        Ok(token)
    }

    /// Forget `rejected` so the next request runs the helper again.
    /// A token that was already replaced by a concurrent refresh is kept.
    pub(crate) async fn invalidate(&self, rejected: &str) {
        let mut cached = self.cached.lock().await;
        if cached.as_ref().is_some_and(|entry| entry.token == rejected) {
            *cached = None;
        }
    }

    async fn run(&self) -> Result<(String, Duration)> {
        let mut child = tokio::process::Command::new(&self.program)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("starting credential helper {}", self.program.display()))?;
        let mut output = Vec::new();
        child
            .stdout
            .take()
            .expect("piped stdout")
            .take(MAX_HELPER_OUTPUT)
            .read_to_end(&mut output)
            .await?;
        let status = child.wait().await?;
        ensure!(status.success(), "credential helper exited with {status}");
        parse(&output)
    }
}

/// Parse helper output. Never include the token in an error.
fn parse(output: &[u8]) -> Result<(String, Duration)> {
    let text = std::str::from_utf8(output).context("credential helper output is not UTF-8")?;
    let text = text.trim();
    let (token, lifetime) = if text.starts_with('{') {
        let value: Value =
            serde_json::from_str(text).context("credential helper printed invalid JSON")?;
        let token = value
            .get("token")
            .and_then(Value::as_str)
            .context("credential helper JSON has no string \"token\"")?;
        let lifetime = match value.get("expires_in") {
            None | Some(Value::Null) => DEFAULT_LIFETIME,
            Some(seconds) => Duration::from_secs(
                seconds
                    .as_u64()
                    .context("\"expires_in\" must be a whole number of seconds")?,
            )
            .saturating_sub(EXPIRY_MARGIN),
        };
        (token.to_owned(), lifetime)
    } else {
        (text.to_owned(), DEFAULT_LIFETIME)
    };
    ensure!(
        !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic()),
        "credential helper printed an invalid bearer token"
    );
    Ok((token, lifetime))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bare_and_json_output() {
        assert_eq!(
            parse(b"abc.def\n").unwrap(),
            ("abc.def".into(), DEFAULT_LIFETIME)
        );
        assert_eq!(
            parse(br#"{"token":"t1","expires_in":70}"#).unwrap(),
            ("t1".into(), Duration::from_secs(60))
        );
        // A token that expires within the margin is used once and refreshed next time.
        assert_eq!(
            parse(br#"{"token":"t2","expires_in":5}"#).unwrap().1,
            Duration::ZERO
        );
    }

    #[test]
    fn invalid_output_is_rejected_without_echoing_it() {
        for output in [
            &b""[..],
            b"two words",
            b"{\"expires_in\":5}",
            b"{\"token\":\"a b\"}",
        ] {
            let error = parse(output).unwrap_err().to_string();
            assert!(
                !error.contains("words") && !error.contains("a b"),
                "{error}"
            );
        }
    }
}
