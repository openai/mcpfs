//! Serve the fixture server into a directory and call its tools the way the `.cmd` launchers do.

use std::io::{BufRead, BufReader, Write};
use std::net::{Ipv4Addr, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

const DIRFS: &str = env!("CARGO_BIN_EXE_mcpfs-dirfs");

/// Stops the serving process when the test ends, also when it fails.
struct Serving(Child);

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn dirfs(command: &str, file: &Path, args: &[&str]) -> Result<Output> {
    Ok(Command::new(DIRFS)
        .arg(command)
        .arg(file)
        .args(args)
        .stdin(Stdio::null())
        .output()?)
}

#[test]
fn written_directory() -> Result<()> {
    let python = if cfg!(windows) { "python" } else { "python3" };
    let server = Path::new(env!("CARGO_MANIFEST_DIR")).join("../tests/mcp_server.py");
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut serving = Serving(
        Command::new(DIRFS)
            .args(["serve", "stdio://"])
            .arg(root)
            .args(["--", python])
            .arg(&server)
            .stdin(Stdio::null())
            .spawn()?,
    );
    let endpoint = root.join(".mcpfs/endpoint.json");
    let started = Instant::now();
    while !endpoint.exists() {
        ensure!(serving.0.try_wait()?.is_none(), "serve exited early");
        ensure!(
            started.elapsed() < Duration::from_secs(60),
            "no endpoint file"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    let tool = root.join("tools/do_stuff");
    let script = std::fs::read(&tool)?;
    ensure!(script.starts_with(b"#!"), "tool is not a script");
    ensure!(!script.contains(&b'\r'), "tool script has CRLF newlines");
    ensure!(
        root.join("tools/do_stuff.cmd").exists() == cfg!(windows),
        "launchers belong on Windows only"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(std::fs::metadata(&tool)?.permissions().mode() & 0o111 != 0);
        ensure!(std::fs::metadata(&endpoint)?.permissions().mode() & 0o077 == 0);
    }

    let output = dirfs("run", &tool, &["--foo", "7"])?;
    ensure!(output.status.success(), "do_stuff failed: {output:?}");
    ensure!(output.stdout == b"{\"foo\":7}\n", "do_stuff: {output:?}");

    let output = dirfs("run", &tool, &["--help"])?;
    ensure!(output.status.success() && !output.stdout.is_empty());

    let output = dirfs("run", &tool, &["--foo"])?;
    ensure!(output.status.code() == Some(2), "usage error: {output:?}");

    let output = dirfs("run", &root.join("tools/fail"), &["{}"])?;
    ensure!(output.status.code() == Some(1), "fail: {output:?}");

    let output = dirfs("search", &root.join("search"), &["--skills", "demo"])?;
    ensure!(output.status.success(), "search failed: {output:?}");
    ensure!(String::from_utf8_lossy(&output.stdout).contains("skills/org/demo/SKILL.md"));

    let known: Value = serde_json::from_slice(&std::fs::read(&endpoint)?)?;
    let port = u16::try_from(known["port"].as_u64().context("no port")?)?;
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))?;
    let request = json!({"token": "guess", "path": "tools/do_stuff", "input": "{}"});
    stream.write_all(format!("{request}\n").as_bytes())?;
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line)?;
    let reply: Value = serde_json::from_str(&line)?;
    ensure!(reply == json!({"fail": "wrong token"}), "reply: {reply}");
    Ok(())
}
