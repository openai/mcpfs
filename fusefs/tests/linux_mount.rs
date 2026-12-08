use std::path::Path;
use std::process::Command;

use anyhow::{Result, ensure};

#[test]
#[ignore = "requires /dev/fuse and fusermount3"]
fn mounted_filesystem() -> Result<()> {
    let package = Path::new(env!("CARGO_MANIFEST_DIR"));
    let status = Command::new("python3")
        .arg(package.join("tests/mounted.py"))
        .arg(env!("CARGO_BIN_EXE_mcpfs-fusefs"))
        .arg("python3")
        .arg(package.join("../tests/mcp_server.py"))
        .status()?;
    ensure!(status.success(), "mounted filesystem check failed");
    Ok(())
}

#[test]
#[ignore = "requires /dev/fuse and fusermount3"]
fn per_call_timeout() -> Result<()> {
    let package = Path::new(env!("CARGO_MANIFEST_DIR"));
    let status = Command::new("python3")
        .arg(package.join("tests/call_timeout.py"))
        .arg(env!("CARGO_BIN_EXE_mcpfs-fusefs"))
        .arg("python3")
        .arg(package.join("../tests/slow_server.py"))
        .status()?;
    ensure!(status.success(), "per-call timeout check failed");
    Ok(())
}
