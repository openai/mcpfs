#![cfg(unix)]

use std::fs::{self, File};
use std::io::Write;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::{self, Command, Stdio};

#[test]
fn search_exits_cleanly_after_stdout_closes() {
    let path = std::env::temp_dir().join(format!("mcpfs-search-{}.sh", process::id()));
    writeln!(
        File::create_new(&path).unwrap(),
        "#[\"tools/example\",\"example\"]"
    )
    .unwrap();

    let (reader, writer) = UnixStream::pair().unwrap();
    drop(reader);
    let output = Command::new(env!("CARGO_BIN_EXE_mcpfs"))
        .arg("search")
        .arg(&path)
        .arg("example")
        .stdout(Stdio::from(OwnedFd::from(writer)))
        .output();
    fs::remove_file(path).unwrap();

    let output = output.unwrap();
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{output:?}"
    );
}
