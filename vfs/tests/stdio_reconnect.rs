use std::ffi::{OsStr, OsString};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mcpfs_vfs::{FileKind, FsError, ROOT, ToolStatus, Vfs, parse_mount};
use serde_json::{Map, Value};
use tokio::task::JoinSet;

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> std::io::Result<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let seq = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "mcpfs-reconnect-test-{}-{nanos}-{seq}",
            std::process::id()
        ));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const FIXTURE: &str = r#"
import json
import os
import sys

CALL_LOG = sys.argv[1]

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method", "")
    params = msg.get("params") or {}

    if method == "server/discover":
        send({"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": "method not found"}})
    elif method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": mid,
            "result": {
                "protocolVersion": "2025-11-25",
                "capabilities": {"tools": {}, "resources": {}},
                "serverInfo": {"name": "reconnect-fixture", "version": "1.0.0"},
            },
        })
    elif method.startswith("notifications/"):
        continue
    elif method == "tools/list":
        send({
            "jsonrpc": "2.0",
            "id": mid,
            "result": {
                "tools": [
                    {
                        "name": "get_pid",
                        "description": "Return current server PID",
                        "inputSchema": {"type": "object", "properties": {}},
                    },
                    {
                        "name": "crash_mid_call",
                        "description": "Record dispatch and terminate immediately",
                        "inputSchema": {"type": "object", "properties": {}},
                    },
                ]
            },
        })
    elif method == "resources/list":
        send({
            "jsonrpc": "2.0",
            "id": mid,
            "result": {
                "resources": [
                    {
                        "uri": "info://pid",
                        "name": "pid",
                        "mimeType": "text/plain",
                    }
                ]
            },
        })
    elif method == "resources/read":
        if params.get("uri") == "info://pid":
            send({
                "jsonrpc": "2.0",
                "id": mid,
                "result": {
                    "contents": [
                        {
                            "uri": "info://pid",
                            "mimeType": "text/plain",
                            "text": str(os.getpid()),
                        }
                    ]
                },
            })
        else:
            send({"jsonrpc": "2.0", "id": mid, "error": {"code": -32002, "message": "not found"}})
    elif method == "tools/call":
        name = params.get("name")
        if name == "get_pid":
            send({
                "jsonrpc": "2.0",
                "id": mid,
                "result": {
                    "content": [{"type": "text", "text": str(os.getpid())}],
                    "isError": False,
                },
            })
        elif name == "crash_mid_call":
            with open(CALL_LOG, "a", encoding="utf-8") as fh:
                fh.write(f"{os.getpid()}\n")
                fh.flush()
                os.fsync(fh.fileno())
            os._exit(1)
        else:
            send({"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": "unknown tool"}})
    elif mid is not None:
        send({"jsonrpc": "2.0", "id": mid, "result": {}})
"#;

async fn connect_fixture(reconnect: bool) -> (TempDir, PathBuf, Arc<Vfs>, mcpfs_vfs::Sessions) {
    let dir = TempDir::new().unwrap();
    let script = dir.path().join("server.py");
    let log = dir.path().join("crash.log");
    fs::write(&script, FIXTURE).unwrap();
    fs::write(&log, "").unwrap();
    let mut args = vec![OsString::from("stdio://"), OsString::from("/unused")];
    if reconnect {
        args.push(OsString::from("--reconnect-stdio"));
    }
    args.push(OsString::from("--"));
    args.push(OsString::from("python3"));
    args.push(script.into_os_string());
    args.push(log.clone().into_os_string());
    let (_, servers) = parse_mount(&args).unwrap();
    let (vfs, sessions) = Vfs::connect(servers, Path::new("/bin/true"), None)
        .await
        .unwrap();
    (dir, log, vfs, sessions)
}

fn lookup_path(vfs: &Vfs, parts: &[&str]) -> u64 {
    let mut ino = ROOT;
    for part in parts {
        let attr = vfs.lookup(ino, OsStr::new(part)).unwrap();
        ino = attr.ino;
    }
    ino
}

async fn call_tool(vfs: &Vfs, name: &str) -> mcpfs_vfs::ToolOutput {
    let ino = lookup_path(vfs, &["tools", name]);
    let opened = vfs.open(ino).await.unwrap();
    let out = vfs.invoke(ino, opened.fh, Map::new()).await.unwrap();
    vfs.release(ino, opened.fh);
    out
}

async fn read_resource(vfs: &Vfs, parts: &[&str]) -> Result<String, FsError> {
    let ino = lookup_path(vfs, parts);
    let opened = vfs.open(ino).await?;
    let attr = vfs.attr(ino, Some(opened.fh)).unwrap();
    assert_eq!(attr.kind, FileKind::File);
    let bytes = vfs.read(ino, opened.fh, 0, attr.size as u32 + 16).unwrap();
    let text = String::from_utf8(bytes.as_ref().to_vec()).unwrap();
    vfs.release(ino, opened.fh);
    Ok(text)
}

fn parse_pid(out: &mcpfs_vfs::ToolOutput) -> i32 {
    assert_eq!(
        out.status,
        ToolStatus::Text,
        "unexpected tool output: {}",
        String::from_utf8_lossy(&out.bytes)
    );
    let val: Value = serde_json::from_slice(&out.bytes).unwrap();
    val.as_str().unwrap().trim().parse().unwrap()
}

fn kill_pid(pid: i32) {
    let status = Command::new("kill")
        .args(["-9", &pid.to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "failed to SIGKILL {pid}");
}

async fn wait_for_exit(pid: i32) {
    for _ in 0..50 {
        let alive = Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .unwrap()
            .success();
        if !alive {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("process {pid} still alive after wait");
}

async fn wait_briefly_for_eof() {
    tokio::time::sleep(Duration::from_millis(150)).await;
}

#[tokio::test]
async fn default_mode_does_not_reconnect_after_stdio_exit() {
    let (_dir, _log, vfs, sessions) = connect_fixture(false).await;
    let pid1 = parse_pid(&call_tool(&vfs, "get_pid").await);
    kill_pid(pid1);
    wait_for_exit(pid1).await;
    wait_briefly_for_eof().await;

    let out = call_tool(&vfs, "get_pid").await;
    assert_eq!(out.status, ToolStatus::Error);
    assert_eq!(
        read_resource(&vfs, &["resources", "info", "pid"]).await,
        Err(FsError::Io)
    );
    sessions.shutdown().await.unwrap();
}

#[tokio::test]
async fn reconnect_stdio_respawns_for_tools_and_resources() {
    let (_dir, _log, vfs, sessions) = connect_fixture(true).await;
    let pid1 = parse_pid(&call_tool(&vfs, "get_pid").await);
    assert_eq!(
        read_resource(&vfs, &["resources", "info", "pid"])
            .await
            .unwrap(),
        pid1.to_string()
    );

    kill_pid(pid1);
    wait_for_exit(pid1).await;
    wait_briefly_for_eof().await;

    let pid2 = parse_pid(&call_tool(&vfs, "get_pid").await);
    assert_ne!(pid1, pid2, "expected a freshly spawned stdio server");
    assert_eq!(
        read_resource(&vfs, &["resources", "info", "pid"])
            .await
            .unwrap(),
        pid2.to_string()
    );

    // Killing again and hitting a resource first should also transparently respawn.
    kill_pid(pid2);
    wait_for_exit(pid2).await;
    wait_briefly_for_eof().await;

    let pid3: i32 = read_resource(&vfs, &["resources", "info", "pid"])
        .await
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_ne!(pid2, pid3);
    assert_eq!(parse_pid(&call_tool(&vfs, "get_pid").await), pid3);

    sessions.shutdown().await.unwrap();
    wait_for_exit(pid3).await;
}

#[tokio::test]
async fn concurrent_calls_share_a_single_reconnect() {
    let (_dir, _log, vfs, sessions) = connect_fixture(true).await;
    let pid1 = parse_pid(&call_tool(&vfs, "get_pid").await);
    kill_pid(pid1);
    wait_for_exit(pid1).await;
    wait_briefly_for_eof().await;

    let mut tasks = JoinSet::new();
    for _ in 0..6 {
        let vfs = vfs.clone();
        tasks.spawn(async move { parse_pid(&call_tool(&vfs, "get_pid").await) });
    }
    let mut pids = Vec::new();
    while let Some(res) = tasks.join_next().await {
        pids.push(res.unwrap());
    }
    let first = pids[0];
    assert_ne!(first, pid1);
    assert!(
        pids.iter().all(|&p| p == first),
        "expected single-flight reconnect to one PID, got {pids:?}"
    );

    sessions.shutdown().await.unwrap();
    wait_for_exit(first).await;
}

#[tokio::test]
async fn mid_flight_crash_is_not_replayed_and_recovers_on_next_call() {
    let (_dir, log, vfs, sessions) = connect_fixture(true).await;
    let pid1 = parse_pid(&call_tool(&vfs, "get_pid").await);

    let crash = call_tool(&vfs, "crash_mid_call").await;
    assert_eq!(crash.status, ToolStatus::Error);
    let msg = String::from_utf8_lossy(&crash.bytes);
    assert!(
        msg.contains("not replayed") || msg.contains("closed") || msg.contains("Transport"),
        "unexpected error body: {msg}"
    );
    let recorded: Vec<String> = fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        recorded.len(),
        1,
        "mid-flight crashing tool call must NOT be replayed: {recorded:?}"
    );
    assert_eq!(recorded[0], pid1.to_string());

    let pid2 = parse_pid(&call_tool(&vfs, "get_pid").await);
    assert_ne!(pid1, pid2);

    sessions.shutdown().await.unwrap();
    wait_for_exit(pid2).await;
}
