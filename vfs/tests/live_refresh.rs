use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use mcpfs_vfs::{FsError, ROOT, Vfs, parse_mount};
use serde_json::{Map, json};

struct TempMarker(PathBuf);

impl TempMarker {
    fn new(name: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "mcpfs-live-refresh-{}-{id}-{name}",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempMarker {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

const DYNAMIC_SERVER: &str = r#"
import json
import sys
from pathlib import Path

modern = "--modern" in sys.argv
server_tag = (
    sys.argv[sys.argv.index("--tag") + 1] if "--tag" in sys.argv else "default"
)
fail_marker = (
    Path(sys.argv[sys.argv.index("--fail-marker") + 1])
    if "--fail-marker" in sys.argv
    else None
)
sub_marker = (
    Path(sys.argv[sys.argv.index("--sub-marker") + 1])
    if "--sub-marker" in sys.argv
    else None
)

tools = ["mutate", "alpha"]
resources = ["doc://v1/old", "doc://v1/keep"]
fail_next_list = False
sub_meta = None

CAPS = {
    "tools": {"listChanged": True},
    "resources": {"listChanged": True},
}
CACHE = {"resultType": "complete", "ttlMs": 0, "cacheScope": "private"}

def send(msg):
    print(json.dumps(msg), flush=True)

def tool_desc(name):
    return {
        "name": name,
        "description": f"{server_tag}:{name}",
        "inputSchema": {
            "type": "object",
            "properties": {"action": {"type": "string"}},
        },
    }

def res_desc(uri):
    return {"uri": uri, "name": uri.rsplit("/", 1)[-1], "mimeType": "text/plain"}

for line in sys.stdin:
    req = json.loads(line)
    method = req["method"]
    params = req.get("params", {})
    if "id" not in req:
        continue
    reply = {"jsonrpc": "2.0", "id": req["id"]}

    if method == "server/discover":
        if not modern:
            reply["error"] = {"code": -32601, "message": "legacy only"}
        else:
            reply["result"] = {
                **CACHE,
                "supportedVersions": ["2026-07-28"],
                "capabilities": CAPS,
            }
        send(reply)
        continue

    if method == "initialize":
        reply["result"] = {
            "protocolVersion": "2025-11-25",
            "capabilities": CAPS,
            "serverInfo": {"name": f"dynamic-{server_tag}", "version": "1"},
        }
        send(reply)
        continue

    if method == "subscriptions/listen":
        requested = params["notifications"]
        sub_meta = {"io.modelcontextprotocol/subscriptionId": req["id"]}
        send({
            "jsonrpc": "2.0",
            "method": "notifications/subscriptions/acknowledged",
            "params": {"notifications": requested, "_meta": sub_meta},
        })
        if sub_marker:
            sub_marker.write_text("ready")
        continue

    if method == "tools/list":
        if fail_next_list:
            fail_next_list = False
            if fail_marker:
                fail_marker.write_text("failed")
            reply["error"] = {"code": -32000, "message": "simulated discovery failure"}
        else:
            reply["result"] = {**CACHE, "tools": [tool_desc(t) for t in tools]}
        send(reply)
        continue

    if method == "resources/list":
        if fail_next_list:
            fail_next_list = False
            if fail_marker:
                fail_marker.write_text("failed")
            reply["error"] = {"code": -32000, "message": "simulated discovery failure"}
        else:
            reply["result"] = {**CACHE, "resources": [res_desc(u) for u in resources]}
        send(reply)
        continue

    if method == "resources/read":
        uri = params["uri"]
        reply["result"] = {
            **CACHE,
            "contents": [{"uri": uri, "text": f"{server_tag}:{uri}", "mimeType": "text/plain"}],
        }
        send(reply)
        continue

    if method == "tools/call":
        name = params["name"]
        action = params.get("arguments", {}).get("action")
        notif = None
        if name == "mutate":
            if action == "swap_tools":
                tools = ["mutate", "beta"]
                notif = "notifications/tools/list_changed"
            elif action == "swap_resources":
                resources = ["doc://v1/keep", "doc://v1/new"]
                notif = "notifications/resources/list_changed"
            elif action == "fail_refresh":
                fail_next_list = True
                notif = "notifications/tools/list_changed"
        if notif:
            msg = {"jsonrpc": "2.0", "method": notif}
            if sub_meta is not None:
                msg["params"] = {"_meta": sub_meta}
            send(msg)
        reply["result"] = {
            "resultType": "complete",
            "content": [{"type": "text", "text": f"{server_tag}:{name}"}],
            "structuredContent": {"server": server_tag, "tool": name},
        }
        send(reply)
        continue

    reply["error"] = {"code": -32601, "message": f"unknown method {method}"}
    send(reply)
"#;

fn lookup_path(vfs: &Vfs, path: &str) -> Result<u64, FsError> {
    let mut ino = ROOT;
    for part in path.split('/').filter(|part| !part.is_empty()) {
        ino = vfs.lookup(ino, OsStr::new(part))?.ino;
    }
    Ok(ino)
}

fn dir_names(vfs: &Vfs, path: &str) -> Vec<String> {
    let ino = lookup_path(vfs, path).unwrap();
    vfs.readdir(ino, 0)
        .unwrap()
        .map(|entry| entry.name)
        .collect()
}

async fn invoke_action(vfs: &Vfs, tool_path: &str, action: &str) -> serde_json::Value {
    let ino = lookup_path(vfs, tool_path).unwrap();
    let opened = vfs.open(ino).await.unwrap();
    let mut args = Map::new();
    args.insert("action".into(), json!(action));
    let output = vfs.invoke(ino, opened.fh, args).await.unwrap();
    vfs.release(ino, opened.fh);
    serde_json::from_slice(&output.bytes).unwrap()
}

async fn wait_until(mut predicate: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !predicate() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for catalog refresh"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn single_server_args(extra: &[&str]) -> Vec<OsString> {
    let mut args = vec![
        OsString::from("stdio://"),
        OsString::from("/mount"),
        OsString::from("--"),
        OsString::from("python3"),
        OsString::from("-u"),
        OsString::from("-c"),
        OsString::from(DYNAMIC_SERVER),
    ];
    args.extend(extra.iter().map(OsString::from));
    args
}

#[tokio::test]
async fn tool_list_changed_adds_and_removes_tools() {
    let args = single_server_args(&[]);
    let (_, servers) = parse_mount(&args).unwrap();
    let (vfs, sessions) = Vfs::connect(servers, Path::new("mcpfs"), None)
        .await
        .unwrap();

    assert_eq!(dir_names(&vfs, "tools"), [".", "..", "alpha", "mutate"]);
    assert!(lookup_path(&vfs, "tools/alpha").is_ok());
    assert_eq!(lookup_path(&vfs, "tools/beta"), Err(FsError::NotFound));

    invoke_action(&vfs, "tools/mutate", "swap_tools").await;

    wait_until(|| lookup_path(&vfs, "tools/beta").is_ok()).await;
    assert_eq!(lookup_path(&vfs, "tools/alpha"), Err(FsError::NotFound));
    assert_eq!(dir_names(&vfs, "tools"), [".", "..", "beta", "mutate"]);

    sessions.shutdown().await.unwrap();
}

#[tokio::test]
async fn resource_list_changed_updates_tree_and_keeps_open_handles_readable() {
    let args = single_server_args(&[]);
    let (_, servers) = parse_mount(&args).unwrap();
    let (vfs, sessions) = Vfs::connect(servers, Path::new("mcpfs"), None)
        .await
        .unwrap();

    assert_eq!(
        dir_names(&vfs, "resources/doc/v1"),
        [".", "..", "keep", "old"]
    );

    let old_ino = lookup_path(&vfs, "resources/doc/v1/old").unwrap();
    let keep_ino = lookup_path(&vfs, "resources/doc/v1/keep").unwrap();
    let old_open = vfs.open(old_ino).await.unwrap();
    let keep_open = vfs.open(keep_ino).await.unwrap();

    invoke_action(&vfs, "tools/mutate", "swap_resources").await;

    wait_until(|| lookup_path(&vfs, "resources/doc/v1/new").is_ok()).await;
    assert_eq!(
        lookup_path(&vfs, "resources/doc/v1/old"),
        Err(FsError::NotFound)
    );
    assert_eq!(
        dir_names(&vfs, "resources/doc/v1"),
        [".", "..", "keep", "new"]
    );

    // Open handles from before the refresh must remain readable even if removed.
    let old_bytes = vfs.read(old_ino, old_open.fh, 0, 1024).unwrap();
    assert_eq!(old_bytes.as_ref(), b"default:doc://v1/old");
    let keep_bytes = vfs.read(keep_ino, keep_open.fh, 0, 1024).unwrap();
    assert_eq!(keep_bytes.as_ref(), b"default:doc://v1/keep");
    assert!(vfs.release(old_ino, old_open.fh));
    assert!(vfs.release(keep_ino, keep_open.fh));

    // Newly discovered resource is openable and readable.
    let new_ino = lookup_path(&vfs, "resources/doc/v1/new").unwrap();
    let new_open = vfs.open(new_ino).await.unwrap();
    let new_bytes = vfs.read(new_ino, new_open.fh, 0, 1024).unwrap();
    assert_eq!(new_bytes.as_ref(), b"default:doc://v1/new");
    assert!(vfs.release(new_ino, new_open.fh));

    sessions.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_rediscovery_preserves_previous_tree() {
    let marker = TempMarker::new("failed");
    let marker_str = marker.path().to_str().unwrap();
    let args = single_server_args(&["--fail-marker", marker_str]);
    let (_, servers) = parse_mount(&args).unwrap();
    let (vfs, sessions) = Vfs::connect(servers, Path::new("mcpfs"), None)
        .await
        .unwrap();

    invoke_action(&vfs, "tools/mutate", "fail_refresh").await;

    // Wait until the server actually received and rejected the refresh request.
    wait_until(|| marker.path().exists()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Last-known-good tree must remain intact.
    assert_eq!(dir_names(&vfs, "tools"), [".", "..", "alpha", "mutate"]);
    assert!(lookup_path(&vfs, "resources/doc/v1/old").is_ok());

    // Subsequent valid refresh still succeeds.
    invoke_action(&vfs, "tools/mutate", "swap_tools").await;
    wait_until(|| lookup_path(&vfs, "tools/beta").is_ok()).await;
    assert_eq!(lookup_path(&vfs, "tools/alpha"), Err(FsError::NotFound));

    sessions.shutdown().await.unwrap();
}

#[tokio::test]
async fn modern_subscription_list_changed_refreshes_tools_and_resources() {
    let sub_marker = TempMarker::new("subscribed");
    let sub_str = sub_marker.path().to_str().unwrap();
    let args = single_server_args(&["--modern", "--sub-marker", sub_str]);
    let (_, servers) = parse_mount(&args).unwrap();
    let (vfs, sessions) = Vfs::connect(servers, Path::new("mcpfs"), None)
        .await
        .unwrap();

    wait_until(|| sub_marker.path().exists()).await;

    invoke_action(&vfs, "tools/mutate", "swap_tools").await;
    wait_until(|| lookup_path(&vfs, "tools/beta").is_ok()).await;
    assert_eq!(lookup_path(&vfs, "tools/alpha"), Err(FsError::NotFound));

    invoke_action(&vfs, "tools/mutate", "swap_resources").await;
    wait_until(|| lookup_path(&vfs, "resources/doc/v1/new").is_ok()).await;
    assert_eq!(
        lookup_path(&vfs, "resources/doc/v1/old"),
        Err(FsError::NotFound)
    );

    sessions.shutdown().await.unwrap();
}

#[tokio::test]
async fn multi_server_named_mount_refreshes_affected_backend_with_stable_indices() {
    let args: Vec<OsString> = vec![
        "/mount",
        "--server",
        "a",
        "stdio://",
        "--command",
        "python3",
        "-u",
        "-c",
        DYNAMIC_SERVER,
        "--tag",
        "a",
        "--server",
        "b",
        "stdio://",
        "--command",
        "python3",
        "-u",
        "-c",
        DYNAMIC_SERVER,
        "--tag",
        "b",
    ]
    .into_iter()
    .map(OsString::from)
    .collect();
    let (_, servers) = parse_mount(&args).unwrap();
    let (vfs, sessions) = Vfs::connect(servers, Path::new("mcpfs"), None)
        .await
        .unwrap();

    // Initially both servers expose `alpha`, so merged /tools disambiguates them.
    assert!(lookup_path(&vfs, "tools/a:alpha").is_ok());
    assert!(lookup_path(&vfs, "tools/b:alpha").is_ok());

    // Mutate only server `a`.
    invoke_action(&vfs, "a/tools/mutate", "swap_tools").await;

    wait_until(|| lookup_path(&vfs, "a/tools/beta").is_ok()).await;
    assert_eq!(lookup_path(&vfs, "a/tools/alpha"), Err(FsError::NotFound));
    assert!(lookup_path(&vfs, "b/tools/alpha").is_ok());
    // Merged /tools now has unprefixed `alpha` (server b) and `beta` (server a).
    assert!(lookup_path(&vfs, "tools/beta").is_ok());
    assert!(lookup_path(&vfs, "tools/alpha").is_ok());

    // Verify backend routing indices stayed accurate after re-merge.
    assert_eq!(
        invoke_action(&vfs, "tools/beta", "").await,
        json!({"server": "a", "tool": "beta"})
    );
    assert_eq!(
        invoke_action(&vfs, "tools/alpha", "").await,
        json!({"server": "b", "tool": "alpha"})
    );

    sessions.shutdown().await.unwrap();
}
