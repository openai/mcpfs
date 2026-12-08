"""Stdio MCP fixture for the per-call timeout tests: a threaded `sleep` tool and an `echo` tool."""
import json
import sys
import threading
import time

LOCK = threading.Lock()
TOOLS = [
    {"name": "sleep", "description": "Sleep for the given seconds.",
     "inputSchema": {"type": "object", "properties": {"seconds": {"type": "number"}}, "required": ["seconds"]}},
    {"name": "echo", "description": "Return the arguments.",
     "inputSchema": {"type": "object", "properties": {"mcpfs-timeout": {"type": "integer"}, "s": {"type": "string"}}}},
]


def send(message):
    with LOCK:
        sys.stdout.write(json.dumps(message) + "\n")
        sys.stdout.flush()


def call(request_id, name, args):
    if name == "sleep":
        time.sleep(args["seconds"])
        result = {"content": [{"type": "text", "text": f"slept {args['seconds']}"}]}
    else:
        result = {"content": [{"type": "text", "text": json.dumps(args)}], "structuredContent": args}
    send({"jsonrpc": "2.0", "id": request_id, "result": result})


for line in sys.stdin:
    message = json.loads(line)
    request_id, method = message.get("id"), message.get("method")
    if request_id is None:
        continue
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": request_id, "result": {
            "protocolVersion": message["params"]["protocolVersion"], "capabilities": {"tools": {}},
            "serverInfo": {"name": "slow", "version": "1"}}})
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": request_id, "result": {"tools": TOOLS}})
    elif method == "tools/call":
        params = message["params"]
        threading.Thread(target=call, args=(request_id, params["name"], params.get("arguments") or {}), daemon=True).start()
    else:
        send({"jsonrpc": "2.0", "id": request_id, "error": {"code": -32601, "message": "unknown method"}})
