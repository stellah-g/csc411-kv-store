"""
Coordinator for the replicated key-value store (N = 3, W = 2, R = 2).

Clients talk only to the coordinator. For each request it contacts all three
storage nodes in parallel, waits at most TIMEOUT seconds for each, and
succeeds only if a quorum answers:
  PUT / DELETE  - succeed when at least W nodes acknowledge the new version
  GET           - succeed when at least R nodes answer; the highest version
                  wins, and any stale node that answered is repaired.
Because R + W > N, every read quorum overlaps the last write quorum, so a
successful read always sees the latest successful write.

Run:  python coordinator.py --port 5000 --nodes http://127.0.0.1:5001,http://127.0.0.1:5002,http://127.0.0.1:5003
"""

import argparse
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)
NODES = []
N, W, R = 3, 2, 2
TIMEOUT = 1.0                       # seconds to wait for any single node
POOL = ThreadPoolExecutor(max_workers=16)
_vlock = threading.Lock()
_last_version = 0


def next_version():
    """Monotonic version: current time in microseconds, never repeated."""
    global _last_version
    with _vlock:
        _last_version = max(_last_version + 1, int(time.time() * 1_000_000))
        return _last_version


def call(method, url, **kw):
    try:
        r = requests.request(method, url, timeout=TIMEOUT, **kw)
        r.raise_for_status()
        return r.json()
    except requests.RequestException as e:
        return {"error": type(e).__name__}


def fan_out(method, path, need=None, **kw):
    """Send the request to every node in parallel. Return as soon as `need`
    nodes have answered successfully (the remaining requests keep running in
    the background), or when every node has answered or timed out."""
    futures = {POOL.submit(call, method, f"{n}{path}", **kw): n for n in NODES}
    replies, ok = {}, 0
    for f in as_completed(futures):
        n = futures[f]
        replies[n] = f.result()
        ok += "error" not in replies[n]
        if need and ok >= need:
            break
    pending = {f: n for f, n in futures.items() if n not in replies}
    for n in pending.values():
        replies[n] = {"error": "still pending (quorum already reached)"}
    return replies, pending


def write(key, value, deleted=False):
    # Pre-check: refuse the write before storing it anywhere if a quorum of
    # nodes is not alive. Without this, a write that is going to fail would
    # still be stored on the nodes that are up and could reappear later.
    health, _ = fan_out("GET", "/ping", need=W)
    alive = [n for n, r in health.items() if "error" not in r]
    if len(alive) < W:
        return False, {"key": key, "acks": 0, "quorum": W, "success": False,
                       "error": f"only {len(alive)} node(s) alive; write refused before storing",
                       "unreachable_nodes": {n: r["error"] for n, r in health.items() if "error" in r}}
    version = next_version()
    replies, _ = fan_out("PUT", f"/internal/kv/{key}", need=W,
                      json={"value": value, "version": version, "deleted": deleted})
    acks = [n for n, r in replies.items() if "error" not in r]
    pending = [n for n, r in replies.items() if r.get("error", "").startswith("still pending")]
    failed = {n: r["error"] for n, r in replies.items() if "error" in r and n not in pending}
    ok = len(acks) >= W
    return ok, {"key": key, "version": version, "acks": len(acks), "quorum": W,
                "success": ok, "unreachable_nodes": failed,
                "still_replicating_to": pending}


@app.put("/kv/<key>")
def put(key):
    body = request.get_json(silent=True) or {}
    if "value" not in body:
        return jsonify(error="JSON body must contain 'value'"), 400
    ok, info = write(key, str(body["value"]))
    return jsonify(info), (200 if ok else 503)


@app.delete("/kv/<key>")
def delete(key):
    ok, info = write(key, None, deleted=True)     # tombstone with a new version
    return jsonify(info), (200 if ok else 503)


def repair(node, key, newest):
    call("PUT", f"{node}/internal/kv/{key}",
         json={"value": newest.get("value"), "version": newest["version"],
               "deleted": newest.get("deleted", False)})


def repair_late(pending, key, newest):
    for f, n in pending.items():
        r = f.result()
        if "error" not in r and r["version"] < newest["version"]:
            repair(n, key, newest)


@app.get("/kv/<key>")
def get(key):
    replies, pending = fan_out("GET", f"/internal/kv/{key}", need=R)
    good = {n: r for n, r in replies.items() if "error" not in r}
    if len(good) < R:
        return jsonify(key=key, success=False, responses=len(good), quorum=R,
                       error="read quorum not reached"), 503
    newest = max(good.values(), key=lambda r: r["version"])
    # Read repair: push the newest version to any responding node that is behind,
    # and do the same in the background for nodes that answer after the quorum.
    repaired = []
    if newest["version"]:
        for n, r in good.items():
            if r["version"] < newest["version"]:
                repair(n, key, newest)
                repaired.append(n)
        if pending:
            POOL.submit(repair_late, pending, key, newest)
    versions = {n: r["version"] for n, r in good.items()}
    if not newest.get("found") or newest.get("deleted"):
        return jsonify(key=key, success=True, found=False, versions=versions,
                       read_repaired=repaired), 404
    return jsonify(key=key, success=True, found=True, value=newest["value"],
                   version=newest["version"], responses=len(good), versions=versions,
                   read_repaired=repaired)


@app.get("/status")
def status():
    replies, _ = fan_out("GET", "/health")
    up = sum(1 for r in replies.values() if "error" not in r)
    return jsonify(nodes=replies, nodes_up=up, N=N, W=W, R=R,
                   writes_possible=up >= W, reads_possible=up >= R)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=5000)
    ap.add_argument("--nodes", required=True)
    ap.add_argument("--host", default="127.0.0.1",
                    help="address to listen on (0.0.0.0 inside a container)")
    a = ap.parse_args()
    # Exit straight away on "docker stop" (SIGTERM). Without this, Python
    # running as a container's main process ignores the signal and Docker
    # waits 10 seconds before killing it.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    NODES.extend(a.nodes.split(","))
    app.run(host=a.host, port=a.port, threaded=True)
