"""
Storage node for the replicated key-value store.

Each node is an independent Flask server with its own SQLite database.
Every value carries a version number; a node only accepts a write whose
version is newer than the one it already holds (last-writer-wins), so
replaying or repeating a write is harmless.

Run:  python node.py --id 1 --port 5001 --peers http://127.0.0.1:5002,http://127.0.0.1:5003
"""

import argparse
import signal
import sys
import sqlite3
from contextlib import contextmanager
import threading
import time

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)
STATE = {"id": None, "db": None, "delay": 0.0, "peers": []}
LOCK = threading.Lock()


@contextmanager
def db():
    """Open a connection, commit on success, and always close it. Leaving
    connections open can hold SQLite locks that block other requests."""
    conn = sqlite3.connect(STATE["db"], timeout=5)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with db() as c:
        c.execute("PRAGMA journal_mode=WAL")      # readers and writers do not block each other
        c.execute("""CREATE TABLE IF NOT EXISTS kv (
                         key     TEXT PRIMARY KEY,
                         value   TEXT,
                         version INTEGER NOT NULL,
                         deleted INTEGER NOT NULL DEFAULT 0)""")


def apply_write(key, value, version, deleted):
    """Store the record only if it is newer than what we have. Returns True if applied."""
    with LOCK, db() as c:
        row = c.execute("SELECT version FROM kv WHERE key = ?", (key,)).fetchone()
        if row and row["version"] >= version:
            return False
        c.execute("INSERT OR REPLACE INTO kv (key, value, version, deleted) VALUES (?, ?, ?, ?)",
                  (key, value, version, int(deleted)))
        return True


def maybe_delay():
    # Fault injection: makes this node slow so the coordinator's timeout can be tested.
    if STATE["delay"]:
        time.sleep(STATE["delay"])


@app.get("/ping")
def ping():
    maybe_delay()
    return jsonify(node=STATE["id"], status="up")


@app.get("/health")
def health():
    maybe_delay()
    with db() as c:
        n = c.execute("SELECT COUNT(*) FROM kv WHERE deleted = 0").fetchone()[0]
    return jsonify(node=STATE["id"], status="up", keys=n)


@app.put("/internal/kv/<key>")
def put(key):
    maybe_delay()
    body = request.get_json()
    applied = apply_write(key, body.get("value"), int(body["version"]), body.get("deleted", False))
    return jsonify(node=STATE["id"], key=key, applied=applied)


@app.get("/internal/kv/<key>")
def get(key):
    maybe_delay()
    with db() as c:
        row = c.execute("SELECT value, version, deleted FROM kv WHERE key = ?", (key,)).fetchone()
    if not row:
        return jsonify(node=STATE["id"], key=key, found=False, version=0)
    return jsonify(node=STATE["id"], key=key, found=True, value=row["value"],
                   version=row["version"], deleted=bool(row["deleted"]))


@app.get("/internal/dump")
def dump():
    """Every record including tombstones - used by recovering peers."""
    maybe_delay()
    with db() as c:
        rows = c.execute("SELECT key, value, version, deleted FROM kv").fetchall()
    return jsonify(node=STATE["id"], records=[dict(r) for r in rows])


@app.post("/admin/delay")
def set_delay():
    STATE["delay"] = float(request.get_json().get("seconds", 0))
    return jsonify(node=STATE["id"], delay=STATE["delay"])


def sync_from_peers():
    """Anti-entropy on start-up: pull every record from reachable peers and keep
    the newest version of each key, so a restarted node catches up."""
    pulled = applied = 0
    for peer in STATE["peers"]:
        try:
            records = requests.get(f"{peer}/internal/dump", timeout=2).json()["records"]
        except requests.RequestException:
            print(f"[node {STATE['id']}] peer {peer} unreachable during sync")
            continue
        for r in records:
            pulled += 1
            applied += apply_write(r["key"], r["value"], r["version"], r["deleted"])
    print(f"[node {STATE['id']}] recovery sync: {pulled} records received, {applied} updated")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int, required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--peers", default="")
    ap.add_argument("--data-dir", default=".")
    ap.add_argument("--no-sync", action="store_true",
                    help="skip recovery sync (used to test persistence and read repair)")
    ap.add_argument("--host", default="127.0.0.1",
                    help="address to listen on (0.0.0.0 inside a container)")
    a = ap.parse_args()
    # Exit straight away on "docker stop" (SIGTERM). Without this, Python
    # running as a container's main process ignores the signal and Docker
    # waits 10 seconds before killing it.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    STATE["id"] = a.id
    STATE["db"] = f"{a.data_dir}/node{a.id}.db"
    STATE["peers"] = [p for p in a.peers.split(",") if p]
    init_db()
    if not a.no_sync:
        sync_from_peers()
    app.run(host=a.host, port=a.port, threaded=True)
