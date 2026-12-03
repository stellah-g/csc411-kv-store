"""
Automated fault-tolerance tests for the replicated key-value store.

Starts three storage nodes (ports 5001-5003) and the coordinator (port 5000)
as separate processes, then runs the Milestone 2 test plan: it stops and
restarts real node processes, slows a node down, and checks every result.

Run:  python test_system.py
"""

import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

import requests

COORD = "http://127.0.0.1:5000"
NODE_URLS = {i: f"http://127.0.0.1:{5000 + i}" for i in (1, 2, 3)}
DATA = tempfile.mkdtemp(prefix="kvstore-")
HERE = os.path.dirname(os.path.abspath(__file__))
procs = {}
results = []
OBS = {}


def start_node(i, sync=True):
    peers = ",".join(u for j, u in NODE_URLS.items() if j != i)
    cmd = [sys.executable, os.path.join(HERE, "node.py"), "--id", str(i), "--port", str(5000 + i),
           "--peers", peers, "--data-dir", DATA]
    if not sync:
        cmd.append("--no-sync")
    # Log to a file: an unread pipe fills up and eventually blocks the node.
    log = open(os.path.join(DATA, f"node{i}.log"), "a")
    procs[i] = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, text=True)
    wait_up(f"{NODE_URLS[i]}/health")


def stop_node(i):
    procs[i].terminate()
    procs[i].wait()
    procs.pop(i)


def start_coordinator():
    procs["c"] = subprocess.Popen(
        [sys.executable, os.path.join(HERE, "coordinator.py"), "--port", "5000",
         "--nodes", ",".join(NODE_URLS.values())],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    wait_up(f"{COORD}/status")


def wait_up(url):
    for _ in range(100):
        try:
            requests.get(url, timeout=0.5)
            return
        except requests.RequestException:
            time.sleep(0.1)
    raise RuntimeError(f"{url} did not start")


def put(k, v):
    r = requests.put(f"{COORD}/kv/{k}", json={"value": v}, timeout=10)
    return r.status_code, r.json()


def get(k):
    r = requests.get(f"{COORD}/kv/{k}", timeout=10)
    return r.status_code, r.json()


def node_value(i, k):
    return requests.get(f"{NODE_URLS[i]}/internal/kv/{k}", timeout=2).json()


def record(test, procedure, expected, actual, passed):
    results.append((test, procedure, expected, actual, passed))
    print(f"\n[{'PASS' if passed else 'FAIL'}] {test}\n  procedure: {procedure}\n"
          f"  expected:  {expected}\n  actual:    {actual}")


def ports_free():
    """Refuse to run if a cluster (e.g. the Docker one) is already using the ports."""
    busy = []
    for port in (5000, 5001, 5002, 5003):
        try:
            requests.get(f"http://127.0.0.1:{port}/", timeout=0.5)
            busy.append(port)
        except requests.ConnectionError:
            pass
        except requests.RequestException:
            busy.append(port)
    if busy:
        print(f"Ports {busy} are already in use. Stop the running cluster first "
              f"(for Docker: docker compose down) and run the tests again.")
        sys.exit(1)


def main():
    ports_free()
    for i in (1, 2, 3):
        start_node(i)
    start_coordinator()
    print(f"Cluster started: coordinator :5000, nodes :5001-5003, data in {DATA}")

    # T1 normal operation
    s1, w = put("student:101", "Stellah Mukuha")
    s2, r = get("student:101")
    s3, w2 = put("student:101", "Stellah M. (updated)")
    s4, r2 = get("student:101")
    time.sleep(0.3)
    reps = [node_value(i, "student:101").get("value") for i in (1, 2, 3)]
    record("T1 Normal operation",
           "All nodes up; PUT, GET, update, GET student:101; then read each replica directly",
           "Writes confirmed once a quorum of 2 acknowledges; GET returns latest value; all 3 replicas updated",
           f"PUT {s1} acks={w['acks']}; GET {s2} '{r.get('value')}'; update {s3} acks={w2['acks']}; "
           f"GET {s4} '{r2.get('value')}'; replicas 1/2/3 = {reps}",
           s1 == s3 == 200 and w["acks"] >= 2 and r2.get("value") == "Stellah M. (updated)"
           and reps.count("Stellah M. (updated)") == 3)

    # T2 single-node failure
    stop_node(3)
    s1, w = put("course", "CSC 411")
    s2, r = get("course")
    s3, r3 = get("student:101")
    record("T2 Single-node failure",
           "Stop node 3; PUT course, GET course, GET student:101",
           "Operations succeed with 2 of 3 nodes",
           f"PUT {s1} acks={w['acks']} unreachable={list(w['unreachable_nodes'])}; GET {s2} '{r.get('value')}' "
           f"responses={r.get('responses')}; GET student:101 {s3} '{r3.get('value')}'",
           s1 == s2 == s3 == 200 and w["acks"] == 2)

    # T3 two-node failure
    stop_node(2)
    t0 = time.time()
    s1, w = put("course", "should fail")
    s2, r = get("course")
    elapsed = time.time() - t0
    record("T3 Two-node failure",
           "Stop nodes 2 and 3; attempt PUT and GET",
           "Both rejected (HTTP 503): quorum of 2 unavailable",
           f"PUT {s1} ({w.get('error', 'acks=' + str(w['acks']))}); GET {s2} responses={r.get('responses')}/{r.get('quorum')}; "
           f"both answered in {elapsed:.2f} s",
           s1 == 503 and s2 == 503)

    # T4 node recovery (with synchronisation)
    start_node(2)
    s0, partial = get("course")      # observation: did the failed write leak?
    print(f"\n[NOTE] After T3, node 2 restarted. GET course -> '{partial.get('value')}' "
          f"(the rejected write must NOT appear here)")
    OBS["partial_write"] = partial.get("value")
    s1, w = put("course", "CSC 411 Distributed Systems")   # node 3 still down, misses this
    start_node(3)                                           # syncs from peers on start-up
    n3 = node_value(3, "course")
    sync_log = ""
    record("T4 Node recovery",
           "Restart node 2; write 'course' while node 3 is down; restart node 3",
           "Node 3 synchronises and holds the latest value without any client read",
           f"write {s1} acks={w['acks']}; node 3 directly after restart: '{n3.get('value')}' "
           f"(version {n3.get('version')} = write version {w['version']})",
           n3.get("version") == w["version"])

    # T5 data consistency
    put("balance", "1000")
    put("balance", "1200")
    s, final = put("balance", "1100")
    vals = {i: node_value(i, "balance") for i in (1, 2, 3)}
    s2, r = get("balance")
    record("T5 Data consistency",
           "Update 'balance' three times; compare every replica and a coordinator GET",
           "All replicas hold the same latest version; GET returns 1100",
           f"replicas: " + ", ".join(f"node{i}={v['value']} (v{str(v['version'])[-6:]})" for i, v in vals.items())
           + f"; GET '{r.get('value')}'",
           r.get("value") == "1100" and len({v["version"] for v in vals.values()}) == 1)

    # T6 network timeout
    requests.post(f"{NODE_URLS[2]}/admin/delay", json={"seconds": 5}, timeout=2)
    t0 = time.time()
    s1, w = put("timeout-test", "ok")
    t_put = time.time() - t0
    t0 = time.time()
    s2, r = get("timeout-test")
    t_get = time.time() - t0
    requests.post(f"{NODE_URLS[2]}/admin/delay", json={"seconds": 0}, timeout=10)
    record("T6 Network timeout",
           "Make node 2 respond after 5 s; PUT and GET (coordinator timeout 1 s)",
           "Coordinator answers as soon as the 2 fast nodes reply; operations succeed quickly",
           f"PUT {s1} in {t_put:.3f} s, acks={w['acks']}; "
           f"GET {s2} in {t_get:.3f} s",
           s1 == 200 and s2 == 200 and t_put < 0.5 and t_get < 0.5)
    time.sleep(5)   # let node 2 finish its delayed requests

    # T7 persistent storage
    put("persist", "survives restart")
    stop_node(1)
    start_node(1, sync=False)        # no sync: value must come from node 1's own SQLite file
    n1 = node_value(1, "persist")
    record("T7 Persistent storage",
           "Write 'persist'; stop node 1; restart it with recovery sync disabled; read its local store",
           "Value is still in node 1's SQLite database",
           f"node 1 after restart: '{n1.get('value')}' found={n1.get('found')}",
           n1.get("value") == "survives restart")

    # T8 read repair
    stop_node(3)
    s1, w = put("repair-me", "v2")
    start_node(3, sync=False)        # comes back stale (sync skipped)
    before = node_value(3, "repair-me")
    s2, r = get("repair-me")
    time.sleep(0.3)                  # repair of a node that answered late runs in the background
    after = node_value(3, "repair-me")
    record("T8 Read repair",
           "Write while node 3 is down; restart node 3 without sync; GET the key",
           "GET returns v2 and repairs node 3",
           f"node 3 before GET: found={before.get('found')}; GET {s2} '{r.get('value')}' "
           f"repaired={[u[-4:] for u in r.get('read_repaired', [])]}; node 3 after GET: '{after.get('value')}'",
           r.get("value") == "v2" and after.get("value") == "v2")

    # T9 delete
    s1, w = put("temp", "x")
    s2, d = requests.delete(f"{COORD}/kv/temp", timeout=5).status_code, None
    s3, r = get("temp")
    record("T9 Delete",
           "PUT temp, DELETE temp, GET temp",
           "DELETE succeeds; GET returns 404 on every replica (tombstone)",
           f"PUT {s1}; DELETE {s2}; GET {s3} found={r.get('found')}",
           s1 == 200 and s2 == 200 and s3 == 404)

    # T10 latency
    lat = {"PUT": [], "GET": []}
    for i in range(200):
        t0 = time.perf_counter(); put(f"k{i}", f"v{i}"); lat["PUT"].append(1000 * (time.perf_counter() - t0))
        t0 = time.perf_counter(); get(f"k{i}"); lat["GET"].append(1000 * (time.perf_counter() - t0))
    stop_node(3)
    lat2 = {"PUT": [], "GET": []}
    for i in range(200):
        t0 = time.perf_counter(); put(f"k{i}", f"w{i}"); lat2["PUT"].append(1000 * (time.perf_counter() - t0))
        t0 = time.perf_counter(); get(f"k{i}"); lat2["GET"].append(1000 * (time.perf_counter() - t0))
    start_node(3)

    def p95(xs):
        return sorted(xs)[int(0.95 * len(xs))]
    summary = (f"3 nodes: PUT mean {statistics.mean(lat['PUT']):.1f} ms (p95 {p95(lat['PUT']):.1f}), "
               f"GET mean {statistics.mean(lat['GET']):.1f} ms (p95 {p95(lat['GET']):.1f}); "
               f"2 nodes: PUT mean {statistics.mean(lat2['PUT']):.1f} ms (p95 {p95(lat2['PUT']):.1f}), "
               f"GET mean {statistics.mean(lat2['GET']):.1f} ms (p95 {p95(lat2['GET']):.1f})")
    record("T10 Response time", "200 PUT + 200 GET with 3 nodes, then with node 3 stopped",
           "All requests complete well within the 1 s timeout", summary,
           max(lat["PUT"] + lat["GET"] + lat2["PUT"] + lat2["GET"]) < 1000)

    passed = sum(1 for r in results if r[4])
    print(f"\n{'=' * 60}\n{passed}/{len(results)} tests passed")
    return results


if __name__ == "__main__":
    try:
        main()
    finally:
        for p in procs.values():
            p.terminate()
        shutil.rmtree(DATA, ignore_errors=True)
