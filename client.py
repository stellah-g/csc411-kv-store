"""
Command-line client for the replicated key-value store.

Examples:
  python client.py put student:101 "Stellah Mukuha"
  python client.py get student:101
  python client.py delete student:101
  python client.py status
  python client.py slow 2 5      # failure injection: node 2 answers 5 s late
  python client.py fast 2        # remove the delay from node 2
"""

import json
import os
import sys

import requests

COORDINATOR = os.environ.get("COORDINATOR", "http://127.0.0.1:5000")


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        return
    cmd = sys.argv[1]
    try:
        if cmd == "put" and len(sys.argv) == 4:
            r = requests.put(f"{COORDINATOR}/kv/{sys.argv[2]}", json={"value": sys.argv[3]}, timeout=5)
        elif cmd == "get" and len(sys.argv) == 3:
            r = requests.get(f"{COORDINATOR}/kv/{sys.argv[2]}", timeout=5)
        elif cmd == "delete" and len(sys.argv) == 3:
            r = requests.delete(f"{COORDINATOR}/kv/{sys.argv[2]}", timeout=5)
        elif cmd == "status":
            r = requests.get(f"{COORDINATOR}/status", timeout=5)
        elif cmd in ("slow", "fast") and len(sys.argv) >= 3:
            # Talks to the node directly (ports 5001-5003) to inject network delay.
            seconds = float(sys.argv[3]) if cmd == "slow" and len(sys.argv) == 4 else 0
            node = f"http://127.0.0.1:{5000 + int(sys.argv[2])}"
            r = requests.post(f"{node}/admin/delay", json={"seconds": seconds}, timeout=5)
        else:
            print(__doc__)
            return
    except requests.ConnectionError:
        print("Cannot reach the coordinator - is it running on port 5000?")
        return
    print(f"HTTP {r.status_code}")
    print(json.dumps(r.json(), indent=2))


if __name__ == "__main__":
    main()
