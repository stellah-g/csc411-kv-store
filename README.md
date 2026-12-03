# Replicated Key-Value Store with Quorum-Based Consistency

**CSC 411: Distributed Systems, course project, Moi University**

A small distributed key-value store written in Python. Three storage nodes each keep a full
copy of the data in their own SQLite database, and a coordinator handles client requests using
**quorums** (N = 3 replicas, W = 2 write acknowledgements, R = 2 read responses). Because
R + W > N, every read overlaps the latest successful write, so reads never return stale data,
and the store keeps working when any one node fails.

Every component runs in its own Docker container.

![Architecture](docs/architecture.png)

## Features

- **Replication:** every write is sent to all three nodes in parallel.
- **Quorum reads and writes:** a write succeeds once 2 nodes acknowledge it; a read collects 2 responses and returns the newest version.
- **Versioning:** each value carries a version number; a node never replaces a newer value with an older one (last-writer-wins).
- **Failure detection:** each node gets a 1-second timeout, and the coordinator replies as soon as a quorum answers, so a slow node never delays clients.
- **Safe refusal:** with fewer than 2 nodes alive, reads and writes are refused with HTTP 503, and a refused write is never stored.
- **Recovery:** a restarted node pulls missed data from its peers before serving requests.
- **Read repair:** a stale replica is corrected whenever it is read.
- **Deletes as tombstones:** deleted keys cannot come back from an out-of-date node.
- **Persistence:** each node stores its data in SQLite (WAL mode) on its own Docker volume.

## Requirements

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (Windows/Mac) or Docker Engine with Compose (Linux)
- [Python 3.9+](https://www.python.org/downloads/) on your computer, for the command-line client and tests

```bash
git clone https://github.com/stellah-g/csc411-kv-store.git
cd csc411-kv-store
pip install -r requirements.txt
```

## Quick start (Docker)

```bash
docker compose up --build -d      # start node1, node2, node3 and the coordinator
docker compose ps                 # all four containers should show "Up"
python client.py status           # 3 nodes up, reads and writes possible
```

Store, read, update and delete data:

```bash
python client.py put student:101 "Stellah Mukuha"
python client.py get student:101
python client.py put student:101 "Stellah M. (updated)"
python client.py delete student:101
```

The coordinator listens on `localhost:5000`; nodes are on ports 5001–5003.

## Injecting failures

| Failure | Inject | Expected behaviour | Recover |
|---|---|---|---|
| One node crashes | `docker compose stop node3` | Reads and writes continue on 2 nodes | `docker compose start node3` (it re-synchronises; see `docker compose logs node3`) |
| Two nodes crash (quorum lost) | `docker compose stop node2 node3` | Reads and writes refused with HTTP 503; nothing stored | `docker compose start node2 node3` |
| Slow network / slow node | `python client.py slow 2 5` (node 2 answers 5 s late) | Requests still answered quickly using nodes 1 and 3 | `python client.py fast 2` |

Check the cluster at any time with `python client.py status`.

Stop and delete everything, including the data volumes:

```bash
docker compose down -v
```

## Automated tests

`test_system.py` starts its own cluster (without Docker), stops, restarts and slows down real
node processes, and checks ten scenarios: normal operation, single-node failure, two-node failure,
recovery, consistency, network timeout, persistence, read repair, delete and response time.

```bash
docker compose down -v            # the tests need ports 5000-5003 to be free
python test_system.py             # about 30 seconds; ends with "10/10 tests passed"
```

Output from the latest run: [docs/test_output.txt](docs/test_output.txt).

## Running without Docker

Open four terminals in the project folder:

```bash
python node.py --id 1 --port 5001 --peers http://127.0.0.1:5002,http://127.0.0.1:5003
python node.py --id 2 --port 5002 --peers http://127.0.0.1:5001,http://127.0.0.1:5003
python node.py --id 3 --port 5003 --peers http://127.0.0.1:5001,http://127.0.0.1:5002
python coordinator.py --port 5000 --nodes http://127.0.0.1:5001,http://127.0.0.1:5002,http://127.0.0.1:5003
```

Use `client.py` from a fifth terminal. Press `Ctrl+C` in a node's terminal to crash it, and run
its command again to recover it.

## API

| Method | Path | Description | Responses |
|---|---|---|---|
| `PUT` | `/kv/<key>` body `{"value": "..."}` | Store or update a value | 200 stored on ≥ 2 nodes · 503 quorum not reached |
| `GET` | `/kv/<key>` | Read the newest value | 200 found · 404 not found/deleted · 503 quorum not reached |
| `DELETE` | `/kv/<key>` | Delete a key (versioned tombstone) | 200 · 503 |
| `GET` | `/status` | Health of every node | 200 |

Internal node endpoints (used by the coordinator and peers): `/internal/kv/<key>`,
`/internal/dump`, `/ping`, `/health`, and `/admin/delay` for fault injection.

## Project structure

| File | Purpose |
|---|---|
| `node.py` | Storage node: Flask server, SQLite storage, versioned writes, recovery sync on start-up |
| `coordinator.py` | Client-facing API: versions, parallel requests, quorums, timeouts, read repair |
| `client.py` | Command-line client, including `slow`/`fast` failure injection |
| `test_system.py` | Automated fault-tolerance test suite |
| `Dockerfile`, `docker-compose.yml` | Container image and the four-container cluster |
| `docs/Final_Report.pdf` | Full project report: design, testing, evaluation and limitations |

## Design notes and limitations

- **Consistency over availability:** with two nodes down, the system refuses requests rather than risk returning stale data (the CP choice in the CAP theorem).
- **Single coordinator:** the coordinator is a single point of failure. It stores no data, so several coordinators could run behind a load balancer.
- **Clock-based versions:** these are safe with one coordinator; multiple coordinators would need vector clocks or consensus.
- **Full replication:** every node stores every key. Consistent hashing would allow partitioning across more nodes.

See [docs/Final_Report.pdf](docs/Final_Report.pdf) for the full evaluation.

## Team

| Name | Registration number |
|---|---|
| Stellah Mukuha | COM/3069/24 |
| *(add group members)* | |
