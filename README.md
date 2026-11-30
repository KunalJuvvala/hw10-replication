# HW10: Replicated Key-Value Store (Leader-Follower and Leaderless)

An in-memory key-value store in Go that runs as a 5-node cluster (N = 5), either
as Leader-Follower with configurable W and R, or Leaderless with W = N and R = 1.

## Layout

| Path | What it is |
|---|---|
| `kv/node.go` | The node: storage, versions, write replication, quorum reads, `local_read`, `/config` |
| `kv/node_test.go` | Unit tests: consistency after ack, inconsistency windows (Leader-Follower and Leaderless) |
| `cmd/server/main.go` | Server entrypoint, configured by environment variables |
| `cmd/loadtest/main.go` | Load tester (Zipf key choice, latency, staleness, read/write intervals, CSV output) |
| `Dockerfile` | Builds the node image |
| `docker-compose.yml` | 5-node Leader-Follower cluster (node1 = leader) on ports 8081-8085 |
| `docker-compose.leaderless.yml` | 5-node Leaderless cluster on ports 8081-8085 |
| `scripts/run_all.sh` | Runs all 16 load tests (4 configs x 4 read/write ratios) |
| `scripts/plot.py` | Makes the graphs and `plots/summary.csv` |

## API

| Endpoint | Purpose |
|---|---|
| `POST /set` `{"key":"k","value":"v"}` | Write. 201 Created. Empty key gives 400; the empty string is a valid value. In Leader-Follower mode, only the leader accepts writes (followers return 403). |
| `GET /get?key=k` | Read. 200 with `{"key","value","version"}`, or 404. Reads R nodes and returns the highest version. |
| `GET /local_read?key=k` | Test-only: what this node holds right now, no quorum, no delay. |
| `GET/POST /config` `{"w":3,"r":3}` | Show or change W and R at runtime. |
| `POST /internal/replicate`, `GET /internal/read` | Node-to-node traffic. |

## Delays (as required)

The coordinator sleeps 200 ms after each message to a replica. A replica sleeps 100 ms
before acknowledging an update, and 50 ms before answering a read from the leader.

## Run

```bash
go test -race -v ./kv/            # unit tests (about 15 s, no Docker needed)
./scripts/run_all.sh              # needs Docker running; about 10 minutes
python3 scripts/plot.py           # graphs -> plots/
```

Smaller or bigger runs: `OPS=200 ./scripts/run_all.sh` or `OPS=800 WORKERS=16 ./scripts/run_all.sh`.

Try it by hand:

```bash
docker build -t kv-replication:latest .
docker compose up -d
curl -X POST localhost:8081/set -d '{"key":"a","value":"1"}'
curl "localhost:8083/get?key=a"
curl -X POST localhost:8081/config -d '{"w":3,"r":3}'   # repeat for 8082-8085
docker compose down
```

## AI assistance

The initial version of the code, tests, scripts and this README was generated with
Claude (Anthropic). I reviewed and ran all of it, and I can explain every part.
