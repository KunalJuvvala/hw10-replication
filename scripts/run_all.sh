#!/usr/bin/env bash
# Runs all 16 load tests: 3 Leader-Follower configs + 1 Leaderless config,
# each at 4 write ratios. Results go to results/*.csv.
set -euo pipefail
cd "$(dirname "$0")/.."

OPS=${OPS:-400}
WORKERS=${WORKERS:-8}
KEYS=${KEYS:-50}
NODES="http://localhost:8081,http://localhost:8082,http://localhost:8083,http://localhost:8084,http://localhost:8085"
PORTS="8081 8082 8083 8084 8085"
RATIOS="0.01 0.10 0.50 0.90"

wait_up() {
  for p in $PORTS; do
    until curl -sf "http://localhost:$p/health" >/dev/null; do sleep 1; done
  done
}

set_config() { # $1=W $2=R
  for p in $PORTS; do
    curl -sf -X POST "http://localhost:$p/config" -d "{\"w\":$1,\"r\":$2}" >/dev/null
  done
  echo "config: W=$1 R=$2 on all nodes"
}

mkdir -p results bin
echo "== building"
docker build -t kv-replication:latest .
go build -o bin/loadtest ./cmd/loadtest

echo "== Leader-Follower"
docker compose -f docker-compose.yml up -d
for cfg in "5 1" "1 5" "3 3"; do
  read -r W R <<< "$cfg"
  docker compose -f docker-compose.yml restart >/dev/null   # fresh, empty stores
  wait_up
  set_config "$W" "$R"
  for wr in $RATIOS; do
    ./bin/loadtest -mode lf -nodes "$NODES" -writes "$wr" -ops "$OPS" -workers "$WORKERS" -keys "$KEYS" \
      -out "results/lf_W${W}R${R}_writes${wr}.csv"
  done
done
docker compose -f docker-compose.yml down

echo "== Leaderless"
docker compose -f docker-compose.leaderless.yml up -d
wait_up
set_config 5 1
for wr in $RATIOS; do
  ./bin/loadtest -mode leaderless -nodes "$NODES" -writes "$wr" -ops "$OPS" -workers "$WORKERS" -keys "$KEYS" \
    -out "results/leaderless_W5R1_writes${wr}.csv"
done
docker compose -f docker-compose.leaderless.yml down

echo "== done. Now run: python3 scripts/plot.py"
