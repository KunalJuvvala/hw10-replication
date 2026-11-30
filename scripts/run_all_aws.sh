#!/usr/bin/env bash
# Runs all 16 load tests against the EC2 cluster. Results go to results/*.csv.
set -euo pipefail
cd "$(dirname "$0")/.."

OPS=${OPS:-400}
WORKERS=${WORKERS:-8}
KEYS=${KEYS:-50}
RATIOS="0.01 0.10 0.50 0.90"

mkdir -p results bin
go build -o bin/loadtest ./cmd/loadtest
NODES=$(scripts/aws_cluster.sh nodes)
echo "load tester targets: $NODES (first = leader)"

for cfg in "lf 5 1" "lf 1 5" "lf 3 3" "leaderless 5 1"; do
  read -r MODE W R <<< "$cfg"
  for wr in $RATIOS; do
    scripts/aws_cluster.sh start "$MODE" "$W" "$R"   # fresh containers, empty stores
    ./bin/loadtest -mode "$MODE" -nodes "$NODES" -writes "$wr" -ops "$OPS" -workers "$WORKERS" -keys "$KEYS" \
      -out "results/${MODE}_W${W}R${R}_writes${wr}.csv"
  done
done
echo "== done. Now run: python3 scripts/plot.py   (then: cd deploy && terraform destroy)"
