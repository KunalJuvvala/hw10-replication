#!/usr/bin/env bash
# Manage the 5-node cluster on EC2 (after `terraform apply` in deploy/).
#   scripts/aws_cluster.sh wait-ready              wait until every instance has built the image
#   scripts/aws_cluster.sh start lf 5 1            (re)start containers: mode W R  (fresh, empty stores)
#   scripts/aws_cluster.sh start leaderless 5 1
#   scripts/aws_cluster.sh nodes                   public URLs for the load tester (node1 = leader)
#   scripts/aws_cluster.sh status                  container status on every node
set -euo pipefail
cd "$(dirname "$0")/.."

KEY=${KEY:-$HOME/.ssh/labsuser.pem}
SSH="ssh -i $KEY -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=10"

ips() { terraform -chdir=deploy output -json "$1" | python3 -c 'import json,sys; print(" ".join(json.load(sys.stdin)))'; }
PUB=($(ips public_ips))
PRIV=($(ips private_ips))

join_urls() { local out=""; for ip in "$@"; do out="${out}http://${ip}:8080,"; done; echo "${out%,}"; }

case "${1:-}" in
  wait-ready)
    for ip in "${PUB[@]}"; do
      until $SSH "ec2-user@$ip" test -f /opt/ready 2>/dev/null; do
        echo "waiting for $ip to finish installing Docker and building the image..."
        sleep 15
      done
      echo "$ip ready"
    done
    ;;
  start)
    MODE=$2; W=$3; R=$4
    NODES=$(join_urls "${PRIV[@]}")
    for i in 0 1 2 3 4; do
      ROLE=follower
      if [ "$MODE" = "lf" ] && [ "$i" = 0 ]; then ROLE=leader; fi
      $SSH "ec2-user@${PUB[$i]}" "sudo docker rm -f kv >/dev/null 2>&1 || true; \
        sudo docker run -d --name kv -p 8080:8080 \
        -e MODE=$MODE -e ROLE=$ROLE -e SELF=http://${PRIV[$i]}:8080 -e NODES=$NODES -e W=$W -e R=$R \
        kv-replication:latest >/dev/null"
      echo "node$((i+1)) ${PUB[$i]} started as $MODE/$ROLE W=$W R=$R"
    done
    for ip in "${PUB[@]}"; do
      until curl -sf "http://$ip:8080/health" >/dev/null; do sleep 1; done
    done
    echo "all 5 nodes healthy"
    ;;
  nodes)
    join_urls "${PUB[@]}"
    ;;
  status)
    for ip in "${PUB[@]}"; do
      echo "== $ip"; $SSH "ec2-user@$ip" "sudo docker ps --format '{{.Names}} {{.Status}}'"
    done
    ;;
  *)
    echo "usage: $0 wait-ready | start <lf|leaderless> <W> <R> | nodes | status"; exit 1
    ;;
esac
