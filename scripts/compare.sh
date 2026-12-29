#!/usr/bin/env bash
# Give one QuorumKV server, three QuorumKV servers and three etcd servers the same work on this
# computer, one after the other:  make compare
# Each test runs three times for five seconds, and the table shows the middle result.
set -euo pipefail
cd "$(dirname "$0")/.."
if curl -s -o /dev/null localhost:8100/kv/x || curl -s -o /dev/null localhost:8101/status || curl -s -o /dev/null localhost:9101/metrics; then
    echo "Servers are still running. Stop them first, with Ctrl+C in their window."
    exit 1
fi
bash scripts/etcd.sh download
go build -o bin/bench ./cmd/bench
go build -o bin/server ./cmd/server
export DATA=data/compare # new and empty, but on the same disk as always
rm -rf $DATA
servers=
trap 'if [ -n "$servers" ]; then kill $servers 2> /dev/null; wait $servers || true; fi; rm -rf data/compare' EXIT
trap 'exit 1' INT TERM

# measure NAME BENCH-FLAGS...
measure() {
    local name=$1; shift
    local work
    for work in "-reads 0 -clients 1" "-reads 0" "-reads 90"; do
        local results=
        for _ in 1 2 3; do
            # requests/s, p50, p99, errors
            results+=$(bin/bench "$@" -keys 2000 $work | awk '
                { gsub("µs", "us") } /^requests/ { r = $2 } /^latency/ { p50 = $3; p99 = $5 } /^errors/ { print r, p50, p99, $2 }')$'\n'
        done
        echo -n "$results" | sort -n | sed -n 2p | {
            read -r rate p50 p99 errors
            printf '%-14s %-22s %8s/s   p50 %-10s p99 %-10s errors %s\n' "$name" "$work" "$rate" "$p50" "$p99" "$errors"
        }
    done
}

echo "This takes about two and a half minutes."
bin/server -data $DATA/one > /dev/null 2>&1 & servers=$!
sleep 1
measure "one QuorumKV" -url http://localhost:8100
kill $servers; wait $servers || true

bash scripts/cluster.sh > /dev/null & servers=$!
for _ in $(seq 100); do
    if curl -s localhost:8101/status | grep -q '"leader_addr":"localhost'; then break; fi
    sleep 0.1
done
measure QuorumKV -url http://localhost:8101
kill $servers; wait $servers || true

bash scripts/etcd.sh > /dev/null & servers=$!
sleep 3
measure etcd -etcd http://localhost:9101,http://localhost:9102,http://localhost:9103
