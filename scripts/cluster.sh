#!/usr/bin/env bash
# Start three servers on this computer:  make cluster
# Their messages go to data/node1.log to data/node3.log. Ctrl+C stops all of them.
set -euo pipefail
cd "$(dirname "$0")/.."
all=localhost:8101,localhost:8102,localhost:8103
data=${DATA:-data}
mkdir -p bin "$data"
go build -o bin/server ./cmd/server
pids=()
trap 'trap - EXIT; kill "${pids[@]}" 2> /dev/null; wait; echo stopped' EXIT
trap 'exit 0' INT TERM
for id in 1 2 3; do
    bin/server -id $id -cluster $all -data "$data/node$id" "$@" >> "$data/node$id.log" 2>&1 &
    pids+=($!)
    echo "server $id: http://localhost:810$id   process $!"
done
echo "Stop one of them with \"kill -9 PROCESS\" and see what \"make status\" says."
wait
