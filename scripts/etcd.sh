#!/usr/bin/env bash
# Start three etcd servers on this computer, to compare them with QuorumKV:  make etcd
# The first time, this downloads etcd from its release page on GitHub. Ctrl+C stops all of them.
set -euo pipefail
cd "$(dirname "$0")/.."
version=${ETCD_VERSION:-v3.7.5}
name=etcd-$version-linux-amd64
data=${DATA:-data}
mkdir -p bin "$data"

if [ ! -x bin/$name/etcd ]; then
    echo "downloading etcd $version"
    from=https://github.com/etcd-io/etcd/releases/download/$version
    temp=$(mktemp -d)
    curl -fL --progress-bar -o "$temp/$name.tar.gz" "$from/$name.tar.gz"
    curl -fsSL -o "$temp/SHA256SUMS" "$from/SHA256SUMS"
    (cd "$temp" && grep " $name.tar.gz\$" SHA256SUMS | sha256sum -c -)
    tar -xzf "$temp/$name.tar.gz" -C bin --no-same-owner
    rm -r "$temp"
fi
if [ "${1:-}" = download ]; then exit; fi

all=node1=http://localhost:9201,node2=http://localhost:9202,node3=http://localhost:9203
rm -rf "$data"/etcd[123]
pids=()
trap 'trap - EXIT; kill "${pids[@]}" 2> /dev/null; wait; echo stopped' EXIT
trap 'exit 0' INT TERM
for id in 1 2 3; do
    bin/$name/etcd --name node$id --data-dir "$data/etcd$id" \
        --listen-client-urls http://localhost:910$id --advertise-client-urls http://localhost:910$id \
        --listen-peer-urls http://localhost:920$id --initial-advertise-peer-urls http://localhost:920$id \
        --initial-cluster $all --initial-cluster-state new > "$data/etcd$id.log" 2>&1 &
    pids+=($!)
    echo "etcd $id: http://localhost:910$id   process $!"
done
wait
