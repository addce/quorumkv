# QuorumKV

A replicated key-value store in Go, built from an empty repository.

It keeps the same data on several machines with the Raft consensus algorithm, so it goes on working when one of them fails.

## Status

- [x] One node in memory, HTTP API, load generator
- [ ] Write-ahead log and snapshots: survive a crash
- [ ] Raft leader election
- [ ] Raft log replication
- [ ] Fault tests: kill nodes and cut the network, then check every read and write with Porcupine
- [ ] Shared rate limits and cache for [H-1B Job Copilot](https://github.com/addce/h1b-copilot)
- [ ] Comparison with etcd

## Try it

You need Go 1.22 or newer.

```bash
make run      # start a node on localhost:8100
curl -X PUT -d Madison localhost:8100/kv/city
curl localhost:8100/kv/city
make bench    # in a second terminal
make test
```
