# QuorumKV

A replicated key-value store in Go, built from an empty repository.

It keeps the same data on several machines with the Raft consensus algorithm, so it goes on working when one of them fails.

## Status

- [x] One node in memory, HTTP API, load generator
- [x] Write-ahead log and snapshots: survive a crash
- [x] Raft leader election, tested in a simulated network
- [x] Raft log replication, tested in a simulated network
- [ ] Three real servers
- [ ] Fault tests: kill nodes and cut the network, then check every read and write with Porcupine
- [ ] Shared rate limits and cache for [H-1B Job Copilot](https://github.com/addce/h1b-copilot)
- [ ] Comparison with etcd

## How a write survives a crash

1. The server appends the change to a log file and waits until it is on the disk (`fsync`).
2. Only then does it change the data in memory and answer the client.
3. After a restart, it loads the last snapshot and runs the log again.

Waiting for the disk is slow, so all clients that wait at the same moment share one flush. When the log gets long, the server saves all data as a snapshot and starts an empty log.

`make crash` kills the server again and again while 20 clients write to it, and checks that no confirmed write is lost.

## How Raft is tested

`internal/raft` has no clock, network or disk of its own. It only reacts to ticks and messages. So the tests can run it in a simulated network that crashes nodes, cuts connections, and loses and reorders messages. After every single step they check two rules: no term has two leaders, and all nodes apply the same changes in the same order. A failed run prints its seed, and the same seed repeats it exactly.

## Performance

Writes of 100 bytes, each one flushed to disk before the answer. Measured on a laptop with WSL 2.

| Clients | Writes per second | p50 | p99 |
|---|---|---|---|
| 1 | 220 | 4.4 ms | 8.0 ms |
| 50 | 5,637 | 8.2 ms | 19.7 ms |

One flush takes about 4 ms, so one client cannot get far. Fifty clients share the flushes and get 25 times as much done.

## Try it

You need Go 1.22 or newer.

```bash
make run      # start a node on localhost:8100
curl -X PUT -d Madison localhost:8100/kv/city
curl localhost:8100/kv/city
make bench    # in a second terminal
make test
make crash    # stop "make run" with Ctrl+C at any time; the data is still there
```
