# QuorumKV

A replicated key-value store in Go, built from an empty repository.

It keeps the same data on several machines with the Raft consensus algorithm, so it goes on working when one of them fails.

## Status

- [x] One node in memory, HTTP API, load generator
- [x] Write-ahead log and snapshots: survive a crash
- [x] Raft leader election, tested in a simulated network
- [x] Raft log replication, tested in a simulated network
- [x] Three real servers, with reads that are never out of date
- [x] Fault tests: kill servers and cut the network, and check every answer with Porcupine
- [x] Reads and messages that do not wait for the disk
- [ ] Shared rate limits and cache for [H-1B Job Copilot](https://github.com/addce/h1b-copilot)
- [ ] Comparison with etcd

## How a write survives a crash

1. The server appends the change to a log file and waits until it is on the disk (`fsync`).
2. Only then does it change the data in memory and answer the client.
3. After a restart, it loads the last snapshot and runs the log again.

Waiting for the disk is slow, so all clients that wait at the same moment share one flush. When the log gets long, the server saves all data as a snapshot and starts an empty log.

`make crash` kills the server again and again while 20 clients write to it, and checks that no confirmed write is lost.

## How three servers work together

One of the servers is the leader. It writes a change to its log and sends it to the others. As soon as two of the three have it on disk, the change is safe, and the client gets its answer. If the leader dies, the other two elect a new one, which has every confirmed change.

- **Any server can be asked.** A follower redirects the client to the leader.
- **Reads are never out of date.** A leader that is cut off from the others may not know that there is a new one. So before it answers a read, a majority has to confirm that it still leads. Many reads share one such check.
- **All disks work at the same time.** The leader sends a change to the others before its own disk is done. A server counts toward the majority only when the change is on its own disk, and that holds for the leader too.
- **One loop, and it never waits.** The Raft state and the data belong to a single goroutine, so this part has no locks. A second goroutine writes to the disk. Reads go on in the meantime, and changes that arrive in the meantime share the next flush.

## How Raft is tested

`internal/raft` has no clock, network or disk of its own. It only reacts to ticks and messages. So the tests can run it in a simulated network that crashes nodes, cuts connections, and loses and reorders messages. The simulated disks are slow, and a crash loses what they have not finished. After every single step they check three rules: no term has two leaders, all nodes apply the same changes in the same order, and no read misses an earlier write. A failed run prints its seed, and the same seed repeats it exactly.

## How the real servers are tested

`make chaos` starts three server processes and ten clients. While the clients read and write, it kills servers with `kill -9` and cuts the network between them, sometimes in one direction only. It records every operation. Then [Porcupine](https://github.com/anishathalye/porcupine) checks that the answers are linearizable: there must be one order of all operations that explains every answer, and it must respect real time. A lost write, an old value or a read that goes back would break that.

I tested the test as well, by planting five bugs, such as a leader that answers reads without asking the others. It found all five within two rounds.

## Performance

Values of 100 bytes, every write flushed to disk before the answer, 5 seconds each. Everything ran on one laptop with WSL 2, so the three servers shared one disk.

| Servers | Clients | Work | Requests per second | p50 | p99 |
|---|---|---|---|---|---|
| 1 | 1 | writes | 220 | 4.4 ms | 8.0 ms |
| 1 | 50 | writes | 5,637 | 8.2 ms | 19.7 ms |
| 3 | 1 | writes | 87 | 10.3 ms | 26.1 ms |
| 3 | 50 | writes | 1,832 | 25.3 ms | 55.1 ms |
| 3 | 50 | 90% reads | 2,793 | 18.3 ms | 30.0 ms |

One flush takes about 4 ms, so one client cannot get far. Fifty clients share the flushes.

**When the leader dies**, writes work again after 170 ms (median of 20 crashes, longest 252 ms). No confirmed write was lost.

## Try it

You need Go 1.22 or newer.

```bash
make run      # start a node on localhost:8100
curl -X PUT -d Madison localhost:8100/kv/city
curl localhost:8100/kv/city
make bench    # in a second terminal
make test
make crash     # kill the server again and again; no confirmed write is lost
```

Three servers:

```bash
make cluster   # ports 8101 to 8103
make status    # in a second terminal: who is the leader?
curl -L -X PUT -d Madison localhost:8101/kv/city
curl -L localhost:8103/kv/city
make failover  # kill the leader again and again, and measure how long that hurts
make chaos     # kill servers, cut the network, and check every answer
```

## Limits

- The log of a replicated server is never shortened yet, so a restart takes longer over time.
- The list of servers is fixed.
- The servers trust each other, so they belong in a private network.
