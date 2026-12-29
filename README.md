# QuorumKV

[![test](https://github.com/addce/quorumkv/actions/workflows/test.yml/badge.svg)](https://github.com/addce/quorumkv/actions/workflows/test.yml)

A replicated key-value store in Go. It keeps the same data on several machines with the Raft consensus algorithm, so it goes on working when one of them fails. No Raft library: the elections, the replication, the log and the snapshots are all in this repository.

- **Correct under failure.** While clients worked, a test killed servers 120 times and cut the network 125 times. It checked 132,174 operations for linearizability and found 0 wrong answers.
- **Back in about 0.2 seconds** after the leader dies, and no confirmed write is lost.
- **Fast.** 17,000 requests per second with 90% reads on three servers on a laptop, with every write flushed to disk. [Compared with etcd](#performance) on the same machine.

## Try it

You need Go 1.24 or newer.

```bash
make cluster   # three servers on ports 8101 to 8103
```

In a second terminal:

```bash
curl -L -X PUT -d Madison localhost:8101/kv/city
curl -L localhost:8103/kv/city
make status    # who is the leader?
```

Now stop the leader with `kill -9` (`make cluster` prints the process numbers), and read the key again.

| Command | What it does |
|---|---|
| `make test` | all tests, with the race detector and 1,000 simulated failures |
| `make chaos` | kills servers and cuts the network, and checks every answer |
| `make failover` | kills the leader 20 times, and measures how long writes stop |
| `make crash` | kills a single server 20 times, and looks for lost writes |
| `make compare` | the same work for QuorumKV and etcd |
| `make run` | one server alone, on port 8100 |

## How it works

```mermaid
flowchart LR
    client([Client]) -- "PUT /kv/city" --> loop
    subgraph leader [Leader]
        loop[One loop<br/>Raft state and data] --> disk[(Log and<br/>snapshots)]
    end
    loop -- new entries --> f1[Follower 1] --> d1[(Disk)]
    loop -- new entries --> f2[Follower 2] --> d2[(Disk)]
    f1 -. "on my disk" .-> loop
    f2 -. "on my disk" .-> loop
```

The leader writes a change to its log and sends it to the others at the same time. As soon as two of the three have it on disk, the change is safe, and the client gets its answer. If the leader dies, the other two elect a new one, which has every confirmed change.

- **Any server can be asked.** A follower redirects the client to the leader.
- **Reads are never out of date.** A leader that is cut off from the others may not know that there is a new one. So before it answers a read, a majority has to confirm that it still leads. Many reads share one such check.
- **One loop, and it never waits.** The Raft state and the data belong to a single goroutine, so this part has no locks. A second goroutine writes to the disk. Changes that arrive in the meantime share the next flush.
- **The log stays short.** When it reaches 64 MB, a server saves a snapshot of all data and drops the old entries. It does that in the background with a copy of the data, so clients do not wait. The snapshot is on the disk before the log gets shorter, so a crash in between loses nothing.
- **A server that was away too long gets a snapshot.** The leader may not have the entries it needs any more. Then it sends its whole snapshot, over a separate connection, so that heartbeats do not wait behind it.

| Folder | What is in it |
|---|---|
| `internal/raft` | the algorithm, without clock, network or disk |
| `internal/replica` | connects it with a real clock, network and disk |
| `internal/wal` | the write-ahead log: checksums, flushes, repair after a crash |
| `internal/store` | the store for a single server |
| `internal/check` | what Porcupine has to know about a key-value store |
| `cmd` | the server, the load generator and the fault tests |

## How it is tested

**Simulation.** `internal/raft` only reacts to ticks and messages. So the tests can run it in a simulated network that crashes nodes, cuts connections, and loses and reorders messages. The simulated disks are slow, and a crash loses what they have not finished. After every single step, the tests check three rules: no term has two leaders, all nodes apply the same changes in the same order, and no read misses an earlier write. A failed run prints its seed, and the same seed repeats it exactly.

**Chaos.** `make chaos` starts three server processes and ten clients. While the clients read and write, it kills servers with `kill -9` and cuts the network between them, sometimes in one direction only. The servers take a snapshot every 20 KB, so many of them come back and need one. The test records every operation. Then [Porcupine](https://github.com/anishathalye/porcupine) checks that the answers are linearizable: there must be one order of all operations that explains every answer, and it must respect real time. A lost write, an old value or a read that goes back would break that.

**Tests of the tests.** I planted bugs to see if the tests find them, such as a leader that answers reads without asking the others. The first version of the chaos test missed that one, so I changed how its clients choose a server. After that, it found all five bugs within two rounds.

**A single server.** `make crash` kills it 20 times while 20 clients write. Of 137,902 confirmed writes, none was lost.

## Performance

Values of 100 bytes, every write flushed to disk before the answer. Each number is the middle one of three runs of 5 seconds. Everything ran on one laptop with WSL 2, so the three servers shared one disk.

| Three servers | QuorumKV | | | etcd 3.7.5 | | |
|---|---|---|---|---|---|---|
| | requests/s | p50 | p99 | requests/s | p50 | p99 |
| 1 client, writes | **296** | 3.2 ms | 7.2 ms | 261 | 3.4 ms | 11.2 ms |
| 50 clients, writes | **4,522** | 10.9 ms | 16.8 ms | 3,029 | 16.2 ms | 28.0 ms |
| 50 clients, 90% reads | **16,997** | 2.1 ms | 12.6 ms | 4,960 | 10.2 ms | 20.9 ms |

This does not make QuorumKV the better database. etcd does much more: it keeps old versions of every key, and it has transactions, leases, watches and access control. QuorumKV only stores the latest value. The comparison shows that this Raft implementation has no big performance problem. The load generator speaks gRPC to etcd and asks its leader directly, with linearizable reads.

A single server without replication handles 543 writes per second for one client, and 7,634 for fifty.

**When the leader dies**, writes work again after 208 ms (median of 20 kills, longest 439 ms).

### Reads: 5 times faster

The first version did everything in one loop: receive, flush, send, answer. It was correct, but with 90% reads it reached only 2,793 requests per second. Every read waited for the flushes of the writes around it, on the leader and again on the followers, although a read needs no disk at all.

Now a second goroutine flushes, and the loop goes on. That is only safe with three rules, and the tests fail when any one of them is broken:

- A vote, or anything else that shows a new term, leaves the server only after it is on the disk.
- A follower confirms an entry only when it is on the disk and known to be the same as the leader's.
- The leader counts its own copy only when its own flush is done.

| Three servers | Before | After | |
|---|---|---|---|
| 50 clients, 90% reads | 2,793/s | 15,301/s | 5.5x |
| 50 clients, writes | 1,832/s | 3,695/s | 2.0x |
| 1 client, writes | 87/s | 162/s | 1.9x |

### Writes: what I learned from etcd

In the first comparison, etcd was faster with a single client (253 against 164 writes per second). Its source shows one reason: it reserves space for its log in advance. When a file grows with every record, each flush also has to save its new size. QuorumKV now reserves 16 MB at a time, and one client gets 296 writes per second.

## Limits

- All data must fit in memory twice, because each server keeps its last snapshot there. The leader sends it in one piece.
- The list of servers is fixed.
- The servers trust each other, so they belong in a private network.
- A client whose leader dies in the middle of a write cannot know if the write was saved. It gets an error that says so.
