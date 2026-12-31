# Distributed Key-Value Store

A replicated, sharded key-value store in Java, with Raft, an LSM-tree storage engine and a write-ahead log written from scratch. gRPC and Protocol Buffers are the only runtime libraries.

A cluster of five nodes keeps serving reads and writes with any two of them down, and loses no acknowledged write.

```
client ── consistent-hash ring ──> leader of the key's shard
                                     │ Raft: append to WAL, replicate, fsync, commit on 3 of 5
                                     ▼
                                   LSM tree: memtable ─> level 0 ─> level 1 ─> ...
```

Every shard is its own Raft group with a replica on every node, and leaders start out on different nodes.

## Run it

With Docker:

```sh
docker compose up -d --build
docker compose run --rm cli put city Kolkata
docker compose run --rm cli get city
docker compose run --rm cli status

docker compose kill kv1 kv2                    # any two
docker compose run --rm cli get city           # still there, still writable
docker compose up -d
```

Or with JDK 21 and Maven:

```sh
mvn package
bin/local-cluster          # five nodes on localhost:7001-7005
bin/kvstore put city Kolkata      # in another terminal
bin/kvstore bench
```

From Java:

```java
Cluster cluster = Cluster.parse("1=localhost:7001,2=localhost:7002,3=localhost:7003,4=localhost:7004,5=localhost:7005", 3);
try (KvClient kv = new KvClient(cluster, Duration.ofSeconds(10))) {
    kv.put("city".getBytes(), "Kolkata".getBytes());
    byte[] value = kv.get("city".getBytes()); // linearizable
}
```

## How it works

| Part | Where | What it does |
|---|---|---|
| Raft | `raft/RaftNode` | Elections with pre-vote, log replication, snapshots for lagging followers, step-down on losing the majority |
| Write-ahead log | `raft/WriteAheadLog` | Segmented, CRC-checked, group commit: one fsync covers every entry that arrived since the last |
| Storage | `storage/LsmStore` | Skip-list memtable, SSTables with block index and Bloom filter, leveled compaction, atomic manifest |
| Sharding | `shard/ConsistentHashRing` | 256 virtual nodes per shard |
| Client | `client/KvClient` | Finds leaders, batches concurrent calls, retries through failovers |

Design decisions worth knowing:

- **One log, not two.** The Raft log is the write-ahead log. Each memtable flush records the log index it covers, so recovery loads the SSTables and replays the log from there. A second log inside the LSM tree would double the fsyncs and add nothing.
- **Reads are linearizable without writing to the log.** The leader confirms that it still leads with one round of messages (ReadIndex), shared by all reads waiting at the time.
- **Retries are safe.** Writes carry a client id and sequence number, and replicas skip those already applied. A retry after a lost answer cannot overwrite someone else's newer value.
- **One thread per Raft group.** No locks in the consensus code, and batches grow by themselves under load.
- **Fail-stop.** A node whose disk write fails exits rather than risk breaking a promise.

## Tests

`mvn verify` runs 50 tests and fails below 90% line coverage (currently 95%). Among them:

- **Power cuts:** the simulated cluster discards everything not yet fsynced and leaves a torn record behind, on one node, two nodes, or all of them.
- **Linearizability:** clients run while nodes crash, get partitioned and lose messages; a checker then searches for a valid ordering of the recorded history.
- **Storage:** 40,000 random operations compared with a sorted map across flushes, compactions and restarts.
- **Real processes:** `bin/kvstore chaos` starts five nodes, kills the leaders of two shards with SIGKILL under load, verifies every acknowledged write, then kills all five and verifies again.

Example chaos run:

```
killed nodes [1, 2] at the same moment, 4,266 writes acknowledged so far
longest pause in acknowledgements: 723 ms
with 2 nodes down: checked 12,782 keys holding the latest of 13,104 acknowledged writes, 0 wrong
after killing and restarting all nodes: checked 12,782 keys holding the latest of 13,104 acknowledged writes, 0 wrong
PASS: no acknowledged write was lost
```

## Performance

Measured with five nodes **and** the load generator sharing one 2-core 2.3 GHz cloud VM, fsync on, 100-byte values, 3 shards, ZGC:

| Load | Throughput | p50 | p99 |
|---|---|---|---|
| 1024 outstanding, 50% reads | 38,577 ops/s | 24 ms | 76 ms |
| 256 outstanding, 50% reads | 24,298 ops/s | 10 ms | 27 ms |
| 20,000 ops/s offered, 50% reads | 19,991 ops/s | 15 ms | 57 ms |
| 20,000 ops/s offered, all writes | 19,986 ops/s | 15 ms | 62 ms |

The CPU was saturated throughout, so latency here is mostly queueing for two cores.

With more cores, the limit is how fast the disk syncs. Five nodes in Docker on one 12-core Apple M4 Pro, sharing one virtual disk, 3 shards, 100-byte values, 20,000 ops/s offered, 50% reads:

| fsync | Throughput | p50 | p99 | p99.9 |
|---|---|---|---|---|
| off | 19,999 ops/s | 0.4 ms | 3.4 ms | 7–10 ms |
| on | 19,998 ops/s | 5 ms | 87 ms – 3.9 s | — |

With fsync on, p99 is set by the disk, not the code: Java Flight Recorder shows single fsyncs taking 150 ms to 2.35 s, on every node at once, because all five share one disk. A real deployment gives each node its own disk, so one slow disk does not hold up the majority. Use SSDs with power-loss protection, whose fsync returns in well under a millisecond. Without fsync, a write acknowledged by 3 of 5 nodes survives any 2 nodes crashing, but not a power cut that hits a majority at once.

To measure your own machine, start a cluster and run:

```sh
bin/kvstore bench --rate 20000 --reads 50 --warmup 60 --seconds 30
```

`--rate` starts operations on a fixed schedule and counts latency from the scheduled time, so stalls are not hidden. Without it, `--concurrency N` keeps N operations outstanding. Other options: `--value-bytes`, `--keys`.

## Limits

- The set of nodes and the number of shards are fixed when the cluster is created.
- Every node holds all the data, so adding nodes adds fault tolerance, not capacity.
- No authentication or encryption: run it on a trusted network.
- No range scans or transactions. Keys hold up to 4 KB, values up to 1 MB.
- Replicas remember retried writes for the 10,000 most recently active clients.
