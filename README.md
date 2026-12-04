# DistriCache

[![CI](https://github.com/Brijes987/districache/actions/workflows/ci.yml/badge.svg)](https://github.com/Brijes987/districache/actions/workflows/ci.yml)

A distributed in-memory cache in Java 21, built from first principles with no runtime dependencies. It started as a
thread-safe LRU cache with per-entry TTL (a hash map plus a **hand-written doubly-linked list**, guarded by a
`ReentrantReadWriteLock`) and grew in layers:

1. **A single server** that speaks a subset of the Redis protocol, with persistence, password and TLS, and
   asynchronous primary-replica replication.
2. **A replicated cluster** built on **Raft** (written from scratch): three or more server processes elect a leader, replicate
   writes through a durable log with group commit, take and ship snapshots, serve linearizable reads through the log or
   by read-index, optionally use pre-vote, survive the leader being killed, and give clients exactly-once retries.
3. **Evidence for the claims**: a deterministic fault-injecting simulator, property-based tests, a linearizability
   checker run on recorded client histories (in the simulator and against real servers that are killed or cut off from
   each other), JCStress tests, a Prometheus metrics endpoint, and a reduced Docker Compose trial.

Everything stated here is backed by a test or a measurement in this repository. What is **not** done is listed in
[Known limitations](#known-limitations).

## At a glance
Every row is one measurement or test result from this repository, with where it was taken. Machine for the Windows rows:
Windows 10, 2 CPUs, 4 GB RAM, one run each unless stated. None of these are production capacity numbers.

| What | Result | Where |
|---|---|---|
| Test suite | 669 tests, 0 failures (Windows laptop, one run); CI green | [Testing](#testing) |
| Leader killed with SIGKILL under a writer | first write acknowledged again after 713 ms; 600 writes, 0 lost; 1,324 recorded operations checked LINEARIZABLE | [Kill-the-leader demo](#kill-the-leader-demo) |
| Group commit (fsync on, 32 clients, SET) | 310 to 3,982 ops/s, p50 83.6 to 7.1 ms; no gain with one client (203 vs 201) | [docs/GROUP_COMMIT.md](docs/GROUP_COMMIT.md) |
| Linearizability checker on simulated histories | correct servers passed 126 of 126 runs; deliberately broken servers were caught (28 of 60 and 30 of 30) | [docs/RAFT.md](docs/RAFT.md) |
| Real-server partitions (5 servers) | recorded histories linearizable in every healthy setting; a switched-on stale-read mistake was caught | [docs/RAFT.md](docs/RAFT.md) |
| Event-loop server, 2,000 idle connections | +0 threads and +10.9 MiB instead of +1,999 threads and +178.1 MiB; **no throughput gain** at 64 connections on this machine (17,645 vs 19,039 req/s) | [docs/NIO.md](docs/NIO.md) |
| JCStress (6 tests, quick mode) | 84 of 84 jobs passed; a pass is not a proof | [docs/JCSTRESS.md](docs/JCSTRESS.md) |
| Docker trial (3 servers + Prometheus in a 1.8 GiB VM) | 35 to 48 MiB per server idle; killing the leader under load stalled writes 16 s with default timings and 2.9 s with longer ones; **one pre-vote run did not elect a leader in 60 s, cause unknown** | [docs/DOCKER.md](docs/DOCKER.md) |

## Contents
- [At a glance](#at-a-glance)
- [Architecture](#architecture)
- [Quick start](#quick-start)
- [The cache](#the-cache)
- [Single server (Redis protocol)](#single-server-redis-protocol)
- [Client and multi-server routing](#client-and-multi-server-routing)
- [Replicated cluster (Raft)](#replicated-cluster-raft)
- [Metrics](#metrics)
- [Build and test](#build-and-test)
- [Benchmarks](#benchmarks)
- [Testing](#testing)
- [Known limitations](#known-limitations)
- [Roadmap](#roadmap)

## Architecture
The two server modes, the inside of a Raft node, the write path and snapshot catch-up are drawn in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Overview:

```mermaid
flowchart LR
    C["Clients"] -- RESP --> S["Single server<br/>CacheServer + ShardedLRUCache<br/>AOF + async replicas"]
    RC["ReplicatedClient"] --> L
    subgraph R["Raft cluster"]
        L["Leader"] -- AppendEntries / InstallSnapshot --> F1["Follower"]
        L --> F2["Follower"]
    end
    L --- D[("raft.log + raft.snapshot")]
```

## Quick start
Requires Java 21+ and Maven.
```bash
mvn clean test                                    # the full test suite
mvn compile
java -cp target/classes com.distri.cache.node.ClusterDemo   # kill-the-leader demo, three real server processes
```
(On Windows use `target\classes`.)

## The cache
```java
try (LRUCache<String, String> cache = new LRUCache<>(1000)) {
    cache.put("user:1", "Asha");
    cache.put("session:9", "token", 30_000);   // expires after 30 s
    Optional<String> v = cache.get("user:1");
}
```
`new LRUCache<>(capacity, cleanupIntervalMillis)` sets the background cleanup period; `0` turns the background task off.

- `put`, `put` with TTL, `get`, `remove`, `delete` (atomic, used by the server's `DEL`), `size`, `capacity`
- Strict LRU eviction. Operations on entries without a TTL are O(1); any operation that adds, changes or removes a TTL
  entry is O(log n) because of the expiry index
- TTL expiry three ways: lazily on `get`, eagerly on `put`, and in the background
- Expired entries never count against capacity and are always removed before a valid entry is evicted
- `ShardedLRUCache`: 16 independently locked shards for less lock contention; eviction order is per shard, not global
- Optional **buffered reads** (`bufferedReads = true`): hits are recorded in a lock-free buffer instead of taking the write
  lock, at the price of approximate recency under concurrency; 1.1x to 1.6x more throughput with 2 to 4 threads in my
  benchmark, no gain with one thread (see [docs/READ_BUFFER.md](docs/READ_BUFFER.md))
- `BaselineCache` (a `ConcurrentHashMap` wrapper) for benchmark comparison

## Single server (Redis protocol)
The cache can be served over TCP with a subset of the Redis wire protocol, so ordinary Redis clients can talk to it.
Commands: `PING`, `ECHO`, `GET`, `SET key value [EX seconds | PX millis | PXAT unix-millis]`, `DEL`, `DBSIZE`, `QUIT`,
`AUTH`, `REWRITEAOF`, and for replication `PSYNC`, `REPLICAOF`, `REPLINFO`. Keys and values are UTF-8 text.

```bash
mvn -DskipTests package
java -cp target/cache-1.0-SNAPSHOT.jar com.distri.cache.server.ServerMain --port 6380 --capacity 100000
python scripts/try_server.py 6380
```

| Option | What it does | Details |
|---|---|---|
| `--aof PATH` | Persistence: append-only log, replay on startup, three fsync policies, compaction | [docs/PERSISTENCE.md](docs/PERSISTENCE.md) |
| `--password-file PATH`, `--tls-keystore PATH` | Password (`AUTH`) and TLS | [docs/SECURITY.md](docs/SECURITY.md) |
| `--allow-replicas`, `--replicaof HOST:PORT` | Asynchronous primary-replica replication with full and partial resync | [docs/REPLICATION.md](docs/REPLICATION.md) |
| `--metrics-port P` | Prometheus metrics | [docs/METRICS.md](docs/METRICS.md) |

All of these are off by default, so the server listens on `127.0.0.1` only unless you pass `--host`. Connections beyond
the client limit (128 by default) receive an error and are closed.

## Client and multi-server routing
`CacheClient` talks to one server (get, set with optional TTL, delete, dbSize, ping) and reconnects after a failure.
`ClusterClient` spreads keys over several servers with a consistent-hash ring (160 virtual nodes per server), so the
same key always goes to the same server. Both accept a `ClientSecurity` (password and/or TLS trust store).

```java
try (ClusterClient cluster = ClusterClient.of("10.0.0.1:6380", "10.0.0.2:6380", "10.0.0.3:6380")) {
    cluster.set("user:1", "Asha");
    Optional<String> v = cluster.get("user:1");
}
```

`java -cp target/classes com.distri.cache.client.RingDemo` shows the ring in action. With 100,000 keys over 5 servers,
adding a sixth moved 16.4% of the keys (ideal 16.7%), and none moved between the existing servers. The same change with
`hash % n` moved 95.6% of the keys in that test.

`ClusterClient` does **not** copy data when a server joins or leaves (moved keys simply miss), does not read from
replicas, and does not fail over: a request routed to a dead server throws `CacheClientException`. For availability
use the replicated cluster below.

## Replicated cluster (Raft)
A group of servers (three in the demo) that keeps working when one of them dies. Full design, invariants and limits are
in [docs/RAFT.md](docs/RAFT.md).

- **Raft from scratch**: leader election, log replication, commitment by counting replicas only for current-term entries,
  a no-op entry when a leader takes over, and check-quorum so a cut-off leader steps down.
- **Durable**: the term, vote and log are stored with checksums and survive crashes, including a torn final write.
- **Snapshots and log compaction** (encoded and written in the background, so a big snapshot does not stop heartbeats): the cache and the client sessions are snapshotted every N applied entries (default
  10,000) and the log they cover is dropped, so disk use and restart time stop growing with the number of writes. A server
  that was down while the log was compacted is caught up by being sent a snapshot. See
  [docs/SNAPSHOTS.md](docs/SNAPSHOTS.md). Measured on one server after a million overwrites of 10,000 keys: 156 MB on
  disk and a 2.6 s restart without snapshots, against 1.2 MB and 140 ms with them (single run; see the doc for the
  other write counts and caveats).
- **Read-index reads (opt-in)**: `--read-mode read-index` answers a GET from the leader after a heartbeat round
  confirms it is still the leader, without writing to the log. Linearizability-checked under faults and tested against
  14 hand-made breakages. Measured: with fsync on and 1 or 8 clients, GET went 258 to 3,135 and 831 to 5,662 ops/s; with fsync off or 32 clients
  the difference is inside the run-to-run noise. See [docs/READ_INDEX.md](docs/READ_INDEX.md).
- **TLS for the replicated mode (opt-in)**: `--tls-keystore/--tls-truststore` (+ password files) encrypt the client port and
  the peer port; servers authenticate each other by certificate (mutual TLS), clients check the certificate and host name.
  Proven on the wire with a recording proxy and tested against 10 hand-made breakages; its cost is not measured. See [docs/SECURITY.md](docs/SECURITY.md).
- **Exactly-once client retries**: clients carry a session id and sequence number, so a retry after a lost reply or a
  leader change takes effect at most once.
- **Reads go through the log**, so they are linearizable but cost about as much as writes (see the benchmark below).
- **Real TCP runtime**: each server is a process with a peer port (authenticated with a shared-secret challenge-response
  handshake) and a client port; a single owner thread runs each Raft node, and a node that hits an internal error stops
  itself rather than carry on in a state it cannot trust.

```bash
java -cp target/classes com.distri.cache.node.ClusterDemo
java -cp target/classes com.distri.cache.node.ClusterBenchmark --seconds 5
```

### Kill-the-leader demo
Three server processes, real disks, fsync on. The demo kills the leader with SIGKILL while a writer is running, then
restarts it. Output from one run on a Windows 10 laptop (JDK 23):

```
[  2.26s] cluster is up; leader is server 0
[  3.86s] KILLING the leader, server 0, with SIGKILL after 200 acknowledged writes
[  4.58s] first write after the kill acknowledged by server 2 after 713 ms
[  7.81s] 600 writes acknowledged; slowest single write took 699 ms
[ 10.71s] read back all 600 keys: 0 lost or wrong
[ 10.99s] linearizability check of 1324 recorded operations (writer and concurrent reader): LINEARIZABLE
```
This is a single run on one machine: it shows the mechanism works, not a guaranteed failover time. The time depends on
the election timeout settings.

### Benchmark
Three server processes, clients and disk all on one machine over loopback, 100-byte values, 5 s per cell after a 1 s
warm-up. Windows 10, JDK 23.0.1, 2 CPUs. Relative costs, not production capacity. **This first table was measured before
group commit was added** (one sync per entry); the comparison with group commit follows it.

| fsync | op | clients | ops/second | p50 ms | p99 ms |
|---|---|---:|---:|---:|---:|
| on | SET | 1 | 207 | 4.68 | 10.15 |
| on | SET | 8 | 336 | 19.11 | 114.24 |
| on | SET | 32 | 354 | 75.24 | 380.67 |
| on | GET | 1 | 257 | 3.96 | 7.03 |
| on | GET | 8 | 465 | 16.20 | 31.36 |
| on | GET | 32 | 447 | 68.92 | 160.63 |
| off | SET | 1 | 1010 | 0.53 | 5.82 |
| off | SET | 8 | 2023 | 3.09 | 32.39 |
| off | SET | 32 | 2061 | 15.08 | 79.57 |
| off | GET | 1 | 2466 | 0.34 | 0.63 |
| off | GET | 8 | 2692 | 3.39 | 10.48 |
| off | GET | 32 | 3059 | 6.58 | 44.79 |

What it shows: with fsync on and one entry synced at a time, durable throughput was a few hundred writes per second
(207 with one client, 354 with 32, about 1.7x). Turning fsync off is about 5 to 10 times faster but gives up
durability, so `--no-fsync` is for experiments only. A read costs about the same as a write because it goes through the log.

#### With group commit
The same benchmark run twice back to back on the same machine, once with `--max-batch 1` (group commit off) and once
with the default. Group commit lets requests that are already waiting share one log write and one sync; it adds no delay.

| fsync | op | clients | group commit OFF ops/s | ON ops/s | p50 ms off -> on | p99 ms off -> on |
|---|---|---:|---:|---:|---|---|
| on | SET | 1 | 203 | 201 | 4.65 -> 4.58 | 10.61 -> 14.39 |
| on | SET | 8 | 246 | 694 | 22.15 -> 7.92 | 311.51 -> 72.33 |
| on | SET | 32 | 310 | 3982 | 83.57 -> 7.10 | 459.34 -> 20.60 |
| on | GET | 1 | 251 | 241 | 3.92 -> 4.11 | 7.57 -> 5.64 |
| on | GET | 8 | 417 | 897 | 17.44 -> 7.62 | 42.15 -> 21.87 |
| on | GET | 32 | 411 | 3620 | 78.05 -> 7.70 | 156.20 -> 24.86 |
| off | SET | 1 | 1008 | 768 | 0.49 -> 0.55 | 4.64 -> 10.56 |
| off | SET | 8 | 2202 | 4373 | 2.75 -> 1.01 | 23.58 -> 9.19 |
| off | SET | 32 | 1857 | 8901 | 15.30 -> 3.27 | 103.47 -> 11.49 |
| off | GET | 1 | 2553 | 2297 | 0.33 -> 0.35 | 0.60 -> 0.65 |
| off | GET | 8 | 2650 | 7059 | 3.41 -> 0.94 | 9.30 -> 4.20 |
| off | GET | 32 | 2382 | 9813 | 14.40 -> 3.01 | 73.38 -> 5.88 |

With fsync on, 32 clients went from 310 to 3,982 SET/s (about 13x) and p50 from 83.6 ms to 7.1 ms; with one client there is
no gain (203 vs 201), which is expected. Single run per setting on one machine; the one fsync-off, single-client SET cell
got slower (1,008 to 768) and was not investigated. Design, safety rules and tests: [docs/GROUP_COMMIT.md](docs/GROUP_COMMIT.md).

## Metrics
Both server modes can serve Prometheus-format metrics at `http://127.0.0.1:PORT/metrics` with `--metrics-port PORT`
(off by default, no dependencies, no authentication, so keep it on localhost or behind a firewall).
Single server: command counts, hit ratio, latency histogram with estimated p50/p99/p99.9, connections, cache size, log
size, replication state. Replicated server: Raft term, role, leader, commit and apply lag, leader changes, and client
requests by outcome. Latency percentiles are bucket-edge estimates of server-side time, not client-observed latency. See
[docs/METRICS.md](docs/METRICS.md).

## Build and test
```bash
mvn clean test
```
All tests pass at the time of writing (`mvn test` prints the current count), run on every push by GitHub Actions.

## Benchmarks
Single-node cache throughput uses JMH:
```bash
mvn -DskipTests install
cd benchmarks
mvn -q package
java -jar target/benchmarks.jar -t 1     # single thread
java -jar target/benchmarks.jar -t 4     # four threads
```
Results from one machine (Intel Core i3-7020U, 2 cores, JDK 23) are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).
Numbers depend on the machine, so run the benchmarks yourself before comparing. The baseline has no eviction or
ordering, so it is an upper bound, not a fair match. The replicated cluster benchmark is above.

## Testing
- Unit tests for LRU order, overwrite, validation, capacity edge cases and TTL, and a regression test for the case where
  capacity pressure must not evict a valid entry while an expired one exists
- Property-based tests (jqwik): random operation sequences replayed against a `LinkedHashMap` reference model
- Concurrency tests: 8 threads, small capacity and few keys, checking for exceptions, deadlock, `size <= capacity` and
  an intact internal structure
- Persistence tests: restart recovery, TTLs across restarts, every possible cut of a half-written record, corrupt-file
  handling, compaction, and a concurrent-writes test that replays the log and compares it with the live cache
- Security tests: password gating, lockout, pre-auth timeout, and TLS with trusted, untrusted and wrong-host-name certificates
- Replication tests: real servers over real sockets covering full and partial resync, backlog overflow, primary death
  and replacement, read-only replicas, promotion, password and TLS on the link
- **Raft in a deterministic simulator**: a seeded network that drops, duplicates, delays and partitions messages and
  crashes nodes. After every simulated tick the tests check the Raft invariants (election safety, log matching, leader
  completeness, state-machine safety). Raft faults injected on purpose (`RaftBugInjectionTest` and scripted node
  tests) are caught, which shows these tests can fail.
- **Linearizability**: a Wing-Gong/Lowe checker run on client histories recorded under crashes, partitions, message loss
  and duplication. The correct servers passed in all 126 runs; two deliberately broken servers (stale reads from a
  deposed leader, acknowledging before applying) were caught in 28 of 60 and 30 of 30 runs.
- **Real processes**: a test that kills real server leaders on real disks and checks the recorded history. Limits: with
  check-quorum on, the stale-read bug is mostly masked in real time (a cut-off leader steps down quickly), while the
  simulator still catches it; see docs/RAFT.md.
- **Real network partitions**: five real servers with the peer links cut in several shapes (the leader alone, the leader
  plus one follower, random cuts, a one-way cut) while four clients, one of them talking only to the cut-off leader,
  record every call; the checker found every healthy-setting history linearizable and caught a switched-on stale-read
  mistake (docs/RAFT.md). The partitions are made by dropping messages inside the servers, not at the network layer.
- Buffered-read tests: a concurrent recording test (everything reported as recorded is delivered exactly once, in order),
  identical behaviour to exact LRU with one thread over random sequences, and an 8-thread stress test; six deliberate bugs
  in the buffer code were each caught by a failing test
- Metrics tests compare every counter and gauge with what a real client or a real three-server group actually did.

The claim is **tested with randomized fault injection against stated invariants**. It is not a formal proof, and the
cluster has not been tested on separate machines or under real network faults beyond the partitions and kills described.

## Known limitations
**Single server**
- One lock guards each cache. A hit on anything other than the most recent entry reorders the list and takes the write
  lock, so read scalability is limited: this is the price of strict LRU. In the benchmarks, 4-thread throughput was lower
  than single-thread throughput (docs/BENCHMARKS.md). The opt-in buffered-reads mode removes the exclusive lock from hits
  and raised 2-to-4-thread throughput by 1.1x to 1.6x, but with approximate recency, no gain on one thread, and a hit-ratio cost
  that has not been measured (docs/READ_BUFFER.md). `ShardedLRUCache` improves 4-thread throughput by 1.2x to 2.8x
  over the single-lock cache on the test machine (2 cores) but does not exceed its own single-thread speed there.
- Cleanup removes all expired entries under the write lock, so a large batch expiring at once briefly blocks writers on
  that shard. The default server uses one thread per connection (an opt-in event-loop mode, `--io nio`, is described in docs/NIO.md) and has no idle timeout once authenticated; keys and values are
  limited to 1 MiB each and 8 MiB per command.
- Persistence is a single append-only log that serialises writes while on and does not log evictions (docs/PERSISTENCE.md).
- Security is basic: one shared password (no users or permissions), no limit on guesses across connections, no client
  certificates, no certificate reloading (docs/SECURITY.md).
- Primary-replica replication is asynchronous: an acknowledged write can be lost if the primary fails before a replica
  has it, replicas can serve stale data, evictions are not replicated, and promotion is manual (`REPLICAOF NO ONE`).

**Replicated cluster (docs/RAFT.md)**
- Not formally verified or model-checked.
- TLS for this mode is optional and off by default; all servers share one certificate in the documented setup, there is
  no certificate reloading or revocation, the metrics endpoint has no TLS, and the cost of TLS is not measured.
- By default reads go through the log, so they cost as much as writes. `--read-mode read-index` answers them from the
  leader after a heartbeat round, with no log write (docs/READ_INDEX.md); it is much faster for GETs only with fsync on and few clients, and only the
  leader serves reads. There is no lease optimisation.
- Group commit batches only requests that are already waiting (there is no deliberate delay), so a single client still
  pays one sync per write (measured: no gain with one client).
- A snapshot is sent in chunks (1 MiB by default, one in flight per follower), but it is still built and held in memory on both
  ends and limited to 128 MiB; a larger cache is not snapshotted and its log keeps growing (counted by
  `districache_raft_snapshots_skipped`). The speed of chunked transfer is not measured. A follower that is only slightly
  behind when a snapshot is taken is also sent the whole snapshot rather than the few entries it misses. See docs/SNAPSHOTS.md.
- The chunked InstallSnapshot is a new wire format: servers of an older build cannot be mixed with it.
- The group is fixed: servers cannot be added or removed while it runs. There is no data migration.
- Pre-vote is opt-in and must be set the same on every server (a mixed group is unsupported). In one of two Docker runs
  with pre-vote the surviving servers did not elect a leader for over 60 seconds after the leader was killed, and I do not
  know why; it did not reproduce in my Linux sandbox (docs/RAFT.md, docs/DOCKER.md).
- The Docker Compose trial ran only the three servers and Prometheus (Grafana and its dashboard were never started), on a
  small VM, one run per setting. With the default election timeouts the two surviving servers kept holding elections
  under write load; the group is not tuned for a machine that small.
- Tested on one machine only. Failover time and throughput on separate machines or a real network are unmeasured (procedure and tool: docs/MULTI_MACHINE.md).

**Metrics**
- Latency is server-side processing time and percentiles are bucket-edge estimates. Evictions are not counted.
  The overhead of recording has not been measured. The output has not been scraped by a real Prometheus server.

## Roadmap
- Done: Redis-protocol server, Java client, consistent-hash routing, append-only-log persistence, password authentication,
  TLS, asynchronous primary-replica replication
- Done: Raft core with a deterministic simulator and fault-injection tests; durable Raft storage; the cache as a
  replicated state machine with exactly-once client retries
- Done: linearizability checker on recorded histories, in the simulator and against real killed processes
- Done: a TCP runtime so the replicated cache runs as separate server processes, with the kill-the-leader demo and a
  measured benchmark
- Done: Prometheus metrics for both server modes
- Done: group commit for the Raft log, measured before and after (docs/GROUP_COMMIT.md)
- Done: snapshots and log compaction with InstallSnapshot for lagging servers, measured (docs/SNAPSHOTS.md)
- Docker Compose files for a three-server cluster with Prometheus and Grafana (docs/DOCKER.md): the servers and Prometheus were run in a reduced trial (see below); Grafana and its dashboard were never started.
- JCStress concurrency tests for the cache classes (docs/JCSTRESS.md): all 6 tests ran in `-m quick` on a 2-CPU Windows laptop: 84/84 jobs passed, 0 failed, 0 errors (short run, no CPU pinning; a pass is not a proof).
- Done: project moved to Java 21 (the full suite passed on JDK 21 in my environment; the CI workflow still has to be switched to 21)
- Done: the outgoing queue to each peer is limited by bytes as well as by message count (a dead follower used to make the leader queue without a practical limit; docs/RAFT.md)
- Done: snapshots encoded and written off the Raft thread (leadership kept during an 800 ms snapshot in a test; freeze time of 1,000,000 entries 78 ms on one Linux machine)
- Done: chunked snapshot transfer (1 MiB chunks, acknowledged one at a time; tested including a 42 MB state, above the old 32 MiB limit)
- Done: opt-in buffered reads with a before/after JMH comparison (docs/READ_BUFFER.md); not yet exposed as a server flag
- Done: opt-in event-loop server (`--io nio`, no TLS or replication): same replies byte for byte as the blocking server on 35 test inputs; in my Linux sandbox 8,000 idle connections cost 0 extra threads and 46 MiB instead of 8,000 threads and 577 MiB, throughput was higher at 16-256 connections but p99 latency was worse at 64; on the Windows laptop 2,000 idle connections cost 0 extra threads and 11 MiB instead of 1,999 threads and 178 MiB, and throughput showed no gain (17.6k against 19.0k requests/s, one run each) (docs/NIO.md)
- Done: opt-in Raft pre-vote (`--pre-vote`, docs/RAFT.md): in the simulator a node that cannot hear the leader deposes it without pre-vote and does not with it; 39 tests, two hand-made breakages caught, real-socket tests; full suite 669 tests, 0 failures on the Windows laptop (one run); election-delay cost not measured
- Done (one run each, one 2-CPU laptop): a reduced Docker Compose trial, three servers plus Prometheus in a 1.8 GiB Docker VM (docs/DOCKER.md): 35 to 48 MiB per server idle; with all three up, about 1,100 writes per 60 s acknowledged and none lost; killing the leader under load caused 16 s stalls with the default timings and 2.9 s with longer ones. One pre-vote run did not elect a new leader within 60 s and the cause is not known
- Done: real-server network-partition tests with recorded histories checked for linearizability (5 servers, leader cut off alone or with one follower, random cuts, one-way cut; docs/RAFT.md); a switched-on stale-read mistake is caught; full suite 669 tests, 0 failures on the Windows laptop (one run)
- Done: opt-in TLS for the replicated mode (docs/SECURITY.md); cost not measured
- Done: opt-in read-index reads (`--read-mode read-index`), linearizability-checked and measured (docs/READ_INDEX.md): a large GET gain with fsync on and few clients, none shown otherwise
- Done (one 2-CPU, 4 GB Windows laptop): GC pauses under G1, Parallel and ZGC and snapshot-taking time by cache size (docs/GC_PAUSES.md). The first runs were probably distorted by memory shortage; with a 1 GiB heap and 500,000 entries the worst stall of any collector was 0.5 s and ZGC stop-the-world pauses were under 2 ms. Not repeated, no larger machine tried. Before snapshots moved to the background, taking one of 500,000 entries took 0.86 s on that laptop, longer than the default election timeout, and a test showed the leader losing leadership; now only the state-freezing step runs on the Raft thread: 6.2 ms median (worst 6.7) for 100,000 entries and 22.9 ms median (worst 32.1) for 500,000 on that laptop, with encoding (0.88 s median at 500,000) done in the background. In a 3-server test there with an 800 ms snapshot the leader kept term 1 and the slowest write was 19 ms. Freeze time for larger states was not measured there. Tool written but not yet run for results: `RemoteProbe` for separate machines (docs/MULTI_MACHINE.md, results table empty).
- Done: leadership transfer (`RemoteProbe transfer --to ID`, docs/RAFT.md): the leader catches the target up, then makes it start an election; in the simulator and on real servers the target led in one election, random handovers mixed into the fault-injection and linearizability runs found no violation, 3 hand-made breakages are caught; handover took 10 to 20 ms on loopback in my Linux sandbox and 15 to 32 ms on the Windows laptop (6 handovers under a writer, 0 writes failed); full suite 689 tests, 0 failures on the Windows laptop (one run)
- Done (docs/MEMBERSHIP.md): membership changes, one server at a time: add a server (it catches up as a non-voter first), remove a follower or the leader, with `--membership`, `--join` and `RemoteProbe add-server|remove-server|members`. Simulator: 25 tests incl. 60-seed fault runs with 662 changes and 31,220 linearizable operations, 4 hand-made breakages caught; the disk chaos test found one liveness bug (fixed). Real servers on localhost: 11 tests, a 4th server holding 100 entries voted 79 to 100 ms after the request, a leader removing itself handed over in 11 to 12 ms, 0 of 338 to 976 writes failed while servers were added and removed under a writer, and the real-socket tests found a second bug the simulator could not (a removal by the leader never committed; fixed). Run once by hand as 4 JVM processes. Windows laptop (one run): 725 tests, 0 failures; there a 4th server holding 100 entries voted after 56 ms, a leader removing itself was replaced after 173 ms, and 1,444 writes under membership changes had 0 failures; sandbox: 625 tests, 0 failures
- Not started (ideas, in the order I would do them): several Raft groups behind the consistent-hash client, a better eviction policy measured by hit
  ratio, a run on separate machines (docs/MULTI_MACHINE.md), measuring the hit-ratio cost of buffered reads
- Dropped: a separate failover monitor process (Raft elects its own leader) and data migration on membership changes
