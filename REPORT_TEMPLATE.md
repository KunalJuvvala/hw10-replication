# HW10 Report: Replicated Key-Value Store

Name: Kunal Juvvala · Repo: <GitHub URL>

> How to use this template: replace every `<...>` with your own numbers from
> `plots/summary.csv`, paste the PNGs from `plots/`, and rewrite the prose in your
> own words. The "Predicted" lines come from the delays in the code; keep them only
> if your measurements agree, and explain any difference.

## 1. Methodology

### System
- 5 nodes (N = 5), each a Go HTTP server holding an in-memory map of key -> (value, version).
- **Leader-Follower:** node1 is the leader. Only the leader accepts writes. It assigns the
  version (previous version + 1), writes locally, then sends the update to followers one at a
  time, sleeping 200 ms after each send. Each follower sleeps 100 ms before acknowledging.
  The leader replies 201 once W - 1 followers have acknowledged (its own copy counts as 1),
  and keeps updating the remaining followers in the background.
- **Reads:** the node that receives a read uses its own copy plus R - 1 other nodes (each
  sleeps 50 ms), and returns the highest version.
- **Leaderless:** any node can coordinate a write. With no leader to assign versions, the
  version is a timestamp (last writer wins). W = N = 5, R = 1.
- Runs: <locally with Docker Compose on a MacBook Air | on AWS ...>, 5 containers.

### Load generator
- `<workers>` concurrent clients, `<ops>` operations per run, 4 write ratios (1%, 10%, 50%, 90%).
- Writes go to the leader (Leader-Follower) or a random node (Leaderless); reads go to a random node.
- Each operation picks its key from a **Zipf distribution (s = 1.2) over 50 keys**.

### Why reads and writes land on the same key close together in time
With Zipf (s = 1.2) over 50 keys, key `k0` receives about 30% of all operations and the
top 5 keys about 62%. If the cluster handles T operations per second, key k0 is touched
roughly every 1 / (0.30 x T) seconds. At T = <your throughput> ops/s that is about <...> ms,
which is shorter than the replication window (up to 1.2 s for a W = 5 write). So a read of a
hot key very often arrives while a write to that same key is still being replicated. A uniform
choice over many keys would spread operations thin, and the gap between a write and the next
read of the same key would be much longer than the window, so stale reads would rarely appear.
The third graph in every figure (time between reading and writing the same key) shows the
measured gaps: median <...> ms.

### How staleness is measured
The client tracks, per key, the highest version it has seen: from acknowledged writes and
from earlier reads. A read served by a non-primary node (a follower, or a node other than the
last write's coordinator) is **stale** if it returns an older version than one the client had
already seen before issuing the read. A second column, `stale_acked`, counts only reads older
than an acknowledged write.

## 2. Results

### Leader-Follower W=5, R=1
![](plots/lf_W5R1_writes0.01.png) ... (one figure per write ratio)

### Leader-Follower W=1, R=5
...

### Leader-Follower W=3, R=3
...

### Leaderless W=5, R=1
...

### Summary
![](plots/summary_p99.png)

| Config | Writes | Read p50 / p99 (ms) | Write p50 / p99 (ms) | Stale reads (stale_acked) |
|---|---|---|---|---|
| <paste from plots/summary.csv> | | | | |

## 3. Discussion

### Latency follows from the replication path
Predicted from the delays: a W = 5 write waits for 4 followers in sequence, each costing
100 ms (follower) + 200 ms (leader sleep), so about 1,200 ms. W = 3 waits for 2 followers,
about 600 ms. W = 1 returns after the local write, a few ms. R = 1 reads are local (about 1 ms);
R = 3 and R = 5 query peers in parallel, so about 50 ms either way.
Measured: <compare and explain gaps, e.g. Docker networking, queueing at the leader, the tail>.

### Which Leader-Follower config does best at each ratio
Mean latency per operation is roughly `w x write_latency + (1 - w) x read_latency`:
- W5R1: `1200w + 1(1 - w)`; W1R5: `1w + 50(1 - w)`; W3R3: `600w + 50(1 - w)`.
- W5R1 beats W1R5 only while `w < about 4%`. So W5R1 should win at 1% writes, and W1R5 at
  10%, 50% and 90%. W3R3 is never the fastest, but it is the only one that survives node
  failures on both paths (a W = 1 write is lost if the leader dies before replicating; a
  W = 5 write blocks if any node is down).
- Measured: <does your data agree? where does the crossover happen?>

### Consistency
- `stale_acked` should be about 0 in every config: W5R1 and Leaderless update every node before
  acknowledging, and W1R5 and W3R3 have R + W > N, so every read quorum overlaps every write
  quorum. Measured: <...>.
- `stale` (older than something already seen) shows the inconsistency window: with R = 1,
  a read at the leader (or coordinator) can already see a write that is still in flight, while
  a follower read moments later returns the old version. Measured: <...>; it grows with the
  write ratio because more keys have a write in flight.
- In this implementation every follower's peer list starts with the leader, so R = 3 and
  R = 5 reads always include the leader. That is why quorum configs show <~0> stale reads.

### Long tail
<Where is the tail in each graph and why: e.g. writes queue behind other writes at the leader,
background replication goroutines compete for the same followers, Docker on one laptop.>

### Which database for which application
- **Leader-Follower W5R1:** read-heavy data that must be consistent and is rarely written
  (product catalog, configuration, feature flags). Fast reads anywhere; slow writes.
- **Leader-Follower W1R5:** write-heavy data where write latency matters and occasional loss
  of the newest write is acceptable (metrics, logs, telemetry, activity feeds).
- **Leader-Follower W3R3:** balanced workloads that need consistency and fault tolerance
  (user profiles, orders, shopping carts).
- **Leaderless:** writes must be accepted by any node, with no leader bottleneck or failover
  (multi-region, always-writable systems such as Dynamo-style carts). The cost is conflict
  resolution: last-writer-wins on timestamps depends on clocks, and Lamport showed physical
  clocks drift, so concurrent writes can be silently overwritten.

## 4. TurboQuant and scalability (Part I)
<Your own writeup. Points to connect:>
- The bottleneck moved: for long contexts, the KV cache (not the model weights) dominates GPU
  memory, like a cache whose size grows with load.
- Compression shrinks the working set, so more users or longer contexts fit per GPU:
  scale-up efficiency before scale-out.
- Memory bandwidth, not compute, limits attention at long contexts; moving fewer bytes is the
  speedup (same idea as MapReduce's locality: avoid moving data).
- Data-oblivious, no training or calibration: no per-dataset coordination, works "online" on
  each vector, like stateless workers.
- Overhead matters: earlier quantizers stored per-block constants that ate 1-2 bits per value;
  TurboQuant removes that metadata overhead (compare protocol/metadata overhead in our systems).
- Tradeoff: accuracy vs memory, measured with benchmarks, like our latency vs consistency tradeoff.

## 5. AI usage
The initial code, tests, scripts and this template were generated with Claude. I reviewed,
ran and modified them; all numbers come from my own runs. <List anything else.>
