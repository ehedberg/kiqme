# Sidekiq scheduled job and retry promotion

How long does one Sidekiq scheduler take to move 100 due jobs into a ready
queue as the number of future jobs grows?

## Median milliseconds to promote 100 jobs

Lower is faster. Each cell is the median of three runs.

| Set | Jobs | kiqme memory | Redis memory | kiqme redb | Redis AOF always |
|---|---:|---:|---:|---:|---:|
| schedule | 1,000 | 26.9 | 29.5 | 336.7 | 409.5 |
| schedule | 10,000 | 24.9 | 29.2 | 340.4 | 434.9 |
| schedule | 100,000 | 25.8 | 26.9 | 363.4 | 379.1 |
| retry | 1,000 | 30.3 | 31.0 | 343.5 | 405.2 |
| retry | 10,000 | 25.7 | 29.7 | 365.7 | 392.1 |
| retry | 100,000 | 24.7 | 30.9 | 352.0 | 395.3 |

At 100k, the indexed build promoted scheduled jobs about 193× faster in
memory and 94× faster with redb than the baseline. Retry promotion improved
by about 224× and 118× respectively. All [72 indexed trials](promotion-indexed-results.jsonl)
passed. Redis was rerun alongside kiqme. Small differences between servers
should be treated cautiously given only three observations per cell.

The additional in-memory tree makes the next due member available without
sorting. Persistent writes now track individual members. The measurements
cover both changes together and do not separate their contributions.

## Baseline milliseconds to promote 100 jobs before indexing

Lower is faster. Each cell is the median of three runs.

| Set | Jobs | kiqme memory | Redis memory | kiqme redb | Redis AOF always |
|---|---:|---:|---:|---:|---:|
| schedule | 1,000 | 35.5 | 29.7 | 521.1 | 407.7 |
| schedule | 10,000 | 268.0 | 27.4 | 3,771.2 | 425.0 |
| schedule | 100,000 | 4,977.4 | 18.6 | 34,167.9 | 366.0 |
| retry | 1,000 | 39.9 | 31.4 | 520.8 | 436.9 |
| retry | 10,000 | 307.6 | 30.3 | 4,298.1 | 393.2 |
| retry | 100,000 | 5,533.8 | 18.3 | 41,542.3 | 376.5 |

All 72 trials passed the checks. At 100,000 jobs, kiqme took roughly
268–302 times as long in memory and 93–110 times as long with persistence.
The original gap was consistent with sorting the full set
for each lookup and [cloning and comparing collections](storage.md) on
persistent writes. This benchmark does not isolate their individual costs.

## Method

Each trial starts a fresh server and Ruby process on loopback. An empty poll
loads the scheduler script. Batched ZADDs then seed one sorted set with
1,000, 10,000 or 100,000 distinct jobs. The first 100 are overdue and all
others have scores in 2100. Retry payloads also carry failure timestamps,
a retry count, an exception class and a message.

Time one call to Sidekiq's `Scheduled::Enq#enqueue_jobs` with a monotonic
clock. This includes the atomic script for each pop, Ruby JSON processing,
the client push and the final poll that finds no due job. Setup and checks
are outside the timer. Verify the remaining sorted-set count, queue length
and every promoted JID in order. No workers consume the queue.

This measures a fixed batch at each starting cardinality. Multiplying these
times by the number of batches would overstate full drain time if promotion
speeds up as the set shrinks. The benchmark does not measure mixed traffic,
memory use or job execution.

## Reproduce

Run from the kiqme root with redis-server on PATH and the sibling Sidekiq
checkout and dependencies installed. Keep target on disk for fsync measurements.

```sh
cargo build --release
RBENV_VERSION=4.0.7 rbenv exec ruby -I../sidekiq/lib examples/benchmark_promotions.rb > target/promotion-results.jsonl
```

The [runner](../examples/benchmark_promotions.rb) runs three sequential
passes in fixed order. Each server uses a temporary directory under target.
Redis has snapshots and automatic AOF rewrites disabled. Compare memory-only
modes together and redb immediate commits with Redis AOF `appendfsync always`.
Disk latency affects both persistent results.

The [baseline](promotion-results.jsonl) used kiqme 361b500. Both runs used release builds,
Redis 8.12.2, Sidekiq 8.1.9 (9256a7d9), Ruby 4.0.7 and Linux on an AMD
Ryzen 7 PRO 6850U with ext4. These are local measurements without CPU isolation.
