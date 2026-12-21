# Direct-list prototype versus Redis · December 19, 2026

These measurements use the saved earlier binary with a 1 GiB page cache. The
later [capacity profile](memory-capacity.md) defaults to 16 MiB and smaller writer
budgets; its performance has not been inferred from these historical timings.

This compares the saved direct-list prototype binary with the actual local
Redis server. These are measured workloads, not projected Redis performance.
The kiqme code/binary is unchanged from the [prototype experiment](direct-lists-benchmark.md).
The same workload is rerun against both servers in this comparison.

With the closest durability policy (Redis AOF `always`), single-write medians
are competitive: kiqme LPUSH/RPOP **1.501 / 1.678 ms**, Redis **1.813 / 1.796 ms**.
Redis is **2.52× / 1.39× faster** at pipeline-64 LPUSH/RPOP and about **395× faster**
for a middle 50-job page (**0.286 versus 112.921 ms**). kiqme's RPOP p99 is also
higher (**2.872 versus 2.194 ms**), despite its lower median in this sample.

Redis AOF `always` uses **550 MiB loaded RSS** versus kiqme's **598 MiB**; after the
mixed workload this is **549 versus 906 MiB** as redb's cache grows. Warm AOF
restart is **1.77 s** versus kiqme's **2.43 s**, under the controlled setup below.
The prototype's memory win over the previous kiqme design is not a memory win over
Redis with these cache settings. Redis everysec/no-persistence writes are much
faster (roughly **0.08 ms**), with different durability guarantees.

The two memory-only modes are in the same general latency/throughput range here.
The one-client, Python-driven pipeline measurement does not establish maximum
server capacity or a general memory-mode throughput ranking. Multi-client load,
cache budgets, cold reads and datasets beyond RAM remain separate experiments.

## Method and durability

Machine: AMD Ryzen 7 PRO 6850U, 16 logical CPUs, Linux 6.12.122, ext4.
Rust 1.100.1 / redb 5.0.1; Redis 8.12.2 with jemalloc 5.3.0. kiqme binary SHA-256:
`1fc74934d6e8d12d77244b792638f3b65ab09cf822f5969734569450a225c209`.

One million identical opaque 512-byte jobs, one client, RESP2, loopback TCP.
Three trials per configuration, with execution order changed across rounds;
no compilation or test workloads run concurrently. Each trial uses a new owned
server and fresh storage. All command responses, lengths and payloads are checked.
Only these owned processes are stopped; existing Redis services are untouched.

The shared [workload harness](../ci/benchmark_lists.py) seeds via 256-element
RPUSH requests, then records 1,000 alternating single LPUSH/RPOP pairs after 20
warmup pairs. It also runs 256 batches of 64 LPUSH commands followed by 64 RPOP
commands, retaining queue depth (16,384 requests per command). Pagination consists
of 30 LRANGE requests for 50 jobs each at the head, middle and tail. Tables use
medians of per-trial statistics; they are not pooled samples/confidence intervals.
Pipeline rates include client/network costs, and are not saturation throughput.
These pages measure Redis operations, without Sidekiq/Ruby JSON/rendering costs.

Five modes are measured:

| Mode | Storage policy |
| --- | --- |
| kiqme-redb | Immediate redb durability, success after durable commit |
| redis-always | AOF enabled, appendfsync always |
| redis-everysec | AOF enabled, appendfsync everysec |
| redis-memory | No AOF or RDB snapshots |
| kiqme-memory | No persistence, VecDeque |

Redis `appendfsync always` syncs AOF batches before replies and supports group
commit, making it the closest durable-write comparison here. `everysec` can lose
roughly one second of writes after a disaster; persistence-disabled mode has no
restart durability. These settings have different guarantees, so their write
latencies should not be treated as equivalent services.
[Redis persistence documentation](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
describes these policies.

The Redis runner verifies its actual process ID and CONFIG values before writes.
Snapshots and automatic AOF rewrites are disabled in all Redis runs, avoiding
background fork/rewrite activity during this controlled workload. Lists use the
default packing (`list-max-listpack-size -2`) and compression depth 0; kiqme's
redb cache stays at its default 1 GiB budget. Rewrites are disabled to isolate
operations, not as a deployment recommendation. Redis is not an on-demand disk
list here: it retains its queue in RAM, including with AOF enabled.

Persistent modes restart before timed operations, using warm OS caches and abrupt
process termination. Setup is synchronized with WAITAOF before Redis AOF restarts,
outside timed operation workloads. Redis is SIGKILLed; kiqme receives SIGTERM,
which abruptly terminates the current implementation. Readiness is successful
PING after spawn; Redis polls every 2 ms. AOF recovery replays the fresh,
unrewritten setup log with an initially empty base; RDB snapshots, compacted AOF
bases and production-sized log histories are not compared. Redis everysec warm
restart is not a power-loss test. Memory-only modes have no restart measurement.

RSS is Linux process RSS (including redb cache and allocator overhead), not INFO's
logical payload size or OS-wide page cache. Dataset exceeds neither machine RAM
nor redb cache budget. No cold-cache or sustained multi-client test was run.

## Single-command round-trip latency

Cells show **p50 / p95 / p99 milliseconds**, including client, writer scheduling,
storage and reply delivery.

| Mode | LPUSH, ms | RPOP, ms |
| --- | ---: | ---: |
| kiqme-redb | 1.501 / 2.036 / 2.542 | 1.678 / 2.196 / 2.872 |
| redis-always | 1.813 / 2.259 / 2.541 | 1.796 / 2.047 / 2.194 |
| redis-everysec | 0.078 / 0.163 / 0.272 | 0.079 / 0.141 / 0.272 |
| redis-memory | 0.076 / 0.125 / 0.254 | 0.076 / 0.121 / 0.254 |
| kiqme-memory | 0.068 / 0.093 / 0.162 | 0.069 / 0.095 / 0.176 |

## Pipeline-64 throughput

Batch completion times are not individual-command latencies. Rates are requests
per cumulative batch wall time with a single pipelined client. This is the same
client as the kiqme-to-kiqme report; it must not be compared directly with older
100-client redis-benchmark numbers.

| Mode | LPUSH, req/s | RPOP, req/s |
| --- | ---: | ---: |
| kiqme-redb | 5,301 | 20,638 |
| redis-always | 13,360 | 28,660 |
| redis-everysec | 215,872 | 238,347 |
| redis-memory | 292,602 | 278,333 |
| kiqme-memory | 337,385 | 295,463 |

## Queue pagination

Cells show **p50 / p95 milliseconds** for 50-job pages.

| Mode | Head | Middle | Tail |
| --- | ---: | ---: | ---: |
| kiqme-redb | 0.276 / 0.360 | 112.921 / 115.443 | 0.421 / 0.703 |
| redis-always | 0.183 / 0.253 | 0.286 / 0.462 | 0.121 / 0.188 |
| redis-everysec | 0.119 / 0.150 | 0.216 / 0.329 | 0.119 / 0.167 |
| redis-memory | 0.141 / 0.190 | 0.269 / 0.335 | 0.137 / 0.205 |
| kiqme-memory | 0.125 / 0.200 | 0.127 / 0.180 | 0.131 / 0.222 |

## Memory and warm restart

| Mode | Loaded RSS, MiB | RSS after workload, MiB | Warm restart, ms |
| --- | ---: | ---: | ---: |
| kiqme-redb | 597.9 | 905.8 | 2429.2 |
| redis-always | 550.1 | 549.4 | 1767.2 |
| redis-everysec | 566.1 | 550.5 | 1431.2 |
| redis-memory | 549.5 | 549.6 | — |
| kiqme-memory | 553.7 | 555.9 | — |

Full per-trial summaries/configuration are checked in as
[JSON](redis-lists-results.json). Full request samples are in the ignored local
`target/direct-lists/redis-final/results.json`. The related progress log is
`target/direct-lists/redis-final.log`.

## Reproduce

Requires the saved prototype release binary and a local Redis with the verified
list defaults. All files and servers are disposable. The runner verifies AOF and
list settings and aborts if they differ. Choose a new output directory for each
run; existing result files/data paths are not overwritten.

```sh
python3 ci/benchmark_redis_lists.py \
  --kiqme target/direct-lists/kiqme-prototype \
  --redis /home/linuxbrew/.linuxbrew/bin/redis-server \
  --output-dir target/direct-lists/redis-final
```

The five-mode adapter was first exercised with 1,000 jobs, one trial and reduced
sample counts. The complete million-job runs use the default sample counts above
and check AOF/redb recovery lengths before measuring operations. No application
server code changed for this comparison.
