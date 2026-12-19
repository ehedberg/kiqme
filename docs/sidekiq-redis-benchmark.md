# Sidekiq protocol throughput: kiqme versus Redis

Measured December 19, 2026 with the same pinned `redis/sidekiq-benchmark` image
against disposable containers. All servers have **128 MiB memory, no swap and
two CPU quota**. All 60 worker trials completed 50,000 jobs with zero reported
errors/timeouts and 50,000 latency samples, and queues were empty after each
four-concurrency run. These are worker-protocol benchmarks, not the Ruby
Sidekiq application or a crash-survival test.

## Drain throughput

Cells are median jobs/second over three observations, not pooled samples or
confidence bounds. Prefill time is excluded by the upstream tool.

| Mode | 10 workers | 50 workers | 100 workers | 200 workers |
| --- | ---: | ---: | ---: | ---: |
| kiqme-memory | 52.3k | 63.2k | 68.8k | 67.1k |
| redis-memory | 41.9k | 44.0k | 44.1k | 42.9k |
| kiqme-redb | 3.4k | 14.3k | 24.8k | 37.3k |
| redis-always | 2.8k | 15.7k | 24.6k | 32.0k |
| redis-everysec | 39.2k | 42.3k | 42.9k | 41.2k |

At 200 workers, kiqme memory mode is **1.56×** Redis without persistence;
kiqme durable mode is **1.16×** Redis AOF `always` in this workload.
Use the full concurrency curve rather than generalizing this one ratio.
Redis `always` is the closest durability-policy comparison to kiqme's Immediate
commits; `everysec` and persistence-disabled results provide different guarantees.
See [Redis persistence policies](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/).

## Job latency at 200 workers

These are medians of each trial's percentiles, in milliseconds. The clock includes
queue waiting after enqueue; it is **not** BRPOP request latency. The benchmark
prefills all jobs before starting the drain, so these numbers depend heavily on
queue depth and prefill speed as well as drain throughput.

| Mode | p50, ms | p99, ms |
| --- | ---: | ---: |
| kiqme-memory | 507 | 742 |
| redis-memory | 712 | 1159 |
| kiqme-redb | 2329 | 3330 |
| redis-always | 1630 | 1725 |
| redis-everysec | 778 | 1208 |

## Configuration and limits

- Host: AMD Ryzen 7 PRO 6850U, Linux, local ext4 storage. Each server gets a two-CPU
  quota (not CPU pinning); client runs outside its resource budget on the same
  host, using Docker host networking to the server's published loopback port.
- Redis **8.12.2**; server and benchmark image IDs, exact commands, INFO output,
  verified Redis CONFIG values and Docker limits are retained in the
  [complete results](sidekiq-redis-results.json).
- kiqme uses the final-v2 release image from the startup experiment (Rust source
  at `7f3a741`), 16 MiB redb cache, 512 connection admission, 1 MiB frame limit,
  4096 max args and MALLOC_ARENA_MAX=2. Redis gets the same arena environment;
  it uses jemalloc. Each independent mode/trial has a fresh storage directory.
- One queue, 50,000 jobs per worker count, default six-byte filler plus the
  roughly 200-byte Sidekiq envelope, no warmup, three passes. Mode order rotates
  and reverses across passes; concurrency order remains 10/50/100/200.
- Redis memory mode disables AOF and RDB snapshots. AOF modes use `appendonly yes`
  and the indicated `appendfsync` policy. Snapshots and automatic AOF rewrites
  are disabled to isolate the worker workload; this is not a deployment recommendation.
- No unrelated containers were running at launch. No builds/tests were launched
  concurrently. Hardware/OS caches remain warm; host activity, CPU scheduling,
  short trial duration and lack of warmup limit extrapolation. All payloads fit
  Redis's RAM budget here. This does not test the 10 GiB-on-128 MiB capacity goal,
  large payloads, multiqueue contention, pagination, scheduled jobs or sustained
  operation through AOF rewrites.
- The tool uses Rust workers implementing Sidekiq queue mechanics and omits some
  Ruby Sidekiq metrics housekeeping. Keep Ruby compatibility tests and the
  separate full-payload crash/recovery verifier.

## Reproduce

Build the kiqme image first using `ci/Dockerfile.memory`, then run:

```sh
cargo build --release --locked
docker build -f ci/Dockerfile.memory -t kiqme-startup:final-v2 .
python3 ci/benchmark_sidekiq.py \
  --kiqme-image kiqme-startup:final-v2 --redis-image redis:8 \
  --benchmark-image redis/sidekiq-benchmark \
  --trials 3 --jobs 50000 --workers 10,50,100,200 \
  --output-dir target/sidekiq-redis-new
```

The harness resolves image IDs before testing, creates only private named
containers/directories and removes its containers on success or failure. It
refuses existing output directories, saves results after each mode, verifies
limits, job/error counts and queue exhaustion, and retains server/tool logs and
storage under the output directory. Original raw reports are in
`target/sidekiq-redis-matched-v2/`; an interrupted setup attempt in
`target/sidekiq-redis-matched/` is excluded from every table.
