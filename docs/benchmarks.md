# Benchmarking kiqme

## Results

- [Scheduled job and retry promotion against Redis](promotion-benchmark.md)
- [Sidekiq throughput and latency against Redis](sidekiq-redis-benchmark.md)
- [List operations against Redis](redis-lists-benchmark.md)
- [Queue capacity under a 128 MiB limit](memory-capacity.md)
- [Startup time and cache tuning](startup-benchmark.md)

## Regular throughput benchmarks

Use [redis-performance/sidekiq-benchmark](https://github.com/redis-performance/sidekiq-benchmark)
for Sidekiq queue throughput and latency at multiple worker counts. Start a
**disposable** release server in one terminal (omit `--data` for memory mode):

```sh
cargo build --release --locked
./target/release/kiqme --bind 127.0.0.1:6380 \
  --data /tmp/kiqme-benchmark-unique.redb --max-connections 512
```

Use a fresh database path for each independent run. In another terminal:

```sh
docker run --rm --network host redis/sidekiq-benchmark \
  --url redis://127.0.0.1:6380/0 --tag kiqme-persistent
# Short compatibility/performance smoke:
docker run --rm --network host redis/sidekiq-benchmark \
  --url redis://127.0.0.1:6380/0 --tag kiqme-persistent \
  --workers 10,50,100,200 --jobs 50000
```

Host networking here assumes Linux. Raise connection admission for the 200-worker
trial; the regular default is 128. These commands use the regular performance
profile, **not** the eight-connection 128 MiB capacity-test profile. Record the
benchmark image ID/digest, server revision, worker counts, payload size, machine
and resource limits; pin the image for matched comparisons. Use explicit tags
because automatic labels come from the Redis-compatible INFO version.

The benchmark pre-fills queues and drains them with BRPOP. Its jobs/s measures
the worker drain phase; prefill time is excluded. Its job latency
includes queue waiting; it is not per-command push/pop latency. Its Rust workers
exercise queue mechanics and omit some Ruby Sidekiq metrics housekeeping. Keep
the Ruby compatibility suite and separate SIGKILL/capacity verification. Compare
Redis memory-only and persistence modes separately, with durability settings
stated alongside results. A [50,000-job smoke in both storage modes](sidekiq-benchmark-smoke.json)
completed all four worker counts without errors; it is not an isolated baseline.
The [matched Redis comparison](sidekiq-redis-benchmark.md) repeats this workload
with the same 128 MiB/no-swap/two-CPU limits across both servers and persistence policies.
