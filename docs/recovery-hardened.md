# Cutover after recovery fixes

The [29 release trials](recovery-hardened.csv) repeated the
[coordinator workloads](recovery-coordinator.csv) in order. Every final
queue length matched the seed plus completed pipelines. The crossover
remained between **12,000 and 13,000 jobs/s** on this host. At 12,000
jobs/s the backlog shrank by about 800 jobs/s. Both 13,000 jobs/s runs
lost ground and had higher tail latency than the earlier runs.

## Sustained traffic

Each trial started with 65,000 jobs. Replay lasted longer than the eight
seconds of arrivals on 64 connections. Net drain is applied minus
acknowledged jobs/s, rounded after subtraction. Latencies are milliseconds.

| Offered/s | Applied/s | Net drain/s | Prior wire p95 / p99 | New wire p95 / p99 | New scheduled p99 |
|---:|---:|---:|---:|---:|---:|
| 8,000 | 13,628 | +5,633 | 5.64 / 7.37 | 5.65 / 7.60 | 7.71 |
| 12,000 | 12,791 | +800 | 6.42 / 8.60 | 6.46 / 8.37 | 15.12 |
| 13,000 | 12,242 | −750 | 6.46 / 8.56 | 7.21 / 9.70 | 79.16 |
| 13,000 | 12,538 | −454 | 6.90 / 8.97 | 7.22 / 9.53 | 68.57 |
| 14,000 | 11,918 | −1,239 | 7.65 / 10.30 | 7.76 / 10.15 | 488.22 |

At 14,000 jobs/s the clients sent 105,322 of 112,000 planned pipelines.
Wire latency excludes time waiting for a client to become available.
Scheduled latency includes that delay for pipelines actually sent.
These sequential runs cannot isolate instrumentation overhead from host
or storage variability.

## Cutover during traffic

These six-second trials used 64 connections. Recovery includes every
pipeline sent before publication. All four crossing groups contained 64
pipelines, so crossing p99 is the maximum.

| Offered/s | Seed | Ready seconds | Recovery sends | Recovery p95 / p99 ms | Crossing p95 / p99 ms |
|---:|---:|---:|---:|---:|---:|
| 8,000 | 2,500 | 0.461 | 3,677 | 6.40 / 13.70 | 17.31 / 18.07 |
| 12,000 | 2,500 | 1.695 | 20,308 | 6.66 / 8.55 | 14.95 / 15.14 |
| 8,000 | 2,500 | 0.497 | 3,969 | 7.16 / 11.50 | 14.13 / 14.49 |
| 8,000 | 12,000 | 2.151 | 17,190 | 5.75 / 7.82 | 16.12 / 16.22 |

With 12,000 seeded jobs, readiness improved from 2.245 to 2.151 seconds
and crossing p99 fell from 18.89 to 16.22 ms. The smaller 8,000 jobs/s
trials had higher crossing p99 than before. At 155 jobs/s both trials
sent only ten pipelines before publication, too few for stable tails.

Use the [same reproduction commands](recovery-coordinator.md#reproduce).
The example times replay with an open primary. It exercises shared commit
timing. Directory sync and journal opening happen before timing begins.
The server process watchdog runs separately from this benchmark.
