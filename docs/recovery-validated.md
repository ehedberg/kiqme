# Cutover after journal validation and exclusive recovery ownership

All [29 release trials](recovery-validated.csv) passed the final queue length
check. The [previous workloads](recovery-hardened.csv) ran in the same order.
The observed crossover stayed between **12,000 and 13,000 jobs/s**.
Both runs at 13,000 jobs/s fell behind.

## Sustained replay

Each trial started with 65,000 jobs, 64 clients and eight seconds of traffic.
Net drain is applied minus acknowledged jobs/s before rounding. Replay
remained active throughout. Latencies are milliseconds.

| Offered/s | Applied/s | Net drain/s | Previous p95 / p99 | New p95 / p99 | Scheduled p99 |
|---:|---:|---:|---:|---:|---:|
| 8,000 | 13,631 | +5,633 | 5.65 / 7.60 | 5.69 / 7.48 | 7.75 |
| 12,000 | 12,962 | +968 | 6.46 / 8.37 | 6.31 / 8.30 | 14.05 |
| 13,000 | 12,674 | −317 | 7.21 / 9.70 | 6.80 / 9.07 | 29.85 |
| 13,000 | 12,800 | −192 | 7.22 / 9.53 | 6.77 / 8.88 | 41.81 |
| 14,000 | 12,202 | −1,203 | 7.76 / 10.15 | 7.66 / 10.12 | 368.29 |

At 14,000 jobs/s, clients sent 107,305 of 112,000 planned pipelines.
Scheduled p99 includes client delays for those actually sent. The lower
wire p99s in this run do not establish a speedup across hosts or storage.

## Cutover during traffic

These trials used 64 connections and six seconds of arrivals. Recovery
includes all sends before publication. Crossing pipelines finished at or
after publication. Crossing p99 is the maximum for each of these samples.

| Offered/s | Seed | Ready (s) | Recovery sends | Recovery p95 / p99 ms | Crossing count | Crossing p95 / p99 ms |
|---:|---:|---:|---:|---:|---:|---:|
| 8,000 | 2,500 | 0.509 | 4,072 | 7.47 / 10.26 | 51 | 11.60 / 11.83 |
| 12,000 | 2,500 | 2.107 | 25,219 | 6.87 / 9.47 | 64 | 17.06 / 17.26 |
| 8,000 | 2,500 | 0.525 | 4,200 | 8.45 / 11.04 | 48 | 11.92 / 12.08 |
| 8,000 | 12,000 | 2.084 | 16,671 | 5.81 / 9.69 | 62 | 13.60 / 13.95 |

At 8,000 jobs/s with 12,000 seeded jobs, readiness moved from 2.151 to
2.084 seconds. Recovery p99 rose from 7.82 to 9.69 ms while crossing p99
fell from 16.22 to 13.95 ms. With 600 jobs at 155 jobs/s readiness took
70 and 63 ms. Only 11 and 10 pipelines began during recovery.

Use the [coordinator reproduction commands](recovery-coordinator.md#reproduce).
Timing includes cursor validation and replay. Both databases are already
open, so these trials exclude discovery, journal integrity checks and any
temporary copy required to validate a dirty journal.
