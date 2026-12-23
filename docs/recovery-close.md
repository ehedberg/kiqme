# Closing the journal on the recovery thread

All [29 trials](recovery-close.csv) passed their final queue length checks.
The release example repeated the [df295f8 workloads](recovery-validated.csv)
in order. Replay still cleared a backlog at 12,000 jobs/s. At 13,000 jobs/s
it barely kept up once and lost ground on the repeat.

## Cutover during traffic

Each trial ran for six seconds with 64 clients. Recovery includes pipelines
sent before publication. Crossing pipelines finished at or after publication.
With 55–64 crossings, crossing p99 is the maximum. Latencies are milliseconds.

| Offered/s | Seed | Ready (s) | Recovery sends | Recovery p95 / p99 | Crossings | Crossing p95 / p99 | Prior crossing p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 8,000 | 2,500 | 0.470 | 3,731 | 7.46 / 13.80 | 64 | 18.43 / 19.30 | 11.83 |
| 12,000 | 2,500 | 1.964 | 23,522 | 6.90 / 9.71 | 64 | 14.61 / 14.71 | 17.26 |
| 8,000 | 2,500 | 0.527 | 4,214 | 8.61 / 11.54 | 55 | 13.81 / 14.02 | 12.08 |
| 8,000 | 12,000 | 2.087 | 16,683 | 5.80 / 8.67 | 64 | 14.49 / 14.86 | 13.95 |

At 8,000 jobs/s with 12,000 jobs queued, readiness moved from 2.084 to
2.087 seconds and recovery p99 fell from 9.69 to 8.67 ms. Crossing p99
rose in three of four trials. These results show no consistent improvement
in crossing latency. The single-worker regression test separately verifies
that a queued pipeline can complete while journal close is paused.

## Sustained replay

Each trial started with 65,000 jobs and 64 clients. Replay remained active
through eight seconds of arrivals. Net drain is the difference between
applied and acknowledged rates, rounded to whole jobs/s.

| Offered/s | Applied/s | Net drain/s | Prior wire p95 / p99 ms | New wire p95 / p99 ms | Scheduled p99 ms |
|---:|---:|---:|---:|---:|---:|
| 8,000 | 13,608 | +5,611 | 5.69 / 7.48 | 5.63 / 7.37 | 7.65 |
| 12,000 | 12,925 | +931 | 6.31 / 8.30 | 6.50 / 8.63 | 16.92 |
| 13,000 | 13,011 | +19 | 6.80 / 9.07 | 6.54 / 8.58 | 17.92 |
| 13,000 | 12,754 | −238 | 6.77 / 8.88 | 7.02 / 9.15 | 44.54 |
| 14,000 | 12,251 | −1,098 | 7.66 / 10.12 | 7.73 / 10.16 | 388.29 |

At 14,000 jobs/s the clients sent 106,856 of 112,000 planned pipelines.
Scheduled latency includes client delay for the pipelines actually sent.
At 155 jobs/s, replay cleared 600 jobs in 65 and 56 ms. Only one pipeline
crossed publication in each run.

Use the [same reproduction commands](recovery-coordinator.md#reproduce).
Readiness measures publication. Journal close follows publication and runs
on the blocking recovery thread. The benchmark excludes database opening.
