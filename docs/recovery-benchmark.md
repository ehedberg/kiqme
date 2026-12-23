# Enqueue latency and recovery throughput before batching

These are historical results. See the [batched implementation and current measurements](recovery-batched.md).

On this host the backlog consistently shrank at **150 jobs/s**, grew at
**160 jobs/s**, and moved in both directions at **155 jobs/s**. At 155 the
two 12-second runs retired 21 more and 36 fewer jobs than arrived. A short
p99 does not establish that recovery will finish.

| Offered jobs/s | Applied jobs/s | Net drain jobs/s | Enqueue p95 ms | Enqueue p99 ms |
|---:|---:|---:|---:|---:|
| 100 | 164.3 | +64.3 | 6.30 | 6.93 |
| 125 | 161.3 | +36.3 | 6.09 | 7.21 |
| 150 | 153.3–157.2 | +3.3 to +7.2 | 6.08–6.56 | 6.81–7.70 |
| 155 | 152.0–156.8 | −3.0 to +1.8 | 6.02–6.40 | 6.96–7.60 |
| 160 | 150.7–151.7 | −9.3 to −8.2 | 6.35–6.48 | 7.49–7.59 |
| 170 | 154.2 | −15.8 | 6.12 | 7.32 |
| 175 | 156.8 | −18.2 | 6.26 | 7.59 |
| 200 | 144.5 | −55.5 | 7.21 | 10.58 |
| 250 | 120.0 | −129.7 | 11.38 | 16.95 |
| 300 | 84.0 | −215.7 | 21.09 | 30.78 |

Ranges show trial minima and maxima. The 150 row covers three trials, 155
and 160 cover two each, and other rows are single trials. All table runs
remained in replay throughout the measurement. At 300 jobs/s a separate
3-second pilot with a 3,000-job seed reached 72 applied jobs/s and 30.0/44.9
ms p95/p99. Tail latency varies with conditions. These short runs estimate
the crossover for this workload and hardware only.

At 100 jobs/s a separate run cleared a 300-job seed in **4.84 seconds**
while traffic continued for 10 seconds. The margin at 150 was only 3–7 jobs/s.
For example, at a constant net drain of 5 jobs/s, a 1,000-job backlog takes
200 seconds to clear.

## Controls

| Jobs/s | Normal p95 / p99 ms | Journal only p95 / p99 ms | Replay p95 / p99 ms |
|---:|---:|---:|---:|
| 150 | 4.26 / 4.99 | 4.92 / 6.04 | 6.08–6.56 / 6.81–7.70 |
| 300 | 3.20 / 3.89 | 5.31 / 8.02 | 21.09 / 30.78 |

At 300 jobs/s, adding replay nearly quadrupled journal-only p99. Each
incoming job uses two journal commits. Replaying it adds two primary commits
and two journal cleanup commits. Appends and cleanup share a single redb
writer. Batching those commits is a candidate for a follow-up experiment.

## Method

The [release-mode benchmark](../examples/benchmark_recovery.rs) uses the
production RESP handler, journal, replay loop and redb storage with immediate
durability. Each trial uses new files under `target/` on the same ext4 volume
(Micron MTFDKCD512TFK NVMe, Ryzen 7 PRO 6850U). Clients and server share the
host. There are no consumers. One job is a two-command TCP pipeline, SADD
queues q and LPUSH queue:q with a unique 512-byte JSON job. All jobs use DB 0.

Sixteen persistent loopback clients take turns on a fixed arrival schedule.
Each client waits for both integer replies before its next send. Wire latency
runs from just before the write to receipt of both replies. Nearest-rank p95
and p99 include sends that finish after the window. The CSV also measures
latency from the scheduled send time to reveal client delays. Clients stop
starting requests at the deadline. Compare acknowledgments within the window
to the requested rate to detect saturation.

The benchmark bulk seeds the v1 journal before timing and starts replay into
an empty, open primary alongside new traffic. This isolates replay from the
variable cost of opening and checking a large primary. The published trials used a private LLEN connection at the end of the
window. The current harness samples committed list metadata through
`StoreDiagnostics` under the execution gate and reserves the wire LLEN
check for the published server. This removes a network round trip from
the window boundary. Each list item represents one applied job. The estimated net drain
rate is applied jobs/s minus acknowledged jobs/s. A positive value means the
backlog shrank. Boundary effects include in-flight jobs and the probe's own
latency. The harness lets replay finish after traffic stops and asserts the
final length equals seed jobs plus every successful pipeline.

A replay trial where ready time is shorter than the window includes normal
traffic after cutover. Use it to confirm readiness under load and exclude it
from replay latency comparisons. Journal-only mode postpones replay until
after the window. Normal mode writes directly to the primary. Neither control
includes startup scan I/O.

## Reproduce

Run trials serially on the target storage. The arguments are mode, offered jobs
per second, duration in seconds and initial backlog in jobs.

```sh
cargo build --release --example benchmark_recovery
bench=target/release/examples/benchmark_recovery
"$bench" replay 300 3 3000
for r in 150 100 200 125 175 250 300; do "$bench" replay "$r" 6 800; done
for r in 160 150 170 155 150 160 155; do "$bench" replay "$r" 12 600; done
for r in 150 300; do
  "$bench" normal "$r" 10 0
  "$bench" journal "$r" 10 800
done
"$bench" replay 100 10 300
```

The first 14 fields of each row follow the [original results CSV](recovery-results.csv)
column order. Ready time is measured from replay start, including any time
after the offered load stops. Zero indicates a control.
