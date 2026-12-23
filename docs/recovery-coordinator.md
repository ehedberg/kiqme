# Enqueue latency across primary publication

The coordinator completed all 27 matched trials and verified the final
queue lengths. At 8,000 jobs/s with 12,000 jobs already queued, recovery
finished in **2.245 seconds** while traffic continued for six seconds.
Recovery p99 was **8.40 ms**. The 64 pipelines spanning publication had
a p99 of **18.89 ms**. The earlier completion-based filter would have
excluded all 64.

## Cutover under load

Each row used 64 connections and six seconds of arrivals. Times are in
milliseconds except for readiness. The crossing group is included in the
recovery group. With 57–64 crossing samples, crossing p99 is the slowest
observed pipeline.

| Offered jobs/s | Seed jobs | Ready (s) | Recovery sends | Recovery p95 / p99 | Crossing count | Crossing p95 / p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 8,000 | 2,500 | 0.534 | 4,274 | 7.16 / 11.06 | 57 | 11.81 / 12.07 |
| 12,000 | 2,500 | 2.095 | 25,106 | 6.66 / 8.70 | 64 | 13.83 / 13.97 |
| 8,000 | 2,500 | 0.598 | 4,787 | 7.15 / 11.19 | 61 | 13.12 / 13.47 |
| 8,000 | 12,000 | 2.245 | 17,955 | 5.80 / 8.40 | 64 | 18.29 / 18.89 |

The 16-client trials at 155 jobs/s cleared 600 jobs in 64 and 70 ms.
Only 10 and 11 pipelines started during those recoveries. Neither had
a request spanning publication, so the larger trials are more informative.

## Sustained replay

With 65,000 initial jobs and eight seconds of arrivals, replay stayed
active throughout the window. These runs measure the rate of catching up
and exclude the final admission pause.

| Offered jobs/s | Acknowledged/s | Applied/s | Net drain/s | Wire p95 / p99 ms | Scheduled p99 ms |
|---:|---:|---:|---:|---:|---:|
| 8,000 | 7,997 | 13,791 | +5,794 | 5.64 / 7.37 | 7.49 |
| 12,000 | 11,991 | 12,961 | +970 | 6.42 / 8.60 | 26.71 |
| 13,000 | 12,992 | 12,999 | +7 | 6.46 / 8.56 | 15.60 |
| 13,000 (repeat) | 12,992 | 12,613 | −379 | 6.90 / 8.97 | 38.58 |
| 14,000 | 13,319 | 11,971 | −1,348 | 7.65 / 10.30 | 401.62 |

The last two rows are follow-ups to the 27 matched trials. At 13,000 jobs/s
the first run gained only about seven jobs/s, within one batch at the window
boundary. The repeat fell behind. At 14,000 jobs/s clients also fell behind
schedule, sending 106,613 of 112,000 planned pipelines. Treat 12,000–13,000
jobs/s as an approximate crossover on this host.

## How to read the measurements

The [release benchmark](../examples/benchmark_recovery.rs) reused the
[27 previous workloads](recovery-cutover.csv), in order, with 16 or 64
loopback connections. A job is one pipeline containing SADD and LPUSH with
a unique 512-byte payload. Replay begins with a seeded journal and an open
primary. This isolates replay and handoff from checking a large primary.
The [1 GiB crash benchmark](startup-enqueue.md) measures that separate cost.

The coordinator records publication as it makes the primary available.
The old recovery-only percentiles required the acknowledgment to arrive
before publication. This excluded requests waiting on the final batch.
The [new CSV](recovery-coordinator.csv) uses three groups.

- Whole-window wire latency runs from send until both integer replies for
  every pipeline sent. Scheduled latency also includes client-side delay.
- Recovery latency includes every pipeline **sent before publication**,
  even if it finishes afterward. Its count is `replay_sent`.
- Crossing latency is the subset sent before publication and acknowledged
  at or after it. This is the full round trip, including any wait to enter
  the primary. Zero count and zero percentiles mean no such samples.

Percentiles use nearest rank. With fewer than 100 samples, p99 is the
maximum. Each trial checks final LLEN against the seed plus successful
sends after replay finishes. Acknowledged rate counts replies by the end
of the window. Compare that rate with applied jobs/s only if replay was
still active when traffic stopped. A positive difference means the
backlog shrank. No trial measures end-to-end Rails request latency.

## Reproduce

Build the release example from the project root and run the trials serially.
The output follows the column order in the new CSV.

```sh
cargo build --release --example benchmark_recovery
python3 - <<'PY'
import csv
import subprocess

with open("docs/recovery-cutover.csv") as source:
    for row in csv.DictReader(source):
        args = [row[key] for key in
                ("mode", "offered_jobs_s", "seconds", "seed_jobs", "clients")]
        subprocess.run(["target/release/examples/benchmark_recovery", *args], check=True)
for rate in ("13000", "14000"):
    subprocess.run(["target/release/examples/benchmark_recovery",
                    "replay", rate, "8", "65000", "64"], check=True)
PY
```
