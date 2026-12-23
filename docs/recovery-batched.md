# Group commit and batched replay

These are historical results. The [coordinator rerun](recovery-coordinator.md)
includes requests sent before publication that completed afterward. The two
historical CSVs below excluded them from recovery-only latency.

**Replay gained ground at 12,000 jobs/s and lost ground at 13,000 jobs/s**
on this host, roughly 80 times the old 155 jobs/s crossover. The original
16 clients saturated before replay did. These are short local NVMe trials
with a single queue, no consumers, and an already open primary. The crossover
depends on hardware, concurrency, job size and storage contention.

**8,000 jobs/s** was the highest tested rate that consistently stayed within
the old 155 jobs/s wire latency range or better during the sustained replay
sweeps. We used 6.40 ms p95 and 7.60 ms p99, the upper ends of that original
range. At 9,000 jobs/s, p99 reached 7.69 ms. At 12,000 jobs/s, wire p99
exceeded 8 ms and queueing at the clients increased scheduled p99 further.

### Original cutover checks, 64 clients

| Offered/s | Acknowledged/s | Applied/s | Net drain/s | Wire p95 ms | Wire p99 ms | Scheduled p99 ms |
|---:|---:|---:|---:|---:|---:|---:|
| 8,000 | 7,997 | 13,665 | +5,668 | 5.62 | 7.40 | 7.54 |
| 12,000 | 11,987 | 12,865 | +878 | 6.25 | 8.41 | 17.64 |
| 13,000 | 12,990 | 12,512 | −477 | 6.94 | 9.19 | 37.39 |

Each row covers eight seconds with a 65,000-job seed. Positive net drain
means the backlog shrank. At 8,000 jobs/s a separate 12,000-job backlog
cleared in **2.176 seconds** while clients continued for six seconds. Recovery
p95/p99 were 5.60/7.24 ms, and whole-window p95/p99 were 5.96/7.75 ms.
Two smaller 2,500-job seeds cleared in 442 and 528 ms at this rate, with
recovery-only p99 of 7.71 and 10.81 ms. The sustained results are not a
latency guarantee for a short restart. At 12,000 jobs/s the smaller seed
cleared in 1.553 seconds. All trials verified the final job count.

## Same workload and hardware

All 16 replay trials from the original suite reached normal operation before
traffic stopped. At 155 jobs/s, the 600-job seed cleared in 65–67 ms, compared
with 15.06–15.32 seconds previously, when producers stopped after 12 seconds.
Most replies in the new short-backlog runs therefore reflect normal operation.
In the initial batching sweep, to measure replay itself we increased the seed to 140,000 jobs and kept
16 clients, 512-byte jobs, the two-command pipeline and the original host.

| Jobs/s | Original p95 / p99 ms | Batched p95 / p99 ms | Batched replay jobs/s |
|---:|---:|---:|---:|
| 150 | 6.08–6.56 / 6.81–7.70 | 3.51 / 5.06 | 15,881 |
| 155 | 6.02–6.40 / 6.96–7.60 | 3.42 / 4.77 | 16,265 |
| 300 | 21.09 / 30.78 | 3.99 / 5.69 | 14,644 |
| 3,000 | — | 5.29 / 6.84 | 13,791 |
| 5,000 | — | 5.30 / 6.59 | 13,567 |

At 5,000 jobs/s the clients sent 29,990 of 30,000 scheduled jobs and
scheduled p99 reached 32.27 ms. At 7,000 offered jobs/s the 16 clients
only acknowledged 5,780 jobs/s and scheduled p99 exceeded one second.
Replay still applied 13,380 jobs/s. This client count cannot locate the new
crossover. We increased concurrency for the next sweep.

## Sustained replay at higher concurrency

Each trial below started with 65,000 jobs and ran for eight seconds. All
remained in replay. Ranges show two trials at each 64-client rate except
14,000. Each 96-client row is one trial. Scheduled p99 includes client wait
time and is particularly important near saturation.

| Clients | Offered/s | Acknowledged/s | Applied/s | Wire p95 ms | Wire p99 ms | Scheduled p99 ms |
|---:|---:|---:|---:|---:|---:|---:|
| 64 | 8,000 | 7,996–7,997 | 13,502–13,578 | 5.54–5.60 | 7.17–7.36 | 7.44–7.56 |
| 64 | 9,000 | 8,995–8,996 | 13,379–13,540 | 5.80–5.85 | 7.54–7.69 | 7.80–7.95 |
| 64 | 10,000 | 9,992–9,995 | 13,254–13,319 | 5.94–5.95 | 7.81–7.89 | 8.85–14.28 |
| 64 | 12,000 | 11,991–11,994 | 12,896–12,897 | 6.24–6.35 | 8.35–8.60 | 11.81–14.92 |
| 64 | 13,000 | 12,992 | 12,615–12,700 | 6.82–6.86 | 9.07–9.38 | 31.27–35.77 |
| 64 | 14,000 | 13,222 | 11,815 | 7.83 | 10.28 | 457.54 |
| 96 | 12,000 | 11,994 | 12,994 | 6.45 | 8.30 | 8.45 |
| 96 | 13,000 | 12,991 | 12,871 | 7.04 | 9.02 | 14.77 |

These measurements used the first batched cutover implementation. Its
steady-state replay loop was fast enough at 8,000 jobs/s, but a separate
12,000-job trial still took 6.008 seconds to switch over when producers
stopped at 6 seconds. Arrivals were refilling the journal during the final
commit. The final implementation pauses admission when a short batch reaches
the tail, takes a fresh snapshot under the writer gate, and drains remaining
rows before reopening the gate. The full-batch path is unchanged.

## What changed

A connection groups up to 64 consecutive buffered enqueue commands, stopping
after 256 KiB or at a command such as SELECT. The existing FIFO writer can
combine those requests from different clients for up to 100 µs, subject to
its count and byte limits. Every command retains its own sequence number.
Clients receive replies only after the shared journal commit succeeds.
A request that loses the race with cutover keeps its original bytes and runs
against the primary.

Replay reads an ordered snapshot of at most 128 commands or 512 KiB, with
room for one larger command on its own. It applies the previously uncommitted
suffix and advances the journal-specific cursor in the same immediate primary
transaction. A failed batch leaves its journal entries available for retry.

Only cleanup of rows already covered by the durable primary cursor may use
deferred redb commits. An immediate append, every eighth cleanup, and the
final cutover flush pending cleanup. A crash can restore old journal rows.
Replay checks the cursor even if it spans multiple restored batches or falls
inside a batch containing newer arrivals. A final check under the admission
gate verifies that the journal is still empty and that the retired sequence
matches the primary cursor before publishing the primary. No journal format
change is required.

## Reproduce

Use the [original benchmark method](recovery-benchmark.md#method). The first
20 trials repeat the [original commands](recovery-benchmark.md#reproduce).
For the extended trials, run these commands serially after the original ones.

```sh
bench=target/release/examples/benchmark_recovery
for r in 150 155 300 3000 5000 7000; do
  "$bench" replay "$r" 6 140000
done
for r in 8000 12000 13000 14000 10000 8000 12000 13000; do
  "$bench" replay "$r" 8 65000 64
done
for r in 9000 10000 9000; do "$bench" replay "$r" 8 65000 64; done
for r in 12000 13000; do "$bench" replay "$r" 8 65000 96; done
"$bench" replay 8000 6 12000 64
```

The [initial batched sweep](recovery-batched.csv) follows that order.
For the [final cutover checks](recovery-cutover.csv), repeat the original
20 trials, then run the following additional cases.

```sh
for r in 8000 12000 8000; do "$bench" replay "$r" 6 2500 64; done
"$bench" replay 8000 6 12000 64
for r in 8000 12000 13000; do "$bench" replay "$r" 8 65000 64; done
```

The optional fifth argument sets client count (default 16).
Both CSV files retain the original 14 columns and add
client count, pipelines sent, replies received before recovery completed,
and p95/p99 for those replies. The latter three fields are zero for controls.
All latency fields use milliseconds. Wire latency measures a pipeline from
write through both replies. Scheduled latency also includes time waiting for
a client to become free. At overload, compare sent and acknowledged counts
with the offered count before interpreting wire percentiles. The harness
stops sending at the deadline and checks final LLEN after draining.

Only use applied throughput for a sustained replay comparison when ready
time exceeds the test window. Otherwise LLEN also includes normal writes.
The same applies to whole-window latency. Trials with a short recovery period
have too few recovery-only replies for a useful tail estimate.
