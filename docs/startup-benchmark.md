# Faster recovery under the same 128 MiB limit · December 19, 2026

The 10 GiB queue recovers in **137.3 seconds** in the final-build snapshot
trial, versus the original **559.4 seconds** (**4.07× faster**).
Both enforce memory.max=128 MiB and memory.swap.max=0. All 2,621,440 acknowledged
4 KiB jobs were recovered and checked against the external full-payload digest
ledger. A separate native same-volume capacity rerun measured
**132.3 seconds** and also verified every job.

**The cache setting alone did not fix startup.** It already exists as
`--cache-bytes` and `Store::open_with_cache`. The default remains 16 MiB. The
improvement batches small startup reads into bounded 256 KiB windows (eight
windows, 2 MiB total), then releases/disables them before normal execution.

## Cache sweep

A 1 GiB queue of 262,144 unique 4 KiB JSON jobs was enqueued under the 128 MiB
limit and killed after acknowledgements. Each trial starts from a separate byte
copy of that same immutable unclean snapshot. The host fsyncs each copy and
requests Linux POSIX_FADV_DONTNEED only on that owned copy before startup; no
global cache controls or unrelated files are touched. This is a cache-eviction
hint, not a guarantee of cold hardware caches. The parent snapshot and ledger are
retained and hashed so repeats never accidentally become clean opens or empty
queues. Redis is not involved.

One original-backend screening trial per cache setting:

| redb cache | Recovery, seconds | Peak server RSS, MiB | OOM events |
| ---: | ---: | ---: | ---: |
| 8 MiB | 57.47 | 12.80 | 0 |
| 16 MiB | 57.28 | 21.00 | 0 |
| 32 MiB | 57.16 | 37.21 | 0 |
| 64 MiB | 63.01 | 69.83 | 0 |

The larger cache gave no startup benefit in these samples and consumed more of
the container budget. This is a recovery workload, not a ranking of runtime
cache choices for every command mix. Keep headroom for allocator/key metadata,
requests/replies, temporary buffers and the OS; the cache budget is not a total
process memory quota.

## Matched 1 GiB repeats

The original and initial optimized backends use identical snapshot bytes and a
16 MiB redb cache throughout. The original has three observations (the screening
16 MiB trial plus two repeats); the optimized backend has three repeats. Original
trials check startup and recovered LLEN. Every optimized repeat additionally
drains and verifies all payloads. These are small samples, not confidence bounds.

| Backend | Recovery samples, seconds | Median | Peak server RSS, MiB |
| --- | --- | ---: | ---: |
| Original | 57.28 / 57.82 / 56.64 | 57.28 | 21.07 |
| Startup coalescing | 13.33 / 13.42 / 13.44 | 13.42 | 24.54 |

Median startup improves **4.27×**. At ready, `/proc/1/io` reports about
540,753 read calls for the original backend versus 34,869 for coalescing
(**15.5× fewer**). Physical bytes read stay around 4.36 GB in both cases; logical
read bytes rise slightly because a window may include neighboring unused bytes.
The speedup comes from larger I/O, not fewer integrity checks or keeping the
queue in RAM. These counters include incidental startup I/O and are evidence
for the mechanism, not exact block-device call counts.

## 10 GiB crash/recovery/drain

All cases use 2,621,440 unique 4 KiB jobs, a 16 MiB redb cache, two CPUs and the
same 128 MiB/no-swap container limits. Every payload is streamed against the
external fsynced acknowledgement ledger and the queue must be empty afterward.

| Case | Enqueue, s | Recovery, s | Verified drain, s | Peak enqueue / recovery-drain RSS, MiB |
| --- | ---: | ---: | ---: | ---: |
| Original capacity gate | 423.5 | 559.4 | 238.3 | 23.48 / 24.28 |
| First optimized native gate | 398.8 | 132.3 | 243.0 | 23.48 / 26.02 |
| Final build, immutable crash copy | 440.7 | 137.3 | 238.7 | 23.42 / 26.04 |

The final build also includes an allocation-bound guard for reusing a short EOF
window: Vec growth must not reserve more than one window's budget. Its full run
seeds a fresh 10 GiB queue under the limit, SIGKILLs the producer, and recovers
from a separately copied byte-identical unclean file. The copy is fsynced and
DONTNEED is requested before starting the consumer; file-copy time is excluded
from recovery time. The source remains undrained for reproducible future tests.
The earlier native gate restarts the original same-volume file directly.
Both paths verify every acknowledged payload with no missing, duplicate,
reordered, corrupted or extra jobs, and no OOM events/kills.

These capacity runs include host ledger fsync and sampling, and some enqueue/
drain work ran concurrently with regression checks or another capacity run.
They are correctness evidence and observed recovery times, not isolated enqueue/
drain throughput benchmarks. The final recovery measurement ran after the
other capacity/regression workloads finished. Cgroup totals include filesystem
cache; raw peaks and kernel OOM/reclaim counters are retained, including small
temporary overages allowed by memory.max semantics (see the capacity report).

## Guarantees retained

- `set_check_integrity_on_open(true)` remains enabled. redb still traverses and
  checks every requested page and rebuilds allocator state before readiness.
- Native FileBackend writes, resizes, syncs, close and every file-lock method are
  delegated. Immediate commits and successful-reply ordering are unchanged.
- Startup writes invalidate read windows, including partial/failed writes.
  Resizes invalidate them too; cached bytes never survive into runtime.
- Failed speculative neighbor reads fall back to the exact requested range;
  partial fills are never published as cache entries. Requested-range errors
  still propagate.
- The wrapper is used under redb's ExclusiveWriter mode. The read windows are
  fresh per open and limited to eight 256 KiB allocations, not dataset size.
  Other concurrency modes would require a separate coherence audit.

Six additional Rust tests check coalescing/byte equality in forward, reverse
and interleaved traversal; partial EOF-window reuse and allocation bounds;
write/resize invalidation and hand-off; exact-read fallback/EOF; partial-write
and sync failures; native lock release; and rejection of corrupted payload pages.
All regular Rust tests, Clippy, formatting, separate CLI crash-recovery/connection
checks and the Python verifier tests pass. Both Ruby smokes and the full Sidekiq
suite pass in normal persistent and memory modes (782 runs, 5656 assertions,
zero failures/errors, two skips each). Host power-loss behavior is not newly
tested; the existing sync/barrier implementation is retained.

## Configure and reproduce

The supported cache setting is already available:

```sh
kiqme --data /data/kiqme.redb --cache-bytes 16777216
```

The capacity runner now accepts `--cache-bytes` too, preserving the image's other
arguments while recording the actual command. `--cache-mib` on the startup
benchmark is a convenience for sweeps. This setting controls redb page caching;
the 2 MiB startup read windows and other process overhead are additional.

```sh
cargo build --release --locked
docker build -f ci/Dockerfile.memory -t kiqme-startup:local .
python3 ci/benchmark_startup.py --image kiqme-startup:local \
  --cache-mib 8 16 32 64 --output-dir target/startup/my-cache-sweep
python3 ci/benchmark_startup.py --image kiqme-startup:local \
  --seed-report target/startup/my-cache-sweep/report.json \
  --cache-mib 16 --trials 3 --drain --output-dir target/startup/my-repeats
python3 ci/benchmark_startup.py --image kiqme-startup:local \
  --bytes 10737418240 --cache-mib 16 --drain \
  --output-dir target/startup/my-full-case
```

For a before/after comparison, save the original image from commit `224c506`
before building the new image. Use the same seed report for both images. The
benchmark refuses existing output directories and opens only per-trial copies.
It retains the source snapshot, ledger, logs and JSON; completed trial copies
are deleted to bound disk usage. Allow roughly 50 GiB free for a 10 GiB source
and its trial copy, plus earlier retained datasets. The image ID, exact commands,
snapshot hash, counts, limits, memory/IO evidence and exit states are checked in
as [JSON](startup-results.json). Full raw reports remain under ignored
`target/startup/`; no hosted CI run or publication was performed.
