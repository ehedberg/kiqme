# Queue capacity under a 128 MiB container limit

The original local results below are preserved as a baseline. The later
[startup optimization report](startup-benchmark.md) repeats 10 GiB recovery with
the same memory/swap limits and durability path, using bounded startup I/O.

The acceptance test is the original capacity goal: enqueue at least 10 GB of
acknowledged jobs, SIGKILL the server, start a new container under the same memory
limit, drain the queue, and verify every acknowledged payload survived.

## Run it

Requires Linux Docker with cgroup v2, memory/swap accounting, Python 3 on the host,
and enough disk space (allow at least 35 GiB free for the full default ladder:
4 KiB records currently occupy roughly twice their payload size). The test fails instead of silently skipping when the
required accounting or limits are unavailable. Build outside the constrained
runtime container:

```sh
cargo build --release --locked
docker build -f ci/Dockerfile.memory -t kiqme-memory-capacity:local .
python3 ci/memory_capacity.py --image kiqme-memory-capacity:local \
  --output-dir target/memory-capacity/my-run
```

Default stages are 64 MiB, 1 GiB and **10 GiB** of 4 KiB JSON payloads. The final
stage is 10,737,418,240 payload bytes, slightly larger than the original decimal
10 GB target, and 80 times the container memory limit. Every stage has a fresh
database; each recovery uses the same stage's database and acknowledgement ledger.

For a quick run or a higher record count with smaller jobs:

```sh
python3 ci/memory_capacity.py --image kiqme-memory-capacity:local \
  --sizes 8388608 --output-dir target/memory-capacity/smoke-run
python3 ci/memory_capacity.py --image kiqme-memory-capacity:local \
  --sizes 268435456 --payload-bytes 512 --push-batch 128 \
  --output-dir target/memory-capacity/small-jobs
```

Choose a fresh output directory. Ledgers, database files, container logs and
`report.json` are retained for inspection, including failures. Containers are
uniquely named, labelled and removed after collecting their evidence; no existing
Redis/kiqme service or unrelated container is touched. A failed startup records
whether cleanup sent SIGKILL, so cleanup is distinguishable from an OOM death.

## What is enforced

Both enqueue and recovery/drain containers are launched with:

- `--memory 134217728 --memory-swap 134217728`: 128 MiB and no swap.
- Two CPUs, a 64-task PID limit, read-only root filesystem, no capabilities, and
  the invoking user's UID/GID for its private bind-mounted database directory.
- A 16 MiB redb cache, 1 MiB request/frame and transaction-byte limit, 4096
  arguments/queued commands, and at most eight accepted connections.
- `MALLOC_ARENA_MAX=2`. The server remains PID 1; the Python verifier is outside.

The program verifies Docker's actual memory/swap settings and reads
`memory.max=134217728` / `memory.swap.max=0` inside each container. It samples
`memory.current`, the kernel's lifetime `memory.peak`, `memory.events`,
`memory.stat`, PID count and PID 1's RSS/high-water mark. The sampler briefly runs
inside the same constrained cgroup; its overhead is included. Any `oom` or
`oom_kill` event fails the run, even if the main process survived. Exit status 137
from the intentional SIGKILL is required and Docker's OOMKilled flag must be false.

Cgroup totals include reclaimable filesystem cache, which fills much of the
allowance on this workload. RSS is reported separately. Small transient cgroup
peaks over the configured limit are recorded, not rounded away: the kernel
explicitly permits temporary overages while enforcing `memory.max`. Reclaim
(`memory.events.max`) is expected; OOM is a failure.
[Kernel cgroup v2 documentation](https://docs.kernel.org/admin-guide/cgroup-v2.html)
describes this distinction. The test never raises the limit or enables swap.

## Verification protocol

The host produces unique, fixed-size JSON payloads and LPUSHes 32 jobs per
command, with at most four commands in flight. Payload bytes are counted directly;
protocol framing, the ledger and database/index overhead are excluded from the
10 GiB target. The database and filesystem do not compress these payloads.

Only after each successful integer enqueue reply does the host append a ledger
record containing the sequential job ID, payload length and SHA-256 of the full
payload. The ledger is flushed and fsynced after each bounded pipeline. It lives
outside the killed container; it is read/written as a stream rather than held in
RAM. For 10 GiB at 4 KiB per job, this is 2,621,440 records of 44 bytes each.

After all enqueue replies and ledger fsyncs, the test captures memory evidence,
sends Docker SIGKILL, verifies exit 137/no OOM, removes that container, and starts
a new one with the same volume and limits. Startup includes redb's existing full
integrity verification and allocator recovery. Readiness tolerates Docker's port
forwarder accepting and closing connections before kiqme starts listening. The
startup deadline defaults to 1800 seconds (`--startup-timeout`); it is a test
watchdog, not a larger memory allowance. The measured local ladder used a
600-second deadline. Longer cold/slow-storage recovery should use an appropriate
watchdog while retaining the same memory/swap limits.

The recovered LLEN must equal the acknowledged count. The host RPOPs in bounded
pipelines of 64, matching each value's length and full digest to the next ledger
record in FIFO order. Missing, duplicate, reordered, truncated or corrupted jobs
fail. After the last expected job, LLEN must be zero, RPOP must return null, and
there must be no extra ledger records. The final report includes the ledger's
own digest, verified counts, memory evidence, image ID, settings and exit states.

This test deliberately kills after all enqueue acknowledgements. It proves
process-crash recovery of the acknowledged dataset, not survival of a host power
failure or recovery of jobs a worker already popped. Existing tests separately
cover acknowledgement recovery, unexecuted MULTI discard and mixed transactions.

## Server memory changes and scope

The persistent store defaults to a **16 MiB** redb page cache rather than
1 GiB. `Store::open_with_cache` and CLI `--cache-bytes` allow an explicit budget.
The persistent writer's admission budget is **4 MiB**, its group target **512 KiB**,
and a connection envelope targets **256 KiB** or 64 commands. A single larger
request remains intact; these are bounds/targets rather than permission to split
an atomic command. The connection semaphore acquires before accepting a socket
and releases on disconnect; default CLI admission is 128, eight in the test image.

This bounds the exercised list enqueue/recovery/drain path. It is not a universal
128 MiB allocator quota for every supported command or dataset. Key metadata and
non-list values still live in RAM. LRANGE of an entire enormous queue, giant
replies, many queues, or large non-list values can exceed this budget. The default
wire frame limit remains 64 MiB for compatibility; the test image explicitly
sets 1 MiB. Reducing frame, argument and connection limits is part of the tested
profile. Persistent list payloads remain on disk; memory mode retains VecDeque.

The current startup path also uses eight temporary 256 KiB read windows (2 MiB),
discarded after redb open. These are additional to the configured page-cache
budget; full integrity checking remains enabled.

The earlier prototype/Redis benchmark reports used a saved binary with the old
1 GiB cache and larger writer budgets. Those measurements remain historical
comparisons; they do not describe this capacity profile's throughput or latency.

## CI

The capacity job runs a 256 MiB dataset under the same 128 MiB limit on normal CI.
Manual workflow dispatch with `full_capacity=true` selects the full ladder.
It retains JSON evidence and container/progress logs, not multi-gigabyte data
files. The actual CLI connection-limit test is a separate ignored TCP test:

```sh
cargo test --test resource_limits -- --ignored
```

## Local results · December 19, 2026

**All stages passed.** The full 4 KiB-job ladder used the same release binary and
container image throughout. The 512-byte-job case used that same image. The final
10 GiB dataset has **2,621,440 unique acknowledged jobs**, all recovered and
verified in FIFO order, with no missing/duplicate/corrupt/extra jobs and no OOM
or swap. The memory limit was never raised. Full redb integrity verification
remained enabled during startup.

Machine: AMD Ryzen 7 PRO 6850U, Linux 6.12.122, ext4; Rust 1.100.1 / redb 5.0.1.
Docker 26.1.5, cgroup v2. The containers had two CPUs, 128 MiB memory.max and
zero memory.swap.max. This is a correctness/capacity run, not an isolated
throughput benchmark; sampler, external ledger fsync and regression checks add
work. Timings describe this machine/run and are not latency guarantees.

RSS and cgroup peak cells show **enqueue / recovery-and-drain MiB**. Time cells
show **enqueue / restart-to-ready / drain seconds**.

| Verified payload bytes | Job bytes | Verified jobs | Server peak RSS, MiB | Cgroup peak, MiB | Time, seconds |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 67,108,864 | 4,096 | 16,384 | 21.55 / 22.02 | 128.21 / 59.68 | 2.6 / 1.0 / 1.4 |
| 1,073,741,824 | 4,096 | 262,144 | 21.88 / 22.53 | 128.45 / 128.00 | 42.0 / 54.6 / 24.1 |
| 10,737,418,240 | 4,096 | 2,621,440 | 23.48 / 24.28 | 128.50 / 128.00 | 423.5 / 559.4 / 238.3 |
| 268,435,456 | 512 | 524,288 | 21.34 / 21.36 | 128.25 / 128.00 | 22.6 / 22.0 / 25.7 |

Cgroup peaks near 128 MiB reflect filesystem cache and its reclamation, not
resident queue payloads. Small kernel-accounting overages are shown explicitly
above; the configured Docker/cgroup limit stayed at 128 MiB, swap stayed zero,
and all OOM counters stayed zero. See the kernel semantics described earlier.

The [checked-in summaries](memory-capacity-results.json) include container image
IDs, exact commands/limits, ledger digests, verified counts, exit states, timing
and the memory curve. Full raw memory.stat evidence, ledgers, databases and logs
remain in ignored local directories:

- `target/memory-capacity/capacity-4k-v2/`
- `target/memory-capacity/capacity-512/`

An initial attempt was stopped by a harness readiness bug: Docker's forwarder
accepted/closed a connection before the server finished recovery. That attempt
had no reported OOM. After fixing readiness, the complete ladder above was
restarted from fresh files. Its earlier diagnostic files are retained separately
in `target/memory-capacity/capacity-4k/`.

Validation also passed formatting, Clippy, the full regular Rust suite, separate
TCP/SIGKILL recovery, the new connection-admission TCP test, and four Python tests
that deliberately inject loss, duplicate/reordered values, truncation/corruption
and invalid acknowledgements into the verifier. Both Ruby smokes and the full
Sidekiq suite pass in normal persistent and memory modes: each suite has 782 runs,
5656 assertions, zero failures/errors and two skips. Those Sidekiq runs use the
normal server defaults, not the restricted container's request/connection profile.

Server binary SHA-256 for the capacity runs:

```text
fc226db678364c52026925fa2753db43b2b502707471cac2a76a496f20183780
```
