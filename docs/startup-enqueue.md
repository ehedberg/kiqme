# Enqueue availability after SIGKILL with 1 GiB of jobs

Median time from Docker launch to the first durable enqueue fell from
**13.551 s to 0.414 s** (32.8× faster, 13.14 seconds saved). Full readiness
was similar at 13.552 s and 13.658 s. The 106 ms difference is smaller than
the spread within each mode. Three pairs are too few to establish a small
performance difference. The feature lets producers resume during recovery.

| Pair | First enqueue off | First enqueue on | Full readiness off | Full readiness on |
|---|---:|---:|---:|---:|
| 1 | 13.576 s | 0.414 s | 13.577 s | 13.658 s |
| 2 | 13.396 s | 0.396 s | 13.397 s | 13.674 s |
| 3 | 13.551 s | 0.441 s | 13.552 s | 13.454 s |

From inside kiqme, the median time from the starting log to the first
listener was 13.133 seconds off and 7.1 milliseconds on. Once connected,
the probe pipeline took a median 1.78 ms off and 2.99 ms on.
Every enabled trial received LOADING after the acknowledgment. All six
drains verified 262,144 original jobs apiece, with no missing, reordered,
duplicate or corrupted payloads, no duplicate probe and no OOM events.

## Method

The release build enqueued 262,144 unique 4 KiB JSON jobs (1 GiB of payload)
in 40.66 seconds. It used four pipelined LPUSH commands of 32 jobs each.
The producer recorded job IDs, lengths and full-payload SHA-256 digests
after acknowledgment and fsynced the external ledger. Docker sent SIGKILL
after all acknowledgments. The server exited with code 137 and no OOM kill.

Each restart used a fresh copy of the same 2.125 GiB unclean redb file.
The runner fsynced the copy and requested POSIX_FADV_DONTNEED on that file
only. This is a hint to evict cached pages. Copying, verification and the
time between the kill and restart are excluded. Both modes used the same
image, two CPUs, a 128 MiB container limit, zero swap and a 16 MiB redb
cache. The order was off/on, on/off, off/on.

The timer starts before `docker run`. The client connects over host loopback,
waits for PONG, then sends one pipelined SADD and LPUSH with a fresh 4 KiB
probe job on a separate queue. Enqueue time ends after both integer replies.
The same connection checks LLEN on the original queue, retrying LOADING
every 10 ms until the full count is available. This measures an observable
readiness point after the enqueue. Docker launch, port forwarding and the
runner's connection polling are included. The server log separately measures
the interval from the starting event to the first listener and full readiness.
With recovery enabled the ingress journal starts empty. This test does not
simulate a backlog of new writes during recovery.

After timing, the runner checks the probe's queue registration, payload and
absence of a duplicate. It drains the original queue in order and verifies
every job against the ledger, including the final empty queue. The
[per-trial evidence](startup-enqueue-results.json) includes the snapshot
digest, image ID, timings, peak server RSS and verification counts.
The JSON field `startup_seconds` records the first PONG, `enqueue_seconds`
the durable pipeline acknowledgment, and `full_seconds` the successful LLEN.

## Reproduce

Run from the project root on Linux with Docker and a fresh output directory.
The comparison runner seeds once and keeps the original snapshot and ledger.
To reuse an existing fixture pass `--seed-report path/to/report.json`.

```sh
cargo build --release --locked --bin kiqme
docker build -f ci/Dockerfile.memory -t kiqme-recovery-comparison:local .
python3 ci/benchmark_startup.py --image kiqme-recovery-comparison:local \
  --cache-mib 16 --trials 3 --compare-enqueue-recovery --drain \
  --sample-bytes 1073741824 --output-dir target/startup/my-recovery-comparison
```
