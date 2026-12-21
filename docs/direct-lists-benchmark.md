# Direct redb-backed list prototype · December 19, 2026

These measurements use the saved earlier binary with a 1 GiB page cache. The
later [capacity profile](memory-capacity.md) defaults to 16 MiB and smaller writer
budgets; its performance has not been inferred from these historical timings.

Persistent lists use redb directly; memory mode retains VecDeque. This experiment
removes the persistent list's resident payload copy and element rollback journal.
Metadata, expiry and non-list value mutations still have small/full before-images,
and all changes share one Immediate redb transaction before replies are released.
See [the design, format and limits](storage.md#direct-list-prototype-schema-2).

At one million jobs, median loaded RSS falls **48.6%** (1163 to 598 MiB), and
warm restart is **2.06× faster** (4670 to 2263 ms). Endpoint latency is similar
or lower in that sample, but pipeline-64 LPUSH/RPOP throughput falls **3.6% / 11.3%**.
A 50-job middle page rises from **0.305 to 113.244 ms** (about **371×**).
After the mixed operation/read workload, RSS savings narrow to **22.7%** as the
storage cache grows (1171 versus 906 MiB). The memory advantage depends on workload
and cache residency. This is a capacity/startup tradeoff with a substantial deep
pagination cost; it is not a general throughput improvement.

For an actual Redis comparison using the same workload and saved prototype
binary, see [Redis versus the prototype](redis-lists-benchmark.md), including
AOF `always`, AOF `everysec`, and memory-only configurations.

## Method

Baseline: `56e853983a0137b0616aebedc99568dbd908afe8` on main. Branch:
`codex/direct-redb-lists`. Both binaries were built with
`cargo build --release --locked` using Rust 1.100.1 / redb 5.0.1, saved under
`target/direct-lists/kiqme-{baseline,prototype}` before measurement.

Machine: AMD Ryzen 7 PRO 6850U, 16 logical CPUs, Linux 6.12.122, ext4.
Both versions retain redb's default 1 GiB cache budget and full startup integrity
check. There is no cache-size tuning or relaxed durability in the prototype.

[The stdlib-only harness](../ci/benchmark_lists.py) starts owned servers on
kernel-assigned loopback ports and checks every response. Each run creates its
own fresh file and uses a single queue of identical opaque 512-byte payloads.
Setup uses RPUSH in batches of 256 elements; it is outside latency measurement.
There are three alternating trials per version at each depth: baseline/prototype,
prototype/baseline, baseline/prototype. Final measurements run sequentially with
compilation and compatibility suites finished. Earlier calibration measurements
that overlapped those tasks are excluded.

Memory is Linux process RSS, including redb's resident cache, not INFO's logical
payload counter. We sample after initial population, immediately after restart,
and after the operation/read workload. Restart is spawn-to-successful-PING on an
already-populated file after SIGTERM, with warm OS caches. Both versions get the
same abrupt shutdown and integrity checks. This does not measure cold boot.

After 20 warmup push/pop pairs, each trial records 1,000 single-command LPUSH and
RPOP round trips, alternating commands to preserve queue depth. These include
TCP/client overhead, writer admission and durable commit. A separate workload
performs 256 batches of 64 pipelined LPUSH commands followed by 64 RPOP commands
(16,384 requests per command). Pipeline times are batch completion times; rates
are requests divided by cumulative batch wall time, not individual latency.
Pagination records 30 LRANGE requests for 50 jobs at offsets 0, depth/2 and
depth-50. These are Redis operations underlying Sidekiq pagination, without Ruby
JSON parsing/rendering overhead.

Tables report the median of each trial's statistic, not a pooled distribution.
Three trials show variation, not confidence intervals. p99 for 30 pagination
samples is simply that trial's maximum. All per-trial summaries and configuration
are checked in as [JSON](direct-lists-results.json); full samples are in the
ignored local result paths below.

## Capacity and startup

Cells show **baseline / prototype**. Loaded RSS includes both resident payloads
and the cache populated while writing the initial queue.

| Jobs | Loaded RSS, MiB | Restart, ms | RSS after restart, MiB | RSS after workload, MiB |
| ---: | ---: | ---: | ---: | ---: |
| 1,000 | 6.86 / 6.14 | 12.62 / 10.22 | 5.73 / 5.29 | 8.63 / 6.84 |
| 100,000 | 122.81 / 65.07 | 444.19 / 140.04 | 118.64 / 63.77 | 144.12 / 111.02 |
| 1,000,000 | 1163.14 / 597.66 | 4670.20 / 2262.58 | 1146.21 / 598.07 | 1171.41 / 905.82 |

The prototype avoids rebuilding a deque containing every job on restart. It still
runs redb's full integrity check, which touches stored pages and fills its cache;
startup is not O(number of queues). RSS includes that cache. A dataset larger
than machine RAM, a dataset larger than the redb cache budget, cold-cache reads,
and a bounded-cache configuration have not been tested here.

## Push/pop latency and pipeline throughput

Single-command cells show **p50 / p95 / p99 milliseconds**. Pipeline cells show
LPUSH / RPOP requests per second, at pipeline depth 64 with one client.

| Jobs | Version | LPUSH latency, ms | RPOP latency, ms | Pipeline LPUSH / RPOP, req/s |
| ---: | --- | ---: | ---: | ---: |
| 1,000 | baseline | 1.297 / 1.920 / 2.589 | 1.274 / 2.234 / 3.097 | 7,371 / 31,546 |
| 1,000 | prototype | 1.669 / 2.233 / 2.955 | 1.666 / 2.327 / 3.102 | 7,120 / 26,280 |
| 100,000 | baseline | 1.665 / 2.072 / 2.914 | 1.681 / 2.214 / 3.082 | 5,839 / 24,035 |
| 100,000 | prototype | 1.656 / 2.060 / 2.911 | 1.673 / 2.160 / 2.978 | 5,475 / 22,311 |
| 1,000,000 | baseline | 1.663 / 2.103 / 2.839 | 1.673 / 2.227 / 2.933 | 5,649 / 23,687 |
| 1,000,000 | prototype | 1.493 / 2.101 / 2.674 | 1.624 / 2.244 / 2.973 | 5,445 / 20,999 |

Individual durable round trips are substantially affected by commit and scheduler
latency. The pipeline measurement exposes more storage execution cost, but it is
not a replacement for multi-client/concurrency profiling. No throughput figure
here should be compared directly with the older 100-client benchmark reports.

## Queue pagination

Cells show **baseline / prototype p50 milliseconds** for 50-element pages.

| Jobs | Head | Middle | Tail |
| ---: | ---: | ---: | ---: |
| 1,000 | 0.267 / 0.277 | 0.264 / 0.314 | 0.265 / 0.265 |
| 100,000 | 0.262 / 0.263 | 0.255 / 6.440 | 0.278 / 0.313 |
| 1,000,000 | 0.269 / 0.299 | 0.305 / 113.244 | 0.260 / 0.475 |

The resident deque can skip directly to a position. The prototype's ordered
records have stable positions but no rank index: LREM leaves gaps, so a numeric
position cannot stand in for a list index. LRANGE/LINDEX therefore walk records
from the nearer endpoint. Tail pages benefit from reverse traversal, while
middle pages become linear in queue depth. Each deep read holds the persistent
execution gate and can delay unrelated producers/consumers. An additional rank
index or a blocked/chunked list representation would be a separate experiment.

## Memory-mode regression check

Same harness and workload at 100,000 jobs, three alternating trials, without
`--data`. There is no restart measurement because the queue is ephemeral.

| Version | Loaded RSS, MiB | LPUSH p50, ms | RPOP p50, ms | Pipeline LPUSH / RPOP, req/s | Middle page p50, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| baseline | 59.07 | 0.067 | 0.068 | 318,131 / 311,582 | 0.183 |
| prototype | 59.57 | 0.069 | 0.069 | 314,512 / 279,653 | 0.182 |

A five-trial follow-up with the same memory workload was run because the initial
three-trial sample suggested a pipelined-pop regression:

| Version | Follow-up LPUSH / RPOP, req/s |
| --- | ---: |
| baseline | 360,786 / 310,169 |
| prototype | 365,567 / 336,973 |

The initial memory sample had lower prototype pop throughput; the follow-up
reversed that result. These one-client measurements do not establish a stable
memory-mode throughput regression or improvement. The deque behavior and RSS
remain comparable. Follow-up raw samples are in
`target/direct-lists/memory-repeat/results.json`.

## Behavior validation

- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and
  `cargo test --all-targets`: 98 tests passed, one ignored TCP recovery test.
- Real TCP framing is included in the regular RESP suite and also passes the
  explicit `cargo test --test resp tcp_pipeline_switches_protocol_and_closes_on_malformed_input`
  run. The separate actual CLI crash/restart test passes with
  `cargo test --test persistence -- --ignored`. The RESP suite currently has no
  ignored tests (`--ignored` selects zero).
- The baseline persistent server and the final prototype in persistent and memory
  modes each pass both Ruby smokes and the unmodified sibling Sidekiq suite:
  782 runs, 5656 assertions, zero failures/errors, two skips.
- Direct-list tests cover RESP2/3, sparse positions, range/index bounds including
  signed-integer extremes, error precedence, binary payloads/keys, databases,
  negative LREM, read-after-write, ordered BRPOP, mixed EXEC runtime errors,
  expiry, deletion/recreation and orphan cleanup. Existing acknowledgement/SIGKILL
  recovery tests run against the direct path. Injected commit/access failures and
  pre-commit aborts check rollback and suppression of success replies.
- Schema-1 files are explicitly rejected without migration. Endpoint existence
  is checked at startup; a full logical audit of interior elements/counts is
  not implemented. General Redis compatibility and reliable worker recovery
  after a pop remain outside this experiment.

## Reproduce

Save the baseline binary before switching branches. Use fresh schema-specific
files; neither binary can open the other schema.

```sh
# At baseline 56e853983a0137b0616aebedc99568dbd908afe8:
cargo build --release --locked
mkdir -p target/direct-lists
cp target/release/kiqme target/direct-lists/kiqme-baseline

# On codex/direct-redb-lists:
cargo build --release --locked
cp target/release/kiqme target/direct-lists/kiqme-prototype
python3 ci/benchmark_lists.py \
  --baseline target/direct-lists/kiqme-baseline \
  --prototype target/direct-lists/kiqme-prototype \
  --output-dir target/direct-lists/final
python3 ci/benchmark_lists.py \
  --baseline target/direct-lists/kiqme-baseline \
  --prototype target/direct-lists/kiqme-prototype \
  --storage memory --depths 100000 \
  --output-dir target/direct-lists/memory-final
# Follow-up when the initial memory sample suggested a regression:
python3 ci/benchmark_lists.py \
  --baseline target/direct-lists/kiqme-baseline \
  --prototype target/direct-lists/kiqme-prototype \
  --storage memory --depths 100000 --trials 5 \
  --output-dir target/direct-lists/memory-repeat

KIQME_CI_BINARY=./target/direct-lists/kiqme-prototype \
  KIQME_CI_STORAGE=persistent KIQME_CI_PORT=16389 bash ci/sidekiq.sh
```

The Ruby environment used `/home/eric/.rbenv/versions/4.0.7/bin` first in PATH.
Local full samples: `target/direct-lists/final/results.json` and
`target/direct-lists/memory-final/results.json`. Progress logs:
`target/direct-lists/bench-final.log` and `bench-memory-final.log`.
The harness deletes only its own completed-run database files; it refuses to
reuse existing paths. Interrupted runs can leave a file requiring a new output
directory or manual cleanup. Binary SHA-256 provenance for this run:

```text
baseline  e658b5cf94b2fec1d364d93823dcffc37d8143fb1bad7db2a47c171c9e7c82a5
prototype 1fc74934d6e8d12d77244b792638f3b65ab09cf822f5969734569450a225c209
```
