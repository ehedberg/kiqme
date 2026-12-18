# Incremental list journal benchmark · December 18, 2026

The before executable is the initial group-commit implementation at
`9df047508686182893caa17c74e277ae438d2c69`, saved before editing. The after
executable is this change, also built with `cargo build --release --locked`.
Machine: AMD Ryzen 7 PRO 6850U, 16 logical CPUs; Rust 1.100.1 and
redis-benchmark 8.12.2. Runs executed sequentially after tests finished.
Persistent files were fresh redb databases under `target/benchmarks` on ext4.
Both versions use Immediate durability and reply only after commit.

Start each owned server on an unused port, with a fresh file for each run:

```sh
mkdir -p target/benchmarks
./target/release/kiqme --bind 127.0.0.1:16380 \
  --data target/benchmarks/fresh-list-test.redb
```

In another terminal, run Eric's full command with only the port changed:

```sh
redis-benchmark -p 16380 -3 -n 1000000 -c 100 \
  --threads 4 -P 16 -d 512 \
  -t set,get,incr,lpush,rpop,sadd,hset,zadd,zpopmin -q
```

All nine tests completed against each version. LPUSH grows the benchmark's
single queue to one million 512-byte elements; RPOP drains it. Other tests
mostly repeat the same keys/values/members, so many updates are no-ops and
ZPOPMIN is mostly empty. Those rates represent this specific command mix.

| Persistent command | Before, req/s | After, req/s | Before p50, ms | After p50, ms |
| --- | ---: | ---: | ---: | ---: |
| SET | 798,722 | 798,085 | 0.935 | 0.967 |
| GET | 798,085 | 665,336 | 1.527 | 1.895 |
| INCR | 398,883 | 399,042 | 3.415 | 3.503 |
| LPUSH | 14,709 | 61,353 | 58.175 | 12.399 |
| RPOP | 38,752 | 120,890 | 37.823 | 11.831 |
| SADD | 999,001 | 998,004 | 1.215 | 1.327 |
| HSET | 665,779 | 665,779 | 0.983 | 1.023 |
| ZADD | 798,722 | 798,722 | 1.527 | 1.615 |
| ZPOPMIN | 999,001 | 998,004 | 1.071 | 1.191 |

Persistent LPUSH improves **4.17×**, and RPOP **3.12×**.
The disk format, group limits and durability boundary are unchanged. The
successful endpoint path journals touched IDs and payloads, rather than
copying/scanning every surviving list element. redb's index/write/commit costs
remain, so these operations are still slower than their in-memory equivalents.

For the memory regression, each version ran three alternating trials with the
same flags but `-t lpush,rpop`, without `--data`. Each trial uses a fresh server,
pushes one million elements and then pops all of them.

| Memory trial | Before LPUSH, req/s | After LPUSH, req/s | Before RPOP, req/s | After RPOP, req/s |
| --- | ---: | ---: | ---: | ---: |
| 1 | 363,240 | 363,240 | 665,336 | 796,178 |
| 2 | 363,240 | 363,240 | 664,894 | 665,779 |
| 3 | 363,240 | 363,240 | 664,894 | 796,813 |

Median memory RPOP improves from **664,894 to 796,178 req/s**
(**19.7%**). Median RPOP p50 goes from
2.167 to 1.471 ms.
A saved pre-group-commit executable (commit
`92c0cd79197566be78aad148d9820a4596c84698`, before per-element Arc payloads)
measured 798,085 RPOP req/s in one reference run. The new median
is close to that original level. Memory LPUSH's median is unchanged.

There is run-to-run variation, including one slower after RPOP trial. These
are development-machine samples, not statistical confidence intervals or a
claim of Redis-equivalent performance. Initial group-commit measurements are
retained in [the earlier report](group-commit-benchmark.md).

Tests check the complexity mechanism without timing thresholds: editing a
10,000-element queue records only the two changed IDs plus TTL metadata.
Mixed binary-safe operations are compared with the unjournaled memory store,
including repeated reopen. Failure injection verifies rollback of incremental
and promoted journals; expiry, drain/recreate, ID reuse and acknowledged-list
SIGKILL recovery have dedicated coverage.

LREM still scans for matches. Whole-key deletion/replacement and expiry still
visit the records they remove. Failed-group rollback can rebuild the queue;
these costs remain outside the ordinary successful endpoint path.

Raw local logs (ignored): `target/benchmarks/list-before-full.txt`,
`list-after-full.txt`, `list-memory-before-{1,2,3}.txt`,
`list-memory-after-{1,2,3}.txt` and `list-memory-original.txt`. The baseline
executable is `target/benchmarks/kiqme-group-before-lists`.


## Mutation-boundary refactor follow-up

The review follow-up moved journaling from a command classifier into store
mutation methods and extracted typed family operations. A matched release-build
check compared baseline commit `68f731f185dbeaecb8b3adbbdc41ec9995f4a93e` (saved as
`target/benchmarks/kiqme-pre-store-refactor`) with the working tree. The same
machine, ext4 directory and command above were used, with fresh files and an
owned server on port 16380. Tests finished before these sequential runs began.
All nine million-request benchmark tests completed for both versions, using
Immediate durability.

| Persistent command | Before, req/s | After, req/s |
| --- | ---: | ---: |
| SET | 665,336 | 798,722 |
| GET | 665,336 | 798,722 |
| INCR | 398,883 | 399,361 |
| LPUSH | 60,445 | 60,456 |
| RPOP | 117,330 | 124,719 |
| SADD | 999,001 | 999,001 |
| HSET | 665,779 | 798,722 |
| ZADD | 797,448 | 798,722 |
| ZPOPMIN | 999,001 | 998,004 |

Memory list checks again used three alternating million-request trials per
version, with the same flags and `-t lpush,rpop`, without `--data`.

| Trial | Before RPOP, req/s | After RPOP, req/s |
| --- | ---: | ---: |
| 1 | 797,448 | 798,085 |
| 2 | 798,085 | 796,813 |
| 3 | 796,178 | 798,085 |

Median memory RPOP is **797,448 before / 798,085 after**. Persistent
LPUSH is essentially unchanged in this sample; RPOP and INCR also preserve the
previous improvement. Other rates vary by run, so this is a regression check
rather than a claim that the refactor improves every command's throughput.

Raw logs: `target/benchmarks/review-before-full.txt`, `review-after-full.txt`,
`review-memory-before-{1,2,3}.txt` and `review-memory-after-{1,2,3}.txt`.
