# Group commit benchmark · December 18, 2026

These measurements describe the initial group-commit checkpoint.
[Incremental list journals](list-journal-benchmark.md) now replace its remaining
whole-list preparation and measure the in-memory RPOP fix.

Release builds on the development machine: AMD Ryzen 7 PRO 6850U, 16 logical
CPUs, Rust 1.100.1, redis-benchmark 8.12.2. Persistent databases were fresh files
under `target/benchmarks` on ext4; `/tmp` is tmpfs and was avoided. Each run used
an owned server on port 16380, leaving existing servers untouched.

```sh
cargo build --release --locked
mkdir -p target/benchmarks
./target/release/kiqme --bind 127.0.0.1:16380 \
  --data target/benchmarks/after-full.redb
redis-benchmark -p 16380 -3 -n 1000000 -c 100 \
  --threads 4 -P 16 -d 512 \
  -t set,get,incr,lpush,rpop,sadd,hset,zadd,zpopmin -q
```

This is Eric's command with only the port changed. Every requested test
completed. redb used `Durability::Immediate`, with responses released after
commit. In-memory runs omitted `--data`. The baseline executable was built
from commit `92c0cd79197566be78aad148d9820a4596c84698` before editing.

| Command | Memory before, req/s | Memory after, req/s | Persistent after, req/s | Persistent p50, ms |
| --- | ---: | ---: | ---: | ---: |
| SET | 664,452 | 663,130 | 665,779 | 0.983 |
| GET | 996,016 | 797,448 | 665,779 | 1.823 |
| INCR | 570,776 | 570,776 | 362,976 | 3.639 |
| LPUSH | 363,240 | 363,372 | 15,468 | 55.519 |
| RPOP | 796,813 | 570,776 | 38,710 | 37.119 |
| SADD | 665,779 | 664,011 | 798,722 | 1.367 |
| HSET | 570,451 | 570,451 | 798,722 | 0.983 |
| ZADD | 499,500 | 499,500 | 798,722 | 1.511 |
| ZPOPMIN | 998,004 | 997,009 | 998,004 | 1.087 |

These are single runs, not confidence intervals. The reported full runs ran
sequentially after integration checks finished. Earlier passes varied (for
example, durable INCR reached about 400,000 req/s). Shared list payloads add
reference-counting costs, and the memory measurements also vary across other
commands. Repeated measurements are needed before attributing differences.
The final in-memory run includes removal of a redundant per-request clock
read found during the initial comparison.

A shorter durable INCR comparison used the same flags with `-n 10000 -t incr`:

| Version | Requests/sec | p50, ms |
| --- | ---: | ---: |
| Before | 797.45 | 1924.095 |
| After | 39840.64 | 4.863 |

That matched-size sample improves throughput about 50×. The short after run
is sensitive to benchmark startup/reporting overhead; the full million-request
run above reaches 362,976 req/s. The baseline was sampled at 10,000 requests,
so a 500× claim from comparing the differently sized runs would overstate the
precision of this experiment.

The default benchmark repeatedly uses the same keys/values/members. Grouping
can collapse many INCR updates into one final durable record while retaining
every ordered reply. Repeated identical SET/HSET/ZADD and duplicate SADD often
produce no changed records; most ZPOPMIN calls encounter an empty set. Those
rates do not represent a workload of distinct persistent writes. LPUSH grows
a roughly 512 MB queue and RPOP drains it. Their preparation remains
O(queue length) per group, even after sharing immutable payloads and merging
borrowed identities instead of encoding unchanged list elements.

Eric's Redis configuration (`appendonly no` plus periodic `save`) uses
snapshots. Its throughput comparison has a different durability boundary
from kiqme's reply-after-Immediate-commit path.

Local raw logs are ignored artifacts in `target/benchmarks/`: `before-incr.txt`,
`after-incr.txt`, `after-full.txt`, `before-memory.txt`, `after-memory.txt`.
The saved baseline executable is `kiqme-before`. Use a fresh database path
when reproducing the persistent run.
