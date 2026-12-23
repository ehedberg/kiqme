# Running kiqme

## Standalone binaries

Tarballs are available for Linux. On macOS, [run kiqme with Docker or
build it with Cargo](../README.md#run-on-macos).

Wait for **Release binaries** to finish on the published release. In a new
directory, set `tag` to the desired release and choose `platform` using
`uname -sm`.

| Host | Platform |
| --- | --- |
| Linux x86_64 | `linux-x86_64-musl` |
| Linux aarch64 | `linux-aarch64-musl` |

Run the following with Bash and authenticated GitHub CLI. The checksum
checks the downloaded bytes. The attestation ties the archive to this
repository's release workflow and tag.

```bash
set -euo pipefail
repo=ehedberg/kiqme
tag=v0.3.0 # replace with a published tag that has binary assets
platform=linux-x86_64-musl
dir="kiqme-$tag-$platform"
archive="$dir.tar.gz"
gh release download "$tag" --repo "$repo" -p "$archive" -p SHA256SUMS-binaries
awk -v file="$archive" '$2 == file' SHA256SUMS-binaries > selected.sha256
if command -v sha256sum >/dev/null; then
  sha256sum -c selected.sha256
else
  shasum -a 256 -c selected.sha256
fi
gh attestation verify "$archive" --repo "$repo" \
  --signer-workflow "$repo/.github/workflows/binaries.yml" --source-ref "refs/tags/$tag"
tar -xzf "$archive"
cd "$dir"
./kiqme --config kiqme.toml.example --check-config
./kiqme
```

The default server listens on loopback port 6380 and loses data on exit.
For persistence, replace the final `./kiqme` command with the following
so replacing the release directory leaves the database intact.

```sh
mkdir -p -m 700 ../kiqme-data
./kiqme --data ../kiqme-data/kiqme.redb
```

See the extracted README and sample config for more options.

## Recovery modes

Start with a fresh database. Storage schema 3 requires a permanent companion
file in every persistent mode. Older databases, journals and snapshots cannot
be upgraded in place. Preserve the old files separately.

```sh
kiqme --data live.redb --recovery-mode full
```

Set `recovery_mode = "full"` in TOML or `KIQME_RECOVERY_MODE=full` in the
environment for the same behavior. Remove the old boolean setting.

| Mode | While the primary opens and pending jobs replay |
| --- | --- |
| `off` (default) | Wait to accept connections until all data is ready. |
| `enqueue` | Accept setup and Sidekiq producer writes. Workers should wait. |
| `full` | Also accept worker startup, heartbeats, controls, job outcomes and Busy page reads. |

Both early modes require `--data` and dedicated Sidekiq keys. Review the
[reply semantics](commands.md#full-recovery) before using custom middleware.
In full mode, workers may start once kiqme accepts connections. Jobs remain
unavailable for delivery until replay completes. The Busy page shows live
heartbeats and saved queue and sorted set totals without a freshness label.
The rest of the Web UI may still return errors. A reconnect can fail while
the socket is offline, and application startup hooks using other commands
can still see LOADING.

Check the listening log event for full readiness. In full mode,
`INFO persistence` reports `loading:1` during replay and `loading:0` afterward.
PING and LLEN can both succeed early. The server binds the metrics socket before accepting jobs.
The HTTP handler and snapshot processing start after replay. INFO and
Prometheus include connections and network activity from early admission.
On fatal startup failure the server cancels pending socket I/O. A process
watchdog enforces the shutdown timeout even if a blocking recovery task
prevents runtime teardown. A producer that loses its connection may have
an unacknowledged committed write.

Keep `live.redb.ingress` on durable storage beside the primary, with space for
all incoming jobs. On Unix, kiqme creates the journal with mode `0600`
(subject to umask) and removes group and other access on reopen. It syncs
the journal directory before accepting jobs and the primary directory
before retiring journal entries. Job writes commit to the journal before the server
replies. Worker data and metrics commit directly in the same companion
database. Startup drains pending writes in every mode.

Reserve the `.ingress` path for kiqme. Startup rejects foreign files and
symbolic links. On Unix it also rejects hard-linked journals. After an
unclean journal shutdown, kiqme first checks a private copy in the same
directory because redb must repair the file to read its schema. Allow
temporary space for another copy of the journal. This can delay admission
after a crash during recovery.

Keep both files together across restarts. Restore snapshots to a fresh path
without an old journal. A snapshot excludes later ingress. Never run multiple
instances against the same data or use aliases for its path.
If the primary cursor is below the journal’s retired sequence or above its
tail recorded before admission, startup stops before replay. Both checks
must pass before kiqme clears the saved tail, even across repeated restores.
Preserve both files, including any newly acknowledged jobs, and reconcile
the mismatched copies before restarting. The cursor check cannot identify every mismatched backup.
The immutable header lets kiqme verify the pair ID before admission even
after an unclean shutdown. The cursor check still requires opening the
primary. Never combine files from different backups, even if the filenames
match.

A primary open error or incompatible key type stops startup. Preserve both
files and resolve the underlying problem before retrying. Pipelines and concurrent
clients can share a durable journal commit. Replay commits up to 128 journal records
per primary transaction with their sequence cursor. Only cleanup of rows
already committed to the primary can be deferred. After a crash those rows
may reappear and the primary cursor prevents replaying them twice. Sustained
traffic can still delay full readiness. See the [cutover measurements](recovery-close.md).
After the final durable flush the recovery thread publishes the primary.
The companion stays open. A client retry after losing a reply can still
enqueue twice. A lost reply to a signal pop can still lose that signal.

## Container image

Build a local image with `docker build -t kiqme:local .`. The production image
uses the GNU build and distroless Debian 13. It runs as UID/GID 65532, has no
shell, defaults to listening on port 6380 on all container interfaces, and
writes no database unless persistence is enabled. Publish the port only to a
trusted network. The example limits it to host loopback and gives redb a
writable named volume while keeping the image filesystem read-only:

```sh
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges \
  --stop-timeout 40 \
  -p 127.0.0.1:6380:6380 \
  --mount type=volume,source=kiqme-data,target=/data \
  -e KIQME_DATA=/data/kiqme.redb kiqme:local
```

A bind mount at `/data` must be writable by UID/GID 65532. Passing explicit
arguments after the image replaces its default command arguments. If you
pass a mounted config file with `--config`, set `bind = "0.0.0.0:6380"`
in that file for published ports to work. Use `--check-config` to validate
settings, and supply passwords separately rather than baking them into
the image.

Keep the container stop timeout longer than kiqme's configured shutdown
deadline (30 seconds by default). See [graceful shutdown](#graceful-shutdown).

The Production image workflow builds and smoke-tests natively on Linux
amd64 and arm64. Only published GitHub releases with server tags such as
`v0.2.0-alpha.1` publish images to GHCR. Chart releases skip image jobs. BuildKit
uploads each candidate without a tag. Each native runner pulls its candidate
by digest and smoke-tests it. A failed test can leave untagged images in GHCR.
After both pass, the workflow uses those same digests without rebuilding.
For example, a release named `v0.1.0` publishes the images to
`ghcr.io/ehedberg/kiqme` as `v0.1.0-amd64` and `v0.1.0-arm64`, plus
the multi-architecture tag `v0.1.0`. There is no floating `latest` tag.
Check the package's visibility before distributing pull instructions.

### Verify a release

Wait for the Production image workflow to succeed. Release assets appear
before tagging, and tags can appear before signing finishes. The workflow
uses GitHub OIDC for keyless Cosign signatures on the index and both
platform manifests. GitHub attestations cover index assembly, each platform
build and its SPDX SBOM, and the checksum file. Each SBOM inventories the
final image, so it may omit statically linked Rust dependencies that
Syft cannot identify.

Run this in an empty directory with Bash, GitHub CLI, Cosign and GNU
coreutils. Set the tag to the release you intend to deploy.

```bash
set -euo pipefail
repo=ehedberg/kiqme
tag=v0.1.0
workflow="$repo/.github/workflows/image.yml"
ref="refs/tags/$tag"
verify=(--repo "$repo" --signer-workflow "$workflow" --source-ref "$ref")

gh release download "$tag" --repo "$repo" -p SHA256SUMS -p 'kiqme*.json'
gh attestation verify SHA256SUMS "${verify[@]}"
sha256sum --check --strict SHA256SUMS

for file in kiqme.index.json kiqme-{amd64,arm64}.manifest.json; do
  digest=$(sha256sum "$file" | cut -d ' ' -f1)
  image="ghcr.io/$repo@sha256:$digest"
  cosign verify --certificate-identity "https://github.com/$workflow@$ref" \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com "$image"
  gh attestation verify "oci://$image" "${verify[@]}"
  if [[ "$file" != kiqme.index.json ]]; then
    gh attestation verify "oci://$image" "${verify[@]}" --predicate-type https://spdx.dev/Document/v2.3
  fi
  echo "$file  $image"
done
```

Deploy the printed index reference by digest for automatic platform selection.
The manifest and index files are the exact registry bytes. Reformatting
the JSON changes their digests.

### Retry a failed image publication

Re-run the failed publish job while the original candidate artifacts are
available (one day). The job checks existing assets byte for byte before
changing tags. It uploads SHA256SUMS first, then fills in missing files.
A rebuild can change digests or SBOM timestamps. If the files conflict,
inspect the existing release and use a new release tag for a different
build. The workflow preserves completed assets. After checking for conflicts,
it rechecks and removes only empty `starter` placeholders left by failed
uploads of expected files.

## Configuration

Each setting uses the first available value in this order.
**Command line > environment > TOML file > built-in default.**
Select a file with `--config PATH` or `KIQME_CONFIG`. The flag wins if both
are set. Without either, kiqme skips file loading. Relative paths resolve
from the process working directory. Unreadable files, unknown keys and
incorrect TOML types prevent startup.

Copy [kiqme.toml.example](../kiqme.toml.example) for a complete list of settings
and defaults, or save this shorter example as `kiqme.toml`.

```toml
bind = "127.0.0.1:6380"
data = "./kiqme.redb"
max_connections = 64
log_format = "json"
shutdown_timeout = 20
```

`KIQME_MAX_CONNECTIONS=96 cargo run -- --config kiqme.toml --max-connections 128`
uses 128 connections and keeps the other file settings.

Validate the effective settings or inspect them as TOML without starting the server.

```sh
kiqme --config kiqme.toml --check-config
kiqme --config kiqme.toml --print-config
```

Both commands apply overrides and return a nonzero exit status on invalid
settings. They skip DNS lookups, port binding and storage access. Use
`--check-config` for a short success message. With `--print-config` (alone
or with both flags), stdout contains only TOML. Unset options are omitted
and a nonempty password appears as `"[REDACTED]"`. Restore the password
before using that output as a configuration file.

Run `kiqme --help` for all flags and environment names. Every server flag
has a top-level TOML key with underscores in place of hyphens. For example,
`--slow-operation-ms` maps to `slow_operation_ms` and `KIQME_SLOW_OPERATION_MS`.
Use integers for counts, byte sizes and durations, and quoted strings for
everything else. Environment names always use the uppercase TOML key prefixed with
`KIQME_`.

| Flag | Environment | TOML |
| --- | --- | --- |
| `--recovery-mode` | `KIQME_RECOVERY_MODE` | `recovery_mode` |
| `--requirepass` | `KIQME_REQUIREPASS` | `requirepass` |
| `--log-filter` | `KIQME_LOG_FILTER` | `log_filter` |

When upgrading, rename `KIQME_PASSWORD` to `KIQME_REQUIREPASS` and `RUST_LOG`
to `KIQME_LOG_FILTER` before restarting. The old names are ignored. If the old
password variable was your only authentication setting, the server will start
without authentication until you rename it.

Protect files containing passwords and keep them out of version control.
An empty password disables authentication for the default user.

## Authentication

Authentication is opt-in. Set `KIQME_REQUIREPASS` in the server environment or pass
`--requirepass PASSWORD` (overrides the environment). Invalid UTF-8 passwords
are rejected at startup without logging the value. An empty password disables
authentication, as with Redis requirepass. By default the username is `default`;
`--username worker` selects a single named user instead and requires a nonempty
password. That user has full access to all supported commands and databases.
Multiple users, ACL rules, ACL commands and runtime credential rotation are not
implemented. Restart the server to change credentials; credentials are not stored
in the data file.

Clients can use `AUTH password` for the default user, `AUTH username password`,
or `HELLO 3 AUTH username password`. Unauthenticated commands return NOAUTH;
invalid credentials return WRONGPASS. HELLO SETNAME validates and acknowledges
the name without retaining it. Authentication is per connection, including for
blocking commands and transactions. Failed authentication preserves an existing
login and failed HELLO leaves the protocol unchanged.

For Sidekiq, set `REDIS_URL=redis://default:secret@127.0.0.1:6380/0` in the client
environment (use the configured username for a named user). Prefer the server
environment variable over a command-line password to avoid process-list exposure.
Passwords are sent in plaintext over TCP; kiqme does not implement TLS. Use a
trusted network or a TLS proxy. The separate Prometheus listener remains
unauthenticated.

## Persistence

Without `--data`, data lives in memory and is lost on restart. Use
`cargo run -- --data ./kiqme.redb` for redb-backed persistence. Commits are
durable before successful replies. Buffered pipelines and concurrent clients
share bounded group commits; EXEC and scheduler operations remain atomic, and BRPOP
preserves connection ordering. Expiration deadlines survive restarts and include downtime.
Persistent lists live directly in redb; memory mode
retains `VecDeque`. Schema 2 rejects schema-1 files without migration. Use a fresh
file when comparing branches. List pushes/pops change individual records; only
list metadata stays in the in-memory keyspace. Deep list pagination walks records.
See [the prototype and matched benchmarks](direct-lists-benchmark.md) and
[the comparison with actual Redis](redis-lists-benchmark.md).
The persistent page cache defaults to 16 MiB; override with `--cache-bytes`
(for example, `--cache-bytes 16777216`). Startup additionally uses up to 2 MiB of
temporary read windows, discarded after open, to accelerate full integrity
verification. See [startup measurements and cache tuning](startup-benchmark.md).
[The 128 MiB container capacity test](memory-capacity.md) verifies acknowledged
list data through SIGKILL, recovery and a checked drain using a bounded profile.
See [storage design, format and limits](storage.md).

## On-demand backups

On Unix, start a persistent server with a nonempty snapshot path. After the server
reports ready, send SIGUSR1 to that process only. **Without this option SIGUSR1
can terminate the server.**

```sh
./target/release/kiqme --data live.redb --snapshot-dir ./backups &
pid=$!
# Once ready, request a snapshot
kill -USR1 "$pid"
```

Each completed backup appears as a new `backups/kiqme-<unix-nanoseconds>.redb`
file. The server logs `snapshot_complete` after syncing the directory or
`snapshot_failed` if publication fails. A `snapshot_published_unsynced` warning
means the file is visible but its directory entry may be lost on power failure.
Requests received during database recovery wait for it to finish. Requests run
one at a time and repeated signals may coalesce. Allow space for a full
copy and extra live database growth while writes continue. Protect the files
like production data and manage retention yourself.

To restore, stop workers and the old server, copy a completed snapshot to a
fresh path, then start the same kiqme version with `--data` pointing to that
copy. Allow space for a temporary copy while kiqme installs the pair header.
All logical databases reflect one committed point when the background
read starts. Expiration clocks keep running. Jobs popped before that point
are absent, jobs processed since then may replay, and later enqueues are lost.
Review scheduled jobs and retries before restarting workers.

## Monitoring and logging

```sh
cargo run -- --metrics-bind 127.0.0.1:9121 --log-format json --slow-operation-ms 100
curl http://127.0.0.1:9121/metrics
```

Prometheus HTTP exposition is opt-in through `--metrics-bind`. The listener
has no authentication; choose an address reachable by your monitoring system.
`GET /metrics` serves Prometheus text format. INFO remains available over RESP2/3.
There is no OTLP export.

Both interfaces use the same instrumentation for uptime, connections, blocked
clients, network bytes, request counts, error replies, durable commits and slow
operations. Prometheus additionally exposes execution and store-phase histograms.
Command labels use a fixed vocabulary; unknown names become `UNKNOWN`. Keys,
arguments, queue names and job payloads are excluded from labels and diagnostics.

Requests are counted once when handled, including MULTI queueing; EXEC children
are not counted again. A canceled BRPOP is counted once and has its own cancellation
counter. `kiqme_request_errors_total` counts top-level RESP errors;
`kiqme_error_replies_total` and INFO's `total_error_replies` also include EXEC
child errors and protocol errors. These are execution observations, not counts of
replies successfully delivered or writes acknowledged as durable. A failed commit
increments `kiqme_storage_errors_total` and sets `kiqme_store_available` to zero.

Memory measurements have separate meanings and lifetimes:

| INFO field | Prometheus metric | Meaning |
| --- | --- | --- |
| `used_memory`, `allocator_allocated` | `kiqme_allocator_allocated_bytes` | Live bytes in process-wide Rust global-allocator blocks |
| `used_memory_peak` | `kiqme_allocator_allocated_peak_bytes` | Allocator high-water mark since process start |
| `used_memory_rss` | `kiqme_process_resident_memory_bytes` | Current OS-reported process RSS |
| `kiqme_used_memory_rss_peak` | `kiqme_process_resident_memory_peak_bytes` | RSS high-water mark maintained by the OS |
| `kiqme_dataset_logical_bytes` | `kiqme_dataset_logical_bytes` | Stored key/value bytes, including persistent list payload on disk |
| `kiqme_dataset_logical_peak_bytes` | `kiqme_dataset_logical_peak_bytes` | Largest logical dataset at a command boundary since store initialization |

The executable retains the System allocator and wraps allocation, zeroed allocation,
reallocation and deallocation with atomic accounting. Linux (glibc/musl) and Apple
platforms use native usable-block sizes, including size-class rounding. Other targets
count requested allocation sizes; `kiqme_memory_measurement` and the Prometheus
`kiqme_allocator_info` label identify the source. Allocator bytes include Rust
collections, connection buffers, transactions, telemetry and redb cache allocations.
They exclude retained free arena pages, allocator metadata outside the live blocks,
stacks, mapped files and allocations that bypass Rust's global allocator. **RSS is
separate** and can remain high after jobs drain and their allocations are freed.

Linux reads the kernel's VmRSS/VmHWM counters from `/proc/self/status`; Apple platforms
use Mach task resident size and maximum resident size. RSS has the OS's accounting
precision, rather than being an allocator estimate. If unavailable, RSS fields are
omitted and `kiqme_rss_available` / `kiqme_process_rss_available` are zero.

Allocator peaks update on allocation events; RSS peaks come from the OS. Logical
bytes and their peak update on command mutations, including EXEC children, using
cached collection byte counts. These peaks require neither monitoring reads nor
`--metrics-bind`. Allocator/RSS peaks have process lifetime; logical peaks have
store lifetime and are initialized from recovered data, not persisted history.
Realloc backend-internal temporary storage is outside the global-allocator counters.

Logical bytes exclude all container/allocator overhead. They include expired values
until access or the expiry sweep reclaims them, and peak tracking includes states
later rolled back after storage failure. Current logical bytes are restored on
rollback. A drained queue can correctly leave 13 logical bytes (`queues` plus
`default`), while allocator/RSS usage and the retained peaks remain much larger.

Only live keyspace counts (`kiqme_keys`, `kiqme_expiring_keys`) are sampled, at startup
and every 15 seconds when metrics are enabled, and on INFO Keyspace. Sampling holds
store/database locks and can delay commands with many keys; it does not traverse
collection contents or perform writes. `kiqme_keyspace_sample_timestamp_seconds`
exposes freshness (zero means no sample has completed). HTTP scrapes take no database
locks. Live keyspace counts across databases are not snapshots of concurrent memory
writes. Failed stores stop background keyspace sampling.

`kiqme_request_execution_seconds` measures execution and reply encoding, excluding
execution-gate waits, durable commits, writer admission and socket I/O. EXEC includes
its children's execution; BRPOP sums completed queue checks and excludes encoding.
Intentional producer waits have a separate `kiqme_blocking_wait_seconds` histogram
and do not trigger slow-operation logs. `kiqme_operation_seconds{phase="gate"}`
measures execution-gate acquisition, `phase="writer_queue"` measures persistent
admission/scheduling, and `phase="commit"` measures redb's durable finish.
The commit histogram includes durable enqueue groups and primary replay
batches. Journal housekeeping is excluded. The configured slow-operation
threshold applies from the start of enqueue admission. These
measurements are not an end-to-end client latency histogram; execution in a group
can precede its shared commit, and phases can overlap across requests.

Logs go to stderr. `--log-format text` is the default; `json` emits one structured
JSON event per line. `KIQME_LOG_FILTER` controls levels (default `info`). Startup events
include version, storage mode, bind address, limits and startup/recovery duration.
Storage failures are errors; routine disconnect/protocol diagnostics are debug
level. Repeated expiry failures are logged once until recovery.

`--slow-operation-ms` defaults to 100; zero disables slow detection. Requests,
gate waits, writer queue waits and commits crossing the threshold increment
`kiqme_slow_operations_total`. At most one slow event is logged per second per
store, with suppressed events counted in `kiqme_slow_logs_suppressed_total`.
Logs identify the phase, fixed command name (when applicable), elapsed time and
error outcome. Command diagnostics contain no request arguments.

The executable uses a bounded, nonblocking log writer (1,024 queued lines), so a
slow stderr consumer cannot stall writes. Full queues drop logs; the cumulative
`kiqme_log_lines_dropped` gauge is refreshed by the one-second maintenance loop.
Abrupt termination can lose buffered logs.

## Graceful shutdown

Send SIGTERM or SIGINT on Unix, or press Ctrl-C. The server stops accepting
connections and snapshot requests, closes idle connections and wakes clients
waiting on empty BRPOP queues. It finishes submitted pops, complete commands
already buffered for execution, active commits, replies and any running snapshot.
After a successful BRPOP, the server processes buffered commands in order.
If shutdown cancels a waiting BRPOP, the connection closes and later commands
in that pipeline are discarded. A MULTI without EXEC is also discarded.
Stop producers and workers first if you need
to avoid disconnects during deployment.

On Unix a dedicated signal thread starts the deadline even when all runtime
workers are busy. The default deadline is 30 seconds. Set `--shutdown-timeout SECONDS` to a
positive integer and allow longer than this in the service manager. The server
logs `shutdown_started`, closes storage after draining, logs `shutdown_complete`
and flushes buffered logs on normal exit. If the deadline expires, the process
exits with status 1. A committed write may have no reply, logs may be lost and
a partial snapshot may remain under a temporary name. Memory-only data is
discarded on exit. Shutdown does not create a snapshot.
