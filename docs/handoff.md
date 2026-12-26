# kiqme project handoff

## Upstream maintenance

Review Dependabot PRs weekly and merge manually after review and green CI.
Keep auto-merge off. Expedite applicable security fixes and release urgent
security, data integrity or operational fixes as soon as verified.

- Review grouped Cargo patches briefly. Read changelogs for minor updates.
  Review breaking changes individually with targeted tests, including
  incompatible pre-1.0 updates. Check Tokio changes for scheduling, shutdown,
  cancellation and networking effects.
- Review redb separately every time. Check format, durability, recovery and
  migration notes even when the database upgrade test passes.
- Review grouped GitHub Actions patches and minors together, and major
  updates individually. Review Docker updates individually. Check toolchain
  changes for compiler and performance regressions.
- Keep testing Sidekiq against upstream main. Advance the pinned baseline
  deliberately after reviewing command and scheduler changes.

Aim for a monthly patch release (for example, 0.2.1) when runtime dependencies,
the production image or compatible fixes change. Skip months with only CI or
development changes. Use a minor release (for example, 0.3.0) for features
or intentional compatibility changes and document any migration steps.

### Database upgrade check

CI builds the latest stable server and the candidate with separate locked
builds. The stable server writes a disposable database and ingress file.
After clean shutdown the candidate reads and modifies the data, then restarts
to verify durability and FIFO order. This covers forward upgrades only.
Run locally with two built binaries from the repository root.

```sh
python3 ci/database_upgrade.py /path/to/stable/kiqme target/debug/kiqme
```

After each stable server release, update the previous server commit SHA and
tag comment in [CI](../.github/workflows/ci.yml) for the next development
cycle. Keep the old baseline through release testing. Investigate failures
before merging. Follow the [schema migration policy](storage.md#schema-migration-policy)
starting with schema 3. When schema 4 is needed, implement the migration
framework and add coverage for the full upgrade path from schema 3 before
advancing the rolling CI baseline.

## Prepare a release

Prepare the server and Helm chart in separate commits. The helper edits
local files only. It never commits, creates tags or publishes releases.

1. Run `python3 ci/prepare_release.py server 0.2.0` with the intended version.
   This updates Cargo.toml and runs `cargo check` to refresh Cargo.lock.
   Review both files, commit them together and merge. Publish a GitHub
   Release tagged `v0.2.0` at the merged commit. Wait for Production image
   and Release binaries to succeed. After crates.io setup, also wait for
   Publish crate on new server versions.
2. With GitHub CLI authenticated, run `python3 ci/prepare_release.py chart 0.2.0`.
   This downloads the published image index, verifies the pinned image’s
   attestation for that tag and updates Chart.yaml. To release the chart
   independently, append `--chart-version 0.2.1` to reuse server v0.2.0.
   Review and merge the chart change, then push the matching chart tag
   (for example, `helm-v0.2.0` for chart 0.2.0). Wait for Helm to succeed.

## crates.io

For the initial release, use a clean checkout with the packaging changes.
Run `cargo publish --dry-run --locked`, then `cargo publish --locked` with
your crates.io credentials. Configure Trusted Publishing on the kiqme crate
for GitHub owner `ehedberg`, repository `kiqme`, workflow `crates.yml`.
Leave the environment blank. No repository token secret is needed.

For subsequent versions, publishing a GitHub Release tagged `v<version>`
runs [Publish crate](../.github/workflows/crates.yml). The tag must match
Cargo.toml. Never reuse the manually published version. CI runs the publish
dry run without credentials. Check `cargo package --list` when adding files
required at build time, since Cargo.toml explicitly lists package contents.

## Standalone release binaries

[Release binaries](../.github/workflows/binaries.yml) packages both static
Linux musl targets for published v-prefixed releases.
The matrix treats Rust warnings as errors and strips symbols before packaging.
The extracted binaries therefore have fewer symbol names in crash traces.
Pull requests build and smoke-test both Linux archives. For Apple silicon,
PRs run `cargo check --release --locked --target aarch64-apple-darwin --bin kiqme`
on Linux. This checks compilation only. Dry runs and releases package Linux
archives independently of the Apple check.

To rehearse a release, choose **Actions → Release binaries → Run workflow**.
Download `kiqme-release-preview` from the run. It contains both tested
tarballs labeled `v0.0.0-ci` and the verified `SHA256SUMS-binaries` file.
Manual runs use read-only permissions and skip attestations and publication.
Both manual runs and releases check the manifest against the collected archives.
Run `python3 -m unittest discover -s ci -p 'test_release*.py'` and
`actionlint .github/workflows/binaries.yml` locally.

Before tagging a release, update the package version in Cargo.toml and
Cargo.lock. Release builds check the extracted binary’s `--version` against
the tag without its leading `v`. PR and manual runs use a synthetic tag.

For interrupted uploads rerun failed jobs to reuse the tested artifacts.
The shared uploader checks existing bytes before filling gaps. A full
rebuild may differ, so investigate conflicts and preserve completed assets.
The image workflow owns SHA256SUMS and binaries use SHA256SUMS-binaries.
On the next prerelease, follow the [download checks](operations.md#standalone-binaries)
for each target and confirm both archive attestations.

## Kubernetes packaging

The [Helm chart](../charts/kiqme/README.md) deploys a single StatefulSet
with a persistent database pair. Generated Secrets are bound to the claim
by its UID or a shared storage identifier. The ClusterIP defaults to 6379 and targets
6380. Helm retains the generated password and storage by default. Offline
rendering requires an existing Secret. See the chart guide for recovery.

Chart 0.1.0 is unsigned. Starting with 0.1.1, update both `appVersion`
and `annotations.kiqme.io/image-digest` in Chart.yaml when changing servers.
Use the SHA-256 of the release's `kiqme.index.json` with the `sha256:` prefix.
Both PR and tag checks verify the packaged chart's image against the
release index and the image workflow's GitHub attestation. PR lifecycle
tests use a local build. Tag tests let kind pull the pinned index.

Run these from the root with Helm 4, kubectl, kind, Docker, Ruby 3.2+
and Sidekiq 8.1.6. Use a disposable cluster. The test creates a namespace,
runs the packaged chart and deletes the namespace on exit. Helm and kubectl
use a private snapshot of the selected kind context throughout the test.

```sh
bash ci/helm_render.sh
kind create cluster --name kiqme-chart
docker build -t kiqme:chart-test .
kind load docker-image kiqme:chart-test --name kiqme-chart
mkdir -p target/helm
helm package charts/kiqme -d target/helm
bash ci/helm.sh target/helm/kiqme-0.1.1.tgz --set image.repository=kiqme,image.tag=chart-test
kind delete cluster --name kiqme-chart
```

To release, bump Chart.yaml independently of the server and push the
matching Git tag (for example, `helm-v0.1.1`), or create that tag when
publishing a GitHub Release. The tag push triggers the Helm workflow, which
tests the package before publishing the same archive to GHCR. Publishing
release notes for an existing tag does not push it again. The Production
image workflow skips its jobs for chart releases.
Publishing is serialized per tag. The publisher checks the tested checksum,
looks up the public GHCR manifest and pushes only for a confirmed missing
version. It pulls by digest and requires identical archive bytes before
signing with keyless Cosign and attesting the archive and manifest separately.
If signing fails, rerun the failed job to reuse the original tested artifact
and published digest. If the bytes differ, publish a new chart version.
Wait for all steps to succeed. Verify the public pull and the chart guide's
signed installation steps in a clean namespace before announcing a release.

## Restart reliability

[Recovery modes](operations.md#recovery-modes) replace the old boolean.
The CLI uses `RecoveryCoordinator::paired` in all persistent modes.
Keep `.ingress` with the primary, even in off mode. Use fresh schema 3 files.
The primary starts with an immutable pair ID checked before admission,
including after SIGKILL. Recreate pre-header development databases.
Use `RecoveryCoordinator::paired` for paired snapshots and live data.
Standalone `Store::open` rejects either half and paired snapshots.
Worker state lives in the companion both during replay and afterward.
Counters and metrics commit there directly, so replay cannot double them.
See [command boundaries](commands.md#full-recovery) for reserved keys,
temporary counts and unsupported cross-store operations.

Persistent Sidekiq CI runs the recovery smoke test. For a local run, use
`cargo build --example recovery_fixture` followed by
`ruby -I../sidekiq/lib examples/sidekiq_recovery_smoke.rb`. The fixture
holds publication until the Ruby test has observed live work, started a
second CLI and exercised the Busy page controls. This needs Rack and its
session middleware. The standalone benchmark accepts `enqueue` and `full`
for paired storage. Use `--compare-recovery-modes` in the startup benchmark.

### Paired storage check

Run `cargo run --release --example benchmark_recovery -- full 500 3 12000 4`
and repeat with `enqueue`. A local run used four producers at 500 jobs/s
in total, with 12,000 jobs already in the journal. Both modes finished with
13,500 jobs. The backlog cleared within the three-second sampling window.

| Mode | First enqueue | First heartbeat | Published | Enqueue p99 |
| --- | ---: | ---: | ---: | ---: |
| enqueue | 6.0 ms | 991.4 ms | 988 ms | 7.83 ms |
| full | 4.9 ms | 8.5 ms | 918 ms | 6.99 ms |

Timing starts at replay, after the primary opens. The enqueue run waits for
publication before sending the first heartbeat. Full sends it immediately.
This measures one synthetic heartbeat transaction, excluding CLI boot time.
Use repeated runs on deployment storage before estimating capacity.

## Journal replay

[Opt-in startup admission](operations.md#recovery-modes) uses a separate
redb journal. In `src/store/ingress.rs`, key zero stores the retired sequence,
and positive keys hold a DB byte and one or more RESP frames. Each primary
commit includes a cursor keyed by journal ID. The startup store uses the
bounded writer for pipeline and cross-connection group commit. Its execution
gate pauses admission when a short batch reaches the tail. Re-read under
the gate and hold it through publication to avoid continuous refill.

`RecoveryCoordinator` in `src/store/recovery.rs` owns the startup route
and publishes the primary once. The first call to `open_primary` claims
exclusive startup ownership before opening a file. It returns a non-clonable
`RecoveryOwner`. Its consuming `recover()` publishes and returns the primary.
Before publication, `RecoveryOwner::diagnostics()` only exposes metrics
and committed list lengths. Drop diagnostics before reopening the file.
After failure, reopen from disk with a fresh coordinator. Early sockets and
the primary share one INFO and Prometheus registry.
At cutover the admission gate prevents new appends while the primary
is published. Pending writers retry unchanged batches on the primary.
Only standalone journal fixtures close redb at publication. In enqueue
mode a rejected MULTI remains inert through EXEC or DISCARD across cutover.
The [coordinator benchmark](recovery-coordinator.md) counts sends before
publication, including requests that finish after it.

New journals are fully initialized before publication without overwriting
an existing path. Validate existing journals before changing permissions.
When redb needs repair, validate a temporary copy first. The journal ID table
stores the ID at key zero and the optional pre-admission tail at key one.
Persist the bound across restarts until the primary cursor falls between
the retired sequence and the pre-admission tail, inclusive. Only then clear
the bound durably before replay can advance the cursor. A stale journal cannot
hide a missing range by assigning its sequence numbers to fresh enqueues.

On Unix, sync the journal parent before admission and the primary parent
before returning the primary for replay, even on retry. New journals use
mode `0600` and existing journals lose group and other access on reopen.
Journal appends and primary commits share timing and slow-event reporting.
The fatal shutdown watchdog runs outside Tokio to cover blocking recovery
through runtime teardown.

Replay reads at most 128 commands or 512 KiB per snapshot, allowing one
oversized frame. Reapply only the suffix beyond the durable primary cursor.
The cleanup transaction removes the batch and advances key zero together.
Only cleanup uses deferred durability. Admission, the eighth cleanup batch
and final cutover flush the journal. Recovery must tolerate multiple stale
batches and a partial prefix if new commands arrive after a crash.

See the [batched benchmark](recovery-batched.md) and
[original baseline](recovery-benchmark.md). The local crossover moved from
about 155 to 12,000–13,000 jobs/s with more clients. Sustained 8,000 jobs/s
kept wire p99 under 7.6 ms. The [rerun after recovery fixes](recovery-hardened.md)
drained 800 jobs/s at 12,000 offered and fell behind in both 13,000 jobs/s
trials. The [journal validation rerun](recovery-validated.md) repeated the
same crossover with 968 jobs/s of net drain at 12,000 offered. The
[blocking close rerun](recovery-close.md) drained 931 jobs/s at that rate
and had mixed results at 13,000 jobs/s. Rerun on deployment storage.

The [1 GiB SIGKILL comparison](startup-enqueue.md) uses the capacity runner
with `--compare-enqueue-recovery --drain`. Median first enqueue was 0.414 s
enabled versus 13.551 s disabled. That historical test used LLEN for readiness. Use INFO persistence in full mode.

## Promotion benchmark

The [Sidekiq promotion benchmark](promotion-benchmark.md) compares batches
of 100 due jobs at 1k, 10k and 100k before and after indexing. Sorted sets
now share member bytes between a hash map and a score-ordered tree. Existing
sets journal changed members until a whole-key operation requires a full
before-image. See [storage](storage.md#mutation-boundaries-and-command-families)
for rollback details. The disk format is unchanged.

## Production image

The root Dockerfile is separate from the memory-capacity test image.
See [container operation and release tagging](operations.md#container-image).
Only release jobs can write to GHCR. Smoke-test each untagged candidate
by digest on its native runner. The publish job creates tags from the two
tested digests and verifies both digests in the final index. Keep the
single-platform exports free of attestation manifests so each digest
identifies one image. Attach GitHub provenance and SPDX attestations
separately by digest. The publish job uses `ci/release_image.py` to
check the dry-run index and resume matching release assets before tagging.
It retries empty `starter` assets by ID after checking for conflicts.
It verifies raw tag manifests, signs both platforms and the index with
keyless Cosign, then attests the index and SHA256SUMS. See [verification
instructions](operations.md#verify-a-release).

## Startup configuration

Add server settings to the `settings!` declaration in `src/config.rs`. It
defines the Serde TOML schema, defaults, CLI parsing and help. Validate
cross-field rules after applying environment and CLI overrides. Keep TOML
source lines out of errors because they may contain passwords.
Keep startup validation shared with `--check-config` and `--print-config`.
Redact secrets before serializing the effective configuration.
See [configuration](operations.md#configuration) for precedence and naming.

## Graceful shutdown

[Shutdown behavior](operations.md#graceful-shutdown) covers SIGTERM/SIGINT
and a 30-second default process deadline. A shared cancellation token stops
admission and idle waits. Track new server tasks in the task tracker and await
started blocking operations before returning. Cancel BRPOP only between pop
attempts so a committed removal can still deliver its reply. After producers
stop, wait for the writer barrier before dropping storage. A pop may still be
committing after its client disconnects. On Unix the signal thread starts the
deadline independently of Tokio. The blocked-runtime test uses a one-byte
duplex buffer in a subprocess to force a stalled reply. Run
`cargo test --all-targets -- --ignored` for the process and loopback checks.

## On-demand snapshots

Persistent Unix servers can opt into `--snapshot-dir DIR` and take an online
backup with SIGUSR1. See [restore instructions](operations.md#on-demand-backups)
and [storage design](storage.md). Include any future persistent tables in
`Persistence::snapshot`. Scheduling and retention remain external.

## Checkpoint · December 18, 2026

**Sidekiq compatibility suite is green.** Against a disposable kiqme server,
the unmodified sibling Sidekiq 8.1.9 suite completed with **782 runs, 5656
assertions, 0 failures, 0 errors, 2 skips** (19.7 seconds, seed recorded in the
local test output). The original baseline was 30 failures / 258 errors. The
latest pre-INFO run had 5598 assertions, 0 failures and 10 INFO-related errors.

Both Ruby smokes pass. `examples/sidekiq_smoke.rb` covers immediate/scheduled
jobs, NOSCRIPT recovery, transactions, hashes, all scan families, rescheduling,
metrics and process/worker API enumeration without starting worker threads.
`examples/sidekiq_worker_smoke.rb` separately boots the actual Sidekiq CLI,
waits for process registration, executes a real Ruby job, verifies its JID
and result, requests graceful TERM shutdown, and checks acknowledgement,
processed-stat flushing and registration cleanup. Full Redis behavior and reliable worker recovery are not implied by this
result. Optional redb-backed durability is now implemented with `--data PATH`;
see [the storage design](storage.md) and the persistence milestone below.

The [command reference](commands.md) lists the implemented command subset. The initial
checkout was on main with no commits at this checkpoint. A fresh clone
cannot recover untracked files. Check the current working tree before
assuming anything is missing.

## Reproduce the baseline

Run from the kiqme root. The development machine used Homebrew Rust 1.100.1,
edition 2024, Tokio and bytes. The reference source was the sibling Sidekiq
checkout at 9256a7d9 with redis-client 0.32.0.

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
cargo test --test resp -- --ignored
cargo test --test persistence -- --ignored
cargo run
```

The regular Rust suite now has 74 passing tests and two ignored loopback
TCP tests; both explicit ignored-test runs also pass.
The explicit ignored test binds an ephemeral loopback port. In another
terminal, with the server listening on its default 127.0.0.1:6380, run

```sh
redis-cli -p 6380 -3 PING
ruby -I../sidekiq/lib examples/sidekiq_smoke.rb
ruby -I../sidekiq/lib examples/sidekiq_worker_smoke.rb
```

Expect PONG, five `Fetched` lines, a promotion/NOSCRIPT verification message
and transaction/hash/SSCAN verification messages. The script uses a unique queue,
cleans up its own jobs, queue and process/worker hashes and registration,
and accepts a REDIS_URL override. Use a
**disposable kiqme process**: it operates on the global schedule set and
flushes the shared script cache. It also invokes dead-set trimming and queue
cleanup through Sidekiq's API, resetting the process-cleanup throttle for
repeatable runs. Authentication and persistence are opt-in; the baseline above enables neither.

If Ruby cannot find the gems, the local rbenv Ruby 4.0.7 installation
had the dependencies. Try `RBENV_VERSION=4.0.7 rbenv exec ruby -I../sidekiq/lib examples/sidekiq_smoke.rb`.
The system Homebrew Ruby had a different gem set.

Session permissions can vary. Recheck loopback access in a new session.
If sockets are denied, the ordinary tests use Tokio duplex streams and
still exercise the server. If crates.io is unavailable, use Cargo's
`--offline` flag with the populated cache. Report TCP checks separately.

## How a job moves through the server

1. [main.rs](../src/main.rs) creates one shared Store, starts a one-second
   expiry sweep and spawns a Tokio task per TCP connection.
2. [server.rs](../src/server.rs) owns the connection's protocol version
   (initially RESP2), selected DB (initially 0), decoder and buffers.
   The Ruby client negotiates HELLO 3 and sends CLIENT SETINFO metadata.
   SETINFO is acknowledged without retaining metadata.
3. [resp.rs](../src/resp.rs) incrementally decodes arrays of bulk strings.
   On incomplete input, retain the buffer and append more bytes. On success,
   arguments borrow the buffer until dispatch completes. Advance by exactly
   the consumed length. Malformed frames produce a protocol error and close.
   Stored values own their bytes. Replies are encoded for the connection's
   negotiated protocol.
4. Sidekiq's `lib/sidekiq/client.rb` registers the queue with SADD queues
   and pushes JSON via LPUSH queue:NAME. [store.rs](../src/store.rs) uses
   16 independently locked databases with byte keys, optional monotonic
   deadlines and string, deque, set, sorted-set or hash values. Access also removes expired keys.
5. `lib/sidekiq/fetch.rb` calls BRPOP with ordered queue keys and a timeout.
   The server flushes earlier replies before waiting. Under one database lock,
   the store checks queues in order and pops from the right. It subscribes to
   notifications before checking and drops the lock before waiting. A push
   wakes all waiters in that database. They race to recheck the queues.
   FIFO job order does not imply fairness between consumers.

The server reads ahead during BRPOP to detect disconnects. EOF cancels the
wait, including a client half-close. Buffered follow-up requests execute
after the blocking reply. See [store tests](../tests/store.rs) for producer
and consumer behavior and [RESP tests](../tests/resp.rs) for framing,
negotiation and pipelines.

## Evidence and next steps

The optional local capture came from the Sidekiq suite running against
Redis. It includes 36,406 records and 56 distinct command names. Recount with

```sh
cargo run --example commands < sidekiq-commands.log
```

ZADD accounts for 22,245 records and ZPOPMIN for 1,508. Test setup and
commands executed inside scripts can skew frequencies. These counts
describe the test run, not production throughput or compatibility.

**Sorted-set milestone implemented.** ZADD (NX/XX/CH), ZCARD, ZRANGE
(rank/BYSCORE, REV, LIMIT, WITHSCORES), ZREM, ZPOPMIN and both rank/score
range removals are available. Members map to normalized, non-NaN f64 scores;
range/pop operations sort by score and member bytes under the database lock.
This is O(n log n) per query/pop with O(n) temporary storage, suitable for
compatibility development rather than a production scheduler. Empty sets
remove their keys; updates preserve expiry. RESP2 scored replies are flat;
RESP3 uses nested pairs with doubles. BYLEX and ZADD INCR/GT/LT remain
unsupported; ZSCAN and ZINCRBY are described below.

Validation compared 618 command replies with local Redis across RESP2/3,
including binary ties, updates, reverse/exclusive ranges, removal, empty
keys, infinities and scientific score notation. The permanent wire tests
cover ranges, errors, expiry, conditions and scored response shapes.

**Scheduler scripting milestone implemented.** `scripts/sidekiq_zpopbyscore.lua`
contains the exact Sidekiq Lua constant. SCRIPT LOAD compares source bytes,
returns its precomputed SHA1 and marks the script loaded in a server-wide
cache shared by cloned Stores (now one independent loaded bit per known
version, as described below). SCRIPT EXISTS and SCRIPT FLUSH (plain, SYNC
or ASYNC) inspect/clear that cache. ASYNC currently clears synchronously.
FLUSHDB leaves the cache intact. EVALSHA returns NOSCRIPT for missing hashes;
Sidekiq reloads and retries. The Ruby smoke test checks source and digest
against the adjacent Sidekiq checkout, so upstream script changes fail clearly.

EVALSHA accepts exactly one key and one score argument for this script. It
runs native ZRANGE BYSCORE LIMIT 0 1 and ZREM under a single database lock,
with no async waits. Script lookup releases its cache lock before taking the
database lock; a resolved invocation may finish after a concurrent flush.
Missing/no-due results use RESP2/3 nulls. Expiry, score validation and type
errors reuse the native command behavior; Lua stack/error decoration is not
emulated. Unsupported source bytes are rejected at LOAD. General Lua, EVAL,
SCRIPT KILL/DEBUG and arbitrary scripts remain unsupported.

Wire tests cover the cache lifecycle across connections/databases, FLUSHDB,
argument errors, expiry, RESP2/3 results and two concurrent pollers racing
for one due member while a future member stays put (20 rounds). The extended
Ruby smoke passed against a disposable server, including cache recovery.

**Transaction milestone implemented.** MULTI, EXEC and DISCARD use a
per-connection queue of owned command arguments. A command/arity table checks
requests before queuing; queue-time errors dirty the transaction and EXEC
returns EXECABORT. Runtime errors stay in EXEC's reply array, execution
continues, and successful writes are not rolled back. Nested MULTI returns
an error without discarding queued work. Disconnect/DISCARD discard it.
Malformed EXEC arity aborts/reset the active transaction, matching Redis.
WATCH/UNWATCH and optimistic concurrency are not implemented.

The Store now has a shared RwLock execution gate. Ordinary dispatch and BRPOP
queue checks take a read lock; EXEC takes its write lock for the whole batch,
including SELECT across databases and script-cache operations. Database locks
remain independent for ordinary commands. Expiry sweeping also participates
in the gate. All guards are dropped before socket writes or async waits;
blocked consumers see the final transaction state after wakeup. EXEC freezes
the expiry clock for its batch and executes BRPOP without waiting. Future
commands that bypass ordinary dispatch must also participate in this gate.

Transaction queue limits reuse the configured maximum frame bytes (aggregate
queued RESP frame sizes) and maximum arguments (queued command count). An
exceeded limit produces OOM, releases queued arguments and dirties EXEC.
These are deliberate local limits, not Redis's memory-management policy.
The queue validation table must stay aligned with supported commands and
subcommands when command support changes.

Ten permanent wire tests cover visibility, cross-database SELECT, discard,
abort, runtime errors, binary/fragmented arguments, bounded queues, RESP3
types, scripts, blocked consumers and concurrent readers. A local comparison
matched 160 transaction replies with Redis across RESP2/3. The separate Ruby
smoke passed against a fresh server, including Sidekiq's paginator,
SortedEntry#add_to_queue, DeadSet#kill/trim and Queue#clear.

**Hash milestone implemented.** HSET (multiple pairs), HMSET, HSETNX, HGET,
HMGET, HGETALL, HDEL, HLEN, HEXISTS, HKEYS, HVALS and HINCRBY are available.
Hashes use a BTreeMap of owned byte fields and values; field enumeration is
deterministic but Redis's field order is unspecified. HGETALL uses the existing
Map reply (flat array in RESP2, map in RESP3). HMGET preserves argument order,
duplicates and null placeholders. Updates preserve expiry and HDEL removes
the key after its last field. HINCRBY accepts canonical signed 64-bit integers,
checks overflow and leaves fields unchanged on errors. Invalid increments
are rejected before key/type lookup, matching Redis's error precedence.

Hash arity metadata is shared with transaction queue validation. An incomplete
HSET field/value pair is a runtime error in EXEC, while insufficient command
arity dirties the queue. Seven permanent wire tests cover binary data,
empty/missing results, response shapes, expiry/database isolation, errors,
transactions and concurrent increments. A local comparison matched 496 hash
replies with Redis across RESP2/3, normalizing unspecified field order.

The extended Ruby smoke invokes Launcher#heartbeat with one WORK_STATE entry,
checks ProcessSet[identity], decodes the HGETALL worker state as Sidekiq::Work,
checks process/work TTLs, then publishes an idle heartbeat and verifies worker
hash removal. Cleanup removes its process keys and registration. This passed
against a disposable server. Full worker boot and job-method execution remain
unverified. HINCRBYFLOAT remains unsupported. ProcessSet/WorkSet
enumeration is covered by the SSCAN milestone below.

**SSCAN milestone implemented.** SSCAN accepts an unsigned 64-bit cursor,
MATCH and positive signed-64-bit COUNT, with default count 10. The reply is
always an array of bulk cursor plus member array, including in RESP3. MATCH
supports Redis's case-sensitive byte glob semantics, including escapes,
negated classes, reversed ranges and malformed/unclosed classes. Cursor
validation precedes key lookup; missing keys return cursor 0/empty array and
wrong types return WRONGTYPE before option parsing, matching local Redis.

Set storage now uses an ordered map of stable DefaultHasher buckets, each
containing an ordered collision set. Cursors advance past examined buckets,
so deletions/insertions before a cursor do not shift remaining pages. All
members present continuously throughout a full iteration are visited; scans
are not snapshots. New/deleted/re-added members have no inclusion guarantee.
There is no per-client cursor state or snapshot cache. Hashes need only remain
stable within this in-memory server's lifetime. Cursors and page boundaries
are opaque and deliberately differ from Redis. COUNT counts examined members
before MATCH filtering; collisions may exceed the hint, and empty pages can
carry nonzero cursors. Set membership operations now cost O(log n); scanning
starts at O(log n) plus examined members and pattern-matching cost.

Five permanent wire tests cover cross-connection cursors, count changes,
removal/insertion between pages, empty filtered pages, binary globs, RESP2/3
shapes, argument/error precedence, expiry/database isolation and transactions.
A local comparison matched 656 full MATCH scans with Redis across RESP2/3,
including every byte value and malformed patterns, comparing complete member
sets rather than implementation-specific page/cursor values.
The Ruby smoke verifies ProcessSet enumeration, WorkSet enumeration/size/
find_work, stale-process cleanup, and empty WorkSet after idle publication.
It resets `process_cleanup` on the disposable server so cleanup can be tested
on repeat runs. The optional capture contains 383 SSCAN calls, all with key
and cursor and no options.

**SCAN/HSCAN/ZSCAN milestone implemented.** All four scan commands share
cursor parsing, MATCH globbing and COUNT validation in `src/scan.rs`. SCAN
also accepts TYPE (case-insensitive key type; unknown types match nothing).
Database scans purge expired entries under the database lock and use only
the selected database. HSCAN/ZSCAN validate cursor before key lookup and
options after type lookup, preserving missing-key and WRONGTYPE precedence.
HSCAN NOVALUES and ZSCAN NOSCORES are unsupported.

HSCAN returns flat field/value bulk-string pairs. ZSCAN returns flat
member/score bulk-string pairs even in RESP3, unlike ZRANGE WITHSCORES.
Score text reuses the codec's float formatter. MATCH applies only to keys,
fields or members, not values/scores. COUNT counts identities before MATCH
or TYPE filtering, so empty pages can have nonzero cursors.

SCAN/HSCAN/ZSCAN compute stable hashes of keys/fields/members and sort borrowed
metadata per request. They retain SSCAN's mutation guarantees without
per-client snapshots or cursor caches. Score/value updates don't change
identity order. This costs O(n log n) time and O(n) metadata per page; only
returned values are cloned. SSCAN retains its persistent bucket index. All
cursors remain opaque and page boundaries differ from Redis.

Five permanent wire tests cover type/pattern filters, binary identities and
values, RESP2/3 flat pair shapes, empty pages, expiry, database isolation,
transactions and deletions/updates across connections between pages. A local
comparison matched 398 complete scan results/error replies with Redis across
RESP2/3. The Ruby smoke passed key enumeration via SCAN TYPE hash, worker-hash
enumeration via HSCAN, ScheduledSet#scan and #find_job via ZSCAN, alongside
all previous milestones. Full Sidekiq suite and full worker boot are unverified.

**ZINCRBY milestone implemented.** ZINCRBY validates one key, increment and
member, parses the increment before type lookup, then creates/updates the
member under the database lock. It returns the resulting double (bulk score
in RESP2, double in RESP3). Fractional/negative increments and infinities are
supported. Finite overflow to infinity is valid; NaN input or a NaN result
is rejected without mutation. Input overflow/underflow to infinity/zero is
invalid. Stored zero is normalized, while a newly created member's returned
negative zero is preserved. Updates retain expiry and do not change cardinality.
The shared sorted-set float parser accepts decimal/infinity spellings;
hexadecimal floats accepted by Redis's C parser remain unsupported.

Five wire tests cover creation/reordering, binary members, invalid values,
infinity/NaN, response versions, transactions, expiry/database isolation and
concurrent increments. A local comparison matched 266 ZINCRBY-related replies
with Redis across RESP2/3. The Ruby smoke calls SortedEntry#reschedule to move
one job later and then due, reloads it to verify score/JID/arguments and lack
of duplicates, then promotes and fetches it through Sidekiq. A separate manual
job retains add_to_queue transaction coverage. All prior smoke checks pass.

**BITFIELD metrics milestone implemented.** BITFIELD supports GET, SET,
INCRBY and sticky OVERFLOW WRAP/SAT/FAIL. BITFIELD_RO accepts GET and overflow
directives, rejects writes, and never creates a missing key. Types are signed
i1–i64 / unsigned u1–u63. Offsets are absolute bits or `#` indices multiplied
by field width, with a fixed 512 MiB starting-offset limit. Fields are MSB-first
and may cross byte boundaries. Storage uses ordinary string values, so GET/SET
interoperate with bitfields. Reads past the end yield zero; writes zero-fill
gaps and retain expiry. Overflow FAIL returns null and continues later ops;
failed writes still grow/create a zero-filled string like Redis.

Parsing validates all operations before mutation. Execution holds the normal
database lock for the whole command. Signed arithmetic uses i128 to avoid Rust
overflow; wrapping/saturation, including Redis's signed SET edge behavior,
is covered by comparisons. Allocation capacity is reserved before executing;
allocation failure returns OOM without partially applying operations.
The module is independent of Tokio. Transaction arity validation recognizes
both commands; malformed subcommands are execution-time errors.

Six permanent wire tests cover byte order/cross-byte fields, signed 64-bit
values, overflow modes, string interoperability, readonly behavior, malformed
requests, expiry/DB isolation, RESP3 nulls, transactions and concurrent
histogram increments. A local comparison matched 2,060 bitfield-related replies
with Redis across RESP2/3 and checked resulting string bytes after every
operation. The Ruby smoke verifies Histogram persist/fetch/accumulation/TTL
and ExecutionTracker flush plus Query counts/histograms for success/failure.
Sidekiq's focused `test/metrics_test.rb` passed on a disposable kiqme process:
12 runs, 101 assertions, zero failures/errors/skips. All Rust checks, separate
TCP test and expanded Ruby smoke passed; the full Sidekiq suite is unverified.

**INFO and real worker milestone implemented.** INFO supports the Server,
Clients, Memory, Persistence, Stats, Replication and Keyspace sections, multiple
section arguments and DEFAULT/ALL/EVERYTHING. Unknown sections produce no
fields. Replies are CRLF-delimited text in a bulk string in RESP2/3. INFO
participates in ordinary dispatch and transactions without reacquiring the
execution gate. It visits all databases one lock at a time, excludes expired
keys, and reports key/expiry counts and average TTL for nonempty databases.

Identity is explicit: `server_name:kiqme`, actual `kiqme_version`, and
`redis_version:7.0.0` with `kiqme_redis_version_purpose` identifying this as
Sidekiq's minimum-version marker, not full Redis version compatibility. HELLO
continues reporting kiqme's real version. `maxmemory_policy:noeviction` and
`maxmemory:0` reflect the absence of eviction or a configured memory cap.
Persistence is explicitly disabled. INFO does not implement Redis's full
set of fields or sections.

Shared INFO state tracks monotonic uptime, active connections and cumulative
connections. Serve holds an RAII connection guard, so EOF, task cancellation
and error exits decrement the active count. The original INFO milestone put logical
payload bytes under Redis memory names and sampled the peak on INFO reads. The
allocator/RSS correction below supersedes those memory semantics. INFO Keyspace
still enumerates entries and is not a global snapshot under concurrent memory writes.

Four permanent wire tests cover identity, RESP2/3 bulk encoding, section
selection, payload/keyspace/peak accounting, expiry, shared connections,
cancellation, and transaction execution. All formatting/Clippy/Rust tests and
the separate TCP test pass. The expanded Ruby smoke passed. The real CLI
worker smoke uses `examples/sidekiq_worker_job.rb`, starts one worker/poller
process, verifies an actual `perform` result and graceful shutdown/stats.
It accepts REDIS_URL and retains diagnostic logs on failure. Use a disposable
server because this smoke increments global processed statistics.

Full-suite validation command: from `../sidekiq`, run
`RBENV_VERSION=4.0.7 REDIS_URL=redis://127.0.0.1:PORT/0 rbenv exec bundle exec rake test`
against a fresh kiqme process. This milestone's full output is locally saved
at `/tmp/kiqme-info-sidekiq-tests.out`; it is not a repository artifact.

**Both historical scheduler scripts are explicitly supported.** Git history
through sibling commit 9256a7d9 shows the Lua introduced in c42d941e
(November 6, 2021), with one source change in 1aca434e (February 15, 2023):
ZRANGEBYSCORE became ZRANGE BYSCORE. Both versions implement the same due-pop
operation. Exact source fixtures and SHA1 digests are allowlisted:

- `scripts/sidekiq_zpopbyscore.lua` (2023 onward):
  `000a4c2f82df69db1780053377a2c9b0741570e0`.
- `scripts/sidekiq_zpopbyscore_legacy.lua` (2021–2023):
  `f4a8a5467f9f4697a26fdfb839476b9ee52e897c`.

The cache tracks their loaded states independently; both resolve to the same
native atomic operation. EXISTS remains case-insensitive for SHA arguments;
FLUSH clears both, FLUSHDB clears neither, and a missing version returns
NOSCRIPT even when the other version is loaded. Arbitrary scripts or
whitespace-modified copies remain unsupported. No general Lua engine was added.

Two added wire tests exercise each version under RESP2/3 and independent
cache load/EXISTS/flush/reload across connections/databases, in both loading
orders. The existing 20-round concurrency test now races one invocation of
each version against a single due member. The Ruby smoke recomputes both
fixture digests with Digest::SHA1, checks LOAD replies, evaluates both scripts,
and checks that Sidekiq's NOSCRIPT recovery reloads only the current version.
The full suite's previously recorded green result predates this small cache
extension; the current Rust checks and extended Ruby smoke are validated
separately.

**CI milestone implemented.** `.github/workflows/ci.yml` runs on PRs,
main pushes, workflow_dispatch, and a daily 06:17 UTC schedule. A standalone
Rust job installs 1.100.1 (including rustfmt/Clippy), then runs fmt, locked
Clippy/all-target tests and the separate loopback test. Two integration jobs
use Ruby 4.0.7 and sibling checkouts: baseline Sidekiq commit
9256a7d9b021845fd2c0d8541e350747a245c81c, and rolling upstream main.
`ci/sidekiq_container.sh` fetches Sidekiq, installs gems and runs the suite
inside a digest-pinned Ruby container without runner credentials or Actions
cache access. Only the diagnostics directory is mounted writable.
The main job also runs daily so upstream Lua changes can fail CI without
a kiqme source change. Jobs have read-only contents permission, disabled
checkout credential persistence, timeouts, and superseded-run cancellation.

`ci/check_scheduler_scripts.rb` checks the selected Sidekiq constant against
both exact Lua fixtures before any server work. Unknown source bytes abort
with their SHA1. `ci/sidekiq.sh` owns a disposable server, checks PING readiness
and process liveness, runs both Ruby smokes and the full Sidekiq suite, and
tears down the server through an EXIT trap. It overrides REDIS_URL and rejects
an occupied port instead of using/killing an existing server. KIQME_CI_PORT
can select an unused local port (default 6380). Logs go to target/ci-logs;
console output shows summaries without raw job payloads. Failure artifacts
retain server/test/worker diagnostics for seven days.

Ruby setup caches the Sidekiq bundle. load_test/tui groups are excluded;
development stays enabled because Sidekiq's Rakefile requires standard/rake,
even for the test task. Sidekiq doesn't track Gemfile.lock, so a hosted job
resolves dependencies from that checkout's Gemfile. Local validation used the
installed bundle and its existing lock, including for the isolated upstream
checkout. Eric subsequently committed/pushed the workflow and confirmed green hosted CI;
the persistence extension described below awaits its own push.

Action pins resolved via the pin-github-actions-to-shas skill's release API
helper (checked first, then written):

| Action | Initial ref | Release | Commit |
| --- | --- | --- | --- |
| actions/checkout | v7 | v7.0.1 | 3d3c42e5aac5ba805825da76410c181273ba90b1 |
| actions/upload-artifact | v7 | v7.0.2 | cf430e030ddbb5b0abf93d22962f4752f3646cd9 |

Validation: actionlint, shellcheck, Ruby syntax, action-pin check, all Rust
checks/TCP test, and source checks for both known versions passed. A deliberately
unknown source fails. The exact integration script passed both smokes and the
full suite against baseline and separately cloned upstream main b97c45a18bdfe7d7032a50d860c42fe62ad0f929
(December 18, 2026). Each suite returned 782 runs, 5656 assertions, 0 failures,
0 errors and 2 skips. Successful teardown was verified; an injected smoke
failure also preserved nonzero status/logs and stopped its kiqme process.
The sibling reference checkout was left unchanged.

**redb persistence milestone implemented.** `--data PATH` opens/creates one
redb 5.0.1 database file. Omitting it preserves in-memory mode. The parent
directory must exist, invalid/unsupported files fail startup, and a second
writer cannot open the same file. Opening checks redb integrity, validates
application records/schema, reconstructs the full working set and durably
removes expired keys before accepting connections. [storage.md](storage.md)
describes the format and failure/durability policy.

The on-disk schema has version 1 and stores one metadata record per Redis key,
raw string records, and separate records per list element/hash field/set member/
sorted-set member. List elements have stable signed 128-bit positions, so a
push/pop doesn't rewrite surviving disk records. Absolute Unix-epoch nanosecond
expiry replaces monotonic-only deadlines; downtime counts toward TTL and
updates retain the original deadline. BRPOP timeouts stay monotonic. Script
caches, client state and queued/unexecuted transactions remain ephemeral.

Persistent requests run on Tokio blocking workers. The execution gate stays
exclusive from before-image capture through redb Immediate commit and rollback
handling. Single commands, native scheduler operations, BRPOP pops and whole
cross-DB EXEC batches commit before output is released. Successful operations
in an EXEC with runtime command errors still commit together, matching Redis.
A storage/serialization/commit error drops the reply, restores before-images,
wakes blocked consumers and marks the store unavailable until reopen, avoiding
continued service from possibly uncertain disk/cache state. No write-behind or
in-memory fallback is used. Failure after a durable commit can leave the caller
uncertain; restarting recovers the committed redb state.

INFO now reports engine and durability with kiqme_persistence_enabled,
kiqme_storage_engine and kiqme_durability. Its memory fields still measure
logical dataset payload, not disk size or total allocator/cache overhead.

Current limits: the complete dataset is resident in RAM; persistent reads and
writes serialize through the execution gate. Mutations clone/diff touched
collections in memory, so preparing a queue push/pop is still O(queue size)
even though its disk update touches only the affected records. Startup and
expiry sweeping visit the working set. No group commit, backup/migration tool,
replication or compaction command is provided. Command handlers now inherit journaling from the mutation boundaries described
in the review-follow-up milestone below; the old affected-key classifier has
been removed.

Recovery tests cover every type and binary identities, duplicate list items,
TTL downtime/PERSIST, deletions/FLUSHDB, SELECT, EXEC runtime errors, discarded
queues, scheduler/BRPOP removal and ephemeral script caches. Real Unix child
processes are SIGKILLed after acknowledgements and while looping cross-database
EXECs; recovered batches are all-or-nothing. The separate loopback test boots
the actual executable with --data, kills it, restarts and reads an acknowledged
write. Unit tests check per-entry record diffs, rollback/fail-closed commit
failure and waking blocked consumers. Unknown schemas/malformed records and
invalid files are rejected without resetting data.

Validation: formatting, Clippy, 74 regular Rust tests and both separate TCP
checks pass. The baseline Sidekiq suite passes in memory mode and redb mode,
and the isolated upstream b97c45a checkout also passes in redb mode. Every run
returned 782 runs, 5656 assertions, zero failures/errors and two skips. Both Ruby
smokes, including real worker execution, pass in persistent mode. The CI matrix
now tests baseline/upstream × memory/persistent (four integration jobs), with
separate artifact names and fresh redb files under target/ci-logs/tmp. The Rust
job also runs the separate CLI persistence recovery test. Hosted CI for these
changes awaits pushing.

Next steps: choose the next goal from real deployment needs rather than test
error counts. Storage performance/group commit, backup/migration policy,
broader Lua/transactions (WATCH), and resource limits remain separate design
work. Durable queue storage does not itself recover BasicFetch jobs already
removed by a worker.
Worker startup and single-job execution are now verified as described above;
more demanding workloads and failure recovery still need targeted coverage.

**Pipeline-aware group commit milestone implemented.** Persistent connections
submit up to 64 already-buffered requests / roughly 1 MiB per envelope to a
dedicated writer. It groups up to 128 envelopes / 8 MiB, waiting at most 100 µs
for more arrivals, with a 128-envelope queue and 64 MiB admission budget.
Oversized envelopes execute intact and consume the whole byte budget. These
bounds exclude connection buffers, waiting admissions, idle transaction queues,
replies and storage caches; they are not a total memory cap.

Commands execute in FIFO envelope order under one exclusive execution gate;
record diffs and redb Immediate commit complete before any group reply is
released. Reads depending on those writes wait too. Before-images deduplicate
keys across the group, coalescing repeated writes. EXEC remains indivisible,
including cross-DB SELECT, runtime errors and immediate BRPOP. Ordinary command
expiry timestamps refresh individually; EXEC freezes one timestamp. Blocking
BRPOP is a pipeline barrier, flushes earlier replies, queues only immediate
checks/removals through the writer and keeps waits outside the execution gate.
Later requests on that connection wait for its result. Failed commits roll
back the group, withhold success and fail closed as before. The idle writer
holds a weak reference so Store drop still releases the database file lock.
Background expiry sweeps retain separate serialized commits.

The full benchmark exposed whole-list payload copies/encoded temporary maps.
List before-images now share immutable payloads, and list diffs merge borrowed
stable identities, writing only changed records. Schema 1 is unchanged. List
preparation still copies/scans the container per group; general collection
mutation preparation remains O(collection size). In-memory list operations
now also use reference-counted payloads; see the measured tradeoff below.

Validation: fmt, Clippy, 84 regular Rust tests, the actual TCP framing test
(included in the regular suite) and separate CLI --data SIGKILL recovery test
pass. New tests pause a commit to prove replies stay withheld, group 512
increments across 32 queued envelopes into one commit, inject a failed group
across clients, test byte-budget backpressure/oversized envelopes, and verify
pipeline/EXEC/BRPOP ordering, malformed-prefix durability, transaction state
across 64-request boundaries and acknowledged-pipeline SIGKILL recovery.
A 1,600-pair reference-diff comparison covers list identity reuse and TTL changes.
Both Ruby smokes and the complete local Sidekiq suite pass in memory and redb
modes: each suite returned 782 runs, 5656 assertions, zero failures/errors and
two skips. Hosted CI has not been run for these uncommitted changes.

[Full benchmark results and reproduction](group-commit-benchmark.md) use Eric's
million-request command with only an isolated port substituted, fresh ext4 data
files and release binaries. All nine commands completed. Durable INCR reached
362,976 req/s at 3.639 ms p50; LPUSH/RPOP reached 15,468/38,710 req/s. A matched
10,000-request INCR sample went from 797 to 39,841 req/s and 1924 to 4.863 ms p50;
short-run overhead makes its after throughput lower than the million-request
run. Single-run in-memory measurements and their variation are included.

Next storage performance work: remove O(collection size) snapshot/diff
preparation with an entry-level mutation journal, measure latency/throughput
across pipeline/concurrency levels, and repeat in-memory list measurements.

**Incremental list journal milestone implemented.** Persistent list endpoint
operations now record changed stable IDs and original/final payloads rather
than cloning/scanning the queue. Each edit costs O(log k) journal work for k
distinct touched IDs; preparation visits those entries, independent of the
surviving list length. Positive EXPIRE/PEXPIRE and PERSIST need only metadata.
The per-key journal survives an empty key's removal and reattaches on a later
push, handling drain/recreate and reused positions within a group. Successful
commits detach it before acknowledgements. Schema 1 and Immediate durability
are unchanged; EXEC/BRPOP ordering still uses the same writer/gate.

In-memory elements again own their Vec payloads directly, removing the
per-element Arc introduced by the previous optimization. Persistent groups
attach one shared record journal per touched list, cloning only touched
payloads. LREM scans for matches but journals just removals. Whole-key
replacement/deletion, FLUSHDB and actual expiry promote an active journal to
the group's original full value before using the general diff. These still
visit affected records. Failed-group rollback may rebuild a queue in
O(n log n); ordinary successful pushes/pops avoid that path. Other collection
types retain whole-value snapshots/diffs.

Validation: fmt, Clippy, 89 regular Rust tests and the separate CLI --data
recovery test pass. New tests cover a 10,000-element queue with two journaled
IDs, positive TTL metadata, detach-on-success, rollback before commit and
injected disk failure, LREM in reverse order, empty/recreated queues, reused
IDs, full-value promotion, expiry during a group and mixed binary operations
compared with memory plus repeated reopen. A real child is SIGKILLed after
acknowledged incremental list pushes, pops, LREM, PERSIST and recreation;
reopen recovers the expected queue contents and metadata. Both Ruby smokes
and the full local Sidekiq suite pass in memory and persistent modes:
782 runs, 5656 assertions, zero failures/errors and two skips in each mode.
The sibling checkout remains unchanged (its existing t.out is untracked).

[Matched benchmark results](list-journal-benchmark.md) use fresh ext4 files and
release builds, with all nine commands in Eric's million-request benchmark.
Persistent LPUSH goes from 14,709 to 61,353 req/s (4.17×), RPOP from 38,752 to
120,890 req/s (3.12×). Three alternating memory trials give median RPOP
664,894 → 796,178 req/s (+19.7%), near the pre-Arc reference's 798,085 req/s.
Memory LPUSH's median is unchanged. Raw results and all individual trials
are documented; there is run variation. Hosted CI awaits the user's push.

Next storage work: entry-level journals for the remaining collection types,
resource limits, and backup/migration policy. Whole-key deletion, LREM matching,
expiry and recovery remain proportional to affected data.


**Store review follow-up implemented.** The P2 persistence classification table
has been removed. `store/keyspace.rs` is the mutable command-facing database
view: insert, entry/get_mut, removal, clearing, expiry and metadata writes
capture before-images at their actual mutation boundaries. Typed list writes
retain incremental record journals and promotion on subsequent full-value
mutation. INFO, SCAN, sweeping, native scripts and BRPOP share these paths.
The view offers read-only map access and no DerefMut. Family executors never
receive the raw mutable database. Loading, rollback and journal cleanup are
explicit exceptions, outside forward command mutations.

The P2 dispatcher refactor splits syntax/value operations into typed key,
string, list, set, hash and sorted-set families. Collection reads are immutable;
writes request journaled access. Bitfields share a read-only field reader and
use their parsed actions to decide mutable access. `Store::locked` is roughly
60 lines of routing; `store/families.rs` retains locking-adjacent key lifecycle,
type checks, creation/removal, expiry and notifications. Collection-scan options
still validate after existence/type checks; value/option validation stays at
execution time for EXEC. Transaction arity validation remains a separate queue
phase and no longer participates in persistence classification.

The P3 expiry bug is fixed. EXPIRE/PEXPIRE reject unknown options for missing,
live and expired keys. A local disposable Redis reference also confirmed that
unknown-option errors precede invalid-integer errors; the parser now follows
that order and returns `ERR Unsupported option NAME`. Owned error replies use
the same RESP2/3 line encoder and newline checks as static errors. Unknown
options remain runtime errors inside EXEC; other successful writes commit.
The supported expiry conditions remain NX/XX.

Validation: fmt, Clippy, 92 regular Rust tests, the separate actual-server
SIGKILL/restart check and the explicit TCP framing check pass. New coverage
performs writes directly through mutation methods without command names, checks
commit and injected-failure rollback across databases, list promotion, metadata
and expiry, and loads raw recovered records before startup expiry can hide a
missed deletion. Read-family tests assert live reads take no before-images.
Expiry tests exercise both protocols and both storage modes, integer/option
precedence, unchanged TTLs, and EXEC runtime errors. Both Ruby smokes and full
Sidekiq suites pass in memory and persistent modes: each suite returns
782 runs, 5656 assertions, zero failures/errors and two skips. Hosted CI awaits
the user's push. Persistence format, commit boundary and group settings remain
unchanged.

A matched release-build regression check completed all nine commands of Eric's
million-request benchmark on fresh ext4 databases: persistent LPUSH
60,445 → 60,456 req/s, RPOP 117,330 → 124,719, INCR
398,883 → 399,361. Three alternating memory trials give median RPOP
797,448 → 798,085 req/s. The list performance improvements are preserved.
[Individual results and methodology](list-journal-benchmark.md#mutation-boundary-refactor-follow-up)
include the baseline source commit and ignored raw-log paths.

**Direct redb-backed lists prototype · December 19, 2026.** Work is isolated on
`codex/direct-redb-lists`, based on `56e853983a0137b0616aebedc99568dbd908afe8`.
Persistent list payloads now live only in the shared `kiqme_list_elements` table;
the cached keyspace retains length, byte count, endpoints, type and expiry.
Memory mode keeps VecDeque. The old list payload journal/promotion path has been
removed. Non-list values retain their working sets and before-image diffs.

Commands lazily share one redb write transaction per writer group. Direct list
reads see earlier writes; metadata and other value diffs join the same Immediate
commit before acknowledgements. List storage/access failures are latched outside
Redis command errors and fail the group/store closed. BRPOP waits remain outside
the transaction/gate. Replacement, deletion, expiry and FLUSHDB remove element
ranges in the active transaction. Metadata rollback uses small before-images;
redb aborts payload changes.

This is schema 2, with no migration/downgrade. Schema-1 files are rejected without
migration; use fresh files when changing branches. Startup loads metadata and
checks endpoints rather than rebuilding lists, but still runs redb's full page
integrity check. Interior count/byte-total auditing is not implemented. Only
list payloads can exceed the resident working set; all non-list contents and key
metadata still load into RAM. The unchanged redb cache and reply/request buffers
also use memory. No beyond-RAM or cold-cache experiment has been performed.

LINDEX/LRANGE traverse from the nearer endpoint because stable positions can have
holes after LREM. Middle pages therefore cost O(distance + returned elements)
and hold the persistent execution gate, potentially delaying unrelated queues.
LREM scans records and retains matching record keys before deleting them. Large
list deletion/expiry still takes work proportional to the removed records.

Validation: fmt, Clippy and 98 regular Rust tests pass, including new sparse-list,
integer-boundary, binary, mixed-transaction, RESP2/3 and storage-access-failure
coverage. The regular RESP suite includes real TCP framing; the separate actual
CLI SIGKILL/restart test also passes. Both Ruby smokes and the full sibling suite
pass against the baseline persistent server and the final prototype in both
storage modes: each suite has 782 runs, 5656 assertions, zero failures/errors and
two skips. The sibling checkout remains unchanged, including its existing t.out.

The [matched benchmark report](direct-lists-benchmark.md) and
[per-trial summaries](direct-lists-results.json) compare release binaries at
1,000 / 100,000 / 1,000,000 jobs with 512-byte payloads and three alternating trials.
The harness is `ci/benchmark_lists.py`; it measures process RSS, warm restart,
single-command push/pop latency, pipeline-64 throughput and head/middle/tail
pagination. A separate three-trial memory-mode comparison checks the deque path.
Baseline/prototype binaries and full samples remain under ignored
`target/direct-lists/`. The report documents cache/durability settings and the
observed memory-versus-pagination tradeoff. No hosted CI or publication was run.

At one million jobs, median loaded RSS is 1163 → 598 MiB (48.6% lower), warm
restart 4670 → 2263 ms, and a middle 50-job page 0.305 → 113.244 ms. Pipeline-64
LPUSH/RPOP throughput is 3.6% / 11.3% lower in that sample. After the mixed
workload, RSS is 1171 → 906 MiB as the redb cache grows, so the saving depends on
cache residency. A five-trial memory-mode follow-up reversed the initial sample's
pop-throughput reduction; those timings do not establish a stable deque-path
regression or improvement. Improving deep pagination/rank access is the most
obvious next design experiment before considering this for main.

**Actual Redis comparison · December 19, 2026.** The same saved prototype binary
was compared with local Redis 8.12.2 / jemalloc 5.3.0 at one million 512-byte jobs,
three sequential trials per mode. Modes: kiqme redb/memory, Redis AOF always,
AOF everysec and persistence disabled. The adapter `ci/benchmark_redis_lists.py`
reuses the original workload, verifies owned process IDs/configuration, disables
Redis snapshots/automatic AOF rewrites, and performs a WAITAOF setup barrier
before measuring AOF recovery. Existing Redis services are untouched.

Against Redis AOF always (closest durable-before-reply policy), kiqme's median
LPUSH/RPOP is 1.501 / 1.678 ms versus Redis 1.813 / 1.796 ms. Redis pipeline-64
LPUSH/RPOP throughput is 2.52× / 1.39× higher; its middle 50-job page is about
395× faster (0.286 versus 112.921 ms). Redis uses less RSS in this workload:
550 versus 598 MiB loaded, 549 versus 906 MiB after the mixed workload. Warm
restart is 1.77 versus 2.43 s with fresh unrewritten AOF setup logs. Redis everysec
and no-persistence single writes are roughly 0.08 ms, with different durability.
See [the report](redis-lists-benchmark.md) and [summaries](redis-lists-results.json)
for tail latencies, per-trial values, settings and reproducible commands. Raw
samples remain under ignored `target/direct-lists/redis-final/`.

No Rust server code changed for this comparison. All five modes passed a reduced
smoke and every response/recovered queue length was checked during the full runs.
These are one-client, warm-cache samples, not maximum-capacity or beyond-RAM
results. The memory-only modes are in the same general range; do not infer a
universal server ranking from the client-limited pipeline rates.

**Original capacity goal passed · December 19, 2026.** On
`codex/direct-redb-lists`, the Docker capacity gate enqueued **10 GiB**
(10,737,418,240 bytes) as **2,621,440 unique 4 KiB JSON jobs**, SIGKILLed the
server, started a fresh container against the same file, and drained/verified
all acknowledged jobs in FIFO order. Both phases enforced memory.max=128 MiB
and memory.swap.max=0. No OOM events or OOM kills occurred. Peak server RSS was
23.48 MiB enqueue / 24.28 MiB recovery-and-drain. The cgroup's filesystem cache
was reclaimed at the limit; its recorded transient peaks are included in the
report, including an enqueue peak of 128.50 MiB under kernel memory.max semantics.

The full ladder passed fresh 64 MiB, 1 GiB and 10 GiB datasets. A separate
512-byte-job case also passed: 524,288 jobs / 256 MiB. The verifier keeps an
external fsynced ledger of ID, length and full-payload SHA-256, streams it during
drain, rejects missing/duplicate/reordered/corrupted/truncated jobs, and checks
both ledger exhaustion and an empty queue. Source payloads/ledgers are never
loaded wholesale into memory. Docker settings and kernel counters are checked,
not just process RSS. Image IDs/commands are recorded; newer invocations pin the
resolved immutable image ID for both phases.

The fix is a bounded storage/work profile: redb cache defaults to **16 MiB**
(`--cache-bytes`, `Store::open_with_cache`), writer admission **4 MiB**, group
byte target **512 KiB**, per-connection envelope target **256 KiB** / 64 commands.
CLI connection admission defaults to 128, acquiring a semaphore before accept;
`--max-connections` overrides it. The test image uses eight connections, a 1 MiB
frame/transaction-byte limit, 4096 args/queued commands and MALLOC_ARENA_MAX=2.
This is a tested list enqueue/recovery/drain profile, not a global allocator
quota for arbitrary commands. Non-list values and all key metadata still reside
in RAM; unbounded LRANGE replies or many queues can exceed the budget.

[The capacity report](memory-capacity.md) and
[checked-in evidence](memory-capacity-results.json) include reproduction,
settings, timing, memory curves, ledger digests and exit states. Raw datasets,
ledgers and logs remain under ignored `target/memory-capacity/`. The full stage
took 423.5 s enqueue, 559.4 s restart-to-ready and 238.3 s drain on this machine.
Full integrity verification remains enabled; recovery time is still proportional
to database size. The local measured ladder used a 600 s startup watchdog; the
harness now defaults to 1800 s for slower CI/storage, with the same memory limits.
An initial run was stopped by a Docker-forwarder readiness bug, fixed before
repeating the complete successful ladder from fresh files. Earlier prototype and
Redis benchmark reports describe the saved 1 GiB-cache binary, not this profile.

Validation: fmt, Clippy, 98 regular Rust tests, the separate actual CLI SIGKILL
recovery test, the new actual CLI connection-admission TCP test and four Python
verifier failure-case tests pass. Both Ruby smokes/full Sidekiq suites pass in
normal memory and persistent modes: each has 782 runs, 5656 assertions, zero
failures/errors and two skips. The capacity runner's final immutable-image and
watchdog changes also passed a fresh 8 MiB smoke. Hosted CI has not been run.
CI now runs a 256 MiB capacity smoke on normal events; manual workflow dispatch
with `full_capacity=true` runs the entire ladder under the same 128 MiB limit.

## Faster bounded-memory recovery (December 19, 2026)

On `codex/direct-redb-lists`, startup read coalescing reduces the full 10 GiB
SIGKILL recovery from 559.4 s to 137.3 s (4.07×). The final build recovered and
drained all 2,621,440 acknowledged 4 KiB jobs against the external payload digest
ledger under memory.max=128 MiB, memory.swap.max=0, with no OOM events/kills.
Peak server RSS was 26.04 MiB during recovery/drain. A separate native same-volume
rerun measured 132.3 s and also verified every job. The final trial uses an
immutable unclean snapshot copy; its 141 s preparation copy is excluded from
startup. Full provenance and this distinction are in
[startup-benchmark.md](startup-benchmark.md) and
[startup-results.json](startup-results.json).

A matched 1 GiB cache sweep found 8/16/32 MiB all near 57 s, and 64 MiB near
63 s. Keep the existing configurable 16 MiB default (`--cache-bytes`,
`Store::open_with_cache`). The improvement instead wraps native FileBackend
reads during open in eight 256 KiB windows, released before normal execution.
Full integrity checking and allocator traversal remain enabled. Writes, resizes,
syncs, close and all locking methods retain native behavior; writes/resizes
invalidate windows even on failure. This assumes ExclusiveWriter mode. Recovery
still scans the database and remains proportional to its size.

Six backend tests cover byte equality/read reduction, bounded allocation and EOF
reuse, invalidation, speculative-read fallback, write/sync failures, native lock
release and corruption rejection. Validation passed fmt, Clippy, 104 regular Rust
tests, separate CLI recovery/connection tests and four Python verifier tests.
Both Ruby smokes/full Sidekiq suites pass in persistent and memory modes (782
runs, 5656 assertions, zero failures/errors, two skips each). The final allocation
bound guard also passed all Rust checks and the complete 10 GiB recovery/drain.
The capacity runner's new cache override passed a separate 32 MiB-cache crash
smoke. Hosted CI has not been run.

`ci/benchmark_startup.py` supports cache sweeps, repeated byte-identical crash
snapshots and optional full verified drains. It retains the source/ledger and
removes completed trial copies. Final raw evidence/source are under ignored
`target/startup/full10g-final/`; original backend cache comparisons remain under
`target/startup/cache-screen/` and `baseline-confirm/`. The original capacity
report remains historical evidence rather than being overwritten.

## Standard Sidekiq protocol benchmark smoke (December 19, 2026)

Adopt `redis-performance/sidekiq-benchmark` for regular Sidekiq queue-throughput
comparisons; reproduction is in README. The locally available image
`sha256:f1b0d6e690af7088524961eb566e2abc63138beb86635b14bfdf2e4258c4221d`
ran successfully against the release binary at 7f3a741 in native memory and
persistent modes. Each mode completed 50,000 jobs at 10/50/100/200 workers, no
errors/timeouts, and 50,000 latency samples per trial. Commands and raw tool
results are retained in [sidekiq-benchmark-smoke.json](sidekiq-benchmark-smoke.json).
Use the image ID in that JSON as authoritative provenance.

These are compatibility/performance smokes, not isolated comparisons: another
benchmark container was active on the host, there was one trial per worker
count, no warmup and no server cgroup limit. Native servers used 512 connection
admission to accommodate 200 workers and fresh disposable database files. The
reported jobs/s covers worker drain, excluding prefill; job latency includes
queue waiting. Automatic redis-7.0.0 labels reflect kiqme's INFO compatibility
version; pass an explicit --tag in future runs. This benchmark uses Rust
Sidekiq-protocol workers and omits some Ruby metrics housekeeping. Keep the Ruby
suite, command microbenchmarks and crash/capacity gates for their separate roles.

## Matched Sidekiq benchmark versus Redis (December 19, 2026)

The standard Sidekiq protocol benchmark now has a matched Docker runner,
`ci/benchmark_sidekiq.py`. Three rotated/reversed passes compare memory and
persistent kiqme with Redis 8.12.2 without persistence, AOF always and AOF
everysec. All servers get 128 MiB/no swap/two CPU quota; the benchmark client is
outside that budget. Every concurrency trial has 50,000 small jobs, one queue,
no warmup, and 10/50/100/200 workers in that fixed order. All 60 trials completed
with zero errors/timeouts and matching latency counts; final queues were empty.

Median jobs/s at 200 workers: kiqme memory 67,087 versus Redis memory 42,940;
kiqme redb 37,258 versus Redis AOF always 32,050 and everysec 41,244. Durable
kiqme is 16% ahead at 200 workers, nearly tied at 100, behind at 50 and ahead at
10. These are short worker-drain trials, excluding prefill; they do not establish
maximum throughput, production-wide superiority or crash-survival guarantees.
Job latency includes queue waiting/prefill aging and was higher for durable
kiqme (p50/p99 2329/3330 ms versus Redis always 1630/1725 ms at 200 workers).

[The report](sidekiq-redis-benchmark.md) and [complete results](sidekiq-redis-results.json)
record all samples, settings, immutable image IDs, limits and commands. The
source kiqme image is unchanged from the final-v2 startup run. Redis snapshots
and automatic AOF rewrites were disabled; CONFIG values are verified. No other
containers were running at launch, and builds/tests waited until completion.
Host caches remain warm and payloads fit Redis RAM, so the separate 10 GiB
capacity gate remains essential. Raw reports/logs/storage are in ignored
`target/sidekiq-redis-matched-v2/`; the interrupted initial setup is excluded.
Validation after the benchmark: cargo fmt --check, Clippy with warnings denied,
all regular Rust tests and Python compilation passed. No server code changed.


## Structured logging and monitoring (December 21, 2026)

INFO and an optional Prometheus HTTP listener now share per-store instrumentation
in `src/telemetry.rs`. Enable HTTP with `--metrics-bind HOST:PORT`; it exposes
`GET /metrics`. `--log-format text|json` selects stderr formatting; `KIQME_LOG_FILTER`
controls filtering. The executable uses a bounded nonblocking tracing writer.
`--slow-operation-ms` defaults to 100 and zero disables detection. Slow events
are limited to one per second per store with suppression/drop counters.
No OTLP exporter or distributed tracing is included.

The shared measurements include connections, blocked clients, actual RESP network
bytes, decoded request counts, RESP/protocol errors, commits, storage failure and
logical dataset/peak counts and sampled live key counts (updated by the correction
below). Prometheus adds histograms for request
execution, execution-gate waits, writer admission/scheduling, durable finish and
intentional BRPOP producer waits. Intentional waits do not trigger slow logs.
Known command names form a fixed label vocabulary; diagnostics omit arguments,
keys and payloads. Requests count queueing once, not EXEC children again; canceled
BRPOP requests count once. Separate error counters distinguish top-level errors
from all errors, including EXEC children. Measurements precede delivery/commit
and do not establish successful acknowledgement. See README for exact boundaries.

INFO initially skipped dataset enumeration unless Memory/Keyspace was selected.
The allocator/RSS correction below further removes enumeration from Memory and
replaces sampled logical-memory gauges/peaks with mutation accounting. Background
sampling now covers only live keyspace counts; its timestamp is named
`kiqme_keyspace_sample_timestamp_seconds`. HTTP scrapes take no database locks.

An existing failed-store writer lifetime race surfaced during validation: response
senders could drop before the writer released its temporary Store, allowing an
immediate reopen attempt to race the redb file lock. All response senders are now
retained until after releasing that Store, including groups rejected before
execution. The existing failure/reopen test covers this path.


Validation: formatting and Clippy with warnings denied pass; all 110 regular Rust
tests pass (including the RESP TCP test), with three ignored loopback tests
separately passing: real persistent server SIGKILL/recovery, connection admission,
and the new HTTP route/method/content-type test. The Ruby API smoke and real worker smoke
pass against disposable servers in both memory and persistent modes. Executable
smokes verify JSON startup/failure events, nonzero startup-failure exit status,
and live HTTP metrics; the benchmark launcher also passes readiness checks in
both modes. Tests that used the old plain startup line now parse JSON readiness;
the benchmark launcher accepts both historical and current text logs. CI runs
the new HTTP loopback test explicitly.


## Allocator, RSS and independent memory peaks (December 21, 2026)

Redis-compatible `used_memory` / `allocator_allocated` now report live global
allocator bytes; `used_memory_peak` is updated at allocation events. `src/memory.rs`
wraps System with allocation-free atomic counters for allocation, zeroing,
reallocation and deallocation. Native usable-block sizes include allocation
rounding on Linux glibc/musl and Apple; other targets explicitly identify requested
size accounting. This is process-wide Rust heap accounting, not logical payload,
retained free arenas or RSS; allocations bypassing the global allocator are excluded.
Backend-internal realloc temporaries are also outside those counters.

Linux RSS / RSS peak use kernel VmRSS/VmHWM; Apple uses Mach task resident size/max.
`used_memory_rss` and `kiqme_used_memory_rss_peak` are independent of allocator bytes.
Unavailable RSS is omitted, with explicit availability fields/metrics. OS peak
accounting catches resident growth between telemetry reads. Neither heap nor RSS
peaks depend on INFO calls, Prometheus scrapes or enabling the metrics listener.

Logical bytes now use only `kiqme_dataset_logical_bytes` and
`kiqme_dataset_logical_peak_bytes`. Keyspace mutation views capture touched-key
sizes and apply deltas when each command leaves the database lock. Cached list,
hash, set and sorted-set sizes avoid scanning collections on every mutation;
read-only collection storage access prevents bypassing the cache-maintaining
helpers. Startup initializes counters from recovered data; rollback restores
current bytes and retains the peak of attempted states. Peaks cover command
boundaries, including EXEC children. Expired bytes count until access/sweeping
reclaims them. Logical peak lifetime is the Store, not persisted history.

INFO Memory no longer walks the dataset. The optional 15-second sampler only
refreshes live key/expiry counts, and its timestamp now uses the keyspace name.
See README's memory table for exact fields, metrics and measurement boundaries.

A disposable CLI regression filled and drained 500,000 synthetic 256-byte list
items with HTTP metrics disabled and zero monitoring reads during the workload.
The first INFO afterward reported 13 logical current bytes, 128,000,026 logical
peak bytes, 778,016 allocator current bytes and 157,914,400 allocator peak bytes;
RSS was 139,390,976 bytes and OS RSS peak 170,115,072 bytes. A separate persistent
10,000-item run retained logical peak 2,560,026 bytes with allocator peak 4,513,624
bytes, demonstrating that disk payload is not reported as heap. These are diagnostic
regressions, not throughput comparisons; exact process-memory values vary by run.
Local raw numeric results are in ignored `target/memory-benchmark-regression.json`.


Validation after the memory correction: fmt and Clippy with warnings denied pass;
all 116 regular Rust tests and all three separate ignored loopback tests pass.
Allocator tests cover aligned/zeroed allocation, growth/shrink/free, failed
reallocation and concurrent accounting. Wire regressions fill/drain without any
memory observations in RESP2/3 and both storage modes, and verify collection cache
updates, recovery initialization and rollback. Both Ruby API and real worker
smokes pass against disposable memory and persistent servers; executable JSON and
HTTP checks also pass. Native allocator/RSS validation was performed on Linux;
the Apple-specific native calls have not been run in this environment.


## Authentication milestone

Startup credentials now support Redis password-only AUTH, username/password AUTH
and HELLO AUTH with RESP2/3. Configure `--requirepass` or `KIQME_REQUIREPASS`; optional
`--username` replaces the default user. One static user has full access; ACL rules,
multiple users, runtime rotation and TLS remain unsupported. Authentication state
lives on the connection and gates transaction control and the separate BRPOP path
as well as ordinary commands, including persistent writer batches. Password
comparison uses the subtle library; authentication configuration omits Debug.
HELLO parses options before applying authentication/protocol changes and accepts
SETNAME without retaining the validated name. Credentials stay out of telemetry
and persistence. See README for deployment and client configuration.

Validation: fmt, Clippy with warnings denied, all-target Rust tests, separate
connection-limit and SIGKILL loopback tests, and the Ruby Sidekiq smoke against a
password-protected server passed. Permanent auth tests cover both storage modes,
binary passwords, connection isolation, NOAUTH on blocking/transaction commands,
failed reauthentication, named users and HELLO RESP3 login.

Review follow-up: invalid UTF-8 environment credentials now fail startup instead
of disabling authentication; an explicit CLI password still overrides the
environment. A process-level Unix regression checks failure and secret-free
output. Pipeline tests now use fresh protected connections for successful and
failed AUTH/PING in both storage modes. Named-user and open-server tests assert
configuration-specific replies.
