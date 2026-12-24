# kiqme

**A Rust server for Sidekiq queues that can grow beyond RAM.**

Point your Sidekiq clients and workers at kiqme with `REDIS_URL`. Keep your
existing job code and use the same Sidekiq APIs to enqueue jobs, schedule
work, inspect retries, and track workers.

Run entirely in memory for local development, or give kiqme a file to store
queue entries on disk. In persistent mode, kiqme commits writes before
acknowledging them. In a [capacity test](docs/memory-capacity.md), it recovered
and drained **10 GiB of jobs under a 128 MiB container memory limit** after
a forced shutdown. The test verified all 2,621,440 payloads.

## Install with Cargo

With a recent stable Rust toolchain, build and start an in-memory server.

```sh
cargo install kiqme --locked
kiqme
```

## Download a standalone Linux binary

Choose a tarball from [GitHub Releases](https://github.com/ehedberg/kiqme/releases)
for Linux x86_64 or ARM64. Both builds use static musl.
[Verify and extract the archive](docs/operations.md#standalone-binaries), then
run `./kiqme` from the extracted directory for an in-memory server. The bundled
README explains persistent storage, configuration and connecting Sidekiq.

## Run on macOS

With Docker Desktop running, start an in-memory server on localhost.
Docker selects the ARM64 image on Apple silicon and amd64 on Intel Macs.

```sh
docker run --rm -p 127.0.0.1:6380:6380 ghcr.io/ehedberg/kiqme:v0.2.0
```

To run natively, install Rust and Cargo, clone this repository and run
`cargo run --release --locked` from its root. [Connect Sidekiq](#try-it-locally)
the same way for either option.

## Install on Kubernetes with Helm

With Helm 4 and a default StorageClass, install one persistent kiqme instance
in the current namespace.

```sh
helm install kiqme oci://ghcr.io/ehedberg/charts/kiqme --version 0.2.0 --wait
```

The chart exposes `kiqme:6379` inside the cluster and generates a password
in the `kiqme-auth` Secret. See the [Helm guide](charts/kiqme/README.md#install)
to connect Sidekiq or [verify the chart and install by digest](charts/kiqme/README.md#verify-and-install-by-digest).

## Pull the container image

Docker selects the Linux amd64 or arm64 image for your platform.
Use an explicit version because there is no `latest` tag.

```sh
docker pull ghcr.io/ehedberg/kiqme:v0.2.0
```

See how to [verify the image](docs/operations.md#verify-a-release) and
[run it with persistent storage](docs/operations.md#container-image).
Use the image name above in place of `kiqme:local` in the Docker example.

## Try it locally

With Rust and Cargo installed, run this from the repository root.

```sh
cargo run --release
```

kiqme listens on `127.0.0.1:6380` by default. In another terminal, start
a worker from your Sidekiq application.

```sh
export REDIS_URL=redis://127.0.0.1:6380/0
bundle exec sidekiq
```

Set the same `REDIS_URL` wherever your app enqueues jobs. If your app
configures the Redis URL explicitly, update both the client and server settings.

The default server loses its data on exit. To keep queued jobs across
restarts, start kiqme with a data file from the outset.

```sh
cargo run --release -- --data ./kiqme.redb
```

Persistent storage uses a matched pair of files, `kiqme.redb` and
`kiqme.redb.ingress`. Start with a fresh database for this format.
Use [`--recovery-mode full`](docs/operations.md#recovery-modes) to let
Sidekiq workers start, report active jobs and receive quiet or stop requests
while kiqme recovers. Job delivery resumes after replay.

## Compatibility and limits

kiqme implements the [Redis commands Sidekiq uses](docs/commands.md) over
RESP2 and RESP3. The [Sidekiq 8.1.9 test suite](docs/handoff.md#checkpoint--december-18-2026)
ran against kiqme with 782 runs, 2 skips, and no failures or errors.
A [worker smoke test](examples/sidekiq_worker_smoke.rb) also boots the Sidekiq
CLI and verifies that a job runs.

- Only queue lists store their contents on disk without loading them all into
  memory. Scheduled jobs, retries, and other sorted sets still use RAM.
- Persistence protects queued jobs. Once a worker pops a job, kiqme cannot
  recover it if the worker crashes.
- Lua support is limited to two Sidekiq scheduler scripts. Check the command
  reference before using plugins or sharing the server with other apps.
- Outside the Helm chart, authentication is off by default. Review [authentication and network security](docs/operations.md#authentication)
  before exposing the server beyond localhost.

## Documentation

- [Run kiqme](docs/operations.md) · Configuration, backups, monitoring, and shutdown
- [Compare performance](docs/benchmarks.md) · Sidekiq throughput and Redis comparisons
- [Explore storage](docs/storage.md) · Durability, file format, and recovery
- [Run the tests](docs/testing.md) · Rust checks, Ruby integration tests, and CI
- [Project handoff](docs/handoff.md) · Architecture and implementation history

Licensed under the [Apache License 2.0](LICENSE).
