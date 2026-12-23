#!/usr/bin/env python3
"""Crash/recovery capacity gate with a real Docker 128 MiB, zero-swap limit.

The producer, acknowledgement ledger and verifier run outside the container.
Jobs are unique fixed-size JSON payloads. Only this run's named containers are
killed/removed. Data, ledgers, logs and JSON evidence remain in the output dir.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import secrets
import struct
import subprocess
import time

from benchmark_lists import Client, frame

MIB = 1024**2
LIMIT = 128 * MIB
# A fixed-width streaming ledger: job ID, payload length, SHA-256 of full payload.
RECORD = struct.Struct(">QI32s")
SAMPLE_CODE = r'''
import json
from pathlib import Path
base = Path("/sys/fs/cgroup")
result = {}
for name in ["memory.max", "memory.swap.max", "memory.current", "memory.peak", "pids.current"]:
    result[name] = int((base / name).read_text())
for name in ["memory.events", "memory.stat"]:
    result[name] = {line.split()[0]: int(line.split()[1]) for line in (base / name).read_text().splitlines()}
result["server_io"] = {line.split(":")[0]: int(line.split(":")[1]) for line in Path("/proc/1/io").read_text().splitlines()}
result["server_kib"] = {}
for line in Path("/proc/1/status").read_text().splitlines():
    if line.startswith(("VmRSS:", "VmHWM:")):
        name, count, _ = line.split()
        result["server_kib"][name[:-1]] = int(count)
print(json.dumps(result))
'''


def docker(*args, timeout=120):
    return subprocess.check_output(["docker", *map(str, args)], text=True, timeout=timeout).strip()


def inspect(name):
    return json.loads(docker("inspect", name))[0]


def save(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


class Container:
    def __init__(self, image, data, name, phase, startup_timeout, server_args=None, startup_probe=None):
        self.name = name
        self.phase = phase
        self.client = None
        self.started = time.monotonic()
        self.startup_timeout = startup_timeout
        docker(
            "run", "--detach", "--name", name,
            "--label", "kiqme.test=memory-capacity",
            "--memory", LIMIT, "--memory-swap", LIMIT,
            "--cpus", "2", "--pids-limit", "64",
            "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--user", f"{os.getuid()}:{os.getgid()}",
            "--publish", "127.0.0.1::6380",
            "--mount", f"type=bind,source={data.resolve()},target=/data",
            image, *(server_args or []),
        )
        settings = inspect(name)
        self.phase["container_id"] = settings["Id"]
        self.phase["image_id"] = settings["Image"]
        self.phase["host_config"] = {key: settings["HostConfig"][key] for key in
                                     ["Memory", "MemorySwap", "NanoCpus", "PidsLimit"]}
        assert settings["HostConfig"]["Memory"] == LIMIT
        assert settings["HostConfig"]["MemorySwap"] == LIMIT
        self.phase["command"] = settings["Args"]
        port = int(settings["NetworkSettings"]["Ports"]["6380/tcp"][0]["HostPort"])
        while True:
            if not inspect(name)["State"]["Running"]:
                raise RuntimeError("server exited during startup (see container logs/state)")
            try:
                self.client = Client(port)
                assert self.client.request("PING") == b"PONG"
                break
            except (ConnectionError, TimeoutError, RuntimeError) as error:
                # Docker's port forwarder can accept while crash recovery is
                # still running, then close because kiqme is not listening yet.
                if isinstance(error, RuntimeError) and str(error) != "server closed before complete reply":
                    raise
                if self.client is not None:
                    self.client.close()
                    self.client = None
                if time.monotonic() - self.started > startup_timeout:
                    raise TimeoutError("server startup exceeded configured deadline")
                time.sleep(.05)
        self.phase["startup_seconds"] = time.monotonic() - self.started
        if startup_probe is not None:
            # Measure before docker exec adds sampler startup time.
            startup_probe(self)
        self.sample("ready")

    def sample(self, label):
        value = json.loads(docker("exec", self.name, "python3", "-c", SAMPLE_CODE))
        assert value["memory.max"] == LIMIT
        assert value["memory.swap.max"] == 0
        if value["memory.events"]["oom"] or value["memory.events"]["oom_kill"]:
            raise RuntimeError("cgroup reported an OOM event")
        value["label"] = label
        value["elapsed_seconds"] = time.monotonic() - self.started
        # Keep bounded evidence: each stage samples every 64 MiB, not every job.
        self.phase.setdefault("samples", []).append(value)
        self.phase["cgroup_peak_bytes"] = value["memory.peak"]
        self.phase["server_peak_rss_bytes"] = value["server_kib"]["VmHWM"] * 1024
        self.phase["oom_events"] = value["memory.events"]

    def kill(self):
        if self.client is not None:
            self.client.close()
            self.client = None
        docker("kill", "--signal", "KILL", self.name)
        assert int(docker("wait", self.name)) == 137
        state = inspect(self.name)["State"]
        self.phase["exit_state"] = state
        assert not state["OOMKilled"], "container was OOM-killed"


def collect_and_remove(name, directory, phase):
    """On failure preserve logs/state/data; remove only our explicitly named container."""
    try:
        info = inspect(name)
    except subprocess.CalledProcessError:
        return
    if info["State"]["Running"]:
        phase["cleanup_sigkill"] = True
        phase["state_before_cleanup"] = info["State"]
        docker("kill", "--signal", "KILL", name)
        docker("wait", name)
    phase.setdefault("exit_state", inspect(name)["State"])
    logs = subprocess.check_output(["docker", "logs", name], text=True, stderr=subprocess.STDOUT)
    (directory / f"{name}.log").write_text(logs)
    docker("rm", name)


def payload(nonce, job_id, size):
    prefix = b'{"jid":"' + nonce.encode() + f"{job_id:016x}".encode() + b'","args":["'
    suffix = b'"]}'
    # Stable bytes are intentionally uncompressed by redb, ext4, or the wire.
    return prefix + b"x" * (size - len(prefix) - len(suffix)) + suffix


def enqueue(container, ledger_path, nonce, count, args, stage, checkpoint):
    client = container.client
    acknowledged = 0
    total_bytes = 0
    started = time.monotonic()
    next_sample = args.sample_bytes
    with ledger_path.open("xb") as ledger:
        while acknowledged < count:
            wire = bytearray()
            groups = []
            submitted = acknowledged
            for _ in range(args.push_pipeline):
                end = min(submitted + args.push_batch, count)
                if end == submitted:
                    break
                jobs = [payload(nonce, i, args.payload_bytes) for i in range(submitted, end)]
                records = b"".join(RECORD.pack(i, len(job), hashlib.sha256(job).digest())
                                   for i, job in zip(range(submitted, end), jobs))
                wire.extend(frame("LPUSH", "queue:capacity", *jobs))
                groups.append((end, records, sum(map(len, jobs))))
                submitted = end
            client.sock.sendall(wire)
            for end, records, size in groups:
                reply = client.reply()
                if reply != end:
                    raise RuntimeError("enqueue acknowledgement has incorrect queue length")
                # Write only after the successful server acknowledgement.
                ledger.write(records)
                acknowledged = end
                total_bytes += size
            ledger.flush()
            os.fsync(ledger.fileno())
            stage["acknowledged_jobs"] = acknowledged
            stage["acknowledged_payload_bytes"] = total_bytes
            if total_bytes >= next_sample:
                container.sample(f"enqueued-{total_bytes}")
                checkpoint()
                print(f"enqueued {total_bytes:,} bytes / {acknowledged:,} acknowledged jobs", flush=True)
                next_sample = total_bytes + args.sample_bytes
        stage["enqueue_seconds"] = time.monotonic() - started
        stage["ledger_bytes"] = ledger.tell()
    container.sample("all-enqueues-acknowledged")
    checkpoint()


def drain(container, ledger_path, args, stage, checkpoint):
    client = container.client
    expected_count = stage["acknowledged_jobs"]
    assert client.request("LLEN", "queue:capacity") == expected_count
    checked = 0
    total_bytes = 0
    next_sample = args.sample_bytes
    started = time.monotonic()
    with ledger_path.open("rb") as ledger:
        while checked < expected_count:
            count = min(args.pop_pipeline, expected_count - checked)
            records = ledger.read(RECORD.size * count)
            if len(records) != RECORD.size * count:
                raise RuntimeError("truncated acknowledgement ledger")
            client.sock.sendall(frame("RPOP", "queue:capacity") * count)
            for job_id, size, digest in RECORD.iter_unpack(records):
                value = client.reply()
                if job_id != checked:
                    raise RuntimeError("acknowledgement ledger IDs are not sequential")
                if value is None or len(value) != size or hashlib.sha256(value).digest() != digest:
                    raise RuntimeError(f"missing, duplicate, reordered or corrupted job at index {checked}")
                checked += 1
                total_bytes += size
            if total_bytes >= next_sample:
                container.sample(f"verified-{total_bytes}")
                stage["verified_jobs"] = checked
                stage["verified_payload_bytes"] = total_bytes
                checkpoint()
                print(f"drained and verified {total_bytes:,} bytes / {checked:,} jobs", flush=True)
                next_sample = total_bytes + args.sample_bytes
        assert ledger.read(1) == b"", "unexpected extra ledger records"
    assert client.request("LLEN", "queue:capacity") == 0
    assert client.request("RPOP", "queue:capacity") is None
    stage["verified_jobs"] = checked
    stage["verified_payload_bytes"] = total_bytes
    stage["drain_seconds"] = time.monotonic() - started
    container.sample("drained-and-verified")
    checkpoint()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--sizes", type=int, nargs="+", default=[64 * MIB, 1024 * MIB, 10 * 1024 * MIB])
    parser.add_argument("--cache-bytes", type=int, help="override the image page-cache budget")
    parser.add_argument("--payload-bytes", type=int, default=4096)
    parser.add_argument("--push-batch", type=int, default=32)
    parser.add_argument("--push-pipeline", type=int, default=4)
    parser.add_argument("--pop-pipeline", type=int, default=64)
    parser.add_argument("--sample-bytes", type=int, default=64 * MIB)
    parser.add_argument("--startup-timeout", type=float, default=1800)
    args = parser.parse_args()
    if min(args.sizes) < 1 or args.payload_bytes < 128 or min(
            args.push_batch, args.push_pipeline, args.pop_pipeline, args.sample_bytes) < 1:
        parser.error("sizes/counts must be positive, payloads at least 128 bytes")
    if args.cache_bytes is not None and args.cache_bytes <= 0:
        parser.error("cache bytes must be positive")
    if not math.isfinite(args.startup_timeout) or args.startup_timeout <= 0:
        parser.error("startup timeout must be finite and positive")
    if args.push_batch * (args.payload_bytes + 16) + 512 > MIB:
        parser.error("LPUSH batch must fit the image's 1 MiB frame limit")
    if args.output_dir.exists():
        parser.error("output directory already exists; choose a fresh path")
    args.output_dir.mkdir(parents=True)
    report_path = args.output_dir / "report.json"
    image = json.loads(docker("image", "inspect", args.image))[0]
    server_args = list(image["Config"]["Cmd"])
    if args.cache_bytes is not None:
        index = server_args.index("--cache-bytes")
        server_args[index + 1] = str(args.cache_bytes)
    # Require cgroup v2 for trustworthy peak and swap accounting. Fail, never skip.
    assert docker("info", "--format", "{{.CgroupVersion}}") == "2"
    run_id = secrets.token_hex(8)
    report = {
        "run_id": run_id, "passed": False,
        "image_id": image["Id"],
        "image_repo_digests": image.get("RepoDigests", []),
        "image_entrypoint": image["Config"]["Entrypoint"],
        "image_command": image["Config"]["Cmd"],
        "server_command": server_args,
        "docker_version": docker("version", "--format", "{{.Server.Version}}"),
        "memory_limit_bytes": LIMIT, "swap_limit_bytes": 0,
        "ledger_record_format": ">QI32s (id, payload length, full SHA-256)",
        "config": {key: str(value) if isinstance(value, Path) else value
                   for key, value in vars(args).items()},
        "stages": [],
    }
    checkpoint = lambda: save(report_path, report)
    checkpoint()
    try:
        for index, target in enumerate(args.sizes):
            directory = args.output_dir / f"stage-{index}-{target}"
            directory.mkdir()
            data = directory / "data"
            data.mkdir()
            ledger = directory / "acknowledged.bin"
            count = (target + args.payload_bytes - 1) // args.payload_bytes
            stage = {"target_payload_bytes": target, "target_jobs": count,
                     "payload_bytes_per_job": args.payload_bytes,
                     "ledger": str(ledger), "passed": False, "phases": []}
            report["stages"].append(stage)
            nonce = secrets.token_hex(8)
            producer_name = f"kiqme-capacity-{run_id}-{index}-enqueue"
            consumer_name = f"kiqme-capacity-{run_id}-{index}-recover"
            producer_phase = {"name": "enqueue"}
            stage["phases"].append(producer_phase)
            checkpoint()
            try:
                producer = Container(image["Id"], data, producer_name, producer_phase, args.startup_timeout, server_args)
                assert producer.client.request("LLEN", "queue:capacity") == 0
                enqueue(producer, ledger, nonce, count, args, stage, checkpoint)
                producer.kill()
                checkpoint()
            finally:
                collect_and_remove(producer_name, directory, producer_phase)
                checkpoint()
            # New container, same volume and limits: all recovery work counts.
            consumer_phase = {"name": "recovery-and-drain"}
            stage["phases"].append(consumer_phase)
            checkpoint()
            try:
                consumer = Container(image["Id"], data, consumer_name, consumer_phase, args.startup_timeout, server_args)
                drain(consumer, ledger, args, stage, checkpoint)
                consumer.kill()
            finally:
                collect_and_remove(consumer_name, directory, consumer_phase)
                checkpoint()
            digest = hashlib.sha256()
            with ledger.open("rb") as file:
                while block := file.read(MIB):
                    digest.update(block)
            stage["ledger_sha256"] = digest.hexdigest()
            assert stage["ledger_bytes"] == count * RECORD.size
            assert stage["verified_jobs"] == stage["acknowledged_jobs"] == count
            assert stage["verified_payload_bytes"] == stage["acknowledged_payload_bytes"] >= target
            stage["database_file_bytes"] = (data / "kiqme.redb").stat().st_size
            stage["passed"] = True
            checkpoint()
            print(f"PASS: {count:,} acknowledged jobs, {stage['verified_payload_bytes']:,} payload bytes, "
                  f"SIGKILL/recovery/drain with memory.max={LIMIT:,}, swap.max=0 and no OOM", flush=True)
        report["passed"] = True
        checkpoint()
    except BaseException as error:
        report["failure"] = f"{type(error).__name__}: {error}"
        checkpoint()
        raise


if __name__ == "__main__":
    main()
