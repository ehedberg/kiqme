#!/usr/bin/env python3
"""Compare the direct-list prototype with locally installed Redis using one workload.

Redis instances use isolated directories, loopback TCP, no snapshots, and no AOF
rewrites. Always/everysec refer to appendfsync. All measurements/checks reuse the
list benchmark harness. Only this script's owned processes/directories are used.
"""
import argparse
import json
from pathlib import Path
import platform
import socket
import subprocess
import tempfile
import time

from benchmark_lists import Client, Server, trial


class RedisServer:
    def __init__(self, binary, path, policy, output_dir):
        self.policy = policy
        self.temporary = None
        if path is None:
            self.temporary = tempfile.TemporaryDirectory(prefix="redis-memory-", dir=output_dir)
            path = Path(self.temporary.name)
        else:
            path.mkdir(exist_ok=True)
        # Redis treats port 0 as disabled. Obtain an unused port, then verify
        # INFO's process_id before sending writes, so a bind race fails safely.
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        self.log = path / "server.log"
        start = time.perf_counter()
        command = [
            str(binary), "--bind", "127.0.0.1", "--port", str(port),
            "--protected-mode", "yes", "--daemonize", "no",
            "--save", "", "--dir", str(path.resolve()),
            "--logfile", str(self.log.resolve()),
            "--appendonly", "no" if policy == "none" else "yes",
            "--appendfsync", "everysec" if policy == "none" else policy,
            "--auto-aof-rewrite-percentage", "0",
        ]
        self.process = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        try:
            deadline = start + 120
            while True:
                if self.process.poll() is not None:
                    raise RuntimeError(f"Redis startup failed; see {self.log}")
                client = None
                try:
                    client = Client(port)
                    assert client.request("PING") == b"PONG"
                    info = client.request("INFO", "server")
                    fields = dict(
                        line.split(b":", 1) for line in info.split(b"\r\n")
                        if b":" in line and not line.startswith(b"#")
                    )
                    if int(fields[b"process_id"]) != self.process.pid:
                        raise RuntimeError("reserved port belongs to another process")
                    self.client = client
                    self.start_ms = (time.perf_counter() - start) * 1000
                    break
                except (ConnectionError, TimeoutError, RuntimeError) as error:
                    if client is not None:
                        client.close()
                    # LOADING is expected during AOF recovery. Other errors
                    # (including a foreign process) must not be retried silently.
                    if isinstance(error, RuntimeError) and not str(error).startswith("LOADING"):
                        raise
                    if time.perf_counter() >= deadline:
                        raise TimeoutError(f"Redis readiness timeout; see {self.log}") from error
                    time.sleep(.002)
            settings = self.client.request(
                "CONFIG", "GET", "appendonly", "appendfsync", "save",
                "auto-aof-rewrite-percentage", "list-max-listpack-size", "list-compress-depth",
            )
            self.settings = dict(zip(settings[::2], settings[1::2]))
            assert self.settings[b"appendonly"] == (b"no" if policy == "none" else b"yes")
            assert self.settings[b"appendfsync"] == (b"everysec" if policy == "none" else policy.encode())
            assert self.settings[b"save"] == b""
            assert self.settings[b"auto-aof-rewrite-percentage"] == b"0"
            assert self.settings[b"list-max-listpack-size"] == b"-2"
            assert self.settings[b"list-compress-depth"] == b"0"
        except BaseException:
            self.process.kill()
            self.process.wait()
            self.process.stderr.close()
            if self.temporary is not None:
                self.temporary.cleanup()
            raise

    def prepare_restart(self):
        # Ensure setup is durable before measuring recovery, even for everysec.
        # This barrier is outside all timed operation workloads.
        assert self.client.request("WAITAOF", 1, 0, 5000) == [1, 0]

    def stop(self):
        self.client.close()
        # Redis handles SIGTERM gracefully; SIGKILL gives it the abrupt stop that
        # kiqme gets from SIGTERM. No request is in flight at this boundary.
        self.process.kill()
        self.process.wait(timeout=20)
        self.process.stderr.close()
        if self.temporary is not None:
            self.temporary.cleanup()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kiqme", type=Path, required=True)
    parser.add_argument("--redis", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--depths", type=int, nargs="+", default=[1000000])
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--samples", type=int, default=1000)
    parser.add_argument("--pipeline-batches", type=int, default=256)
    parser.add_argument("--pagination-samples", type=int, default=30)
    parser.add_argument("--payload-bytes", type=int, default=512)
    args = parser.parse_args()
    if min(args.depths) < 100 or min(args.trials, args.samples, args.pipeline_batches,
                                    args.pagination_samples, args.payload_bytes) < 1:
        parser.error("depths must be >= 100 and counts must be positive")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    output = args.output_dir / "results.json"
    if output.exists():
        raise FileExistsError(output)
    variants = ["kiqme-redb", "redis-memory", "redis-always", "redis-everysec", "kiqme-memory"]
    results = {
        "machine": platform.platform(),
        "redis_version": subprocess.check_output([str(args.redis), "--version"], text=True).strip(),
        "config": {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
        "notes": "One-client RESP2, synthetic jobs, warm OS cache; Redis saves/automatic AOF rewrites disabled; default uncompressed list packing (-2, 0); WAITAOF barrier before AOF restart; abrupt stop; readiness polls every 2 ms for Redis.",
        "runs": [],
    }
    for depth in args.depths:
        for number in range(1, args.trials + 1):
            order = variants[number - 1:] + variants[:number - 1]
            if number % 2 == 0:
                order = list(reversed(order))
            for label in order:
                path = args.output_dir / f"{label}-{depth}-{number}.data"
                if path.exists():
                    raise FileExistsError(path)
                is_redis = label.startswith("redis-")
                args.storage = "memory" if label.endswith("memory") else "persistent"
                factory = Server
                if is_redis:
                    policy = {"redis-memory": "none", "redis-always": "always",
                              "redis-everysec": "everysec"}[label]
                    factory = lambda binary, path: RedisServer(binary, path, policy, args.output_dir)
                run = {"version": label, "depth": depth, "trial": number}
                run.update(trial(args.redis.resolve() if is_redis else args.kiqme.resolve(),
                                 path, depth, args, server_factory=factory))
                results["runs"].append(run)
                output.write_text(json.dumps(results, indent=2) + "\n")
                print(
                    f"{label} depth={depth} trial={number}: "
                    f"RSS={run['loaded_memory']['VmRSS_mib']:.1f}MiB "
                    f"push/pop={run['lpush']['p50_ms']:.3f}/{run['rpop']['p50_ms']:.3f}ms "
                    f"middle={run['pagination']['middle']['p50_ms']:.3f}ms",
                    flush=True,
                )


if __name__ == "__main__":
    main()
