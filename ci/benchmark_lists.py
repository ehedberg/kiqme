#!/usr/bin/env python3
"""Matched Linux list benchmarks. Uses only owned servers and synthetic payloads.

Build/save both release binaries first. Each trial creates and deletes its own
redb file. Results include per-request samples; no timing thresholds are tests.
"""
import argparse
import json
import math
import os
from pathlib import Path
import platform
import select
import shutil
import socket
import statistics
import subprocess
import time


def frame(*args):
    args = [a if isinstance(a, bytes) else str(a).encode() for a in args]
    return b"*%d\r\n" % len(args) + b"".join(
        b"$%d\r\n" % len(a) + a + b"\r\n" for a in args
    )


class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=120)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("rb")

    def reply(self):
        line = self.reader.readline()
        if not line.endswith(b"\r\n"):
            raise RuntimeError("server closed before complete reply")
        kind, value = line[:1], line[1:-2]
        if kind == b"-":
            raise RuntimeError(value.decode())
        if kind == b"+":
            return value
        if kind == b":":
            return int(value)
        if kind == b"$":
            length = int(value)
            if length < 0:
                return None
            data = self.reader.read(length + 2)
            assert len(data) == length + 2 and data.endswith(b"\r\n")
            return data[:-2]
        if kind == b"*":
            return [self.reply() for _ in range(int(value))]
        raise RuntimeError(f"unexpected reply type {kind!r}")

    def request(self, *args):
        self.sock.sendall(frame(*args))
        return self.reply()

    def close(self):
        self.reader.close()
        self.sock.close()


def memory(pid):
    fields = {}
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith(("VmRSS:", "VmHWM:")):
            key, val, _ = line.split()
            fields[key[:-1] + "_mib"] = int(val) / 1024
    return fields


class Server:
    def __init__(self, binary, path):
        start = time.perf_counter()
        command = [str(binary), "--bind", "127.0.0.1:0"]
        if path is not None:
            command.extend(["--data", str(path)])
        self.process = subprocess.Popen(
            command, env={**os.environ, "KIQME_LOG_FILTER": "info"},
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        try:
            pending = b""
            deadline = start + 120
            port = None
            while port is None:
                remaining = deadline - time.perf_counter()
                if remaining <= 0 or not select.select([self.process.stderr], [], [], remaining)[0]:
                    raise TimeoutError("server did not become ready")
                chunk = os.read(self.process.stderr.fileno(), 65536)
                if not chunk:
                    raise RuntimeError("server exited before readiness")
                pending += chunk
                while b"\n" in pending:
                    line, pending = pending.split(b"\n", 1)
                    # Historical comparison binaries use the original startup line.
                    if line.startswith(b"kiqme listening on "):
                        port = int(line.rsplit(b":", 1)[1])
                        break
                    # Current default text logs have structured readiness fields.
                    if b"event=\"listening\"" in line:
                        address = next(field for field in line.split() if field.startswith(b"address="))
                        port = int(address.rsplit(b":", 1)[1])
                        break
            self.client = Client(port)
            assert self.client.request("PING") == b"PONG"
            self.start_ms = (time.perf_counter() - start) * 1000
        except BaseException:
            self.process.kill()
            self.process.wait()
            raise

    def prepare_restart(self):
        pass

    def stop(self):
        self.client.close()
        self.process.terminate()
        self.process.wait(timeout=20)
        self.process.stderr.close()


def summary(samples):
    ordered = sorted(samples)
    return {
        "p50_ms": statistics.median(ordered),
        "p95_ms": ordered[math.ceil(len(ordered) * .95) - 1],
        "p99_ms": ordered[math.ceil(len(ordered) * .99) - 1],
        "samples_ms": samples,
    }


def storage_bytes(path):
    if path.is_dir():
        return sum(file.stat().st_size for file in path.rglob("*") if file.is_file())
    return path.stat().st_size


def trial(binary, path, depth, args, server_factory=Server):
    payload = b"x" * args.payload_bytes
    server = server_factory(binary, path if args.storage == "persistent" else None)
    try:
        result = {"empty_start_ms": server.start_ms, "empty_memory": memory(server.process.pid)}
        client = server.client
        start = time.perf_counter()
        # Bounded multi-element requests amortize client overhead during setup.
        for n in range(0, depth, 256):
            end = min(n + 256, depth)
            assert client.request("RPUSH", "queue:bench", *([payload] * (end - n))) == end
        result["seed_seconds"] = time.perf_counter() - start
        result["loaded_memory"] = memory(server.process.pid)
        result["file_mib"] = storage_bytes(path) / 1024**2 if args.storage == "persistent" else None
        if args.storage == "persistent":
            server.prepare_restart()
            server.stop()
            server = server_factory(binary, path)
            result["restart_ms"] = server.start_ms
            result["restart_memory"] = memory(server.process.pid)
        else:
            result["restart_ms"] = None
            result["restart_memory"] = None
        client = server.client
        assert client.request("LLEN", "queue:bench") == depth
        # Warm endpoint paths without changing queue length.
        for _ in range(20):
            assert client.request("LPUSH", "queue:bench", payload) == depth + 1
            assert client.request("RPOP", "queue:bench") == payload
        pushes, pops = [], []
        for _ in range(args.samples):
            start = time.perf_counter()
            reply = client.request("LPUSH", "queue:bench", payload)
            pushes.append((time.perf_counter() - start) * 1000)
            assert reply == depth + 1
            start = time.perf_counter()
            reply = client.request("RPOP", "queue:bench")
            pops.append((time.perf_counter() - start) * 1000)
            assert reply == payload
        result["lpush"] = summary(pushes)
        result["rpop"] = summary(pops)
        # One-client pipeline throughput complements fsync-dominated single calls.
        # These are batch completion times, not individual-command latency.
        result["pipeline64"] = {}
        push_wire = frame("LPUSH", "queue:bench", payload) * 64
        pop_wire = frame("RPOP", "queue:bench") * 64
        batch_pushes, batch_pops = [], []
        for _ in range(args.pipeline_batches):
            start = time.perf_counter()
            client.sock.sendall(push_wire)
            replies = [client.reply() for _ in range(64)]
            batch_pushes.append((time.perf_counter() - start) * 1000)
            assert replies == list(range(depth + 1, depth + 65))
            start = time.perf_counter()
            client.sock.sendall(pop_wire)
            replies = [client.reply() for _ in range(64)]
            batch_pops.append((time.perf_counter() - start) * 1000)
            assert replies == [payload] * 64
        for label, samples in [("lpush", batch_pushes), ("rpop", batch_pops)]:
            result["pipeline64"][label] = summary(samples)
            result["pipeline64"][label]["requests_per_second"] = 64 * len(samples) / (sum(samples) / 1000)
        result["pagination"] = {}
        for label, offset in [("head", 0), ("middle", depth // 2), ("tail", depth - 50)]:
            samples = []
            for _ in range(args.pagination_samples):
                start = time.perf_counter()
                reply = client.request("LRANGE", "queue:bench", offset, offset + 49)
                samples.append((time.perf_counter() - start) * 1000)
                assert reply == [payload] * 50
            result["pagination"][label] = summary(samples)
        result["after_reads_memory"] = memory(server.process.pid)
    finally:
        server.stop()
    if args.storage == "persistent":
        if path.is_dir():
            shutil.rmtree(path)
        else:
            path.unlink()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--prototype", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, default=Path("target/direct-lists/bench"))
    parser.add_argument("--storage", choices=["persistent", "memory"], default="persistent")
    parser.add_argument("--depths", type=int, nargs="+", default=[1000, 100000, 1000000])
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--samples", type=int, default=1000)
    parser.add_argument("--pipeline-batches", type=int, default=256)
    parser.add_argument("--pagination-samples", type=int, default=30)
    parser.add_argument("--payload-bytes", type=int, default=512)
    args = parser.parse_args()
    if min(args.depths) < 100 or min(args.trials, args.samples, args.pagination_samples, args.payload_bytes, args.pipeline_batches) < 1:
        parser.error("depths must be >= 100 and counts must be positive")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    results = {
        "machine": platform.platform(), "cpu": platform.processor(), "cpus": os.cpu_count(),
        "config": {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
        "notes": "Sequential RESP2 round trips, one client; persistent mode uses Immediate durability, warm OS cache, SIGTERM restart, unchanged default redb cache; Linux RSS includes redb cache.",
        "runs": [],
    }
    output = args.output_dir / "results.json"
    for depth in args.depths:
        for number in range(1, args.trials + 1):
            order = ["baseline", "prototype"] if number % 2 else ["prototype", "baseline"]
            for label in order:
                path = args.output_dir / f"{label}-{depth}-{number}.redb"
                if path.exists():
                    raise FileExistsError(path)
                run = {"version": label, "depth": depth, "trial": number}
                run.update(trial(getattr(args, label).resolve(), path, depth, args))
                results["runs"].append(run)
                output.write_text(json.dumps(results, indent=2) + "\n")
                restart = "n/a" if run["restart_ms"] is None else f"{run['restart_ms']:.1f}ms"
                print(
                    f"{label} depth={depth} trial={number}: restart={restart} "
                    f"loaded_RSS={run['loaded_memory']['VmRSS_mib']:.1f}MiB "
                    f"push={run['lpush']['p50_ms']:.3f}ms pop={run['rpop']['p50_ms']:.3f}ms "
                    f"middle={run['pagination']['middle']['p50_ms']:.3f}ms",
                    flush=True,
                )


if __name__ == "__main__":
    main()
