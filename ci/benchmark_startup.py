#!/usr/bin/env python3
"""Recovery cache sweep: identical unclean snapshots, 128 MiB/no swap each time.

Seeds once with the capacity producer, keeps its external acknowledgement ledger,
then copies the crash snapshot for each trial. Linux DONTNEED is requested only
for the owned copy after fsync, never globally. Optional --drain checks all jobs.
"""
import argparse
import copy
from functools import partial
import hashlib
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import time

from benchmark_lists import frame
from memory_capacity import (
    Container, LIMIT, MIB, collect_and_remove, docker, drain, enqueue, payload, save,
)


def command(image, cache_bytes):
    args = list(image["Config"]["Cmd"])
    args[args.index("--cache-bytes") + 1] = str(cache_bytes)
    return args


def probe_recovery(server, count, size, full=False):
    """Measure acknowledgment and data availability on the same connection."""
    client = server.client
    phase = server.phase
    marker = payload(secrets.token_hex(8), 0, size)
    sent = time.monotonic()
    client.sock.sendall(frame("SADD", "queues", "probe") +
                        frame("LPUSH", "queue:probe", marker))
    if (client.reply(), client.reply()) != (1, 1):
        raise RuntimeError("incorrect recovery probe acknowledgment")
    ack = time.monotonic()
    phase["enqueue_seconds"] = ack - server.started
    phase["pipeline_seconds"] = ack - sent
    loading = 0
    while True:
        try:
            if full:
                info = client.request("INFO", "persistence").splitlines()
                if b"loading:1" in info:
                    raise RuntimeError("LOADING replay in progress")
                if b"loading:0" not in info:
                    raise RuntimeError("missing loading field")
            length = client.request("LLEN", "queue:capacity")
            break
        except RuntimeError as error:
            if not str(error).startswith("LOADING "):
                raise
            loading += 1
            if time.monotonic() - server.started > server.startup_timeout:
                raise TimeoutError("full recovery exceeded deadline") from error
            time.sleep(.01)
    phase["full_seconds"] = time.monotonic() - server.started
    phase["loading_replies"] = loading
    if length != count:
        raise RuntimeError("unexpected recovered queue length")
    if (client.request("SISMEMBER", "queues", "probe") != 1
            or client.request("RPOP", "queue:probe") != marker
            or client.request("LLEN", "queue:probe") != 0):
        raise RuntimeError("recovery probe missing, duplicated or corrupted")
    phase["probe_verified"] = True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--seed-report", type=Path, help="reuse an existing undrained crash fixture and ledger")
    parser.add_argument("--bytes", type=int, default=1024 * MIB)
    parser.add_argument("--cache-mib", type=int, nargs="+", default=[8, 16, 32, 64])
    parser.add_argument("--trials", type=int, default=1)
    parser.add_argument("--drain", action="store_true")
    parser.add_argument("--compare-enqueue-recovery", action="store_true",
                        help="pair off/on restarts, time an enqueue and full readiness")
    parser.add_argument("--compare-recovery-modes", action="store_true",
                        help="compare off, enqueue and full on identical file pairs")
    parser.add_argument("--payload-bytes", type=int, default=4096)
    parser.add_argument("--push-batch", type=int, default=32)
    parser.add_argument("--push-pipeline", type=int, default=4)
    parser.add_argument("--pop-pipeline", type=int, default=64)
    parser.add_argument("--sample-bytes", type=int, default=64 * MIB)
    parser.add_argument("--startup-timeout", type=float, default=1800)
    args = parser.parse_args()
    if args.output_dir.exists():
        parser.error("choose a fresh output directory")
    if min(args.bytes, args.trials, args.push_batch, args.push_pipeline,
           args.pop_pipeline, args.sample_bytes, *args.cache_mib) < 1 or args.payload_bytes < 128:
        parser.error("sizes/trials must be positive, payloads at least 128 bytes")
    if not math.isfinite(args.startup_timeout) or args.startup_timeout <= 0:
        parser.error("startup timeout must be finite and positive")
    if args.push_batch * (args.payload_bytes + 16) + 512 > MIB:
        parser.error("batch exceeds the image frame limit")
    args.output_dir.mkdir(parents=True)
    image = json.loads(docker("image", "inspect", args.image))[0]
    run_id = secrets.token_hex(8)
    report_path = args.output_dir / "report.json"
    report = {
        "passed": False, "image_id": image["Id"], "memory_limit_bytes": LIMIT,
        "swap_limit_bytes": 0,
        "config": {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
        "trials": [],
    }
    checkpoint = lambda: save(report_path, report)
    seed = args.output_dir / "seed"
    seed.mkdir()
    data = seed / "data"
    data.mkdir()
    ledger = seed / "acknowledged.bin"
    count = (args.bytes + args.payload_bytes - 1) // args.payload_bytes
    stage = {"target_payload_bytes": args.bytes, "target_jobs": count}
    report["seed"] = stage
    phase = {"name": "seed"}
    stage["phase"] = phase
    name = f"kiqme-startup-{run_id}-seed"
    try:
        if args.seed_report is not None:
            saved = json.loads(args.seed_report.read_text())
            assert saved["seed"]["target_payload_bytes"] == args.bytes
            assert saved["seed"]["target_jobs"] == count
            assert saved["seed"]["acknowledged_jobs"] == count
            stage = copy.deepcopy(saved["seed"])
            report["seed"] = stage
            report["seed_source_report"] = str(args.seed_report.resolve())
            source = args.seed_report.parent / "seed" / "data" / "kiqme.redb"
            ledger = args.seed_report.parent / "seed" / "acknowledged.bin"
            assert ledger.is_file() and source.is_file()
        else:
            try:
                producer = Container(image["Id"], data, name, phase, args.startup_timeout,
                                     command(image, 16 * MIB))
                enqueue(producer, ledger, secrets.token_hex(8), count, args, stage, checkpoint)
                producer.kill()
            finally:
                collect_and_remove(name, seed, phase)
                checkpoint()
            source = data / "kiqme.redb"
        digest = hashlib.sha256()
        with source.open("rb") as file:
            while block := file.read(MIB):
                digest.update(block)
        report["snapshot_sha256"] = digest.hexdigest()
        if args.seed_report is not None:
            assert report["snapshot_sha256"] == saved["snapshot_sha256"]
        report["snapshot_bytes"] = source.stat().st_size
        for number in range(args.trials):
            modes = ["off", "enqueue"] if args.compare_enqueue_recovery else [None]
            if args.compare_recovery_modes:
                modes = ["off", "enqueue", "full"]
            order = [(cache, mode) for cache in args.cache_mib for mode in modes]
            if number % 2:
                order.reverse()
            for cache, mode in order:
                suffix = "" if mode is None else f"-{mode}"
                directory = args.output_dir / f"trial-{number}-{cache}{suffix}"
                directory.mkdir()
                target_data = directory / "data"
                target_data.mkdir()
                target = target_data / "kiqme.redb"
                copy_started = time.monotonic()
                shutil.copyfile(source, target)
                companion = target.with_name(target.name + ".ingress")
                shutil.copyfile(source.with_name(source.name + ".ingress"), companion)
                companion.chmod(0o600)
                with target.open("rb") as file:
                    os.fsync(file.fileno())
                    os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
                current = {"cache_mib": cache, "trial": number,
                           "copy_seconds": time.monotonic() - copy_started,
                           "drop_owned_file_cache_requested": True,
                           "stage": copy.deepcopy({k: v for k, v in stage.items() if k != "phase"})}
                report["trials"].append(current)
                phase = {"name": "recovery"}
                current["phase"] = phase
                name = f"kiqme-startup-{run_id}-{number}-{cache}{suffix}"
                server_args = command(image, cache * MIB)
                probe = None
                if mode is not None:
                    current["recovery_mode"] = mode
                    server_args.extend(["--recovery-mode", mode])
                    probe = partial(probe_recovery, count=count, size=args.payload_bytes, full=mode == "full")
                checkpoint()
                try:
                    server = Container(image["Id"], target_data, name, phase, args.startup_timeout,
                                       server_args, startup_probe=probe)
                    if mode is not None:
                        assert mode != "off" or not phase["loading_replies"]
                        print(f"trial={number}{suffix} enqueue={phase['enqueue_seconds']:.3f}s "
                              f"full={phase['full_seconds']:.3f}s", flush=True)
                    assert server.client.request("LLEN", "queue:capacity") == count
                    if args.drain:
                        drain(server, ledger, args, current["stage"], checkpoint)
                    server.sample("checked")
                    server.kill()
                    current["passed"] = True
                finally:
                    collect_and_remove(name, directory, phase)
                    checkpoint()
                print(f"cache={cache}MiB trial={number}: startup={phase['startup_seconds']:.3f}s "
                      f"peakRSS={phase['server_peak_rss_bytes']/MIB:.2f}MiB "
                      f"OOM={phase['oom_events']['oom']}", flush=True)
                companion.unlink()
                target.unlink()  # Retain fixture/ledger/evidence, not every full copy.
        report["passed"] = True
        checkpoint()
    except BaseException as error:
        report["failure"] = f"{type(error).__name__}: {error}"
        checkpoint()
        raise


if __name__ == "__main__":
    main()
