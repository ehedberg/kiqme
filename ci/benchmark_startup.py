#!/usr/bin/env python3
"""Recovery cache sweep: identical unclean snapshots, 128 MiB/no swap each time.

Seeds once with the capacity producer, keeps its external acknowledgement ledger,
then copies the crash snapshot for each trial. Linux DONTNEED is requested only
for the owned copy after fsync, never globally. Optional --drain checks all jobs.
"""
import argparse
import copy
import hashlib
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import time

from memory_capacity import Container, LIMIT, MIB, collect_and_remove, docker, drain, enqueue, save


def command(image, cache_bytes):
    args = list(image["Config"]["Cmd"])
    args[args.index("--cache-bytes") + 1] = str(cache_bytes)
    return args


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--seed-report", type=Path, help="reuse an existing undrained crash fixture and ledger")
    parser.add_argument("--bytes", type=int, default=1024 * MIB)
    parser.add_argument("--cache-mib", type=int, nargs="+", default=[8, 16, 32, 64])
    parser.add_argument("--trials", type=int, default=1)
    parser.add_argument("--drain", action="store_true")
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
            order = args.cache_mib if number % 2 == 0 else list(reversed(args.cache_mib))
            for cache in order:
                directory = args.output_dir / f"trial-{number}-{cache}"
                directory.mkdir()
                target_data = directory / "data"
                target_data.mkdir()
                target = target_data / "kiqme.redb"
                copy_started = time.monotonic()
                shutil.copyfile(source, target)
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
                name = f"kiqme-startup-{run_id}-{number}-{cache}"
                checkpoint()
                try:
                    server = Container(image["Id"], target_data, name, phase, args.startup_timeout,
                                       command(image, cache * MIB))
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
                target.unlink()  # Retain fixture/ledger/evidence, not every full copy.
        report["passed"] = True
        checkpoint()
    except BaseException as error:
        report["failure"] = f"{type(error).__name__}: {error}"
        checkpoint()
        raise


if __name__ == "__main__":
    main()
