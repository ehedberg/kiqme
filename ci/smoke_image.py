#!/usr/bin/env python3
"""Verify a release container using a private local port and disposable volume."""
import argparse
import json
import secrets
import socket
import subprocess
import time


def docker(*args, check=True, timeout=45):
    return subprocess.run(
        ["docker", *args], check=check, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout,
    ).stdout.strip()


def command(sock, reader, *args):
    parts = [arg.encode() for arg in args]
    sock.sendall(f"*{len(parts)}\r\n".encode() + b"".join(
        f"${len(part)}\r\n".encode() + part + b"\r\n" for part in parts
    ))
    reply = reader.readline()
    if not reply:
        raise EOFError("connection closed before a RESP reply")
    if not reply.endswith(b"\r\n"):
        raise RuntimeError("invalid RESP reply")
    if reply[:1] == b"$" and int(reply[1:]) >= 0:
        reply += reader.read(int(reply[1:]) + 2)
    return reply


def expect(actual, expected):
    if actual != expected:
        raise RuntimeError(f"expected {expected!r}, received {actual!r}")


def wait_ready(name, host, port):
    deadline = time.monotonic() + 20
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"{name} never answered PING")
        try:
            with socket.create_connection((host, port), timeout=min(1, remaining)) as conn:
                with conn.makefile("rb") as reader:
                    expect(command(conn, reader, "PING"), b"+PONG\r\n")
            return
        except (ConnectionError, TimeoutError, EOFError):
            if docker("inspect", "--format", "{{.State.Running}}", name, timeout=2) != "true":
                raise RuntimeError(f"{name} exited before responding to PING")
            time.sleep(min(0.1, max(0, deadline - time.monotonic())))


def serve(image, name, volume, verify):
    docker(
        "run", "--detach", "--name", name, "--read-only", "--cap-drop", "ALL",
        "--security-opt", "no-new-privileges", "--env", "KIQME_DATA=/data/smoke.redb",
        "--stop-timeout", "40",
        "--mount", f"type=volume,source={volume},target=/data",
        "--publish", "127.0.0.1::6380", image,
    )
    try:
        address = docker("port", name, "6380/tcp").splitlines()[0]
        host, port = address.rsplit(":", 1)
        expect(host, "127.0.0.1")
        port = int(port)
        wait_ready(name, host, port)
        with socket.create_connection((host, port), timeout=1) as conn:
            with conn.makefile("rb") as reader:
                verify(conn, reader)
        # Idle shutdown smoke only; this is not a loaded drain test.
        docker("stop", name, timeout=60)
        expect(docker("inspect", "--format", "{{.State.ExitCode}}", name), "0")
    except BaseException:
        print(docker("logs", name, check=False))
        raise
    finally:
        docker("rm", "--force", name, check=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image")
    parser.add_argument("--arch", choices=("amd64", "arm64"), required=True)
    args = parser.parse_args()
    [info] = json.loads(docker("image", "inspect", args.image))
    expect(info["Os"], "linux")
    expect(info["Architecture"], args.arch)
    expect(info["Config"]["User"], "65532:65532")
    expect(info["Config"]["Entrypoint"], ["/usr/local/bin/kiqme"])
    docker("run", "--rm", "--read-only", args.image, "--check-config")
    name = f"kiqme-image-smoke-{secrets.token_hex(6)}"
    volume = docker("volume", "create", name)
    try:
        serve(args.image, name, volume, lambda s, r: expect(
            command(s, r, "LPUSH", "queue:smoke", "job"), b":1\r\n"
        ))
        serve(args.image, name, volume, lambda s, r: expect(
            command(s, r, "RPOP", "queue:smoke"), b"$3\r\njob\r\n"
        ))
    finally:
        docker("volume", "rm", volume)
    print(f"{args.arch}: non-root RESP, persistent volume, restart and SIGTERM passed")


if __name__ == "__main__":
    main()
