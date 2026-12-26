"""Exercise the extracted download on its native runner."""
from contextlib import contextmanager
from pathlib import Path
import shutil
import socket
import subprocess
import tarfile
import tempfile
import time

from smoke_image import command, expect


def check_target(binary, target):
    header = subprocess.check_output(["readelf", "-h", binary])
    machine = b"AArch64" if target.startswith("aarch64") else b"X86-64"
    if machine not in header:
        raise ValueError("wrong Linux architecture")
    linkage = subprocess.check_output(["readelf", "-l", "-d", binary])
    if b"INTERP" in linkage or b"(NEEDED)" in linkage:
        raise ValueError("Linux release must be statically linked")


@contextmanager
def running_server(binary, root, args):
    with socket.socket() as port:
        port.bind(("127.0.0.1", 0))
        address = port.getsockname()
    with subprocess.Popen([binary, *args, "--bind", f"127.0.0.1:{address[1]}"],
                          cwd=root) as process:
        try:
            deadline = time.monotonic() + 20
            while True:
                try:
                    conn = socket.create_connection(address, timeout=3)
                    break
                except ConnectionRefusedError:
                    if process.poll() is not None or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.1)
            with conn, conn.makefile("rb") as reader:
                expect(command(conn, reader, "PING"), b"+PONG\r\n")
                yield conn, reader
            process.terminate()
            expect(process.wait(timeout=40), 0)
        finally:
            if process.poll() is None:
                process.kill()


def serve(root, args, request, reply):
    with running_server("./kiqme", root, args) as (conn, reader):
        expect(command(conn, reader, *request), reply)


def check_version(binary, release_tag):
    if release_tag is None:
        return
    actual = subprocess.check_output([binary, "--version"], text=True, timeout=10).strip()
    expected = f"kiqme {release_tag.removeprefix('v')}"
    if actual != expected:
        raise ValueError(f"release {release_tag} requires {expected}, binary reports {actual}")


def smoke(path, target, files, release_tag):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / path.name.removesuffix(".tar.gz")
        with tarfile.open(path) as archive:
            expect(archive.getnames(), [f"{root.name}/{f}" for f in files])
            archive.extractall(tmp, filter="data")
        check_target(root / "kiqme", target)
        check_version(root / "kiqme", release_tag)
        shutil.copy(root / "kiqme.toml.example", root / "kiqme.toml")
        for config in ("kiqme.toml.example", "kiqme.toml"):
            subprocess.run(["./kiqme", "--config", config, "--check-config"],
                           cwd=root, check=True, timeout=10)
        serve(root, [], ["PING"], b"+PONG\r\n")
        serve(root, ["--config", "kiqme.toml"], ["PING"], b"+PONG\r\n")
        (root.parent / "kiqme-data").mkdir(mode=0o700)
        data = ["--data", "../kiqme-data/kiqme.redb"]
        serve(root, data, ["LPUSH", "queue:smoke", "job"], b":1\r\n")
        serve(root, data, ["RPOP", "queue:smoke"], b"$3\r\njob\r\n")
