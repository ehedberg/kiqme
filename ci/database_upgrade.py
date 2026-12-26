"""Exercise a forward upgrade using the previous stable server's data files."""
from pathlib import Path
import sys
import tempfile

from smoke_binary import running_server
from smoke_image import command, expect


def upgrade(previous, candidate):
    with tempfile.TemporaryDirectory() as root:
        data = ["--data", "kiqme.redb"]
        with running_server(previous, root, data) as client:
            expect(command(*client, "SADD", "queues", "default"), b":1\r\n")
            expect(command(*client, "LPUSH", "queue:default", "first", "second"), b":2\r\n")
            expect(command(*client, "ZADD", "schedule", "123", "later"), b":1\r\n")
            expect(command(*client, "HSET", "worker", "busy", "2"), b":1\r\n")
            expect(command(*client, "SET", "stat:processed", "42"), b"+OK\r\n")

        with running_server(candidate, root, data) as client:
            expect(command(*client, "SISMEMBER", "queues", "default"), b":1\r\n")
            expect(command(*client, "RPOP", "queue:default"), b"$5\r\nfirst\r\n")
            expect(command(*client, "ZINCRBY", "schedule", "1", "later"), b"$3\r\n124\r\n")
            expect(command(*client, "HGET", "worker", "busy"), b"$1\r\n2\r\n")
            expect(command(*client, "GET", "stat:processed"), b"$2\r\n42\r\n")
            expect(command(*client, "LPUSH", "queue:default", "new"), b":2\r\n")

        with running_server(candidate, root, data) as client:
            expect(command(*client, "RPOP", "queue:default"), b"$6\r\nsecond\r\n")
            expect(command(*client, "RPOP", "queue:default"), b"$3\r\nnew\r\n")
            expect(command(*client, "LLEN", "queue:default"), b":0\r\n")
            expect(command(*client, "ZINCRBY", "schedule", "0", "later"), b"$3\r\n124\r\n")


if __name__ == "__main__":
    previous, candidate = sys.argv[1:]
    upgrade(Path(previous).resolve(), Path(candidate).resolve())
