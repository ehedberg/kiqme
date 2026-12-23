"""The acceptance verifier must reject loss/corruption, not just pass good streams."""
import hashlib
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest

from unittest.mock import Mock, patch

from benchmark_startup import probe_recovery
from memory_capacity import RECORD, drain, enqueue


class Client:
    def __init__(self, replies, count):
        self.replies = iter(replies)
        self.count = count
        self.queries = 0
        self.sock = self

    def sendall(self, _wire):
        pass

    def reply(self):
        return next(self.replies)

    def request(self, cmd, _key):
        if cmd == "LLEN":
            self.queries += 1
            return self.count if self.queries == 1 else 0
        if cmd == "RPOP":
            return None
        raise AssertionError("unexpected verifier command")


class Container:
    def __init__(self, client):
        self.client = client

    def sample(self, _label):
        pass


class RecoveryProbe(unittest.TestCase):
    def server(self, replies):
        client = Mock()
        client.reply.side_effect = [1, 1]
        client.request.side_effect = replies
        return SimpleNamespace(client=client, phase={}, started=0, startup_timeout=10)

    @patch("benchmark_startup.payload", return_value=b"marker")
    @patch("benchmark_startup.time.monotonic", side_effect=[1, 2, 3, 4])
    def test_ack_precedes_full_readiness(self, _clock, _payload):
        server = self.server([RuntimeError("LOADING recovery"), 99, 1, b"marker", 0])
        probe_recovery(server, 99, 128)
        self.assertEqual(server.phase["enqueue_seconds"], 2)
        self.assertEqual(server.phase["full_seconds"], 4)
        self.assertEqual(server.phase["loading_replies"], 1)
        self.assertTrue(server.phase["probe_verified"])

    @patch("benchmark_startup.payload", return_value=b"marker")
    @patch("benchmark_startup.time.monotonic", side_effect=[1, 2, 3, 4])
    def test_full_mode_waits_for_publication_before_reading_lengths(self, _clock, _payload):
        server = self.server([b"loading:1\r\n", b"loading:0\r\n", 99, 1, b"marker", 0])
        probe_recovery(server, 99, 128, full=True)
        self.assertEqual(server.phase["loading_replies"], 1)
        self.assertEqual(server.client.request.call_args_list[2].args, ("LLEN", "queue:capacity"))

    def test_other_errors_and_incorrect_probe_fail(self):
        with self.assertRaisesRegex(RuntimeError, "WRONGTYPE"):
            probe_recovery(self.server([RuntimeError("WRONGTYPE")]), 99, 128)
        with self.assertRaisesRegex(RuntimeError, "corrupted"):
            probe_recovery(self.server([99, 1, b"wrong"]), 99, 128)
        server = self.server([])
        server.client.reply.side_effect = [1, 0]
        with self.assertRaisesRegex(RuntimeError, "acknowledgment"):
            probe_recovery(server, 99, 128)


class Verification(unittest.TestCase):
    jobs = [b"first" * 32, b"other" * 32]

    def ledger(self, path):
        path.write_bytes(b"".join(
            RECORD.pack(i, len(value), hashlib.sha256(value).digest())
            for i, value in enumerate(self.jobs)
        ))

    def verify(self, path, values):
        stage = {"acknowledged_jobs": len(self.jobs)}
        args = SimpleNamespace(pop_pipeline=2, sample_bytes=1024**2)
        drain(Container(Client(values, len(self.jobs))), path, args, stage, lambda: None)
        return stage

    def test_exact_stream_matches_every_acknowledged_payload(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ack.bin"
            self.ledger(path)
            stage = self.verify(path, self.jobs)
            self.assertEqual(stage["verified_jobs"], 2)
            self.assertEqual(stage["verified_payload_bytes"], sum(map(len, self.jobs)))

    def test_loss_duplicates_reordering_truncation_and_corruption_fail(self):
        first, second = self.jobs
        cases = [
            [first, None], [first, first], [second, first],
            [first, second[:-1]], [first, b"!" + second[1:]],
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ack.bin"
            self.ledger(path)
            for values in cases:
                with self.subTest(case=cases.index(values)):
                    with self.assertRaisesRegex(RuntimeError, "missing, duplicate, reordered or corrupted"):
                        self.verify(path, values)

    def test_truncated_or_extra_ledger_records_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ack.bin"
            self.ledger(path)
            original = path.read_bytes()
            path.write_bytes(original[:-1])
            with self.assertRaisesRegex(RuntimeError, "truncated acknowledgement ledger"):
                self.verify(path, self.jobs)
            path.write_bytes(original + original[:RECORD.size])
            with self.assertRaisesRegex(AssertionError, "extra ledger"):
                self.verify(path, self.jobs)

    def test_invalid_acknowledgement_cannot_enter_ledger(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ack.bin"
            args = SimpleNamespace(payload_bytes=128, push_batch=2, push_pipeline=1,
                                   sample_bytes=1024**2)
            with self.assertRaisesRegex(RuntimeError, "acknowledgement has incorrect queue length"):
                enqueue(Container(Client([0], 0)), path, "nonce", 2, args, {}, lambda: None)
            self.assertEqual(path.read_bytes(), b"")


if __name__ == "__main__":
    unittest.main()
