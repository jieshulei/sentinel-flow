"""Reproduce the two published experiments and reject misleading evidence."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from sentinel_flow.demo.documents import run_index
from sentinel_flow.demo.stress import run_stress

ROOT = Path(__file__).resolve().parents[1]
REPORT = json.loads(
    (ROOT / "docs/results.js").read_text(encoding="utf-8").removeprefix("window.results = ")
)


def command(*args: str) -> dict:
    return json.loads(
        subprocess.check_output(
            [sys.executable, "-B", "-m", "sentinel_flow", *args], cwd=ROOT, timeout=240
        )
    )


class Experiments(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.source = Path(folder.name)
        self.db = self.source / "book.sqlite3"

    def test_timeout_matrix_matches_inbox_and_published_replay(self) -> None:
        matrix = command("timeouts")
        snapshot = (ROOT / "docs/timeouts.js").read_text(encoding="utf-8")
        self.assertEqual(matrix, json.loads(snapshot.removeprefix("window.timeouts = ")))
        for timing, blind, stopped in (("before", 1, 0), ("after", 2, 1)):
            for policy, expected in {
                "blind": ("timeout", "delivered", 2, blind),
                "stop": ("delivery_unknown", "delivery_unknown", 1, stopped),
                "deduplicate": ("retry_wait", "delivered", 2, 1),
            }.items():
                row = matrix[timing][policy]
                self.assertEqual(
                    (row["first"], row["final"], row["attempts"], row["receipts"]), expected
                )

    def test_markdown_search_and_report_match_page(self) -> None:
        result = command("index", "--source", "docs", "--query", "幂等键", "--db", str(self.db))
        self.assertEqual(result, REPORT["index"])
        self.assertEqual(result["matches"], ["architecture.md"])
        book = command("inspect", "--db", str(self.db))
        self.assertEqual([r["status"] for r in book["first_decisions"]], ["unknown", "healthy"])
        self.assertEqual(book["first_decisions"][1]["delta"], 1)
        self.assertEqual(book["outbox"][0]["status"], "superseded")
        self.assertEqual(book["attempts"], [])
        self.assertEqual(book["simulated_receiver"], [])

    def test_search_uses_body_and_does_not_persist_source(self) -> None:
        (self.source / "sample.md").write_text('search "sample" beta', encoding="utf-8")
        (self.source / "other.md").write_text("document", encoding="utf-8")
        (self.source / "skip.txt").write_text('search "sample"', encoding="utf-8")
        result = run_index(self.source, '"sample"', self.db)
        self.assertEqual(result["indexed"], 2)
        self.assertEqual(result["matches"], ["sample.md"])
        self.assertNotIn(b"sample", self.db.read_bytes())
        other = run_index(self.source, "other", self.source / "second.sqlite3")
        self.assertEqual(other["matches"], [])

    def test_incomplete_snapshot_cannot_generate_healthy_report(self) -> None:
        (self.source / "a.md").write_text("ok", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "two Markdown"):
            run_index(self.source, "absent", self.db)
        (self.source / "b.md").write_bytes(b"\xff")
        with self.assertRaises(UnicodeDecodeError):
            run_index(self.source, "absent", self.db)
        self.assertFalse(self.db.exists())

    def test_mixed_faults_match_published_result(self) -> None:
        result = command("stress", "--rounds", "5")
        self.assertEqual(result, REPORT["stress"])
        self.assertEqual(
            (result["alerts"], result["receipts"], result["attempts"]), (500, 375, 500)
        )
        for name in ("retry", "unknown", "abandoned", "repair"):
            self.assertEqual(result[name], 125)

    def test_missing_receiver_entry_fails_the_audit(self) -> None:
        from sentinel_flow.core.delivery import DeliveryResult

        def drop(sink, *args, **kwargs):
            if sink.fault == "timeout":
                raise TimeoutError
            return DeliveryResult("delivered", "fake")

        with (
            patch("sentinel_flow.demo.stress.SimulatedInbox.send", new=drop),
            self.assertRaisesRegex(RuntimeError, "Unexpected .* result"),
        ):
            run_stress(1, 1)
