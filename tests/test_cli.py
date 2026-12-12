"""Exercise the same commands a reader runs from the README."""

import json
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[1]


class CliTests(unittest.TestCase):
    def test_child_exits_during_both_sends_and_replay_is_repeatable(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            first = Path(directory) / "first.sqlite3"
            second = Path(directory) / "second.sqlite3"
            output = self.run_command("demo", first).stdout.decode("utf-8")
            self.assertIn("worker-a          exited after receiver commit (code 75)", output)
            self.assertIn("worker-c          exited after receiver commit (code 75)", output)
            self.assertIn("SQLite evidence   first.sqlite3", output)
            self.assertNotIn(directory, output)
            self.run_command("demo", second)
            snapshot = self.run_command("inspect", first).stdout
            self.assertEqual(snapshot, self.run_command("inspect", second).stdout)
            evidence = json.loads(snapshot)
            self.assertEqual(
                [row["status"] for row in evidence["first_decisions"]],
                ["unknown", "healthy", "unknown", "unknown"],
            )
            self.assertEqual(evidence["first_decisions"][1]["delta"], 6)
            self.assertEqual(
                [(row["status"], row["attempt_count"]) for row in evidence["outbox"]],
                [("delivered", 2), ("delivery_unknown", 1), ("superseded", 0)],
            )
            self.assertEqual(
                [row["outcome"] for row in evidence["attempts"]],
                ["started", "delivered", "ambiguous"],
            )
            counts = Counter(row["alert_key"] for row in evidence["simulated_receiver"])
            self.assertEqual(counts, {row["key"]: 1 for row in evidence["outbox"][:2]})
            self.assertEqual(
                evidence["attempts"][1]["receipt"], str(evidence["simulated_receiver"][0]["id"])
            )
            self.assertIsNone(evidence["attempts"][2]["receipt"])

            self.assertEqual(
                evidence["outbox"][2]["superseded_by_repair"], evidence["input_events"][-1]["seq"]
            )
            published = (REPOSITORY / "docs" / "data.js").read_text(encoding="utf-8")
            self.assertEqual(json.loads(published.removeprefix("window.ledger = ")), evidence)

            duplicate = self.run_command("demo", first, check=False)
            self.assertNotEqual(duplicate.returncode, 0)
            duplicate_error = duplicate.stderr.decode("utf-8")
            self.assertIn("Database already exists", duplicate_error)
            self.assertNotIn(directory, duplicate_error)
            self.assertEqual(evidence, json.loads(self.run_command("inspect", first).stdout))

    def test_path_error_hides_the_local_parent_directory(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            obstruction = Path(directory) / "existing-file"
            obstruction.touch()
            failed = self.run_command("demo", obstruction / "demo.sqlite3", check=False)
            self.assertNotEqual(failed.returncode, 0)
            error = failed.stderr.decode("utf-8")
            self.assertIn("Cannot access demo.sqlite3", error)
            self.assertNotIn(directory, error)

    def run_command(
        self, command: str, db: Path, *, check: bool = True
    ) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(
            (sys.executable, "-B", "-S", "-m", "sentinel_flow", command, "--db", str(db)),
            cwd=REPOSITORY,
            capture_output=True,
            check=check,
            timeout=30,
        )
