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
            output = self.run_command("demo", first).stdout
            self.assertIn("worker-a          exited after receiver commit (code 75)", output)
            self.assertIn("worker-c          exited after receiver commit (code 75)", output)
            self.assertIn("SQLite evidence   first.sqlite3", output)
            self.assertNotIn(directory, output)
            self.run_command("demo", second)
            evidence = json.loads(self.run_command("inspect", first).stdout)
            self.assertEqual(evidence, json.loads(self.run_command("inspect", second).stdout))
            self.assertEqual(
                [row["status"] for row in evidence["first_decisions"]],
                ["unknown", "healthy", "unknown"],
            )
            self.assertEqual(evidence["first_decisions"][1]["delta"], 6)
            self.assertEqual(
                [(row["status"], row["attempt_count"]) for row in evidence["outbox"]],
                [("delivered", 2), ("delivery_unknown", 1)],
            )
            self.assertEqual(
                [row["outcome"] for row in evidence["attempts"]],
                ["started", "delivered", "ambiguous"],
            )
            counts = Counter(row["alert_key"] for row in evidence["simulated_receiver"])
            self.assertEqual(counts, {row["key"]: 1 for row in evidence["outbox"]})
            self.assertEqual(
                evidence["attempts"][1]["receipt"], str(evidence["simulated_receiver"][0]["id"])
            )
            self.assertIsNone(evidence["attempts"][2]["receipt"])

            duplicate = self.run_command("demo", first, check=False)
            self.assertNotEqual(duplicate.returncode, 0)
            self.assertIn("Database already exists", duplicate.stderr)
            self.assertNotIn(directory, duplicate.stderr)
            self.assertEqual(evidence, json.loads(self.run_command("inspect", first).stdout))

    def test_path_error_hides_the_local_parent_directory(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            obstruction = Path(directory) / "existing-file"
            obstruction.touch()
            failed = self.run_command("demo", obstruction / "demo.sqlite3", check=False)
            self.assertNotEqual(failed.returncode, 0)
            self.assertIn("Cannot access demo.sqlite3", failed.stderr)
            self.assertNotIn(directory, failed.stderr)

    def run_command(
        self, command: str, db: Path, *, check: bool = True
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            (sys.executable, "-B", "-S", "-m", "sentinel_flow", command, "--db", str(db)),
            cwd=REPOSITORY,
            capture_output=True,
            encoding="utf-8",
            check=check,
            timeout=30,
        )
