import csv
import tempfile
import unittest
from pathlib import Path

from recovery_lab.reconcile import Database, audit, run, seed, snapshot


class CourseTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.db = Database.create(self.folder / "test.db")

    def test_empty(self):
        self.assertEqual(snapshot(self.db), [])

    def test_visibility_and_history(self):
        hidden = seed(self.db, 1)
        original = audit(self.db)
        self.assertEqual(
            [a["verdict"] for a in snapshot(self.db, hidden)],
            ["confirmed", "unresolved", "unresolved"],
        )
        second = snapshot(self.db)
        self.assertEqual([a["verdict"] for a in second], ["confirmed", "unresolved", "confirmed"])
        self.assertEqual(second, snapshot(self.db))
        self.assertEqual(original, audit(self.db))

    def test_duplicate_is_conflict(self):
        seed(self.db, 1)
        with self.db.transaction(write=True) as c:
            c.execute("""INSERT INTO receiver_inbox(alert_key, channel, received_at)
                         SELECT alert_key, channel, received_at FROM receiver_inbox""")
        self.assertEqual(
            [a["verdict"] for a in snapshot(self.db)], ["conflict", "unresolved", "conflict"]
        )

    def test_other_channel_is_not_evidence(self):
        seed(self.db, 1)
        with self.db.transaction(write=True) as c:
            c.execute("UPDATE receiver_inbox SET channel='other'")
        self.assertTrue(all(a["verdict"] == "unresolved" for a in snapshot(self.db)))

    def test_skip_closed_alerts(self):
        seed(self.db, 1)
        with self.db.transaction(write=True) as c:
            c.execute("UPDATE outbox SET status='delivered' WHERE job='after-000'")
        self.assertEqual([a["job"] for a in snapshot(self.db)], ["before-000", "delayed-000"])

    def test_invalid_population(self):
        for n in (0, -1, True, 0.5):
            with self.assertRaises(ValueError):
                seed(self.db, n)

    def test_export_counts(self):
        results = run(self.folder, 2)
        self.assertEqual(results["attempts"], 6)
        self.assertEqual(results["receipts"], 4)
        with (self.folder / "rows.csv").open(encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 6)
        self.assertEqual(sum(int(r["actual"]) for r in rows), 4)
        self.assertIn("delayed-001", (self.folder / "report.html").read_text(encoding="utf-8"))
