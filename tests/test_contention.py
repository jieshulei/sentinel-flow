from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from recovery_lab.contention import contention, probe


class ContentionTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = {r["policy"]: r for r in contention(1)}

    def test_cf_and_busy(self):
        self.assertEqual(len(self.rows), 3)
        for r in self.rows.values():
            self.assertEqual((r["q3"], r["busy"], r["original"]), (0, "SQLITE_BUSY", 1))

    def test_second_insert_is_persisted(self):
        self.assertEqual(
            [
                (self.rows[p]["retried"], self.rows[p]["added"], self.rows[p]["final"])
                for p in ("stop", "retry", "keyed")
            ],
            [(0, 0, 1), (1, 1, 2), (1, 0, 1)],
        )

    def test_reject_unknown_policy_before_writing(self):
        with TemporaryDirectory() as folder:
            p = Path(folder) / "bad"
            with self.assertRaises(ValueError):
                probe(p, "unexpected")
            self.assertFalse(p.exists())
