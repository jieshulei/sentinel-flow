import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from recovery_lab.experiment import experiment, export, query, replay, should_send


class ProcessTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = experiment(1)
        cls.rows = {r["case"]: r for r in cls.data["traces"]}

    def test_snapshots(self):
        def reads(k):
            return tuple(self.rows[k][a] for a in ("first", "repeat", "fresh", "joined"))

        self.assertEqual(reads("BF"), (1, 1, 1, 1))
        self.assertEqual(reads("BS"), (0, 0, 1, 1))
        for k in ("CF", "CS"):
            self.assertEqual(reads(k), (0, 0, 0, 1))
        for k in ("AF", "AS"):
            self.assertEqual(reads(k), (0, 0, 0, 0))

    def test_exit_state(self):
        for k, r in self.rows.items():
            self.assertEqual(r["exitcode"], 71 if k.startswith("A") else 72)
            self.assertEqual(
                (r["sender"], r["attempts"], r["outcome"]), ("delivery_unknown", 1, "ambiguous")
            )

    def test_policy_totals(self):
        actual = {
            r["policy"]: (r["retry"], r["missing"], r["duplicate"]) for r in self.data["summary"]
        }
        self.assertEqual(
            actual,
            dict(
                stop=(0, 2, 0),
                blind=(6, 0, 4),
                first=(5, 0, 3),
                repeat=(5, 0, 3),
                fresh=(4, 0, 2),
                joined=(2, 0, 0),
                keyed=(6, 0, 0),
            ),
        )

    def test_every_trajectory(self):
        self.assertEqual(len(self.data["trials"]), 42)
        for r in self.data["trials"]:
            n = self.rows[r["case"]]["original"] + r["retry"]
            self.assertEqual(r["final"], min(n, 1) if r["policy"] == "keyed" else n)

    def test_export(self):
        with TemporaryDirectory() as t:
            export(self.data, Path(t))
            self.assertNotIn("/*RESULT*/null", (Path(t) / "report.html").read_text(encoding="utf8"))
            self.assertEqual(
                len((Path(t) / "trials.csv").read_text(encoding="utf-8-sig").splitlines()), 43
            )

    def test_only_use_visible_observation(self):
        for policy in ("first", "repeat", "fresh", "joined"):
            for count in range(3):
                self.assertEqual(should_send(policy, {policy: tuple(range(count))}), count == 0)

    def test_invalid_rounds(self):
        for v in (0, 101, -1, True, 1.5):
            with self.assertRaises(ValueError):
                experiment(v)

    def test_savepoint_isolation_and_channel(self):
        with closing(sqlite3.connect(":memory:", isolation_level=None)) as c:
            c.execute("CREATE TABLE inbox(id INTEGER PRIMARY KEY,alert_key TEXT,channel TEXT)")
            c.execute("INSERT INTO inbox VALUES(1,'key','other')")
            c.execute("INSERT INTO inbox VALUES(2,'key','local')")
            who = ("key", "local")
            for name in ("blind", "keyed", "blind"):
                row = replay(c, who, name, {})
                self.assertEqual(row["final"], 1 if name == "keyed" else 2)
                self.assertEqual(query(c, who), (2,))
                self.assertEqual(c.execute("PRAGMA index_list(inbox)").fetchall(), [])

    def test_bookkeeping_vs_receipts(self):
        rows = {(r["point"], r["scheme"]): r for r in self.data["boundaries"]}
        self.assertEqual(len(rows), 20)
        for point in ("before", "uncommitted", "committed"):
            for scheme in ("late", "late_key", "reserve", "reserve_key"):
                r = rows[point, scheme]
                self.assertEqual(r["received_before"], int(point == "committed"))
                self.assertEqual(r["recorded_before"], int(scheme.startswith("reserve")))
                self.assertEqual(r["reclaimed"], int(scheme != "reserve"))
                self.assertEqual(r["recorded_after"], 2 if scheme == "reserve_key" else 1)
                self.assertEqual(
                    r["final_state"], "delivery_unknown" if scheme == "reserve" else "delivered"
                )

    def test_receipts_at_each_cut(self):
        for point, expected in [
            ("before", [1, 0, 1, 1]),
            ("uncommitted", [1, 0, 1, 1]),
            ("committed", [2, 1, 1, 1]),
            ("timeout", [1] * 4),
            ("ok", [1] * 4),
        ]:
            rows = {r["scheme"]: r for r in self.data["boundaries"] if r["point"] == point}
            self.assertEqual(
                [rows[k]["final"] for k in ("late", "reserve", "late_key", "reserve_key")], expected
            )

    def test_timeout_is_not_process_death(self):
        for r in self.data["boundaries"]:
            if r["point"] == "timeout":
                keyed_dispatch = r["scheme"] == "reserve_key"
                self.assertEqual(
                    (r["exit_code"], r["recorded_before"], r["reclaimed"]),
                    (0, 1, int(keyed_dispatch)),
                )
                self.assertEqual(
                    r["final_state"], "delivered" if keyed_dispatch else "delivery_unknown"
                )
            if r["point"] == "ok":
                self.assertEqual(
                    (r["initial"], r["final_state"], r["reclaimed"]), ("delivered", "delivered", 0)
                )

    def test_invalid_cut_does_not_create_store(self):
        from recovery_lab.boundaries import compare_one

        with TemporaryDirectory() as t:
            dest = Path(t) / "invalid"
            for scheme, point in [("late", "other"), ("other", "ok")]:
                with self.assertRaises(ValueError):
                    compare_one(dest, scheme, point)
                self.assertFalse(dest.exists())

    def test_every_recorded_round_matches_one_fresh_run(self):
        import csv

        folder = Path(__file__).resolve().parents[1] / "recovery_lab" / "evidence"
        for name in ("traces", "trials", "contention", "boundaries", "summary"):
            with (folder / (name + ".csv")).open(encoding="utf-8-sig", newline="") as f:
                actual = list(csv.DictReader(f))
            expected = []
            for n in range(1, 2 if name == "summary" else 6):
                for row in self.data[name]:
                    expected.append(
                        {
                            k: str(
                                n
                                if k == "round"
                                else v
                                if k == "policy" or name != "summary"
                                else v * 5
                            )
                            for k, v in row.items()
                        }
                    )
            self.assertEqual(actual, expected, name)

    def test_offline_page_and_csv_are_from_same_run(self):
        import json

        root = Path(__file__).resolve().parents[1]
        text = (root / "docs/recovery.html").read_text(encoding="utf8")
        raw = text.split("const data=", 1)[1]
        data = json.JSONDecoder().raw_decode(raw)[0]
        self.assertEqual(data["rounds"], 5)
        with TemporaryDirectory() as t:
            export(data, Path(t))
            self.assertEqual(text, (Path(t) / "report.html").read_text(encoding="utf8"))
            for file in Path(t).glob("*.csv"):
                self.assertEqual(
                    file.read_text(encoding="utf-8-sig"),
                    (root / "recovery_lab" / "evidence" / file.name).read_text(
                        encoding="utf-8-sig"
                    ),
                )
