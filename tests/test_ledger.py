"""Adapted from the original first-decision, recovery and cutoff checks."""

import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier

from sentinel_flow.core.ledger import (
    GRACE,
    PERIOD,
    decide,
    offer_report,
    verify_backfill,
    verify_ledger,
)
from sentinel_flow.core.storage import Database

SLOT = datetime(2026, 1, 1, 10, tzinfo=UTC)
JOB = "test-index"
SECOND = timedelta(seconds=1)


class LedgerTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.db = Database.create(self.root / "ledger.sqlite3")
        self.seed(self.db)

    def seed(self, database: Database) -> None:
        offer_report(database, JOB, SLOT - PERIOD, SLOT - PERIOD + SECOND, 20)

    def test_verified_backfill_survives_reopen_and_leaves_first_decision(self) -> None:
        first = decide(self.db, JOB, SLOT, SLOT + GRACE)
        self.assertEqual((first.status, first.reason), ("unknown", "missing_report"))
        late = SLOT + GRACE + SECOND
        self.assertTrue(offer_report(self.db, JOB, SLOT, late, 24))
        self.assertFalse(offer_report(self.db, JOB, SLOT, late + SECOND, 24))

        reopened = Database(self.db.path)
        with self.assertRaisesRegex(ValueError, "matches no received report"):
            verify_backfill(reopened, JOB, SLOT, late + SECOND, 23)
        self.assertTrue(verify_backfill(reopened, JOB, SLOT, late + SECOND, 24))
        self.assertFalse(verify_backfill(reopened, JOB, SLOT, late + 2 * SECOND, 24))
        self.assertEqual(decide(reopened, JOB, SLOT, late + 2 * SECOND), first)

        next_slot = SLOT + PERIOD
        offer_report(reopened, JOB, next_slot, next_slot + SECOND, 30)
        after = decide(reopened, JOB, next_slot, next_slot + GRACE)
        self.assertEqual((after.status, after.indexed, after.delta), ("healthy", 30, 6))
        with reopened.transaction() as connection:
            verify_ledger(connection)
            alerts = connection.execute("SELECT slot, reason FROM outbox").fetchall()
            self.assertEqual([tuple(row) for row in alerts], [(first.slot, first.reason)])
            repair = connection.execute(
                "SELECT seq, source_seq FROM input_events WHERE kind='repair'"
            ).fetchone()
            self.assertEqual(after.baseline_seq, repair["seq"])
            self.assertIsNotNone(repair["source_seq"])

    def test_unverified_late_report_is_not_a_baseline(self) -> None:
        decide(self.db, JOB, SLOT, SLOT + GRACE)
        offer_report(self.db, JOB, SLOT, SLOT + GRACE + SECOND, 24)
        next_slot = SLOT + PERIOD
        offer_report(self.db, JOB, next_slot, next_slot + SECOND, 30)
        after = decide(self.db, JOB, next_slot, next_slot + GRACE)
        self.assertEqual(
            (after.status, after.reason, after.delta), ("unknown", "missing_baseline", None)
        )

    def test_prefix_is_unchanged_by_cutoff_or_future_inputs(self) -> None:
        first = decide(self.db, JOB, SLOT, SLOT + GRACE)
        for delay in (timedelta(), SECOND):
            with self.subTest(delay=delay):
                longer = Database.create(self.root / f"longer-{delay.seconds}.sqlite3")
                self.seed(longer)
                receipt = SLOT + GRACE + delay
                offer_report(longer, JOB, SLOT, receipt, 99)
                next_slot = SLOT + PERIOD
                offer_report(longer, JOB, next_slot, next_slot, 100)
                cutoff = SLOT + GRACE
                # The first decision may be recorded late. Its cutoff stays fixed.
                replayed = decide(longer, JOB, SLOT, next_slot)
                self.assertEqual(replayed.cutoff, first.cutoff)
                self.assertEqual(
                    replayed.decided_at,
                    next_slot.isoformat(timespec="microseconds").replace("+00:00", "Z"),
                )
                self.assertEqual(
                    (replayed.status, replayed.reason, replayed.report_seq, replayed.baseline_seq),
                    (first.status, first.reason, first.report_seq, first.baseline_seq),
                )
                self.assertEqual(decide(longer, JOB, SLOT, cutoff), replayed)
                with longer.transaction() as connection:
                    verify_ledger(connection)

    def test_conflict_is_visible_and_verified_row_is_selected(self) -> None:
        offer_report(self.db, JOB, SLOT, SLOT + SECOND, 21)
        offer_report(self.db, JOB, SLOT, SLOT + 2 * SECOND, 24)
        first = decide(self.db, JOB, SLOT, SLOT + GRACE)
        self.assertEqual(first.reason, "conflicting_reports")
        verify_backfill(self.db, JOB, SLOT, SLOT + GRACE + SECOND, 24)
        with self.assertRaisesRegex(ValueError, "different verified evidence"):
            verify_backfill(self.db, JOB, SLOT, SLOT + GRACE + 2 * SECOND, 21)
        next_slot = SLOT + PERIOD
        offer_report(self.db, JOB, next_slot, next_slot, 30)
        self.assertEqual(decide(self.db, JOB, next_slot, next_slot + GRACE).delta, 6)
        self.assertEqual(decide(self.db, JOB, SLOT, next_slot + GRACE), first)

    def test_backdated_report_cannot_manufacture_on_time_success(self) -> None:
        decide(self.db, JOB, SLOT, SLOT + GRACE)
        with self.assertRaisesRegex(ValueError, "follow observed time"):
            offer_report(self.db, JOB, SLOT, SLOT + SECOND, 24)

    def test_decision_and_alert_roll_back_together(self) -> None:
        with self.db.transaction(write=True) as connection:
            connection.execute(
                """
                CREATE TRIGGER reject_enqueue BEFORE INSERT ON outbox
                BEGIN SELECT RAISE(ABORT, 'injected enqueue failure'); END
                """
            )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "injected enqueue failure"):
            decide(self.db, JOB, SLOT, SLOT + GRACE)
        with self.db.transaction(write=True) as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM first_decisions").fetchone()[0], 0
            )
            self.assertEqual(connection.execute("SELECT count(*) FROM outbox").fetchone()[0], 0)
            connection.execute("DROP TRIGGER reject_enqueue")
        self.assertEqual(decide(self.db, JOB, SLOT, SLOT + GRACE).status, "unknown")

    def test_concurrent_decisions_enqueue_only_once(self) -> None:
        ready = Barrier(2, timeout=5)

        def tick() -> object:
            ready.wait()
            return decide(self.db, JOB, SLOT, SLOT + GRACE)

        with ThreadPoolExecutor(max_workers=2) as workers:
            first = workers.submit(tick)
            second = workers.submit(tick)
            self.assertEqual(first.result(), second.result())
        with self.db.transaction() as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM outbox").fetchone()[0], 1)

    def test_append_only_tables_reject_update_delete_and_replace(self) -> None:
        decide(self.db, JOB, SLOT, SLOT + GRACE)
        statements = (
            "UPDATE first_decisions SET reason='altered'",
            "DELETE FROM first_decisions",
            "INSERT OR REPLACE INTO first_decisions SELECT * FROM first_decisions",
            "UPDATE input_events SET indexed=99",
            "DELETE FROM input_events",
            "INSERT OR REPLACE INTO input_events SELECT * FROM input_events",
        )
        for statement in statements:
            with (
                self.subTest(statement=statement),
                self.assertRaisesRegex(sqlite3.IntegrityError, "append-only"),
                self.db.transaction(write=True) as connection,
            ):
                connection.execute(statement)

    def test_reopen_rejects_inconsistent_saved_decision(self) -> None:
        decide(self.db, JOB, SLOT, SLOT + GRACE)
        with self.db.transaction(write=True) as connection:
            # Inject an inconsistent ledger to test the rebuild check separately.
            connection.execute("DROP TRIGGER immutable_first_update")
            connection.execute("UPDATE first_decisions SET reason = 'altered'")
        reopened = Database(self.db.path)
        with (
            self.assertRaisesRegex(ValueError, "disagrees with causal reconstruction"),
            reopened.transaction() as connection,
        ):
            verify_ledger(connection)
