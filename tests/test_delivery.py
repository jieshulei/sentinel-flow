"""Adapted lease, retry, ambiguity and inbox idempotency regressions."""

import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier

from sentinel_flow.adapters.fake_sink import SimulatedInbox
from sentinel_flow.core.delivery import DeliveryResult, deliver
from sentinel_flow.core.leases import (
    LEASE_TIME,
    LeaseLost,
    WorkerLease,
    acquire,
    heartbeat,
)
from sentinel_flow.core.ledger import GRACE, decide, offer_report, verify_backfill
from sentinel_flow.core.model import stamp
from sentinel_flow.core.outbox import ALERT_TTL, Claim, claim
from sentinel_flow.core.storage import Database

SLOT = datetime(2026, 1, 1, 10, tzinfo=UTC)
START = SLOT + GRACE
SECOND = timedelta(seconds=1)


class RejectedInbox:
    channel = "local_inbox"
    supports_idempotency = True

    def send(self, alert: Claim, *, idempotency_key: str, now: datetime) -> DeliveryResult:
        return DeliveryResult("retryable_failure")


class DeliveryTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.db = Database.create(Path(temporary.name) / "delivery.sqlite3")

    def worker(self, owner: str = "worker-a", now: datetime = START) -> WorkerLease:
        worker = acquire(self.db, owner, now)
        assert worker is not None
        return worker

    def alert(self, worker: WorkerLease, now: datetime = START) -> Claim:
        alert = claim(self.db, worker, now)
        assert alert is not None
        return alert

    def test_blind_retry_vs_reserved_send_after_same_timeout(self) -> None:
        sink = SimulatedInbox(self.db, supports_idempotency=False, fault="timeout")
        worker = self.worker()
        decide(self.db, "blind", SLOT, START, channel=sink.channel)
        baseline = self.alert(worker)
        with self.assertRaises(TimeoutError):
            sink.send(baseline, idempotency_key=baseline.key, now=START)
        SimulatedInbox(self.db, supports_idempotency=False).send(
            baseline, idempotency_key=baseline.key, now=START + SECOND
        )
        decide(self.db, "guarded", SLOT, START, channel=sink.channel)
        guarded = self.alert(worker)
        self.assertEqual(deliver(self.db, guarded, sink, clock=lambda: START), "delivery_unknown")
        takeover = START + LEASE_TIME
        fresh = self.worker("worker-b", takeover)
        # The baseline bypassed the outbox, so only its stale claim is recoverable.
        self.assertEqual(self.alert(fresh, takeover).key, baseline.key)
        self.assertIsNone(claim(self.db, fresh, takeover))
        with self.db.transaction() as conn:
            counts = dict(
                conn.execute("SELECT alert_key,count(*) FROM receiver_inbox GROUP BY alert_key")
            )
        self.assertEqual(counts, {baseline.key: 2, guarded.key: 1})

    def test_concurrent_batch_claims(self) -> None:
        for i in range(100):
            decide(self.db, f"job-{i}", SLOT, START)
        worker = self.worker()
        barrier = Barrier(8, timeout=10)

        def drain() -> list[str]:
            barrier.wait()
            keys = []
            while (item := claim(self.db, worker, START)) is not None:
                keys.append(item.key)
            return keys

        with ThreadPoolExecutor(max_workers=8) as pool:
            keys = [key for batch in pool.map(lambda _: drain(), range(8)) for key in batch]
        self.assertEqual((len(keys), len(set(keys))), (100, 100))

    def test_worker_heartbeat_extends_ownership_and_fences_old_generation(self) -> None:
        first = self.worker()
        heartbeat_at = START + LEASE_TIME - SECOND
        self.assertTrue(heartbeat(self.db, first, heartbeat_at))
        self.assertIsNone(acquire(self.db, "worker-b", heartbeat_at + LEASE_TIME - SECOND))
        takeover = heartbeat_at + LEASE_TIME
        second = self.worker("worker-b", takeover)
        self.assertEqual(second.generation, first.generation + 1)
        self.assertFalse(heartbeat(self.db, first, takeover))

    def test_parallel_claimers_give_each_alert_to_one_consumer(self) -> None:
        decide(self.db, "index-a", SLOT, START)
        decide(self.db, "index-b", SLOT, START)
        worker = self.worker()
        ready = Barrier(3, timeout=5)

        def compete() -> Claim | None:
            ready.wait()
            return claim(self.db, worker, START)

        with ThreadPoolExecutor(max_workers=3) as workers:
            claims = [result for result in workers.map(lambda _: compete(), range(3)) if result]
        self.assertEqual(len(claims), 2)
        self.assertEqual(len({result.key for result in claims}), 2)

    def test_new_worker_reclaims_an_abandoned_alert_and_old_claim_cannot_send(self) -> None:
        decide(self.db, "index", SLOT, START)
        old = self.alert(self.worker())
        takeover = START + LEASE_TIME
        self.assertIsNone(acquire(self.db, "worker-b", takeover - SECOND))
        fresh = self.alert(self.worker("worker-b", takeover), takeover)
        self.assertEqual(old.key, fresh.key)
        self.assertNotEqual(old.token, fresh.token)
        inbox = SimulatedInbox(self.db)
        with self.assertRaises(LeaseLost):
            deliver(self.db, old, inbox, clock=lambda: takeover)
        self.assertEqual(deliver(self.db, fresh, inbox, clock=lambda: takeover), "delivered")
        with self.db.transaction() as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 1)
            self.assertEqual(
                connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0], 1
            )

    def test_takeover_after_verified_backfill_supersedes_unattempted_alert(self) -> None:
        first = decide(self.db, "index", SLOT, START)
        self.assertEqual((first.status, first.reason), ("unknown", "missing_report"))
        abandoned = self.alert(self.worker())
        offer_report(self.db, "index", SLOT, START + SECOND, 124)
        verify_backfill(self.db, "index", SLOT, START + 2 * SECOND, 124)

        takeover = START + LEASE_TIME
        worker = self.worker("worker-b", takeover)
        fresh = self.alert(worker, takeover)
        self.assertEqual(fresh.key, abandoned.key)
        self.assertNotEqual(fresh.token, abandoned.token)
        self.assertEqual(
            deliver(self.db, fresh, SimulatedInbox(self.db), clock=lambda: takeover),
            "superseded",
        )
        self.assertIsNone(claim(self.db, worker, takeover))
        self.assertEqual(decide(self.db, "index", SLOT, takeover), first)
        with self.db.transaction() as connection:
            alert = connection.execute(
                "SELECT status, reason, attempt_count, superseded_at FROM outbox"
            ).fetchone()
            self.assertEqual(tuple(alert), ("superseded", "missing_report", 0, stamp(takeover)))
            evidence = connection.execute(
                """
                SELECT input_events.kind FROM outbox
                JOIN input_events ON input_events.seq = outbox.superseded_by_repair
                """
            ).fetchone()
            self.assertEqual(evidence["kind"], "repair")
            self.assertEqual(connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 0)
            self.assertEqual(
                connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0], 0
            )

    def test_late_input_alone_does_not_supersede_alert(self) -> None:
        decide(self.db, "index", SLOT, START)
        self.alert(self.worker())
        offer_report(self.db, "index", SLOT, START + SECOND, 124)
        takeover = START + LEASE_TIME
        fresh = self.alert(self.worker("worker-b", takeover), takeover)
        self.assertEqual(
            deliver(self.db, fresh, SimulatedInbox(self.db), clock=lambda: takeover),
            "delivered",
        )

    def test_future_backfill_does_not_supersede_alert_at_dispatch_time(self) -> None:
        decide(self.db, "index", SLOT, START)
        self.alert(self.worker())
        takeover = START + LEASE_TIME
        offer_report(self.db, "index", SLOT, START + SECOND, 124)
        verify_backfill(self.db, "index", SLOT, takeover + SECOND, 124)
        fresh = self.alert(self.worker("worker-b", takeover), takeover)
        self.assertEqual(
            deliver(self.db, fresh, SimulatedInbox(self.db), clock=lambda: takeover),
            "delivered",
        )

    def test_own_slot_backfill_does_not_resolve_missing_baseline_alert(self) -> None:
        offer_report(self.db, "index", SLOT, SLOT + SECOND, 124)
        self.assertEqual(decide(self.db, "index", SLOT, START).reason, "missing_baseline")
        self.alert(self.worker())
        verify_backfill(self.db, "index", SLOT, START + SECOND, 124)
        takeover = START + LEASE_TIME
        fresh = self.alert(self.worker("worker-b", takeover), takeover)
        self.assertEqual(
            deliver(self.db, fresh, SimulatedInbox(self.db), clock=lambda: takeover),
            "delivered",
        )

    def test_verified_backfill_keeps_previously_attempted_retry_eligible(self) -> None:
        decide(self.db, "index", SLOT, START)
        timed_out = SimulatedInbox(self.db, fault="timeout")
        self.assertEqual(
            deliver(self.db, self.alert(self.worker()), timed_out, clock=lambda: START),
            "retry_wait",
        )
        offer_report(self.db, "index", SLOT, START + SECOND, 124)
        verify_backfill(self.db, "index", SLOT, START + 2 * SECOND, 124)

        takeover = START + LEASE_TIME
        fresh = self.alert(self.worker("worker-b", takeover), takeover)
        self.assertEqual(
            deliver(self.db, fresh, SimulatedInbox(self.db), clock=lambda: takeover),
            "delivered",
        )
        with self.db.transaction() as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 2)
            self.assertEqual(
                connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0], 1
            )

    def test_verified_backfill_keeps_unknown_receipt_for_reconciliation(self) -> None:
        inbox = SimulatedInbox(self.db, supports_idempotency=False, fault="timeout")
        decide(self.db, "index", SLOT, START, channel=inbox.channel)
        self.assertEqual(
            deliver(self.db, self.alert(self.worker()), inbox, clock=lambda: START),
            "delivery_unknown",
        )
        with self.db.transaction() as connection:
            before = tuple(connection.execute("SELECT * FROM attempts").fetchone())

        offer_report(self.db, "index", SLOT, START + SECOND, 124)
        verify_backfill(self.db, "index", SLOT, START + 2 * SECOND, 124)
        takeover = START + LEASE_TIME
        self.assertIsNone(claim(self.db, self.worker("worker-b", takeover), takeover))
        with self.db.transaction() as connection:
            alert = connection.execute(
                "SELECT status, attempt_count, superseded_by_repair FROM outbox"
            ).fetchone()
            self.assertEqual(tuple(alert), ("delivery_unknown", 1, None))
            self.assertEqual(
                [tuple(row) for row in connection.execute("SELECT * FROM attempts")], [before]
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0], 1
            )

    def test_old_alert_token_cannot_finish_even_when_worker_lease_is_live(self) -> None:
        decide(self.db, "index", SLOT, START)
        worker = self.worker()
        stale = self.alert(worker)
        takeover = START + LEASE_TIME
        test = self

        class TakeoverDuringSend(SimulatedInbox):
            def send(self, alert: Claim, *, idempotency_key: str, now: datetime) -> DeliveryResult:
                received = super().send(alert, idempotency_key=idempotency_key, now=now)
                test.assertTrue(heartbeat(test.db, worker, takeover - SECOND))
                different = test.alert(worker, takeover)
                test.assertNotEqual(different.token, stale.token)
                test.assertEqual(
                    deliver(test.db, different, SimulatedInbox(test.db), clock=lambda: takeover),
                    "delivered",
                )
                return received

        times = iter((START, takeover))
        with self.assertRaisesRegex(LeaseLost, "Alert lease"):
            deliver(self.db, stale, TakeoverDuringSend(self.db), clock=lambda: next(times))
        with self.db.transaction() as connection:
            attempts = connection.execute(
                "SELECT outcome, receipt FROM attempts ORDER BY number"
            ).fetchall()
            self.assertEqual(
                [tuple(row) for row in attempts], [("started", None), ("delivered", "1")]
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0], 1
            )

    def test_retryable_failure_waits_for_backoff_and_then_uses_retry_budget(self) -> None:
        decide(self.db, "index", SLOT, START)
        provider = RejectedInbox()
        worker = self.worker()
        self.assertEqual(
            deliver(self.db, self.alert(worker), provider, clock=lambda: START), "retry_wait"
        )
        self.assertIsNone(claim(self.db, worker, START + 4 * SECOND))
        second = START + 5 * SECOND
        self.assertEqual(
            deliver(self.db, self.alert(worker, second), provider, clock=lambda: second),
            "retry_wait",
        )
        third = second + 15 * SECOND
        worker = self.worker("worker-b", third)
        self.assertEqual(
            deliver(self.db, self.alert(worker, third), provider, clock=lambda: third),
            "dead_letter",
        )
        self.assertIsNone(claim(self.db, worker, third))

    def test_idempotent_timeout_can_retry_same_receiver_key(self) -> None:
        decide(self.db, "index", SLOT, START)
        worker = self.worker()
        timeout = SimulatedInbox(self.db, fault="timeout")
        self.assertEqual(
            deliver(self.db, self.alert(worker), timeout, clock=lambda: START), "retry_wait"
        )
        later = START + 5 * SECOND
        self.assertEqual(
            deliver(
                self.db, self.alert(worker, later), SimulatedInbox(self.db), clock=lambda: later
            ),
            "delivered",
        )
        with self.db.transaction() as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0], 1
            )
            attempts = connection.execute(
                "SELECT outcome, receipt FROM attempts ORDER BY number"
            ).fetchall()
            self.assertEqual(
                [tuple(row) for row in attempts], [("ambiguous", None), ("delivered", "1")]
            )

    def test_idempotency_contract_is_bound_to_the_first_attempt(self) -> None:
        class ChangedInbox(SimulatedInbox):
            def __init__(self, database: Database) -> None:
                super().__init__(database)
                self.supports_idempotency = False

        decide(self.db, "index", SLOT, START)
        worker = self.worker()
        deliver(self.db, self.alert(worker), RejectedInbox(), clock=lambda: START)
        later = START + 5 * SECOND
        pending = self.alert(worker, later)
        with self.assertRaisesRegex(ValueError, "idempotency contract changed"):
            deliver(self.db, pending, ChangedInbox(self.db), clock=lambda: later)
        with self.db.transaction() as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0], 0
            )
        self.assertEqual(
            deliver(self.db, pending, SimulatedInbox(self.db), clock=lambda: later), "delivered"
        )

    def test_exhausted_ambiguous_attempts_still_need_reconciliation(self) -> None:
        decide(self.db, "index", SLOT, START)
        timeout = SimulatedInbox(self.db, fault="timeout")
        cases = (
            (START, "retry_wait"),
            (START + 5 * SECOND, "retry_wait"),
            (START + 20 * SECOND, "delivery_unknown"),
        )
        for now, status in cases:
            with self.subTest(now=now):
                worker = self.worker(now=now)
                self.assertEqual(
                    deliver(
                        self.db, self.alert(worker, now), timeout, clock=lambda current=now: current
                    ),
                    status,
                )
        self.assertIsNone(claim(self.db, worker, now))
        with self.db.transaction() as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0], 1
            )

    def test_nonidempotent_timeout_retains_unknown_before_another_worker_restarts(self) -> None:
        inbox = SimulatedInbox(self.db, supports_idempotency=False, fault="timeout")
        decide(self.db, "index", SLOT, START, channel=inbox.channel)
        worker = self.worker()
        self.assertEqual(
            deliver(self.db, self.alert(worker), inbox, clock=lambda: START), "delivery_unknown"
        )
        takeover = START + LEASE_TIME
        self.assertIsNone(claim(self.db, self.worker("worker-b", takeover), takeover))
        with self.db.transaction() as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0], 1
            )
            attempt = connection.execute("SELECT outcome, receipt FROM attempts").fetchone()
            self.assertEqual(tuple(attempt), ("ambiguous", None))

    def test_nonidempotent_exception_after_reservation_never_requeues(self) -> None:
        class InterruptedInbox(SimulatedInbox):
            def send(self, alert: Claim, *, idempotency_key: str, now: datetime) -> DeliveryResult:
                raise RuntimeError("injected failure after reservation")

        inbox = InterruptedInbox(self.db, supports_idempotency=False)
        decide(self.db, "index", SLOT, START, channel=inbox.channel)
        with self.assertRaisesRegex(RuntimeError, "after reservation"):
            deliver(self.db, self.alert(self.worker()), inbox, clock=lambda: START)

        takeover = START + LEASE_TIME
        self.assertIsNone(claim(self.db, self.worker("worker-b", takeover), takeover))
        with self.db.transaction() as connection:
            saved = connection.execute("SELECT status, attempt_count FROM outbox").fetchone()
            self.assertEqual(tuple(saved), ("delivery_unknown", 1))
            self.assertEqual(
                connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0], 0
            )

    def test_expired_alert_with_no_send_is_expired(self) -> None:
        decide(self.db, "index", SLOT, START)
        expiry = START + ALERT_TTL
        self.assertIsNone(claim(self.db, self.worker(now=expiry), expiry))
        with self.db.transaction() as connection:
            saved = connection.execute("SELECT status, attempt_count FROM outbox").fetchone()
            self.assertEqual(tuple(saved), ("expired", 0))
