"""Exercise the local workflow with a fixed clock and a real worker exit."""

import multiprocessing
from datetime import UTC, datetime, timedelta
from pathlib import Path

from ..adapters.fake_sink import SIMULATED_CRASH_EXIT, SimulatedInbox
from ..core.delivery import deliver
from ..core.leases import LEASE_TIME, acquire
from ..core.ledger import (
    GRACE,
    PERIOD,
    decide,
    offer_report,
    verify_backfill,
    verify_ledger,
)
from ..core.outbox import claim
from ..core.storage import Database

JOB = "document-index"
BASE = datetime(2026, 1, 1, 10, tzinfo=UTC)


def _reopen(path: Path) -> Database:
    database = Database(path)
    with database.transaction() as connection:
        verify_ledger(connection)
    return database


def _dispatch_then_exit(path: Path, owner: str, now: datetime, supports_idempotency: bool) -> None:
    database = _reopen(path)
    worker = acquire(database, owner, now)
    if worker is None or (alert := claim(database, worker, now)) is None:
        raise RuntimeError(f"{owner} could not claim the alert")
    inbox = SimulatedInbox(database, supports_idempotency=supports_idempotency, fault="exit")
    deliver(database, alert, inbox, clock=lambda: now)
    raise RuntimeError(f"{owner} unexpectedly returned from a simulated crash")


def _crash_during_send(
    path: Path, owner: str, now: datetime, *, supports_idempotency: bool
) -> None:
    process = multiprocessing.get_context("spawn").Process(
        target=_dispatch_then_exit, args=(path, owner, now, supports_idempotency)
    )
    process.start()
    process.join(15)
    if process.is_alive():
        process.terminate()
        process.join(5)
        raise RuntimeError("The demo worker exceeded its local timeout")
    if process.exitcode != SIMULATED_CRASH_EXIT:
        raise RuntimeError(f"Expected the simulated worker exit, got {process.exitcode}")
    print(f"{owner:17} exited after receiver commit (code {process.exitcode})")


def run_demo(path: Path) -> None:
    database = Database.create(path)
    offer_report(database, JOB, BASE - PERIOD, BASE - PERIOD + timedelta(seconds=2), 120)
    first = decide(database, JOB, BASE, BASE + GRACE)
    print(f"10:00 slot        {first.status} ({first.reason})", flush=True)
    _crash_during_send(database.path, "worker-a", BASE + GRACE, supports_idempotency=True)

    database = _reopen(database.path)
    takeover = BASE + GRACE + LEASE_TIME
    if acquire(database, "worker-b", takeover - timedelta(seconds=1)) is not None:
        raise RuntimeError("Worker B acquired the lease before expiry")
    worker = acquire(database, "worker-b", takeover)
    if worker is None or (alert := claim(database, worker, takeover)) is None:
        raise RuntimeError("Worker B did not take over the expired claim")
    status = deliver(database, alert, SimulatedInbox(database), clock=lambda: takeover)
    print(f"worker-b          generation {worker.generation}, delivery={status}")

    late_at = BASE + timedelta(seconds=30)
    recorded = offer_report(database, JOB, BASE, late_at, 124)
    duplicate = offer_report(database, JOB, BASE, late_at + timedelta(seconds=1), 124)
    print(f"10:00 late report recorded={recorded}, duplicate_written={duplicate}")
    # The independent synthetic archive supplies the expected count.
    verified = verify_backfill(database, JOB, BASE, BASE + timedelta(seconds=40), 124)
    saved = decide(database, JOB, BASE, BASE + timedelta(seconds=40))
    print(f"10:00 backfill    verified={verified}, first decision={saved.status}")

    following = BASE + PERIOD
    offer_report(database, JOB, following, following + timedelta(seconds=2), 130)
    restored = decide(database, JOB, following, following + GRACE)
    print(
        f"10:01 slot        {restored.status} (indexed={restored.indexed}, delta={restored.delta})"
    )

    missing = following + PERIOD
    now = missing + GRACE
    inbox = SimulatedInbox(database, supports_idempotency=False)
    last = decide(database, JOB, missing, now, channel=inbox.channel)
    _crash_during_send(database.path, "worker-c", now, supports_idempotency=False)

    database = _reopen(database.path)
    later = now + LEASE_TIME
    observer = acquire(database, "worker-d", later)
    if observer is None:
        raise RuntimeError("Expected a free worker lease after expiry")
    retry = claim(database, observer, later)
    with database.transaction() as connection:
        delivery = connection.execute(
            "SELECT status, attempt_count FROM outbox WHERE job = ? AND slot = ?",
            (JOB, last.slot),
        ).fetchone()
    print(
        f"10:02 slot        {last.status}, delivery={delivery['status']}, "
        f"attempts={delivery['attempt_count']}"
    )
    print(f"worker-d          queued retry={retry is not None}")
    print(f"SQLite evidence   {database.path}")
