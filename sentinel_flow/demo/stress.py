"""Exercise concurrent claims, a lease change and post-commit timeouts."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from ..adapters.fake_sink import SimulatedInbox
from ..core.delivery import deliver
from ..core.leases import LEASE_TIME, acquire
from ..core.ledger import GRACE, decide, offer_report, verify_backfill, verify_ledger
from ..core.outbox import claim
from ..core.storage import Database
from .index_sync import BASE

THREADS = 8
START = BASE + GRACE
# Expected final status, attempt count and receiver count for each independent job.
EXPECTED = {
    "retry": ("delivered", 2, 1),
    "unknown": ("delivery_unknown", 1, 1),
    "repair": ("superseded", 0, 0),
    "abandoned": ("delivered", 1, 1),
}


def _wave(db: Database, now: datetime, owner: str, kinds: dict[str, str]) -> None:
    worker = acquire(db, owner, now)
    if worker is None:
        raise RuntimeError("Expected a live worker")
    ready = Barrier(THREADS, timeout=15)

    def drain() -> list[str]:
        ready.wait()
        keys = []
        while (alert := claim(db, worker, now)) is not None:
            keys.append(alert.key)
            kind = kinds[alert.key]
            if owner == "first" and kind in {"abandoned", "repair"}:
                continue
            sink = SimulatedInbox(
                db,
                supports_idempotency=kind != "unknown",
                fault="timeout" if owner == "first" else "none",
            )
            deliver(db, alert, sink, clock=lambda: now)
        return keys

    with ThreadPoolExecutor(max_workers=THREADS) as pool:
        futures = [pool.submit(drain) for _ in range(THREADS)]
        claimed = [key for future in futures for key in future.result()]
    wanted = {key for key, kind in kinds.items() if owner == "first" or kind != "unknown"}
    if set(claimed) != wanted or len(claimed) != len(wanted):
        raise RuntimeError(f"Missing or duplicate claims in {owner} wave")


def _round(path: Path, per_kind: int) -> Counter[str]:
    db = Database.create(path)
    jobs = {f"{i:04d}-{kind}": kind for i in range(per_kind) for kind in EXPECTED}
    for job, kind in jobs.items():
        channel = SimulatedInbox(db, supports_idempotency=kind != "unknown").channel
        decide(db, job, BASE, START, channel=channel)
    with db.transaction() as conn:
        kinds = {key: jobs[job] for key, job in conn.execute("SELECT key,job FROM outbox")}
    if len(kinds) != len(jobs):
        raise RuntimeError("Not all decisions generated distinct alerts")
    _wave(db, START, "first", kinds)
    for job, kind in jobs.items():
        if kind == "repair":
            offer_report(db, job, BASE, START + timedelta(seconds=1), 42)
            verify_backfill(db, job, BASE, START + timedelta(seconds=2), 42)
    _wave(Database(path), START + LEASE_TIME, "successor", kinds)
    counts: Counter[str] = Counter()
    with db.transaction() as conn:
        verify_ledger(conn)
        rows = conn.execute("""
            SELECT key, status, attempt_count,
                   (SELECT count(*) FROM attempts WHERE alert_key = outbox.key),
                   (SELECT count(*) FROM receiver_inbox WHERE alert_key = outbox.key)
            FROM outbox
        """).fetchall()
        if {row["key"] for row in rows} != set(kinds):
            raise RuntimeError("Alert set changed")
        for key, status, recorded, attempts, received in rows:
            kind = kinds[key]
            if recorded != attempts or (status, attempts, received) != EXPECTED[kind]:
                raise RuntimeError(f"Unexpected {kind} result: {status}, {attempts}, {received}")
            counts.update({kind: 1, "attempts": attempts, "receipts": received})
    return counts


def run_stress(rounds: int, per_kind: int = 25) -> dict[str, int]:
    if rounds < 1 or per_kind < 1:
        raise ValueError("Expected positive batch sizes")
    totals: Counter[str] = Counter()
    with TemporaryDirectory() as folder:
        for i in range(rounds):
            totals.update(_round(Path(folder) / f"{i}.sqlite3", per_kind))
    return {
        "threads": THREADS,
        "rounds": rounds,
        "alerts": rounds * per_kind * len(EXPECTED),
        **totals,
    }
