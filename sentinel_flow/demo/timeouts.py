"""Compare two timeout locations with the same sender-visible exception."""

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from ..adapters.fake_sink import SimulatedInbox
from ..core.delivery import deliver
from ..core.leases import LEASE_TIME, acquire
from ..core.ledger import GRACE, decide
from ..core.outbox import claim
from ..core.storage import Database
from .index_sync import BASE

Policy = Literal["blind", "stop", "deduplicate"]
Timing = Literal["before", "after"]


def _case(path: Path, timing: Timing, policy: Policy) -> dict[str, object]:
    db = Database.create(path)
    now = BASE + GRACE
    keyed = policy == "deduplicate"
    sink = SimulatedInbox(
        db, supports_idempotency=keyed, fault="before_timeout" if timing == "before" else "timeout"
    )
    decide(db, "timeout-example", BASE, now, channel=sink.channel)
    owner = acquire(db, "A", now)
    if owner is None or (item := claim(db, owner, now)) is None:
        raise RuntimeError("Initial claim missing")
    later = now + LEASE_TIME
    recovered = SimulatedInbox(db, supports_idempotency=keyed)
    if policy == "blind":
        # Control: bypass delivery bookkeeping and retry any timeout once.
        try:
            sink.send(item, idempotency_key=item.key, now=now)
        except TimeoutError:
            first = "timeout"
        else:
            raise RuntimeError("Timeout injection failed")
        final = recovered.send(item, idempotency_key=item.key, now=later).outcome
        calls = 2
    else:
        first = deliver(db, item, sink, clock=lambda: now)
        successor = acquire(db, "B", later)
        if successor is None:
            raise RuntimeError("Takeover failed")
        retry = claim(db, successor, later)
        if (retry is not None) != keyed:
            raise RuntimeError("Unexpected retry eligibility")
        if retry is not None:
            deliver(db, retry, recovered, clock=lambda: later)
        with db.transaction() as conn:
            final = conn.execute("SELECT status FROM outbox").fetchone()[0]
            calls = conn.execute("SELECT count(*) FROM attempts").fetchone()[0]
    with db.transaction() as conn:
        receipts = conn.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0]
    return {"first": first, "final": final, "attempts": calls, "receipts": receipts}


def compare_timeouts() -> dict[str, dict[str, dict[str, object]]]:
    with TemporaryDirectory() as folder:
        timings: tuple[Timing, ...] = ("before", "after")
        policies: tuple[Policy, ...] = ("blind", "stop", "deduplicate")
        return {
            timing: {
                policy: _case(Path(folder) / f"{timing}-{policy}.db", timing, policy)
                for policy in policies
            }
            for timing in timings
        }
