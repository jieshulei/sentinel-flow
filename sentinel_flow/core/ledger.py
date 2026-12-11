"""Append-only reports, verified repairs and first decisions for minute slots."""

import sqlite3
from dataclasses import astuple, dataclass
from datetime import datetime, timedelta

from .model import digest, stamp, utc
from .outbox import enqueue
from .storage import Database

PERIOD = timedelta(minutes=1)
GRACE = timedelta(seconds=10)


@dataclass(frozen=True)
class Decision:
    job: str
    slot: str
    cutoff: str
    decided_at: str
    status: str
    reason: str
    report_seq: int | None
    baseline_seq: int | None
    indexed: int | None
    delta: int | None


def _slot(value: datetime) -> datetime:
    value = utc(value)
    if value.second or value.microsecond:
        raise ValueError("Expected a UTC minute slot")
    return value


def _fingerprint(indexed: int) -> str:
    if type(indexed) is not int or not 0 <= indexed < 2**63:
        raise ValueError("Indexed count must be a non-negative SQLite integer")
    return digest({"indexed": indexed})


def _require_causal_time(connection: sqlite3.Connection, job: str, timestamp: str) -> None:
    latest = connection.execute(
        """
        SELECT max(at) FROM (
            SELECT max(observed_at) AS at FROM input_events WHERE job = ?
            UNION ALL
            SELECT max(decided_at) AS at FROM first_decisions WHERE job = ?
        )
        """,
        (job, job),
    ).fetchone()[0]
    if latest is not None and timestamp < latest:
        raise ValueError("New facts must follow observed time")


def offer_report(
    database: Database, job: str, slot: datetime, received_at: datetime, indexed: int
) -> bool:
    period, received, fingerprint = stamp(_slot(slot)), stamp(received_at), _fingerprint(indexed)
    if not job.strip() or received < period:
        raise ValueError("A report needs a job and a receipt at or after its slot")
    with database.transaction(write=True) as connection:
        exists = connection.execute(
            """
            SELECT 1 FROM input_events
            WHERE job = ? AND slot = ? AND kind = 'report' AND fingerprint = ?
            """,
            (job, period, fingerprint),
        ).fetchone()
        if exists is not None:
            return False
        _require_causal_time(connection, job, received)
        connection.execute(
            """
            INSERT INTO input_events (job, slot, observed_at, kind, indexed, fingerprint)
            VALUES (?, ?, ?, 'report', ?, ?)
            """,
            (job, period, received, indexed, fingerprint),
        )
    return True


def verify_backfill(
    database: Database, job: str, slot: datetime, verified_at: datetime, archive_count: int
) -> bool:
    """Promote the received report that matches an independently supplied count."""
    period, verified = stamp(_slot(slot)), stamp(verified_at)
    fingerprint = _fingerprint(archive_count)
    with database.transaction(write=True) as connection:
        repair = connection.execute(
            "SELECT fingerprint FROM input_events WHERE job = ? AND slot = ? AND kind = 'repair'",
            (job, period),
        ).fetchone()
        if repair is not None:
            if repair["fingerprint"] == fingerprint:
                return False
            raise ValueError("This slot already has different verified evidence")
        first = connection.execute(
            "SELECT 1 FROM first_decisions WHERE job = ? AND slot = ?", (job, period)
        ).fetchone()
        if first is None:
            raise ValueError("Verify a slot after its first decision is recorded")
        _require_causal_time(connection, job, verified)
        source = connection.execute(
            """
            SELECT seq FROM input_events
            WHERE job = ? AND slot = ? AND kind = 'report' AND fingerprint = ?
            """,
            (job, period, fingerprint),
        ).fetchone()
        if source is None:
            raise ValueError("The archive count matches no received report")
        connection.execute(
            """
            INSERT INTO input_events (job, slot, observed_at, kind, indexed, fingerprint, source_seq)
            VALUES (?, ?, ?, 'repair', ?, ?, ?)
            """,
            (job, period, verified, archive_count, fingerprint, source["seq"]),
        )
    return True


def _visible_report(
    connection: sqlite3.Connection, job: str, slot: datetime, cutoff: str
) -> tuple[sqlite3.Row | None, bool]:
    rows = connection.execute(
        """
        SELECT seq, indexed, observed_at, kind FROM input_events
        WHERE job = ? AND slot = ? AND observed_at < ?
        ORDER BY source_seq IS NULL, seq
        """,
        (job, stamp(slot), cutoff),
    ).fetchall()
    if rows and rows[0]["kind"] == "repair":
        return rows[0], False
    if len(rows) > 1:
        return None, True
    if rows and rows[0]["observed_at"] < stamp(slot + GRACE):
        return rows[0], False
    return None, False


def _project(connection: sqlite3.Connection, job: str, slot: datetime, now: datetime) -> Decision:
    cutoff = stamp(slot + GRACE)
    report, report_conflict = _visible_report(connection, job, slot, cutoff)
    prior, prior_conflict = _visible_report(connection, job, slot - PERIOD, cutoff)
    delta = None
    if report is None:
        reason = "conflicting_reports" if report_conflict else "missing_report"
    elif prior is None:
        reason = "conflicting_baseline" if prior_conflict else "missing_baseline"
    else:
        reason = "reports_available"
        delta = report["indexed"] - prior["indexed"]
    return Decision(
        job=job,
        slot=stamp(slot),
        cutoff=cutoff,
        decided_at=stamp(now),
        status="unknown" if delta is None else "healthy",
        reason=reason,
        report_seq=report["seq"] if report else None,
        baseline_seq=prior["seq"] if prior else None,
        indexed=report["indexed"] if report else None,
        delta=delta,
    )


def decide(
    database: Database,
    job: str,
    slot: datetime,
    now: datetime,
    *,
    channel: str = "local_inbox",
) -> Decision:
    slot = _slot(slot)
    period, cutoff, current = stamp(slot), stamp(slot + GRACE), stamp(now)
    if current < cutoff or not job.strip() or not channel.strip():
        raise ValueError("A decision needs a job, channel and an elapsed cutoff")
    with database.transaction(write=True) as connection:
        saved = connection.execute(
            "SELECT * FROM first_decisions WHERE job = ? AND slot = ?", (job, period)
        ).fetchone()
        if saved is not None:
            return Decision(**dict(saved))
        _require_causal_time(connection, job, current)
        newest = connection.execute(
            "SELECT max(slot) FROM first_decisions WHERE job = ?", (job,)
        ).fetchone()[0]
        if newest is not None and period < newest:
            raise ValueError("First decisions must follow slot order")
        decision = _project(connection, job, slot, now)
        connection.execute(
            """
            INSERT INTO first_decisions
            (job, slot, cutoff, decided_at, status, reason, report_seq, baseline_seq, indexed, delta)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            astuple(decision),
        )
        if decision.status == "unknown":
            enqueue(
                connection, job=job, slot=period, reason=decision.reason, channel=channel, now=now
            )
    return decision


def verify_ledger(connection: sqlite3.Connection) -> None:
    """Check the persisted evidence and rederive each decision at its original cutoff."""
    for event in connection.execute("SELECT seq, indexed, fingerprint FROM input_events"):
        if event["fingerprint"] != _fingerprint(event["indexed"]):
            raise ValueError(f"Input fingerprint disagrees with event {event['seq']}")
    invalid_repair = connection.execute(
        """
        SELECT verified.seq FROM input_events AS verified
        LEFT JOIN input_events AS source ON source.seq = verified.source_seq
        LEFT JOIN first_decisions AS original
            ON original.job = verified.job AND original.slot = verified.slot
        WHERE verified.kind = 'repair' AND (
            source.seq IS NULL OR original.job IS NULL OR source.kind <> 'report'
            OR source.job <> verified.job OR source.slot <> verified.slot
            OR source.fingerprint <> verified.fingerprint
            OR source.observed_at > verified.observed_at
            OR original.decided_at > verified.observed_at
        )
        LIMIT 1
        """
    ).fetchone()
    if invalid_repair is not None:
        raise ValueError(f"Repair evidence disagrees with event {invalid_repair['seq']}")
    for row in connection.execute("SELECT * FROM first_decisions ORDER BY job, slot"):
        saved = Decision(**dict(row))
        slot = _slot(datetime.fromisoformat(saved.slot))
        decided_at = datetime.fromisoformat(saved.decided_at)
        if decided_at < slot + GRACE or _project(connection, saved.job, slot, decided_at) != saved:
            raise ValueError(
                f"Persisted first decision disagrees with causal reconstruction: "
                f"{saved.job} at {saved.slot}"
            )
