"""Transactional enqueue and recoverable claims."""

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import uuid4

from .leases import LEASE_TIME, WorkerLease, require_live
from .model import digest, stamp, utc
from .storage import Database

ALERT_TTL = timedelta(minutes=2)
MAX_ATTEMPTS = 3


@dataclass(frozen=True)
class Claim:
    key: str
    channel: str
    token: str
    worker: WorkerLease


def enqueue(
    connection: sqlite3.Connection,
    *,
    job: str,
    slot: str,
    reason: str,
    channel: str,
    now: datetime,
) -> str:
    """Participate in the transaction that inserts the first decision."""
    now = utc(now)
    key = digest([channel, job, slot])
    timestamp = stamp(now)
    inserted = connection.execute(
        """
        INSERT INTO outbox (key, job, slot, reason, channel, status, created_at,
            expires_at, next_attempt_at)
        VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?)
        ON CONFLICT(key) DO NOTHING
        """,
        (key, job, slot, reason, channel, timestamp, stamp(now + ALERT_TTL), timestamp),
    )
    if not inserted.rowcount:
        saved = connection.execute(
            "SELECT job, slot, reason, channel FROM outbox WHERE key = ?", (key,)
        ).fetchone()
        if tuple(saved) != (job, slot, reason, channel):
            raise ValueError("Conflicting content for the same alert key")
    return key


def claim(database: Database, worker: WorkerLease, now: datetime) -> Claim | None:
    now = utc(now)
    current = stamp(now)
    with database.transaction(write=True) as connection:
        worker_until = require_live(connection, worker, current)
        connection.execute(
            """
            UPDATE outbox SET
                status = CASE WHEN EXISTS (
                    SELECT 1 FROM attempts
                    WHERE alert_key = outbox.key AND outcome IN ('started', 'ambiguous')
                ) THEN 'delivery_unknown' ELSE 'expired' END,
                lease_token = NULL, lease_until = NULL, next_attempt_at = NULL
            WHERE status IN ('pending', 'retry_wait', 'leased') AND expires_at <= ?
            """,
            (current,),
        )
        connection.execute(
            """
            UPDATE outbox SET status = 'delivery_unknown',
                lease_token = NULL, lease_until = NULL, next_attempt_at = NULL
            WHERE status = 'leased' AND lease_until <= ? AND attempt_count >= ?
            """,
            (current, MAX_ATTEMPTS),
        )
        token = uuid4().hex
        candidate = connection.execute(
            """
            UPDATE outbox SET status = 'leased', lease_token = ?, lease_until = ?,
                next_attempt_at = NULL
            WHERE key = (
                SELECT key FROM outbox
                WHERE (status IN ('pending', 'retry_wait') AND next_attempt_at <= ?)
                    OR (status = 'leased' AND lease_until <= ?)
                ORDER BY created_at, job, slot
                LIMIT 1
            )
            RETURNING key, channel
            """,
            (token, min(worker_until, stamp(now + LEASE_TIME)), current, current),
        ).fetchone()
        if candidate is None:
            return None
        return Claim(candidate["key"], candidate["channel"], token, worker)
