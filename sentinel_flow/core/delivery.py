"""Dispatch with a durable reservation and a fenced receipt write."""

import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal, Protocol, cast

from .leases import LeaseLost, require_live
from .model import backoff_for_attempt, stamp, utc
from .outbox import MAX_ATTEMPTS, Claim
from .storage import Database

Outcome = Literal["delivered", "retryable_failure", "permanent_failure", "ambiguous"]


@dataclass(frozen=True)
class DeliveryResult:
    outcome: Outcome
    receipt: str | None = None


class Provider(Protocol):
    channel: str
    supports_idempotency: bool

    def send(self, alert: Claim, *, idempotency_key: str, now: datetime) -> DeliveryResult: ...


def _leased_alert(connection: sqlite3.Connection, alert: Claim, current: str) -> sqlite3.Row:
    require_live(connection, alert.worker, current)
    row = connection.execute(
        """
        SELECT status, expires_at, attempt_count, supports_idempotency FROM outbox
        WHERE key = ? AND channel = ? AND lease_token = ? AND lease_until > ?
        """,
        (alert.key, alert.channel, alert.token, current),
    ).fetchone()
    if row is None:
        raise LeaseLost("Alert lease expired or was replaced")
    return cast(sqlite3.Row, row)


def _reserve(database: Database, alert: Claim, provider: Provider, now: datetime) -> bool:
    """Reserve an attempt, or close a repaired alert before its first attempt."""
    current = stamp(now)
    with database.transaction(write=True) as connection:
        row = _leased_alert(connection, alert, current)
        if row["status"] != "leased" or row["expires_at"] <= current:
            raise LeaseLost("Alert is no longer eligible for dispatch")
        existing_attempt = connection.execute(
            "SELECT 1 FROM attempts WHERE token = ?", (alert.token,)
        ).fetchone()
        if existing_attempt is not None:
            raise LeaseLost("An attempt already owns this alert lease")
        if row["attempt_count"] == 0:
            superseded = connection.execute(
                """
                UPDATE outbox SET status = 'superseded', superseded_by_repair = repair.seq,
                    superseded_at = :current, lease_token = NULL, lease_until = NULL,
                    next_attempt_at = NULL
                FROM input_events AS repair
                WHERE outbox.key = :key AND outbox.reason = 'missing_report'
                    AND repair.job = outbox.job AND repair.slot = outbox.slot
                    AND repair.kind = 'repair' AND repair.observed_at <= :current
                    AND NOT EXISTS (SELECT 1 FROM attempts WHERE alert_key = outbox.key)
                """,
                {"current": current, "key": alert.key},
            )
            if superseded.rowcount == 1:
                return False
        capability = provider.supports_idempotency
        if row["supports_idempotency"] not in (None, capability):
            raise ValueError("The provider's idempotency contract changed between attempts")
        number = row["attempt_count"] + 1
        initial = "started" if capability else "ambiguous"
        status = "leased" if capability else "delivery_unknown"
        connection.execute(
            """
            INSERT INTO attempts (alert_key, number, token, worker, started_at, outcome)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (alert.key, number, alert.token, alert.worker.owner, current, initial),
        )
        connection.execute(
            """
            UPDATE outbox SET attempt_count = ?, status = ?, supports_idempotency = ?
            WHERE key = ?
            """,
            (number, status, capability, alert.key),
        )
    return True


def _finish(database: Database, alert: Claim, result: DeliveryResult, now: datetime) -> str:
    current = stamp(now)
    next_attempt = None
    with database.transaction(write=True) as connection:
        row = _leased_alert(connection, alert, current)
        finished = connection.execute(
            """
            UPDATE attempts SET finished_at = ?, outcome = ?, receipt = ?
            WHERE token = ? AND finished_at IS NULL AND started_at <= ?
            """,
            (current, result.outcome, result.receipt, alert.token, current),
        )
        if finished.rowcount != 1:
            raise LeaseLost("No current attempt can record this result")
        if result.outcome == "delivered":
            status = "delivered"
        elif (
            row["status"] == "leased"
            and row["attempt_count"] < MAX_ATTEMPTS
            and result.outcome in {"retryable_failure", "ambiguous"}
        ):
            status = "retry_wait"
            next_attempt = stamp(now + backoff_for_attempt(row["attempt_count"]))
        else:
            uncertain = connection.execute(
                """
                SELECT 1 FROM attempts
                WHERE alert_key = ? AND outcome IN ('started', 'ambiguous')
                LIMIT 1
                """,
                (alert.key,),
            ).fetchone()
            status = "delivery_unknown" if uncertain is not None else "dead_letter"
        connection.execute(
            """
            UPDATE outbox SET status = ?, next_attempt_at = ?, lease_token = NULL,
                lease_until = NULL
            WHERE key = ?
            """,
            (status, next_attempt, alert.key),
        )
    return status


def deliver(
    database: Database,
    alert: Claim,
    provider: Provider,
    *,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> str:
    if provider.channel != alert.channel:
        raise ValueError("The provider does not own this alert's channel")
    started = utc(clock())
    # Commit before any side effect. An interrupted non-idempotent dispatch
    # stays unknown; idempotent retries keep the same alert key.
    if not _reserve(database, alert, provider, started):
        return "superseded"
    try:
        result = provider.send(alert, idempotency_key=alert.key, now=started)
    except TimeoutError:
        result = DeliveryResult("ambiguous")
    return _finish(database, alert, result, utc(clock()))
