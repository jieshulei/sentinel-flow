"""Worker lease acquisition, heartbeat and generation checks."""

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import cast

from .model import stamp, utc
from .storage import Database

LEASE_TIME = timedelta(seconds=10)


class LeaseLost(RuntimeError):
    """The caller can no longer act for the current worker or alert."""


@dataclass(frozen=True)
class WorkerLease:
    owner: str
    generation: int


def acquire(database: Database, owner: str, now: datetime) -> WorkerLease | None:
    if not owner:
        raise ValueError("A worker instance needs an owner ID")
    now = utc(now)
    current, until = stamp(now), stamp(now + LEASE_TIME)
    with database.transaction(write=True) as connection:
        row = connection.execute(
            """
            INSERT INTO worker_lease VALUES (1, :owner, 1, :current, :until)
            ON CONFLICT(singleton) DO UPDATE SET
                owner = excluded.owner,
                generation = worker_lease.generation + (worker_lease.expires_at <= :current),
                heartbeat_at = excluded.heartbeat_at,
                expires_at = excluded.expires_at
            WHERE worker_lease.heartbeat_at <= :current
                AND (worker_lease.expires_at <= :current OR worker_lease.owner = excluded.owner)
            RETURNING generation
            """,
            {"owner": owner, "current": current, "until": until},
        ).fetchone()
        if row is None:
            return None
        lease = WorkerLease(owner, row["generation"])
        connection.execute(
            "INSERT INTO worker_takeovers VALUES (?, ?, ?) ON CONFLICT(generation) DO NOTHING",
            (lease.generation, lease.owner, current),
        )
        return lease


def heartbeat(database: Database, lease: WorkerLease, now: datetime) -> bool:
    now = utc(now)
    current, until = stamp(now), stamp(now + LEASE_TIME)
    with database.transaction(write=True) as connection:
        result = connection.execute(
            """
            UPDATE worker_lease SET heartbeat_at = ?, expires_at = ?
            WHERE owner = ? AND generation = ? AND heartbeat_at <= ? AND expires_at > ?
            """,
            (current, until, lease.owner, lease.generation, current, current),
        )
        return result.rowcount == 1


def require_live(connection: sqlite3.Connection, lease: WorkerLease, current: str) -> str:
    row = connection.execute(
        """
        SELECT expires_at FROM worker_lease
        WHERE owner = ? AND generation = ? AND heartbeat_at <= ? AND expires_at > ?
        """,
        (lease.owner, lease.generation, current, current),
    ).fetchone()
    if row is None:
        raise LeaseLost("Worker lease expired or changed owners")
    return cast(str, row["expires_at"])
