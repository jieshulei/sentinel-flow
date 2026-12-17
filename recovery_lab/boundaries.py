"""Compare write-after-send and durable reservation on isolated local stores.

The late bookkeeping path is a deliberately minimal control. The reserved path
calls the actual dispatcher. No network provider or private source is loaded.
"""

import multiprocessing as mp
import os
import sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from sentinel_flow.core.delivery import DeliveryResult, deliver
from sentinel_flow.core.leases import LEASE_TIME, acquire
from sentinel_flow.core.ledger import GRACE, decide
from sentinel_flow.core.model import stamp
from sentinel_flow.core.outbox import Claim, claim
from sentinel_flow.core.storage import Database
from sentinel_flow.demo.index_sync import BASE

START = BASE + GRACE
CHANNEL = "local_lab"
SCHEMES = ("late", "reserve", "late_key", "reserve_key")
EXITS = {"before": 81, "uncommitted": 82, "committed": 83, "timeout": 0, "ok": 0}


class Receiver:
    channel = CHANNEL

    def __init__(self, path: Path, keyed: bool, point: str):
        self.path = path
        self.supports_idempotency = keyed
        self.point = point

    def send(self, alert: Claim, *, idempotency_key: str, now: datetime) -> DeliveryResult:
        if self.point == "before":
            os._exit(81)
        with closing(sqlite3.connect(self.path)) as conn:
            key = idempotency_key if self.supports_idempotency else None
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """INSERT INTO inbox(alert_key,channel,dedupe) VALUES(?,?,?)
                ON CONFLICT(channel,dedupe) DO NOTHING""",
                (alert.key, alert.channel, key),
            )
            if self.point == "uncommitted":
                os._exit(82)
            conn.commit()
            if self.point == "committed":
                os._exit(83)
            if self.point == "timeout":
                raise TimeoutError("acknowledgement not returned")
            receipt = conn.execute(
                "SELECT max(id) FROM inbox WHERE alert_key=? AND channel=?",
                (alert.key, alert.channel),
            ).fetchone()[0]
            if receipt is None:
                raise RuntimeError("No matching receipt")
            return DeliveryResult("delivered", str(receipt))


def _late(db: Database, alert: Claim, target: Receiver, now: datetime) -> None:
    # A handled timeout is not a process exit: it can be recorded as unknown.
    try:
        response = target.send(alert, idempotency_key=alert.key, now=now)
    except TimeoutError:
        response = DeliveryResult("ambiguous")
    status = "delivered" if response.outcome == "delivered" else "delivery_unknown"
    with db.transaction(write=True) as c:
        row = c.execute(
            """UPDATE outbox SET attempt_count=attempt_count+1, status=?,
            supports_idempotency=?, lease_token=NULL,lease_until=NULL,next_attempt_at=NULL
            WHERE key=? AND lease_token=? AND status='leased' AND lease_until>?
            RETURNING attempt_count""",
            (status, target.supports_idempotency, alert.key, alert.token, stamp(now)),
        ).fetchone()
        if row is None:
            raise RuntimeError("late result lost ownership")
        c.execute(
            """INSERT INTO attempts(alert_key,number,token,worker,started_at,finished_at,outcome,receipt)
                     VALUES(?,?,?,?,?,?,?,?)""",
            (
                alert.key,
                row[0],
                alert.token,
                alert.worker.owner,
                stamp(now),
                stamp(now),
                response.outcome,
                response.receipt,
            ),
        )


def _dispatch(
    db: Database, item: Claim, path: Path, scheme: str, point: str, now: datetime
) -> None:
    target = Receiver(path, scheme.endswith("_key"), point)
    if scheme.startswith("late"):
        _late(db, item, target, now)
    else:
        deliver(db, item, target, clock=lambda: now)


def _original(sender: Path, sink: Path, scheme: str, point: str) -> None:
    db = Database(sender)
    lease = acquire(db, "first", START)
    if lease is None or (item := claim(db, lease, START)) is None:
        raise RuntimeError("initial claim failed")
    _dispatch(db, item, sink, scheme, point, START)


def _read(db: Database, sink: Path) -> tuple[str, int, int]:
    with db.transaction() as c:
        key, status, count = c.execute("SELECT key,status,attempt_count FROM outbox").fetchone()
        if c.execute("SELECT count(*) FROM attempts").fetchone()[0] != count:
            raise RuntimeError("attempt count disagrees with ledger")
    with closing(sqlite3.connect(sink.as_uri() + "?mode=ro", uri=True)) as audit:
        rows = audit.execute("SELECT alert_key,channel FROM inbox").fetchall()
    if any(row != (key, CHANNEL) for row in rows):
        raise RuntimeError("receipt mismatch")
    return status, count, len(rows)


def compare_one(folder: Path, scheme: str, point: str) -> dict[str, str | int]:
    if scheme not in SCHEMES or point not in EXITS:
        raise ValueError("unknown scheme or failure point")
    folder = folder.resolve()
    folder.mkdir()
    db = Database.create(folder / "sender.db")
    decide(db, "index", BASE, START, channel=CHANNEL)
    sink = folder / "sink.db"
    with closing(sqlite3.connect(sink)) as c:
        c.execute("""CREATE TABLE inbox(id INTEGER PRIMARY KEY, alert_key TEXT NOT NULL,
                   channel TEXT NOT NULL,dedupe TEXT, UNIQUE(channel,dedupe))""")
    ctx = mp.get_context("spawn")
    proc = ctx.Process(target=_original, args=(db.path, sink, scheme, point))
    proc.start()
    try:
        proc.join(25)
        code = proc.exitcode
        if code is None or code != EXITS[point]:
            raise RuntimeError(f"{point}: unexpected exit {code}")
    finally:
        if proc.is_alive():
            proc.terminate()
            proc.join(5)
        proc.close()
    db = Database(db.path)
    initial, logged, received = _read(db, sink)
    now = START + LEASE_TIME
    lease = acquire(db, "successor", now)
    if lease is None:
        raise RuntimeError("cannot acquire expired lease")
    item = claim(db, lease, now)
    if item is not None:
        _dispatch(db, item, sink, scheme, "ok", now)
    final_state, final_logged, final = _read(db, sink)
    if claim(db, lease, now) is not None:
        raise RuntimeError("unexpected third attempt")
    return dict(
        scheme=scheme,
        point=point,
        exit_code=code,
        initial=initial,
        recorded_before=logged,
        received_before=received,
        reclaimed=int(item is not None),
        recorded_after=final_logged,
        final_state=final_state,
        final=final,
    )


def compare_boundaries(rounds: int) -> list[dict[str, str | int]]:
    with TemporaryDirectory() as tmp:
        return [
            dict(round=i, **compare_one(Path(tmp) / f"{i}-{scheme}-{point}", scheme, point))
            for i in range(1, rounds + 1)
            for point in EXITS
            for scheme in SCHEMES
        ]
