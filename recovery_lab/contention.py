"""Additional CF trials. One held write transaction, a second real connection."""

import multiprocessing as mp
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from sentinel_flow.core.ledger import decide
from sentinel_flow.core.storage import Database
from sentinel_flow.demo.index_sync import BASE


def probe(folder, policy):
    from recovery_lab.experiment import INSERT, NOW, TIMEOUT, query, require, wait_exit, worker

    if policy not in ("stop", "retry", "keyed"):
        raise ValueError("unexpected handling of a busy writer")
    folder.mkdir()
    sender, sink = folder / "sender.db", folder / "receiver.db"
    db = Database.create(sender)
    decide(db, "sync", BASE, NOW, channel="course")
    with db.transaction() as c:
        identity = tuple(c.execute("SELECT key,channel FROM outbox").fetchone())
    ctx = mp.get_context("spawn")
    parent, child = ctx.Pipe()
    proc = ctx.Process(target=worker, args=(sender, sink, "C", child))
    with parent, child, closing(sqlite3.connect(sink, isolation_level=None)) as reader:
        require(reader.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal", "WAL unavailable")
        reader.execute(
            "CREATE TABLE inbox(id INTEGER PRIMARY KEY,alert_key TEXT NOT NULL,channel TEXT NOT NULL)"
        )
        sql = INSERT
        if policy == "keyed":
            reader.execute("CREATE UNIQUE INDEX once_per_key ON inbox(alert_key,channel)")
            sql += " ON CONFLICT(alert_key,channel) DO NOTHING"
        reader.execute("PRAGMA query_only=ON")
        reader.execute("BEGIN DEFERRED")
        proc.start()
        try:
            require(parent.poll(TIMEOUT) and parent.recv() == "inserted", "writer barrier missing")
            first, repeat = query(reader, identity), query(reader, identity)
            reader.execute("COMMIT")
            fresh = query(reader, identity)
            require(not (first or repeat or fresh), "CF must be empty before release")
            with closing(sqlite3.connect(sink, timeout=0, isolation_level=None)) as other:
                try:
                    other.execute(sql, identity)
                except sqlite3.OperationalError as exc:
                    if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                        raise
                    busy = exc.sqlite_errorname
                else:
                    raise RuntimeError("second writer unexpectedly succeeded")
                require(proc.is_alive(), "first writer ended before release")
                parent.send("commit")
                wait_exit(proc, 72)
                original = len(query(reader, identity))
                require(original == 1, "missing original submission")
                added = 0 if policy == "stop" else other.execute(sql, identity).rowcount
        finally:
            if proc.is_alive():
                proc.terminate()
                proc.join(5)
            proc.close()
    with closing(sqlite3.connect(sink.as_uri() + "?mode=ro", uri=True)) as audit:
        final = len(query(audit, identity))
        require(final == original + added, "independent audit mismatch")
    return dict(
        policy=policy,
        q3=len(fresh),
        busy=busy,
        original=original,
        retried=int(policy != "stop"),
        added=added,
        final=final,
    )


def contention(rounds):
    with TemporaryDirectory() as temp:
        return [
            dict(round=n, **probe(Path(temp).resolve() / f"{n}-{policy}", policy))
            for n in range(1, rounds + 1)
            for policy in ("stop", "retry", "keyed")
        ]
