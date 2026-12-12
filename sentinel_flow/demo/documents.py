"""Index local Markdown, with a delayed first report on the replay clock."""

import sqlite3
from contextlib import closing
from datetime import timedelta
from pathlib import Path

from ..adapters.fake_sink import SimulatedInbox
from ..core.delivery import deliver
from ..core.leases import acquire
from ..core.ledger import GRACE, PERIOD, decide, offer_report, verify_backfill, verify_ledger
from ..core.outbox import claim
from ..core.storage import Database
from .index_sync import BASE


def _count(index: sqlite3.Connection) -> int:
    return int(index.execute("SELECT count(*) FROM documents").fetchone()[0])


def run_index(source: Path, query: str, path: Path) -> dict[str, object]:
    """Use an in-memory index. Only counts and monitoring events persist."""
    query = query.strip()
    if len(query) < 3 or "\x00" in query:
        raise ValueError("Use a literal search phrase of at least three characters")
    files = sorted(
        (
            f
            for f in source.iterdir()
            if f.suffix.lower() == ".md" and not f.is_symlink() and f.is_file()
        ),
        key=lambda f: f.name,
    )
    if len(files) < 2:
        raise ValueError("Two batches require at least two Markdown files")
    documents = [(file.name, file.read_text(encoding="utf-8-sig")) for file in files]
    with closing(sqlite3.connect(":memory:")) as index:
        try:
            index.execute(
                "CREATE VIRTUAL TABLE documents USING fts5(name UNINDEXED, body, tokenize='trigram')"
            )
        except sqlite3.OperationalError as error:
            raise RuntimeError(
                "This command requires SQLite FTS5 with the trigram tokenizer"
            ) from error
        insert = "INSERT INTO documents(name, body) VALUES (?, ?)"
        index.executemany(insert, documents[:-1])
        partial = _count(index)
        # Validate index contents against the input snapshot, not the reported count.
        rows = index.execute("SELECT name, body FROM documents ORDER BY rowid").fetchall()
        if rows != documents[:-1]:
            raise RuntimeError("First batch disagrees with source documents")
        index.execute(insert, documents[-1])
        total = _count(index)
        index.execute("INSERT INTO documents(documents) VALUES('integrity-check')")
        if total != len(files):
            raise RuntimeError("Index size disagrees with input")
        phrase = '"' + query.replace('"', '""') + '"'
        matches = [
            row[0]
            for row in index.execute(
                "SELECT name FROM documents WHERE documents MATCH ? ORDER BY name", (phrase,)
            )
        ]

    db = Database.create(path)
    job = "local-markdown"
    first = decide(db, job, BASE, BASE + GRACE)
    offer_report(db, job, BASE, BASE + timedelta(seconds=30), partial)
    verify_backfill(db, job, BASE, BASE + timedelta(seconds=40), len(files) - 1)
    now = BASE + timedelta(seconds=41)
    worker = acquire(db, "index-worker", now)
    if worker is None or (alert := claim(db, worker, now)) is None:
        raise RuntimeError("Missing first-batch alert")
    status = deliver(db, alert, SimulatedInbox(db), clock=lambda: now)
    following = BASE + PERIOD
    offer_report(db, job, following, following + timedelta(seconds=2), total)
    current = decide(db, job, following, following + GRACE)
    with db.transaction() as connection:
        verify_ledger(connection)
        received = connection.execute("SELECT count(*) FROM receiver_inbox").fetchone()[0]
    return {
        "indexed": total,
        "matches": matches,
        "late_count": partial,
        "first": first.status,
        "alert": status,
        "receipts": received,
        "next": current.status,
        "delta": current.delta,
    }
