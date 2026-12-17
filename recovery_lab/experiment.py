"""Reproduce missing acknowledgements on two local SQLite files. Standard library only."""

import json
import multiprocessing as mp
import os
import sqlite3
import sys
from contextlib import closing
from csv import DictWriter
from pathlib import Path
from tempfile import TemporaryDirectory

from recovery_lab.boundaries import compare_boundaries
from recovery_lab.reconcile import classify
from sentinel_flow.core.delivery import deliver
from sentinel_flow.core.leases import acquire
from sentinel_flow.core.ledger import GRACE, decide
from sentinel_flow.core.outbox import claim
from sentinel_flow.core.storage import Database
from sentinel_flow.demo.index_sync import BASE

NOW = BASE + GRACE
MODES = ("A", "B", "C")
READERS = ("F", "S")
POLICIES = ("stop", "blind", "first", "repeat", "fresh", "joined", "keyed")
INSERT = "INSERT INTO inbox(alert_key,channel) VALUES(?,?)"
MATCH = "SELECT id FROM inbox WHERE alert_key=? AND channel=? ORDER BY id"
TIMEOUT = 25


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def query(c, identity):
    return tuple(row[0] for row in c.execute(MATCH, identity))


class CrashReceiver:
    """Crash inside the real project's Provider.send call, never on the parent."""

    channel = "course"
    supports_idempotency = False

    def __init__(self, path, mode, gate):
        self.path, self.mode, self.gate = path, mode, gate

    def send(self, alert, *, idempotency_key, now):
        c = sqlite3.connect(self.path)
        c.execute("BEGIN IMMEDIATE")
        c.execute(INSERT, (alert.key, alert.channel))
        if self.mode == "A":
            os._exit(71)  # No commit. SQLite rolls the transaction back.
        if self.mode == "C":
            self.gate.send("inserted")
            if not self.gate.poll(TIMEOUT) or self.gate.recv() != "commit":
                raise RuntimeError("missing permission to commit")
        c.commit()
        os._exit(72)  # No normal return to _finish.


def worker(sender, receiver, mode, pipe):
    db = Database(sender)
    owner = acquire(db, "original", NOW)
    item = claim(db, owner, NOW)
    require(item is not None, "no alert to send")
    deliver(db, item, CrashReceiver(receiver, mode, pipe), clock=lambda: NOW)
    raise AssertionError("worker returned unexpectedly")


def wait_exit(proc, code):
    proc.join(TIMEOUT)
    require(proc.exitcode == code, f"wrong exit: {proc.exitcode}, expected {code}")


def should_send(policy, observations):
    """Decision input is limited to one observation or a fixed rule, never truth."""
    if policy == "stop":
        return False
    if policy in ("blind", "keyed"):
        return True
    return classify(observations[policy]) == "unresolved"


def replay(c, identity, name, observations):
    """One isolated counterfactual write at a time. Always restore the original."""
    send = should_send(name, observations)
    c.execute("SAVEPOINT trial")
    try:
        if send:
            if name == "keyed":
                # Stronger receiver contract. No concurrent writers in this trial.
                c.execute("CREATE UNIQUE INDEX once_per_key ON inbox(alert_key,channel)")
                c.execute(INSERT + " ON CONFLICT(alert_key,channel) DO NOTHING", identity)
            else:
                c.execute(INSERT, identity)
        count = len(query(c, identity))
        return dict(
            policy=name,
            retry=int(send),
            final=count,
            missing=int(count == 0),
            duplicate=int(count > 1),
        )
    finally:
        c.execute("ROLLBACK TO trial")
        c.execute("RELEASE trial")


def case(folder, mode, reader):
    if mode not in MODES or reader not in READERS:
        raise ValueError("mode and reader must be from the experimental matrix")
    folder.mkdir(parents=True, exist_ok=False)
    source, sink = folder / "sender.db", folder / "receiver.db"
    db = Database.create(source)
    decide(db, "sync", BASE, NOW, channel="course")
    with db.transaction() as c:
        identity = tuple(c.execute("SELECT key,channel FROM outbox").fetchone())
    ctx = mp.get_context("spawn")
    parent, child = ctx.Pipe()
    proc = ctx.Process(target=worker, args=(source, sink, mode, child))
    with closing(sqlite3.connect(sink, isolation_level=None)) as c, parent, child:
        require(c.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal", "WAL unavailable")
        c.execute(
            "CREATE TABLE inbox(id INTEGER PRIMARY KEY,alert_key TEXT NOT NULL,channel TEXT NOT NULL)"
        )
        c.execute("PRAGMA query_only=ON")
        c.execute("BEGIN DEFERRED")
        # Both readers begin before the worker. Only S pins a snapshot with a SELECT.
        if reader == "S":
            require(query(c, identity) == (), "unexpected initial state")
        proc.start()
        try:
            if mode == "C":
                require(parent.poll(TIMEOUT) and parent.recv() == "inserted", "barrier failed")
            else:
                wait_exit(proc, 71 if mode == "A" else 72)
            with db.transaction() as sc:
                state = tuple(
                    sc.execute("""SELECT status,attempt_count,outcome,finished_at
                    FROM outbox JOIN attempts ON outbox.key=attempts.alert_key""").fetchone()
                )
            require(state == ("delivery_unknown", 1, "ambiguous", None), "wrong sender state")
            obs = {"first": query(c, identity), "repeat": query(c, identity)}
            c.execute("COMMIT")
            c.execute("BEGIN")
            obs["fresh"] = query(c, identity)
            c.execute("COMMIT")
            if mode == "C":
                parent.send("commit")
                wait_exit(proc, 72)
            obs["joined"] = query(c, identity)
            exitcode = proc.exitcode
        finally:
            if proc.is_alive():
                proc.terminate()
                proc.join(5)
            proc.close()
        # Read the complete store independently, including any mismatched keys.
        with closing(sqlite3.connect(sink.as_uri() + "?mode=ro", uri=True)) as audit:
            original = audit.execute("SELECT * FROM inbox ORDER BY id").fetchall()
            require(all(row[1:] == identity for row in original), "unexpected identity")
            require(len(original) == len(obs["joined"]), "audit mismatch")
        c.execute("PRAGMA query_only=OFF")
        outcomes = []
        for policy in POLICIES:
            outcomes.append(replay(c, identity, policy, obs))
            require(
                c.execute("SELECT * FROM inbox ORDER BY id").fetchall() == original,
                "trial changed evidence",
            )
        with db.transaction() as sc:
            require(
                tuple(
                    sc.execute("""SELECT status,attempt_count,outcome,finished_at
                FROM outbox JOIN attempts ON outbox.key=attempts.alert_key""").fetchone()
                )
                == state,
                "trial changed sender state",
            )
    return dict(
        case=mode + reader,
        sender=state[0],
        attempts=state[1],
        outcome=state[2],
        exitcode=exitcode,
        key=identity[0],
        channel=identity[1],
        **{k: len(v) for k, v in obs.items()},
        original=len(original),
    ), outcomes


def experiment(rounds=5):
    if type(rounds) is not int or not 1 <= rounds <= 100:
        raise ValueError("rounds must be an integer in 1..100")
    traces, trials = [], []
    with TemporaryDirectory() as tmp:
        for n in range(1, rounds + 1):
            for m in MODES:
                for r in READERS:
                    row, effects = case(Path(tmp).resolve() / f"{n}-{m}{r}", m, r)
                    traces.append(dict(round=n, **row))
                    trials.extend(dict(round=n, case=m + r, **e) for e in effects)
    summary = []
    for name in POLICIES:
        rows = [t for t in trials if t["policy"] == name]
        summary.append(
            dict(
                policy=name,
                cases=len(rows),
                **{k: sum(t[k] for t in rows) for k in ("retry", "missing", "duplicate")},
            )
        )
    stable = all(
        len({tuple(row.items())[1:] for row in data if row["case"] == k}) == expected
        for data, expected in ((traces, 1), (trials, len(POLICIES)))
        for k in {t["case"] for t in traces}
    )
    from recovery_lab.contention import contention

    return dict(
        boundaries=compare_boundaries(rounds),
        contention=contention(rounds),
        rounds=rounds,
        python=sys.version.split()[0],
        sqlite=sqlite3.sqlite_version,
        stable=stable,
        summary=summary,
        traces=traces,
        trials=trials,
    )


def export(result, dest):
    dest.mkdir(parents=True, exist_ok=True)
    for name in ("summary", "traces", "trials", "contention", "boundaries"):
        data = result[name]
        with (dest / (name + ".csv")).open("w", encoding="utf-8-sig", newline="") as f:
            w = DictWriter(f, fieldnames=list(data[0]))
            w.writeheader()
            w.writerows(data)
    raw = json.dumps(result, ensure_ascii=False, indent=2)
    (dest / "experiment.json").write_text(raw, encoding="utf8")
    template = Path(__file__).with_name("viewer.html").read_text(encoding="utf8")
    for marker, filename in (
        ("GLASS_CSS", "glass.css"),
        ("GLASS_JS", "glass.js"),
        ("APP_JS", "replay.js"),
    ):
        template = template.replace(
            "/*" + marker + "*/", Path(__file__).with_name(filename).read_text(encoding="utf8")
        )
    (dest / "report.html").write_text(
        template.replace("/*RESULT*/null", raw.replace("<", "\\u003c")), encoding="utf8"
    )
