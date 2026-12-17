"""Offline course experiment. No network access and no retry during reconciliation."""

import csv
import html
import json
import sqlite3
import sys
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from sentinel_flow.adapters.fake_sink import SimulatedInbox
from sentinel_flow.core.delivery import deliver
from sentinel_flow.core.leases import acquire
from sentinel_flow.core.ledger import GRACE, decide
from sentinel_flow.core.outbox import claim
from sentinel_flow.core.storage import Database
from sentinel_flow.demo.index_sync import BASE
from sentinel_flow.demo.timeouts import compare_timeouts


def classify(ids):
    if not ids:
        return "unresolved"
    return "confirmed" if len(ids) == 1 else "conflict"


def snapshot(db, hidden=frozenset()):
    """Read one consistent snapshot. hidden simulates receipts absent from a query replica."""
    with db.transaction() as c:
        alerts = c.execute("""SELECT key,channel,job FROM outbox
            WHERE status='delivery_unknown' ORDER BY job""")
        index = {}
        for key, channel, rid in c.execute(
            "SELECT alert_key,channel,id FROM receiver_inbox ORDER BY id"
        ):
            if rid not in hidden:
                index.setdefault((key, channel), []).append(rid)
        rows = []
        for key, channel, job in alerts:
            ids = index.get((key, channel), [])
            rows.append(
                dict(
                    job=job,
                    key=key,
                    channel=channel,
                    verdict=classify(ids),
                    evidence=",".join(map(str, ids)),
                )
            )
        return rows


def seed(db, n):
    if type(n) is not int or n < 1:
        raise ValueError("positive integer required")
    now = BASE + GRACE
    for group in ("before", "after", "delayed"):
        for i in range(n):
            decide(db, f"{group}-{i:03d}", BASE, now, channel="one_shot_inbox")
    owner = acquire(db, "course", now)
    with db.transaction() as c:
        jobs = dict(c.execute("SELECT key,job FROM outbox"))
    for _ in jobs:
        item = claim(db, owner, now)
        if item is None:
            raise RuntimeError("missing claim")
        fault = "before_timeout" if jobs[item.key].startswith("before-") else "timeout"
        sink = SimulatedInbox(db, supports_idempotency=False, fault=fault)
        if deliver(db, item, sink, clock=lambda: now) != "delivery_unknown":
            raise RuntimeError("timeout not reproduced")
    with db.transaction() as c:
        return {
            rid
            for key, rid in c.execute("SELECT alert_key,id FROM receiver_inbox")
            if jobs[key].startswith("delayed-")
        }


def audit(db):
    with db.transaction() as c:
        return {
            table: [tuple(r) for r in c.execute(f"SELECT * FROM {table} ORDER BY rowid")]
            for table in ("outbox", "attempts", "receiver_inbox", "first_decisions")
        }


def run(folder, n=30):
    folder.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as tmp:
        db = Database.create(Path(tmp) / "trial.db")
        hidden = seed(db, n)
        original = audit(db)
        first, last = snapshot(db, hidden), snapshot(db)
        if original != audit(db) or last != snapshot(db):
            raise RuntimeError("non-repeatable read or modified history")
        counts = Counter(row[1] for row in original["receiver_inbox"])
        if (len(original["attempts"]), len(first), len(last), len(hidden)) != (
            3 * n,
            3 * n,
            3 * n,
            n,
        ):
            raise RuntimeError("population mismatch")
        records = []
        for a, b in zip(first, last, strict=True):
            job, key = a["job"], a["key"]
            received = counts[key]
            expected = {
                "before": (0, "unresolved", "unresolved"),
                "after": (1, "confirmed", "confirmed"),
                "delayed": (1, "unresolved", "confirmed"),
            }[job.split("-")[0]]
            if key != b["key"] or (received, a["verdict"], b["verdict"]) != expected:
                raise RuntimeError(job)
            records.append(
                dict(
                    job=job,
                    key=key,
                    channel=a["channel"],
                    baseline="delivery_unknown",
                    first=a["verdict"],
                    first_id=a["evidence"],
                    second=b["verdict"],
                    second_id=b["evidence"],
                    actual=received,
                )
            )
    with (folder / "rows.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(records[0]))
        w.writeheader()
        w.writerows(records)
    summary = dict(
        python=sys.version.split()[0],
        sqlite=sqlite3.sqlite_version,
        per_group=n,
        attempts=len(original["attempts"]),
        receipts=sum(counts.values()),
        first=Counter(a["verdict"] for a in first),
        second=Counter(a["verdict"] for a in last),
        controls=compare_timeouts(),
    )
    (folder / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    report(folder, records, summary)
    return summary


def report(folder, rows, s):
    cn = {"confirmed": "有收件记录", "unresolved": "待核对", "conflict": "多条冲突"}
    table = "".join(
        f"<tr><td>{html.escape(r['job'])}</td><td>{cn[r['first']]}</td>"
        f"<td>{cn[r['second']]}</td><td>{r['second_id'] or '—'}</td><td>{r['actual']}</td></tr>"
        for r in rows
    )
    page = f"""<!doctype html><html lang="zh"><meta charset="utf-8"><title>告警对账实验</title>
<style>body{{font:17px "Microsoft YaHei",sans-serif;max-width:980px;margin:5% auto;padding:0 4%;color:#123249}}
h1{{font-size:34px}}b{{color:#007469}}table{{width:100%;border-collapse:collapse}}td,th{{padding:12px;text-align:left;border-bottom:1px solid #c5d3dd}}th{{background:#16415c;color:white;position:sticky;top:0}}select{{padding:7px}}p{{line-height:1.8}}</style>
<b>Sentinel Flow　/　SQLite 模拟实验</b><h1>回执丢失后，有多少告警能查到收件记录？</h1>
<p>共 {len(rows)} 条待核对。首次查询确认 <b>{s["first"]["confirmed"]}</b> 条，延迟记录可见后累计确认 <b>{s["second"]["confirmed"]}</b> 条，剩余 {s["second"]["unresolved"]} 条仍待核对。两次查询均未重发。</p>
<p>收件编号来自第二次查询。末列为实验者从完整收件箱独立统计的条数，不参与判定。</p>
<label>故障分组　<select onchange="for(const r of document.querySelectorAll('tbody tr'))r.hidden=!r.cells[0].textContent.startsWith(this.value)"><option value="">全部</option><option value="before">提交前超时</option><option value="after">提交后超时</option><option value="delayed">收件记录延迟可见</option></select></label>
<p><table><thead><tr><th>任务</th><th>首次查询</th><th>第二次查询</th><th>收件编号</th><th>实际收件数</th></tr></thead><tbody>{table}</tbody></table></html>"""
    (folder / "report.html").write_text(page, encoding="utf-8")


if __name__ == "__main__":
    print(json.dumps(run(Path(__file__).parent / "results"), indent=2))
