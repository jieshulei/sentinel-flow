"""Run and inspect the synthetic index sync demonstration."""

import argparse
import json
import sqlite3
from errno import errorcode
from pathlib import Path

from .core.ledger import verify_ledger
from .core.storage import Database
from .demo.index_sync import run_demo


def inspect(database: Database) -> dict[str, list[dict[str, object]]]:
    with database.transaction() as connection:
        verify_ledger(connection)
        outbox_fields = "key, job, slot, reason, channel, status, attempt_count"
        if connection.execute("PRAGMA user_version").fetchone()[0] >= 2:
            outbox_fields += ", superseded_by_repair, superseded_at"
        queries = {
            "input_events": "SELECT * FROM input_events ORDER BY seq",
            "first_decisions": "SELECT * FROM first_decisions ORDER BY slot, job",
            "worker_takeovers": "SELECT * FROM worker_takeovers ORDER BY generation",
            "outbox": f"SELECT {outbox_fields} FROM outbox ORDER BY slot, job, key",
            "attempts": (
                "SELECT alert_key, number, worker, started_at, finished_at, outcome, receipt "
                "FROM attempts ORDER BY started_at, alert_key, number"
            ),
            "simulated_receiver": "SELECT * FROM receiver_inbox ORDER BY id",
        }
        return {
            name: [dict(row) for row in connection.execute(query)]
            for name, query in queries.items()
        }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    demo = commands.add_parser("demo", help="run the complete index sync scenario")
    demo.add_argument("--db", type=Path, default=Path("runs/index-demo.sqlite3"))
    evidence = commands.add_parser("inspect", help="print the SQLite evidence as JSON")
    evidence.add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "demo":
            run_demo(args.db)
        else:
            print(json.dumps(inspect(Database(args.db)), ensure_ascii=False, indent=2))
    except OSError as error:
        if isinstance(error, FileExistsError) and args.db.exists():
            parser.exit(
                1, f"Database already exists: {args.db.name}. Use inspect or choose a new --db.\n"
            )
        reason = errorcode.get(error.errno or 0, type(error).__name__)
        parser.exit(1, f"Cannot access {args.db.name}: {reason}\n")
    except (RuntimeError, ValueError, sqlite3.Error) as error:
        parser.exit(1, f"{error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
