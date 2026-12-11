"""Open only databases initialized by Sentinel Flow."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

APPLICATION_ID = 0x53464C57
SCHEMA_VERSION = 2


class Database:
    def __init__(self, path: Path) -> None:
        self.path = path.resolve()

    @classmethod
    def create(cls, path: Path) -> "Database":
        database = cls(path)
        database.path.parent.mkdir(parents=True, exist_ok=True)
        # Exclusive creation makes rerunning a demonstration safe.
        with database.path.open("xb"):
            pass
        schema = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
        with closing(sqlite3.connect(database.path)) as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript(f"BEGIN IMMEDIATE;\n{schema}\nCOMMIT;")
        return database

    @contextmanager
    def transaction(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        mode = "rw" if write else "ro"
        with closing(sqlite3.connect(f"{self.path.as_uri()}?mode={mode}", uri=True)) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys = ON")
            with connection:
                connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                application = connection.execute("PRAGMA application_id").fetchone()[0]
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                if application != APPLICATION_ID or version not in (1, SCHEMA_VERSION):
                    raise ValueError("Expected a Sentinel Flow v1 or v2 database")
                if write and version != SCHEMA_VERSION:
                    raise ValueError(
                        "Inspect the v1 database or create a new v2 database for writes"
                    )
                yield connection
