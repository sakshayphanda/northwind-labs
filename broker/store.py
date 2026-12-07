"""SQLite persistence for the broker's clock and record history."""

import json
import sqlite3
from contextlib import contextmanager

from .simulation import Broker

RECORD_TABLES = ("jobs", "nodes")


class Store:
    def __init__(self, path, initial):
        self.path = path
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS broker (id INTEGER PRIMARY KEY, state TEXT NOT NULL)")
            for table in RECORD_TABLES:
                db.execute(f"CREATE TABLE IF NOT EXISTS {table} (id INTEGER PRIMARY KEY, state TEXT NOT NULL)")
            row = db.execute("SELECT state FROM broker WHERE id = 1").fetchone()
            if row is None:
                self.save(db, initial.snapshot(), {}, {})
            else:
                state = json.loads(row[0])
                if "jobs" in state:  # Original databases stored all records in the broker row.
                    self.save(db, state, {}, {})

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=15)
        try:
            with db:
                yield db
        finally:
            db.close()

    @contextmanager
    def broker(self, write=False):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            state, = db.execute("SELECT state FROM broker WHERE id = 1").fetchone()
            metadata = json.loads(state)
            records = {
                table: [json.loads(row[0]) for row in db.execute(f"SELECT state FROM {table} ORDER BY id")]
                for table in RECORD_TABLES
            }
            broker = Broker.restore({**metadata, **records})
            yield broker
            if write:
                self.save(db, broker.snapshot(), metadata, records)

    @staticmethod
    def save(db, snapshot, metadata, records):
        for table in RECORD_TABLES:
            existing = {record["id"]: record for record in records.get(table, [])}
            changed = [(record["id"], json.dumps(record)) for record in snapshot[table]
                       if existing.get(record["id"]) != record]
            if changed:
                db.executemany(
                    f"INSERT INTO {table} (id, state) VALUES (?, ?) "
                    "ON CONFLICT(id) DO UPDATE SET state = excluded.state",
                    changed,
                )
        updated_metadata = {key: value for key, value in snapshot.items() if key not in RECORD_TABLES}
        if metadata != updated_metadata:
            db.execute(
                "INSERT INTO broker (id, state) VALUES (1, ?) "
                "ON CONFLICT(id) DO UPDATE SET state = excluded.state",
                (json.dumps(updated_metadata),),
            )
