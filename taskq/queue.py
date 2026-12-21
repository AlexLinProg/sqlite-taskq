import json
import sqlite3
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    payload TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'ready',
    created_at REAL NOT NULL
);
"""


class Queue:
    def __init__(self, path):
        # autocommit, transactions are opened by hand where needed
        self.conn = sqlite3.connect(path, isolation_level=None)
        self.conn.executescript(SCHEMA)

    def put(self, name, payload=None, priority=0):
        # bigger priority goes first
        cur = self.conn.execute(
            "INSERT INTO jobs (name, payload, priority, created_at) "
            "VALUES (?, ?, ?, ?)",
            (name, json.dumps(payload), priority, time.time()),
        )
        return cur.lastrowid

    def get(self):
        # BEGIN IMMEDIATE so two workers can't take the same job
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            row = self.conn.execute(
                "SELECT id, name, payload FROM jobs WHERE status = 'ready' "
                "ORDER BY priority DESC, id LIMIT 1"
            ).fetchone()
            if row is None:
                self.conn.execute("COMMIT")
                return None
            self.conn.execute(
                "UPDATE jobs SET status = 'running' WHERE id = ?", (row[0],)
            )
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        return {"id": row[0], "name": row[1], "payload": json.loads(row[2])}

    def ack(self, job_id):
        self.conn.execute("UPDATE jobs SET status = 'done' WHERE id = ?", (job_id,))

    def close(self):
        self.conn.close()
