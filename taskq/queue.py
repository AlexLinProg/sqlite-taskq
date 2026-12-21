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
    run_at REAL NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_pick ON jobs (status, priority DESC, run_at);
"""


class Queue:
    def __init__(self, path, clock=time.time):
        # clock can be replaced in tests, so we don't need sleep()
        self.clock = clock
        # autocommit, transactions are opened by hand where needed
        self.conn = sqlite3.connect(path, isolation_level=None)
        self.conn.executescript(SCHEMA)

    def put(self, name, payload=None, priority=0, delay=0, run_at=None):
        # bigger priority goes first
        now = self.clock()
        if run_at is None:
            run_at = now + delay
        cur = self.conn.execute(
            "INSERT INTO jobs (name, payload, priority, run_at, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (name, json.dumps(payload), priority, run_at, now),
        )
        return cur.lastrowid

    def get(self):
        # BEGIN IMMEDIATE so two workers can't take the same job
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            row = self.conn.execute(
                "SELECT id, name, payload FROM jobs "
                "WHERE status = 'ready' AND run_at <= ? "
                "ORDER BY priority DESC, run_at, id LIMIT 1",
                (self.clock(),),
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
