import json
import sqlite3
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'ready',
    created_at REAL NOT NULL
);
"""


class Queue:
    def __init__(self, path):
        self.conn = sqlite3.connect(path)
        self.conn.executescript(SCHEMA)

    def put(self, name, payload=None):
        cur = self.conn.execute(
            "INSERT INTO jobs (name, payload, created_at) VALUES (?, ?, ?)",
            (name, json.dumps(payload), time.time()),
        )
        self.conn.commit()
        return cur.lastrowid

    def close(self):
        self.conn.close()
