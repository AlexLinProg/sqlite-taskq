import functools
import json
import sqlite3
import threading
import time

from .job import Job

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    queue TEXT NOT NULL DEFAULT 'default',
    name TEXT NOT NULL,
    payload TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'ready',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    last_error TEXT,
    run_at REAL NOT NULL,
    locked_until REAL,
    finished_at REAL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_pick ON jobs (queue, status, priority DESC, run_at);
"""


def locked(fn):
    # one sqlite connection can't be used by two threads at the same time
    @functools.wraps(fn)
    def wrapper(self, *args, **kwargs):
        with self._lock:
            return fn(self, *args, **kwargs)
    return wrapper


class Queue:
    def __init__(self, path, name="default", lease=300, backoff=5,
                 max_backoff=3600, clock=time.time):
        # several queues can live in one db file, name tells them apart
        self.name = name
        # lease: how long a worker can hold a job before we think it died
        self.lease = lease
        self.backoff = backoff
        self.max_backoff = max_backoff
        # clock can be replaced in tests, so we don't need sleep()
        self.clock = clock
        # autocommit, transactions are opened by hand where needed
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(
            path, isolation_level=None, timeout=30, check_same_thread=False
        )
        # WAL lets readers work while a worker writes
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)

    @locked
    def put(self, name, payload=None, priority=0, delay=0, run_at=None,
            max_attempts=3):
        # bigger priority goes first
        now = self.clock()
        if run_at is None:
            run_at = now + delay
        cur = self.conn.execute(
            "INSERT INTO jobs (queue, name, payload, priority, max_attempts, "
            "run_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (self.name, name, json.dumps(payload), priority, max_attempts,
             run_at, now),
        )
        return cur.lastrowid

    @locked
    def get(self):
        # BEGIN IMMEDIATE so two workers can't take the same job
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            now = self.clock()
            self._release_stuck(now)
            row = self.conn.execute(
                "SELECT id, name, payload, priority, attempts, max_attempts, "
                "last_error FROM jobs "
                "WHERE queue = ? AND status = 'ready' AND run_at <= ? "
                "ORDER BY priority DESC, run_at, id LIMIT 1",
                (self.name, now),
            ).fetchone()
            if row is None:
                self.conn.execute("COMMIT")
                return None
            self.conn.execute(
                "UPDATE jobs SET status = 'running', attempts = attempts + 1, "
                "locked_until = ? WHERE id = ?",
                (now + self.lease, row[0]),
            )
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        return Job(
            id=row[0],
            name=row[1],
            payload=json.loads(row[2]),
            priority=row[3],
            attempts=row[4] + 1,
            max_attempts=row[5],
            last_error=row[6],
        )

    def _release_stuck(self, now):
        # worker took the job and never came back (crash, power off ...)
        self.conn.execute(
            "UPDATE jobs SET status = 'failed', last_error = 'lease expired', "
            "finished_at = locked_until WHERE queue = ? AND status = 'running' AND locked_until < ? "
            "AND attempts >= max_attempts",
            (self.name, now),
        )
        self.conn.execute(
            "UPDATE jobs SET status = 'ready', last_error = 'lease expired' "
            "WHERE queue = ? AND status = 'running' AND locked_until < ?",
            (self.name, now),
        )

    @locked
    def ack(self, job):
        # returns False if the job is not ours anymore (lease expired and
        # somebody else took it)
        cur = self.conn.execute(
            "UPDATE jobs SET status = 'done', locked_until = NULL, "
            "finished_at = ? WHERE id = ? AND status = 'running' AND attempts = ?",
            (self.clock(), job.id, job.attempts),
        )
        return cur.rowcount == 1

    @locked
    def fail(self, job, error=None, retry_in=None, retry=True):
        # put the job back, or give up after max_attempts
        now = self.clock()
        if not retry or job.attempts >= job.max_attempts:
            status, run_at, finished_at = "failed", None, now
        else:
            if retry_in is None:
                # 5s, 10s, 20s, 40s ... but not more than max_backoff
                retry_in = min(
                    self.backoff * 2 ** (job.attempts - 1), self.max_backoff
                )
            status, run_at, finished_at = "ready", now + retry_in, None
        cur = self.conn.execute(
            "UPDATE jobs SET status = ?, last_error = ?, "
            "run_at = COALESCE(?, run_at), locked_until = NULL, finished_at = ? "
            "WHERE id = ? AND status = 'running' AND attempts = ?",
            (status, error, run_at, finished_at, job.id, job.attempts),
        )
        return cur.rowcount == 1

    @locked
    def stats(self):
        # {'ready': 3, 'running': 1, 'done': 10, 'failed': 0}
        counts = {"ready": 0, "running": 0, "done": 0, "failed": 0}
        rows = self.conn.execute(
            "SELECT status, COUNT(*) FROM jobs WHERE queue = ? GROUP BY status",
            (self.name,),
        )
        for status, n in rows:
            counts[status] = n
        return counts

    @locked
    def retry_failed(self):
        # give failed jobs one more chance, e.g. after a bug fix
        cur = self.conn.execute(
            "UPDATE jobs SET status = 'ready', attempts = 0, run_at = ?, "
            "finished_at = NULL WHERE queue = ? AND status = 'failed'",
            (self.clock(), self.name),
        )
        return cur.rowcount

    def __len__(self):
        # jobs that are waiting, including delayed ones
        return self.stats()["ready"]

    @locked
    def close(self):
        self.conn.close()
