from taskq import Queue

from conftest import FakeClock


def test_put_and_get():
    q = Queue(":memory:")
    job_id = q.put("hello", {"n": 1})
    job = q.get()
    assert job.id == job_id
    assert job.name == "hello"
    assert job.payload == {"n": 1}


def test_get_empty():
    q = Queue(":memory:")
    assert q.get() is None


def test_job_is_taken_once():
    q = Queue(":memory:")
    q.put("a")
    assert q.get() is not None
    assert q.get() is None


def test_fifo():
    q = Queue(":memory:")
    q.put("first")
    q.put("second")
    assert q.get().name == "first"
    assert q.get().name == "second"


def test_priority():
    q = Queue(":memory:")
    q.put("low")
    q.put("high", priority=10)
    q.put("mid", priority=5)
    assert [q.get().name for _ in range(3)] == ["high", "mid", "low"]


def test_delay():
    clock = FakeClock()
    q = Queue(":memory:", clock=clock)
    q.put("later", delay=60)
    assert q.get() is None
    clock.now += 61
    assert q.get().name == "later"


def test_run_at():
    clock = FakeClock()
    q = Queue(":memory:", clock=clock)
    q.put("at", run_at=1500)
    clock.now = 1499
    assert q.get() is None
    clock.now = 1500
    assert q.get().name == "at"


def test_fail_retries_later():
    clock = FakeClock()
    q = Queue(":memory:", clock=clock)
    q.put("flaky")
    job = q.get()
    q.fail(job, "boom", retry_in=10)
    assert q.get() is None
    clock.now += 10
    assert q.get().id == job.id


def test_fail_gives_up():
    clock = FakeClock()
    q = Queue(":memory:", clock=clock)
    q.put("bad", max_attempts=2)
    for _ in range(2):
        job = q.get()
        q.fail(job, "boom", retry_in=0)
    assert q.get() is None
    status = q.conn.execute("SELECT status FROM jobs").fetchone()[0]
    assert status == "failed"


def test_backoff_grows():
    clock = FakeClock()
    q = Queue(":memory:", backoff=10, clock=clock)
    q.put("flaky", max_attempts=5)
    waits = []
    for _ in range(3):
        job = q.get()
        q.fail(job, "boom")
        run_at = q.conn.execute("SELECT run_at FROM jobs").fetchone()[0]
        waits.append(run_at - clock.now)
        clock.now = run_at
    assert waits == [10, 20, 40]


def test_backoff_has_limit():
    clock = FakeClock()
    q = Queue(":memory:", backoff=10, max_backoff=15, clock=clock)
    q.put("flaky", max_attempts=5)
    for _ in range(2):
        job = q.get()
        q.fail(job)
        clock.now = q.conn.execute("SELECT run_at FROM jobs").fetchone()[0]
    assert clock.now == 1000 + 10 + 15


def test_stuck_job_comes_back():
    clock = FakeClock()
    q = Queue(":memory:", lease=30, clock=clock)
    q.put("slow")
    job = q.get()
    clock.now += 10
    assert q.get() is None
    clock.now += 21
    again = q.get()
    assert again.id == job.id


def test_stuck_job_fails_after_max_attempts():
    clock = FakeClock()
    q = Queue(":memory:", lease=30, clock=clock)
    q.put("slow", max_attempts=1)
    q.get()
    clock.now += 31
    assert q.get() is None
    row = q.conn.execute("SELECT status, last_error FROM jobs").fetchone()
    assert row == ("failed", "lease expired")


def test_ack_after_lease_lost():
    clock = FakeClock()
    q = Queue(":memory:", lease=30, clock=clock)
    q.put("slow")
    first = q.get()
    clock.now += 31
    second = q.get()
    assert q.ack(first) is False
    assert q.ack(second) is True


def test_fail_after_lease_lost():
    clock = FakeClock()
    q = Queue(":memory:", lease=30, clock=clock)
    q.put("slow")
    first = q.get()
    clock.now += 31
    second = q.get()
    assert q.fail(first, "late") is False
    assert q.ack(second) is True


def test_named_queues(tmp_path):
    db = str(tmp_path / "jobs.db")
    emails = Queue(db, name="emails")
    reports = Queue(db, name="reports")
    emails.put("send")
    reports.put("build")
    assert reports.get().name == "build"
    assert reports.get() is None
    assert emails.get().name == "send"


def test_stats():
    q = Queue(":memory:")
    for _ in range(3):
        q.put("x")
    q.ack(q.get())
    q.get()
    assert q.stats() == {"ready": 1, "running": 1, "done": 1, "failed": 0}
    assert len(q) == 1


def test_finished_at_is_set():
    clock = FakeClock()
    q = Queue(":memory:", clock=clock)
    q.put("ok")
    q.ack(q.get())
    assert q.conn.execute("SELECT finished_at FROM jobs").fetchone()[0] == 1000


def test_retry_failed():
    q = Queue(":memory:")
    q.put("bad", max_attempts=1)
    q.fail(q.get(), "boom")
    assert q.get() is None
    assert q.retry_failed() == 1
    job = q.get()
    assert job.name == "bad"
    assert job.attempts == 1
