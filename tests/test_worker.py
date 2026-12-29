from taskq import Queue, Worker


def test_worker_runs_task():
    q = Queue(":memory:")
    w = Worker(q)
    seen = []

    @w.task()
    def hello(payload):
        seen.append(payload)

    q.put("hello", {"n": 1})
    assert w.run_one() is True
    assert seen == [{"n": 1}]
    assert w.run_one() is False


def test_task_with_custom_name():
    q = Queue(":memory:")
    w = Worker(q)
    seen = []

    @w.task("send_email")
    def send(payload):
        seen.append(payload["to"])

    q.put("send_email", {"to": "bob@example.com"})
    w.run_one()
    assert seen == ["bob@example.com"]


def status(q):
    return q.conn.execute("SELECT status, last_error FROM jobs").fetchone()


def test_task_error_goes_to_retry():
    q = Queue(":memory:")
    w = Worker(q)

    @w.task()
    def broken(payload):
        raise ValueError("bad input")

    q.put("broken")
    w.run_one()
    assert status(q) == ("ready", "ValueError: bad input")


def test_unknown_task_fails_at_once():
    q = Queue(":memory:")
    w = Worker(q)
    q.put("nobody_knows_me", max_attempts=5)
    w.run_one()
    assert status(q) == ("failed", "no handler for nobody_knows_me")


def test_burst_runs_all_and_returns():
    q = Queue(":memory:")
    w = Worker(q)
    seen = []

    @w.task()
    def add(payload):
        seen.append(payload)

    for i in range(5):
        q.put("add", i)
    w.run(burst=True)
    assert seen == [0, 1, 2, 3, 4]


def test_stop_from_task():
    q = Queue(":memory:")
    w = Worker(q, poll_interval=0.01)
    seen = []

    @w.task()
    def add(payload):
        seen.append(payload)
        if payload == 2:
            w.stop()

    for i in range(5):
        q.put("add", i)
    w.run()
    assert seen == [0, 1, 2]


def test_threads_take_each_job_once(tmp_path):
    import threading

    db = str(tmp_path / "jobs.db")
    q = Queue(db)
    for i in range(200):
        q.put("add", i)

    seen = []
    lock = threading.Lock()

    def run():
        # each thread has its own connection, like separate processes
        w = Worker(Queue(db))

        @w.task()
        def add(payload):
            with lock:
                seen.append(payload)

        w.run(burst=True)

    threads = [threading.Thread(target=run) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert sorted(seen) == list(range(200))


def test_shared_queue_between_threads():
    import threading

    q = Queue(":memory:")
    for i in range(100):
        q.put("add", i)
    seen = []
    w = Worker(q)

    @w.task()
    def add(payload):
        seen.append(payload)

    threads = [
        threading.Thread(target=w.run, kwargs={"burst": True}) for _ in range(4)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert sorted(seen) == list(range(100))
