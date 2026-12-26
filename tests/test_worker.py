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
