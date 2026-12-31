# taskq

Small task queue on top of SQLite. No Redis, no broker, no extra packages, only Python and one db file.

I made it for small bots and scripts. Usually you need "send this later" or "try again if the API is down",
and setting up Celery or RQ for that is too much.

## What it does

- priorities: bigger number goes first
- delayed jobs: `delay=60` or `run_at=<timestamp>`
- retries with growing pause (5s, 10s, 20s ...), after `max_attempts` the job is marked as failed
- if a worker dies in the middle of a job, the job comes back to the queue after `lease` seconds
- several named queues in one db file
- works from many threads and processes (SQLite WAL + `BEGIN IMMEDIATE`)
- simple worker with a decorator

## Install

Python 3.9+, no dependencies. Clone the repo and run `pip install .`, or just copy the `taskq` folder
into your project.

## Quick start

```python
from taskq import Queue, Worker

q = Queue("jobs.db")
worker = Worker(q)


@worker.task()
def send_email(payload):
    print("sending to", payload["to"])


q.put("send_email", {"to": "bob@example.com"})
q.put("send_email", {"to": "alice@example.com"}, delay=60)   # in a minute
q.put("send_email", {"to": "boss@example.com"}, priority=10)  # goes first

worker.run()  # Ctrl+C to stop
```

`worker.run(burst=True)` runs everything that is ready and returns. Handy for cron.

If the task raises an exception, the job goes back to the queue with a pause. Payload must be JSON
(dict, list, str, numbers).

## Without worker

You can take jobs by hand, for example inside your own loop:

```python
job = q.get()  # Job or None
if job:
    try:
        do_something(job.payload)
        q.ack(job)
    except Exception as e:
        q.fail(job, str(e))  # retry later
        # q.fail(job, str(e), retry=False) to give up at once
```

`ack` and `fail` return `False` if the job is not yours anymore (the lease expired and someone else took it).

## Settings

```python
Queue(
    "jobs.db",
    name="default",    # queue name, several queues can share one file
    lease=300,         # seconds a worker can hold a job
    backoff=5,         # first retry pause, then x2 each time
    max_backoff=3600,  # pause limit
)
```

Per job: `q.put(name, payload, priority=0, delay=0, run_at=None, max_attempts=3)`.

## Other stuff

- `q.stats()` - `{'ready': 2, 'running': 1, 'done': 10, 'failed': 0}`
- `len(q)` - how many jobs are waiting
- `q.retry_failed()` - put failed jobs back, for example after you fixed a bug

## Examples

- `examples/simple.py` - a few jobs and a worker
- `examples/reminders.py` - fake bot with delayed reminders, sending fails sometimes and the queue retries

Run from the repo root: `PYTHONPATH=. python examples/simple.py`

## Tests

```
pip install -r requirements-dev.txt
pytest
```

Time in tests is fake (`clock=` param), so they don't sleep and run fast.

## What's next

- cleanup of old done jobs, for now they just stay in the table
- maybe a small CLI to look at the queue
