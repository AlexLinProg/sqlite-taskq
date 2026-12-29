# Put a few jobs and run them all.
# python examples/simple.py
import logging

from taskq import Queue, Worker

logging.basicConfig(level=logging.INFO)

q = Queue("simple.db")
worker = Worker(q)


@worker.task()
def greet(payload):
    print("hello,", payload["name"])


@worker.task()
def add(payload):
    print(payload["a"], "+", payload["b"], "=", payload["a"] + payload["b"])


q.put("greet", {"name": "Alex"})
q.put("add", {"a": 2, "b": 3})
q.put("greet", {"name": "first, because priority"}, priority=10)

worker.run(burst=True)
print(q.stats())
