# Fake bot that sends reminders later.
# Sending sometimes fails (like a real network), the queue retries it.
# python examples/reminders.py
import random
import threading
import time

from taskq import Queue, Worker

q = Queue("reminders.db", name="reminders", backoff=1)
worker = Worker(q, poll_interval=0.2)


def send_message(chat_id, text):
    # here would be a call to Telegram or any other API
    if random.random() < 0.3:
        raise ConnectionError("network is down")
    print(time.strftime("%H:%M:%S"), "to chat", chat_id, ":", text)


@worker.task()
def remind(payload):
    send_message(payload["chat_id"], payload["text"])


q.put("remind", {"chat_id": 1, "text": "drink water"}, delay=1)
q.put("remind", {"chat_id": 2, "text": "standup in 5 min"}, delay=2)
q.put("remind", {"chat_id": 1, "text": "this one is urgent"}, priority=10)
q.put("remind", {"chat_id": 3, "text": "go home"}, delay=3, max_attempts=5)
print(time.strftime("%H:%M:%S"), "reminders planned")

t = threading.Thread(target=worker.run)
t.start()
# wait until nothing is left, then stop the worker
while True:
    stats = q.stats()
    if stats["ready"] == 0 and stats["running"] == 0:
        break
    time.sleep(0.5)
worker.stop()
t.join()
print(q.stats())
