import time


class Worker:
    def __init__(self, queue, poll_interval=1.0):
        self.queue = queue
        self.poll_interval = poll_interval
        self.handlers = {}

    def task(self, name=None):
        # @worker.task() or @worker.task("send_email")
        def wrap(fn):
            self.handlers[name or fn.__name__] = fn
            return fn
        return wrap

    def run_one(self):
        # take one job and run it, False if the queue is empty
        job = self.queue.get()
        if job is None:
            return False
        self.handlers[job.name](job.payload)
        self.queue.ack(job)
        return True

    def run(self):
        while True:
            if not self.run_one():
                time.sleep(self.poll_interval)
