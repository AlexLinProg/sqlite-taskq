import logging
import time

log = logging.getLogger("taskq")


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
        handler = self.handlers.get(job.name)
        if handler is None:
            # no point to retry, nobody knows this task
            log.error("no handler for job %s (%s)", job.id, job.name)
            self.queue.fail(job, "no handler for " + job.name, retry=False)
            return True
        try:
            handler(job.payload)
        except Exception as e:
            log.exception("job %s (%s) failed", job.id, job.name)
            self.queue.fail(job, "%s: %s" % (type(e).__name__, e))
        else:
            self.queue.ack(job)
        return True

    def run(self):
        while True:
            if not self.run_one():
                time.sleep(self.poll_interval)
