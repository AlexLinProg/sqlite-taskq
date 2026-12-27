import logging
import threading

log = logging.getLogger("taskq")


class Worker:
    def __init__(self, queue, poll_interval=1.0):
        self.queue = queue
        self.poll_interval = poll_interval
        self.handlers = {}
        self._stop = threading.Event()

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

    def run(self, burst=False):
        # burst=True: work until the queue is empty and return
        # (handy for cron scripts and tests)
        self._stop.clear()
        try:
            while not self._stop.is_set():
                if self.run_one():
                    continue
                if burst:
                    break
                self._stop.wait(self.poll_interval)
        except KeyboardInterrupt:
            log.info("stopped by Ctrl+C")

    def stop(self):
        # can be called from another thread or from a task
        self._stop.set()
