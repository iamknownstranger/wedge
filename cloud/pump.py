"""Drive live paper execution independently of browser render cadence."""

import logging
from threading import Event, Thread
from time import monotonic

LOG = logging.getLogger(__name__)


class ExecutionPump:
    """Run only while orders are working and the viewer renews the lease."""

    def __init__(self, desk, source):
        self.desk = desk
        self.source = source
        self.lease = 0.0
        self.wake = Event()
        self.thread = None

    def renew(self):
        self.lease = monotonic() + 10
        if any(o.leaves for o in self.desk.orders.values()) and self.thread is None:
            self.thread = Thread(
                target=self.run, daemon=True, name="wedge-paper-execution"
            )
            self.thread.start()
        self.wake.set()

    def run(self):
        while True:
            try:
                with self.desk.lock:
                    symbols = {
                        order.symbol
                        for order in self.desk.orders.values()
                        if order.leaves
                    }
                    if monotonic() >= self.lease or not symbols:
                        self.thread = None
                        return
                    markets, _ = self.source.snapshot(symbols=symbols)
                    self.desk.synchronize(markets, partial=True)
                    delay = self.desk.next_delay()
                    self.wake.clear()
            except Exception:
                LOG.exception("Paper execution pump stopped")
                with self.desk.lock:
                    self.thread = None
                return
            self.wake.wait(delay)
