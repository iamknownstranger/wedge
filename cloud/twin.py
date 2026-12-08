"""Virtual-time paper execution and reproducible replay branches."""

from collections import deque
from dataclasses import dataclass
from itertools import count
from random import Random

from cloud.desk import LiveDesk
from cloud.pretrade import Limits
from cloud.strategy import BotFloor
from src.wedge.replay import venue_books


@dataclass
class TapeClock:
    stamp: int = 0

    def __call__(self):
        return self.stamp


class Twin:
    def __init__(self, tape, *, bots=True):
        self.tape = tape
        self.clock = TapeClock()
        ids = count()
        self.desk = LiveDesk(
            clock=self.clock,
            wall=self.clock,
            identifier=lambda: f"{next(ids):032x}",
            random_jitter=Random(0).uniform,
        )
        self.floor = BotFloor() if bots else None
        self.index = -1
        self.equity = deque(maxlen=360)

    def advance(self, target):
        frames = self.tape["frames"]
        if not self.index <= target < len(frames):
            raise ValueError("Replay target must move forward within the tape")
        while self.index < target:
            self.index += 1
            frame = frames[self.index]
            stamp = frame["ts"] * 1000
            if self.clock.stamp:
                self.run_until(stamp)
            self.clock.stamp = stamp
            self.desk.synchronize(
                {
                    symbol: [
                        dict(venue, revision=frame["ts"])
                        for venue in venue_books(
                            frame, symbol, self.tape["interval_ms"]
                        )
                    ]
                    for symbol in frame["books"]
                }
            )
            if self.floor:
                self.floor.tick(self.desk)
            self.equity.append(
                {
                    row["book"]: row["realized"] + row["unrealized"]
                    for row in self.desk.risk()[1]
                }
            )

    def run_until(self, stamp):
        # Keep children in chronological order against the most recent observed book.
        # Only delayed arrivals are drained here. Market ticks drive algo decisions.
        while True:
            deadlines = [
                child.due
                for children in self.desk.active.values()
                for child in children
                if child.status == "In flight" and self.clock.stamp < child.due < stamp
            ]
            if not deadlines:
                return
            self.clock.stamp = min(deadlines)
            for parent, children in tuple(self.desk.active.items()):
                order = self.desk.orders[parent]
                if order.leaves:
                    self.desk.match_arrivals(order, children, self.clock.stamp)

    def branch(self, index, scope, overrides):
        # Deterministically reconstruct the prefix, then apply the changed policy.
        # Cloud branches avoid persisting a second store or copying venue tapes.
        branch = Twin(self.tape, bots=self.floor is not None)
        branch.advance(index)
        branch.desk.gateway.limits[scope] = Limits.parse(overrides)
        return branch
