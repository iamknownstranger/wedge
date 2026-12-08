"""Bounded public trade prints and per-second volume for paper execution."""

from collections import OrderedDict, deque
from decimal import Decimal
from uuid import uuid4


class TradeTape:
    def __init__(self):
        self.generation = uuid4().hex
        self.trades = deque(maxlen=256)
        self.keys = OrderedDict()
        self.sequence = 0
        self.total = Decimal(0)
        self.profile = {}

    def record(self, trade_id, stamp, side, price, qty, now):
        if (
            trade_id in self.keys
            or side not in {-1, 1}
            or not stamp
            or not now - 60_000_000 <= stamp <= now + 1_000_000
            or not all(value.is_finite() and value > 0 for value in (price, qty))
        ):
            return
        self.keys[trade_id] = None
        if len(self.keys) > 4096:
            self.keys.popitem(last=False)
        self.sequence += 1
        self.trades.append((self.sequence, stamp, side, price, qty))
        self.total += qty
        second = stamp // 1_000_000
        self.profile[second] = self.profile.get(second, Decimal(0)) + qty
        cutoff = now // 1_000_000 - 59
        for expired in tuple(self.profile):
            if expired < cutoff:
                del self.profile[expired]

    def snapshot(self):
        return {
            "trade_feed": True,
            "trade_generation": self.generation,
            "trades": tuple(self.trades),
            "trade_volume": self.total,
            "volume_profile": dict(self.profile),
        }
