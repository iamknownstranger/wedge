"""Bounded reference bots, driven by the same sampled clock in live and replay."""

from collections import Counter
from decimal import Decimal
from statistics import mean, stdev

from cloud.algo import Algo, Execution
from src.wedge.instruments import LIVE_INSTRUMENTS
from src.wedge.router import Order, Route

BOT_BOOKS = ("stat_arb", "mm_passive", "exec_rebal")
ZERO = Decimal(0)


class BotFloor:
    def __init__(self):
        self.enabled = dict.fromkeys(BOT_BOOKS, True)
        self.next_at = {}
        self.runs = Counter()
        self.rejected = Counter()

    def submit(
        self,
        desk,
        book,
        symbol,
        side,
        qty,
        price,
        *,
        tif="IOC",
        venue=None,
        execution=Execution(),
    ):
        order = Order(
            desk.identifier(),
            book,
            symbol,
            side,
            qty,
            price,
            Route.COST,
            tif=tif,
            venue=venue,
        )
        try:
            desk.submit(order, execution)
        except ValueError:
            self.rejected[book] += 1

    def tick(self, desk):
        symbol = next((s for s in ("BTC-USD", "ETH-USD") if desk.live.get(s)), None)
        if symbol is None:
            return
        now = desk.clock()
        tick = LIVE_INSTRUMENTS[symbol].price_step
        mark = desk.marks[symbol]
        qty = Decimal("0.001") if symbol == "BTC-USD" else Decimal("0.01")
        rows = list(desk.live[symbol].values())
        for book in BOT_BOOKS:
            if not self.enabled[book] or now < self.next_at.get(book, 0):
                continue
            self.next_at[book] = (
                now
                + {"stat_arb": 10, "mm_passive": 20, "exec_rebal": 60}[book] * 1_000_000
            )
            orders = [o for o in desk.orders.values() if o.book == book]
            completed = [o for o in orders if not o.leaves]
            for order in completed[:-12]:
                desk.orders.pop(order.order_id)
                desk.plans.pop(order.order_id, None)
                desk.arrival_marks.pop(order.order_id, None)
            working = [o for o in orders if o.leaves]
            if book == "mm_passive":
                for order in working:
                    desk.cancel(order.order_id, "Market maker requote")
                half_spread = max(tick, mark * Decimal("0.00015"))
                bid = min(Decimal(str(row["bid"])) for row in rows)
                ask = max(Decimal(str(row["ask"])) for row in rows)
                held = desk.positions.get((book, symbol), (ZERO,))[0]
                skew = max(Decimal(-1), min(Decimal(1), held / (4 * qty))) * half_spread
                self.submit(
                    desk,
                    book,
                    symbol,
                    1,
                    qty,
                    min(bid, mark - half_spread - skew),
                    tif="POST_ONLY",
                )
                self.submit(
                    desk,
                    book,
                    symbol,
                    -1,
                    qty,
                    max(ask, mark + half_spread - skew),
                    tif="POST_ONLY",
                )
            elif book == "exec_rebal" and not working:
                side = 1 if self.runs[book] % 2 == 0 else -1
                self.submit(
                    desk,
                    book,
                    symbol,
                    side,
                    qty * 3,
                    mark * (1 + side * Decimal("0.003")),
                    execution=Execution(Algo.TWAP, duration=30, interval=10),
                )
            elif book == "stat_arb" and not working and len(rows) >= 2:
                buy, sell = min(
                    ((a, b) for a in rows for b in rows if a["venue"] != b["venue"]),
                    key=lambda pair: self.edge(desk, *pair),
                )
                if self.edge(desk, buy, sell) >= 0:
                    continue
                size = min(
                    qty,
                    Decimal(str(buy["asks"][0]["qty"])),
                    Decimal(str(sell["bids"][0]["qty"])),
                )
                self.submit(
                    desk,
                    book,
                    symbol,
                    1,
                    size,
                    Decimal(str(buy["ask"])),
                    venue=buy["venue"],
                )
                self.submit(
                    desk,
                    book,
                    symbol,
                    -1,
                    size,
                    Decimal(str(sell["bid"])),
                    venue=sell["venue"],
                )
            self.runs[book] += 1

    @staticmethod
    def edge(desk, buy, sell):
        return Decimal(str(buy["ask"])) * (1 + desk.fee(buy, False) / 10_000) - (
            Decimal(str(sell["bid"])) * (1 - desk.fee(sell, False) / 10_000)
        )


def performance(desk, equity):
    """Per-book TCA and unannualized sample Sharpe on equally spaced equity changes."""
    rows = []
    for book in BOT_BOOKS:
        fills = [f for f in desk.tca if f["book"] == book]
        values = [value.get(book, ZERO) for value in equity]
        deltas = [float(b - a) for a, b in zip(values, values[1:])]
        deviation = stdev(deltas) if len(deltas) > 1 else 0
        rows.append(
            {
                "Book": book,
                "Fills sampled": len(fills),
                "Fees · USD": str(sum((f["fee"] for f in fills), ZERO)),
                "Implementation shortfall · USD": str(
                    sum((f["shortfall_usd"] for f in fills), ZERO)
                ),
                "P&L · USD": str(values[-1]) if values else "0",
                "Sample Sharpe": round(mean(deltas) / deviation, 4)
                if deviation
                else None,
            }
        )
    return rows
