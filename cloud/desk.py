"""Session-isolated live paper execution and multi-book risk."""

from collections import defaultdict
from dataclasses import replace
from decimal import ROUND_DOWN, Decimal
from time import time_ns
from uuid import uuid4

from src.wedge.replay import midpoint, route_summary
from src.wedge.router import SCALE, Quote, Route, Router
from src.wedge.scenario import apply_fill, mark_positions

MAX_ORDERS = 120
MAX_REPORTS = 6_000
ZERO = Decimal(0)


class LiveDesk:
    def __init__(self):
        self.router = Router()
        self.books = {}
        self.live = {}
        self.marks = {}
        self.positions = defaultdict(lambda: (ZERO, ZERO, ZERO))
        self.reports = []
        self.report_count = 0

    def synchronize(self, markets):
        changed = set()
        self.live.clear()
        for symbol, rows in markets.items():
            active = self.live[symbol] = {
                row["venue"]: row for row in rows if row["live"]
            }
            mark = midpoint(list(active.values()))
            if mark is not None:
                self.marks[symbol] = mark
            for venue, row in active.items():
                key = symbol, venue
                version, last_size, remaining = self.books.get(key, (0, {}, {}))
                if version == row["revision"]:
                    continue
                sizes = {
                    (side, Decimal(str(item["price"]))): Decimal(
                        str(item["qty"])
                    ).quantize(SCALE, rounding=ROUND_DOWN)
                    for side, name in ((-1, "bids"), (1, "asks"))
                    for item in row[name]
                }
                available = {
                    level: max(
                        ZERO,
                        remaining.get(level, ZERO) + size - last_size.get(level, ZERO),
                    )
                    for level, size in sizes.items()
                }
                self.books[key] = row["revision"], sizes, available
                changed.add(symbol)
        for order in tuple(self.router.orders.values()):
            if order.leaves and order.symbol in changed:
                self.match(order, lambda ts: self.router.match(order.order_id, ts))

    def quotes(self, order):
        return [
            Quote(
                venue,
                side,
                price,
                qty,
                Decimal(str(row["fee_bps"])),
                round((row["rtt_ms"] or 0) * 1000),
            )
            for venue, row in self.live.get(order.symbol, {}).items()
            if order.route != Route.LATENCY or row["rtt_ms"] is not None
            for (side, price), qty in self.books[order.symbol, venue][2].items()
            if qty > 0
        ]

    def preview(self, order):
        quotes = self.quotes(order)
        all_quotes = self.quotes(replace(order, route=Route.COST))
        alternatives = {"Selected route": (order, quotes)}
        for venue, row in self.live.get(order.symbol, {}).items():
            alternatives[row["name"]] = (
                replace(order, route=Route.COST),
                [quote for quote in all_quotes if quote.venue == venue],
            )
        results = {}
        for name, (request, available) in alternatives.items():
            router = Router()
            router.update(order.symbol, available)
            results[name] = route_summary(router.submit(replace(request, tif="IOC"), 0))
        return results

    def match(self, order, operation):
        self.router.update(order.symbol, self.quotes(order))
        reports = operation(time_ns() // 1000)
        self.record(reports)
        return reports

    def record(self, reports):
        self.report_count += len(reports)
        self.reports.extend(reports)
        del self.reports[:-MAX_REPORTS]
        for report in reports:
            quote = report.quote
            if quote is None:
                continue
            key = report.order.book, report.order.symbol
            self.positions[key] = apply_fill(self.positions[key], report)
            remaining = self.books[report.order.symbol, quote.venue][2]
            remaining[quote.side, quote.price] -= report.last_qty

    def submit(self, order):
        if order.order_id in self.router.orders:
            return self.router.orders[order.order_id]
        if len(self.router.orders) >= MAX_ORDERS or not self.quotes(order):
            raise ValueError("Order limit reached or no eligible live depth.")
        return self.match(order, lambda ts: self.router.submit(order, ts))[-1].order

    def amend(self, order_id, quantity, limit):
        order = self.router.orders[order_id]
        self.match(
            order,
            lambda ts: self.router.amend(order_id, uuid4().hex, quantity, limit, ts),
        )

    def cancel(self, order_id):
        self.record([self.router.cancel(order_id, uuid4().hex, time_ns() // 1000)])

    def risk(self):
        positions = []
        books = defaultdict(
            lambda: dict(realized=ZERO, unrealized=ZERO, net=ZERO, gross=ZERO)
        )
        for (book, symbol), (qty, realized, unrealized) in sorted(
            mark_positions(self.positions, self.marks).items()
        ):
            net = qty * self.marks[symbol]
            risk = dict(
                realized=realized, unrealized=unrealized, net=net, gross=abs(net)
            )
            positions.append(
                dict(
                    book=book,
                    symbol=symbol,
                    quantity=qty,
                    mark=self.marks[symbol],
                    mark_status="Live" if self.live.get(symbol) else "Last available",
                    **risk,
                )
            )
            for field, value in risk.items():
                books[book][field] += value
        return positions, [
            dict(book=book, **row) for book, row in sorted(books.items())
        ]
