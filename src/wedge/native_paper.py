"""Transactional adapter from the shared paper OMS to the native Kafka journal."""

from dataclasses import replace
from decimal import Decimal
from time import time_ns

from cloud.algo import Algo, Execution
from cloud.desk import MAX_ORDERS, LiveDesk
from cloud.strategy import BotFloor

from .router import Order, Quote, Report, Route
from .scenario import apply_fill


def execution_spec(data):
    return Execution(
        Algo(data.get("algo", "Direct")),
        int(data.get("duration", 60)),
        int(data.get("interval", 5)),
        Decimal(str(data.get("participation", "0.1"))),
        Decimal(str(data.get("display", "0.001"))),
    )


class NativePaper:
    def __init__(self, gateway, *, bots=True):
        self.state = LiveDesk()
        self.state.gateway = gateway
        self.floor = BotFloor() if bots else None
        self.published = 0

    def prune(self):
        if len(self.state.orders) < MAX_ORDERS - 16:
            return
        finished = [o for o in self.state.orders.values() if not o.leaves]
        for order in finished[:32]:
            self.state.orders.pop(order.order_id, None)
            self.state.plans.pop(order.order_id, None)
            self.state.arrival_marks.pop(order.order_id, None)

    def snapshot(self, market, *, bots=False):
        now = time_ns()
        markets = {}
        for symbol in market.symbols:
            rows = market.snapshot(symbol, now)
            for row in rows:
                key = symbol, row["venue"]
                if tick := market.books.get(key):
                    row.update(
                        revision=tick["received_ns"],
                        connection=tick["event_id"].split(":", 1)[0],
                    )
                    if key in market.trade_tapes:
                        row.update(market.trade_tapes[key].snapshot())
            markets[symbol] = rows
        self.prune()
        self.state.synchronize(markets)
        if bots and self.floor:
            self.floor.tick(self.state)

    def restore(self, row):
        if row.get("event_type") == "risk_mode":
            return
        qty = Decimal(row["32"])
        side = 1 if row["54"] == 1 else -1
        order = Order(
            row["37"],
            row["1"],
            row["55"],
            side,
            Decimal(row["38"]),
            Decimal(row["44"]),
            Route(row["policy"]),
            filled=Decimal(row["14"]),
            status=row["39"],
            cl_ord_id=row["11"],
            tif=row.get("tif", {"1": "GTC", "3": "IOC"}.get(row["59"], "IOC")),
        )
        if row["150"] == "F" and qty:
            raw_price = Decimal(row["31"])
            fee_bps = (
                Decimal(str(row["fee_bps"]))
                if row.get("fee_bps") is not None
                else (Decimal(row["fee"]) / (raw_price * qty) * 10_000)
            )
            quote = Quote(row["30"], side, raw_price, qty, fee_bps, 0)
            key = order.book, order.symbol
            report = Report(row["17"], order, "F", row["event_ts"], quote, qty)
            self.state.positions[key] = apply_fill(self.state.positions[key], report)
            self.state.inventory[order.book, order.symbol, quote.venue] += side * qty
            self.state.notional[quote.venue] += qty * raw_price
        if order.order_id in self.state.orders or order.leaves:
            self.state.orders[order.order_id] = order

    def close_recovered(self):
        for order in tuple(self.state.orders.values()):
            if order.leaves:
                self.state.cancel(order.order_id, "Working order canceled on recovery")

    def drain(self, last_sequence):
        start = self.state.report_count - self.published
        reports = tuple(self.state.reports)[-start:] if start else ()
        self.published = self.state.report_count
        return [
            replace(report, exec_id=f"{report.order.order_id}-{last_sequence + n:012d}")
            for n, report in enumerate(reports, 1)
        ]
