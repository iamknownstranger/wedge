"""Deterministic multi-venue L2 execution with FIX-style reports."""

from collections import defaultdict
from dataclasses import dataclass, replace
from decimal import ROUND_HALF_EVEN, Decimal
from enum import Enum

SCALE = Decimal("0.00000001")


class Route(str, Enum):
    COST = "cost"
    LATENCY = "latency"
    FEE = "fee"
    FILL = "fill"


@dataclass(frozen=True)
class Quote:
    venue: str
    side: int
    price: Decimal
    size: Decimal
    fee_bps: int | Decimal
    latency_us: int

    def effective(self) -> Decimal:
        return self.price * (1 + self.side * Decimal(self.fee_bps) / 10_000)


@dataclass(frozen=True)
class Order:
    order_id: str
    book: str
    symbol: str
    side: int
    quantity: Decimal
    limit: Decimal
    route: Route
    filled: Decimal = Decimal(0)
    status: str = "0"
    cl_ord_id: str = ""
    tif: str = "GTC"
    venue: str | None = None

    @property
    def leaves(self) -> Decimal:
        return self.quantity - self.filled if self.status in {"0", "1"} else Decimal(0)


@dataclass(frozen=True)
class Report:
    exec_id: str
    order: Order
    exec_type: str
    event_ts: int
    quote: Quote | None = None
    last_qty: Decimal = Decimal(0)
    orig_cl_ord_id: str = ""
    child_id: str = ""
    liquidity: str = ""
    reason: str = ""

    @property
    def fee(self) -> Decimal:
        if self.quote is None:
            return Decimal(0)
        return self.quote.price * self.last_qty * self.quote.fee_bps / 10_000

    @property
    def accounting_price(self) -> Decimal:
        if self.quote is None:
            raise ValueError("Execution has no trade price")
        return self.quote.effective().quantize(SCALE, rounding=ROUND_HALF_EVEN)


class Router:
    def __init__(self) -> None:
        self.orders: dict[str, Order] = {}
        self.commands: set[str] = set()
        self.quotes: dict[str, list[Quote]] = {}
        self.sequence = 0

    def update(self, symbol: str, quotes: list[Quote]) -> None:
        self.quotes[symbol] = list(quotes)

    def _accept(self, command: str) -> None:
        if command in self.commands:
            raise ValueError(f"Duplicate ClOrdID {command}")
        self.commands.add(command)

    def _report(self, order: Order, exec_type: str, ts: int, **fields) -> Report:
        self.sequence += 1
        self.orders[order.order_id] = order
        return Report(
            f"{order.order_id}-{self.sequence:012d}", order, exec_type, ts, **fields
        )

    def submit(self, order: Order, ts: int) -> list[Report]:
        if (
            order.side not in (-1, 1)
            or order.quantity <= 0
            or order.limit <= 0
            or order.tif not in {"GTC", "IOC"}
            or order.order_id in self.orders
        ):
            raise ValueError("Invalid new order")
        self._accept(order.order_id)
        order = replace(order, cl_ord_id=order.order_id, filled=Decimal(0), status="0")
        return [self._report(order, "0", ts), *self.match(order.order_id, ts)]

    def amend(
        self, order_id: str, command: str, quantity: Decimal, limit: Decimal, ts: int
    ) -> list[Report]:
        prior = self.orders[order_id]
        if not prior.leaves or quantity <= prior.filled or limit <= 0:
            raise ValueError(
                "Replace requires a working order, valid price and positive leaves"
            )
        self._accept(command)
        order = replace(prior, quantity=quantity, limit=limit, cl_ord_id=command)
        return [
            self._report(order, "5", ts, orig_cl_ord_id=prior.cl_ord_id),
            *self.match(order_id, ts),
        ]

    def cancel(self, order_id: str, command: str, ts: int) -> Report:
        prior = self.orders[order_id]
        if not prior.leaves:
            raise ValueError("Cancel requires a working order")
        self._accept(command)
        order = replace(prior, status="4", cl_ord_id=command)
        return self._report(order, "4", ts, orig_cl_ord_id=prior.cl_ord_id)

    def match(self, order_id: str, ts: int) -> list[Report]:
        order = self.orders[order_id]
        quotes = self.quotes.get(order.symbol, [])
        eligible = [
            (index, quote)
            for index, quote in enumerate(quotes)
            if quote.side == order.side
            and quote.size > 0
            and (quote.price - order.limit) * order.side <= 0
        ]
        venue_depth = defaultdict(Decimal)
        if order.route == Route.FILL:
            for _, quote in eligible:
                venue_depth[quote.venue] += quote.size

        def priority(level: tuple[int, Quote]) -> tuple:
            index, quote = level
            cost = quote.effective() * order.side
            primary = {
                Route.COST: cost,
                Route.LATENCY: quote.latency_us,
                Route.FEE: quote.fee_bps,
                Route.FILL: -venue_depth.get(quote.venue, Decimal(0)),
            }
            return primary[order.route], cost, quote.latency_us, quote.venue, index

        reports = []
        for index, quote in sorted(eligible, key=priority):
            qty = min(order.leaves, quote.size)
            if not qty:
                break
            filled = order.filled + qty
            order = replace(
                order, filled=filled, status="2" if filled == order.quantity else "1"
            )
            quotes[index] = replace(quote, size=quote.size - qty)
            reports.append(self._report(order, "F", ts, quote=quote, last_qty=qty))
        if order.tif == "IOC" and order.leaves:
            reports.append(self._report(replace(order, status="4"), "4", ts))
        return reports
