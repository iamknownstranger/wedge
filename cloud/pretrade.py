"""Inline paper risk controls for the book and PM hierarchy."""

from collections import defaultdict, deque
from dataclasses import dataclass
from decimal import Decimal
from enum import IntEnum
from json import loads

from src.wedge.scenario import BOOKS, BOT_REFERENCES

ZERO = Decimal(0)
HIERARCHY = {
    book: ("Wedge", desk, pm, book, strategy)
    for book, pm, strategy, desk in (*BOOKS, *BOT_REFERENCES)
}
PM_BY_BOOK = {book: row[2] for book, row in HIERARCHY.items()}


class Mode(IntEnum):
    NORMAL = 0
    REDUCE_ONLY = 1
    HALTED = 2


@dataclass(frozen=True)
class Limits:
    collar_bps: Decimal = Decimal(500)
    order_usd: Decimal = Decimal(250_000)
    net_usd: Decimal = Decimal(1_000_000)
    gross_usd: Decimal = Decimal(2_000_000)
    orders_per_minute: int = 30
    working_orders: int = 20

    @classmethod
    def parse(cls, options):
        # Decimal parsing avoids introducing binary rounding at risk boundaries.
        rules = cls(
            **{
                name: int(str(value))
                if name in {"orders_per_minute", "working_orders"}
                else Decimal(str(value))
                for name, value in options.items()
            }
        )
        if any(
            not Decimal(value).is_finite() or value <= 0
            for value in vars(rules).values()
        ):
            raise ValueError("Risk limits must be finite and positive.")
        if rules.orders_per_minute > 10_000:
            raise ValueError("Order rate limit exceeds the supported maximum.")
        return rules


class RiskGateway:
    def __init__(self, config=None):
        config = loads(config) if isinstance(config, str) else (config or {})
        valid = {"global", *PM_BY_BOOK, *PM_BY_BOOK.values()}
        if config.keys() - valid:
            raise ValueError("Unknown risk scope in WEDGE_RISK_LIMITS.")
        self.limits = {scope: Limits.parse(values) for scope, values in config.items()}
        self.modes = {}
        self.accepted = defaultdict(deque)

    def rules(self, scope):
        return self.limits.get(scope, Limits())

    def mode(self, book, symbol=None):
        return max(
            self.modes.get(scope, Mode.NORMAL)
            for scope in (
                "global",
                PM_BY_BOOK.get(book, book),
                book,
                f"symbol:{symbol}",
            )
        )

    def includes(self, scope, order):
        return scope in (
            "global",
            PM_BY_BOOK[order.book],
            order.book,
            f"symbol:{order.symbol}",
        )

    def set_mode(self, scope, mode):
        if scope not in {"global", *PM_BY_BOOK, *PM_BY_BOOK.values()} and not (
            scope.startswith(("symbol:", "venue:")) and scope.partition(":")[2]
        ):
            raise ValueError("Unknown kill switch scope.")
        self.modes[scope] = Mode(mode)

    def check(self, order, marks, positions, working, now, *, count=True):
        if order.book not in PM_BY_BOOK or order.side not in {-1, 1}:
            raise ValueError("Invalid book or side.")
        if not all(v.is_finite() and v > 0 for v in (order.limit, order.leaves)):
            raise ValueError(
                "Price and remaining quantity must be finite and positive."
            )
        mark = marks.get(order.symbol)
        if mark is None:
            raise ValueError("No live mark for risk checks.")
        mode = self.mode(order.book, order.symbol)
        if mode == Mode.HALTED:
            raise ValueError("Trading halted by kill switch.")

        # A working order can execute partly or in full. Reserve each side
        # independently so two opposing orders cannot mask each other's risk.
        pending = [o for o in working if o.order_id != order.order_id and o.leaves]
        if mode == Mode.REDUCE_ONLY:
            held = positions.get((order.book, order.symbol), (ZERO,))[0]
            same_side = sum(
                o.leaves
                for o in pending
                if (o.book, o.symbol, o.side) == (order.book, order.symbol, order.side)
            )
            if held * order.side >= 0 or same_side + order.leaves > abs(held):
                raise ValueError("Reduce-only permits only closing existing positions.")

        scopes = (order.book, PM_BY_BOOK[order.book], "global")
        for scope in scopes:
            rules = self.rules(scope)
            if abs(order.limit - mark) * 10_000 > rules.collar_bps * mark:
                raise ValueError(f"{scope} price collar exceeded.")
            if order.leaves * max(order.limit, mark) > rules.order_usd:
                raise ValueError(f"{scope} single-order notional exceeded.")

            def includes(book):
                return scope in ("global", PM_BY_BOOK[book], book)

            relevant = [o for o in pending if includes(o.book)]
            if len(relevant) >= rules.working_orders:
                raise ValueError(f"{scope} working-order cap reached.")
            times = self.accepted[scope]
            while times and times[0] <= now - 60_000_000:
                times.popleft()
            if count and len(times) >= rules.orders_per_minute:
                raise ValueError(
                    f"{scope} order rate limit reached. Retry after the window clears."
                )

            bounds = defaultdict(lambda: [ZERO, ZERO])
            for (book, symbol), (qty, *_) in positions.items():
                if includes(book) and qty:
                    bounds[book, symbol] = [qty, qty]
            for item in relevant:
                bounds[item.book, item.symbol][item.side > 0] += item.side * item.leaves
            base = bounds[order.book, order.symbol]

            def exposure():
                lower = upper = gross = ZERO
                for (_, symbol), (short, long) in bounds.items():
                    price = marks[symbol]
                    lower += short * price
                    upper += long * price
                    gross += max(abs(short), abs(long)) * price
                return max(abs(lower), abs(upper)), gross

            previous_net, previous_gross = exposure()
            base[order.side > 0] += order.side * order.leaves
            net, gross = exposure()
            if net > rules.net_usd and (mode != Mode.REDUCE_ONLY or net > previous_net):
                raise ValueError(f"{scope} projected net exposure exceeded.")
            if gross > rules.gross_usd and (
                mode != Mode.REDUCE_ONLY or gross > previous_gross
            ):
                raise ValueError(f"{scope} projected gross exposure exceeded.")
        if count:
            for scope in scopes:
                self.accepted[scope].append(now)
