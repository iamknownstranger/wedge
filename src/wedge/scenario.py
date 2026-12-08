"""Deterministic market tape and an independent exact-decimal position oracle."""

from collections import defaultdict
from decimal import Decimal

from .router import SCALE, Order, Quote, Route, Router

SYMBOLS = ("BTC-USD", "ETH-USD")
BOOKS = (
    ("macro", "pm-stone", "directional", "digital"),
    ("hedge", "pm-stone", "basis", "digital"),
    ("relative", "pm-park", "relative-value", "digital"),
)


BOT_REFERENCES = (
    ("stat_arb", "pm-stone", "Cross-venue spread", "digital"),
    ("mm_passive", "pm-stone", "Passive market making", "digital"),
    ("exec_rebal", "pm-park", "Scheduled rebalancing", "digital"),
)


def depth(mark: Decimal, tick: Decimal) -> list[Quote]:
    venues = (
        ("Aurora", 8, 180, 1, 2),
        ("Cobalt", 2, 620, 2, 3),
        ("Summit", 4, 310, 3, 4),
    )
    return [
        Quote(
            venue,
            side,
            mark + side * tick * (spread + level),
            Decimal(size + level),
            fee,
            latency,
        )
        for venue, fee, latency, spread, size in venues
        for side in (1, -1)
        for level in (0, 1)
    ]


def orders(router: Router, round_no: int, marks: dict, ts: int) -> list:
    reports = []
    for i, symbol in enumerate(SYMBOLS):
        mark = marks[symbol]
        prefix = f"{round_no:06d}-{i}"
        ask = mark + 5
        bid = mark - 5
        if round_no == 0:
            parent = f"{prefix}-long"
            reports.extend(
                router.submit(
                    Order(parent, "macro", symbol, 1, Decimal(9), mark, Route.COST), ts
                )
            )
            reports.extend(router.amend(parent, parent + "-r", Decimal(35), ask, ts))
            if router.orders[parent].leaves:
                reports.append(router.cancel(parent, parent + "-c", ts))
            reports.extend(
                router.submit(
                    Order(
                        f"{prefix}-short",
                        "hedge",
                        symbol,
                        -1,
                        Decimal(3),
                        bid,
                        Route.LATENCY,
                    ),
                    ts,
                )
            )
        else:
            side = 1 if round_no % 2 == 0 else -1
            for book, sign, route in (
                ("macro", side, Route.COST),
                ("hedge", -side, Route.LATENCY),
            ):
                reports.extend(
                    router.submit(
                        Order(
                            f"{prefix}-{book}",
                            book,
                            symbol,
                            sign,
                            Decimal(1),
                            ask if sign > 0 else bid,
                            route,
                            tif="IOC",
                        ),
                        ts,
                    )
                )
            reports.extend(
                router.submit(
                    Order(
                        f"{prefix}-relative",
                        "relative",
                        symbol,
                        1,
                        Decimal(1),
                        ask,
                        Route.FEE,
                        tif="IOC",
                    ),
                    ts,
                )
            )
    return reports


def apply_fill(state, fill):
    qty, cost, realized = state
    trade = fill.order.side * fill.last_qty
    price = fill.accounting_price
    total = qty + trade
    if qty * trade >= 0:
        cost += (abs(trade) * price).quantize(SCALE)
    else:
        closed = min(abs(qty), abs(trade))
        allocated = (cost * closed / abs(qty)).quantize(SCALE)
        proceeds = (closed * price).quantize(SCALE)
        realized += (proceeds - allocated) * (1 if qty > 0 else -1)
        cost -= allocated
        if qty * total < 0:
            cost = (abs(total) * price).quantize(SCALE)
    return total, cost, realized


def mark_positions(states, marks):
    return {
        key: (
            qty,
            realized,
            ((abs(qty) * marks[key[1]] - cost) * (1 if qty > 0 else -1)).quantize(
                SCALE
            ),
        )
        for key, (qty, cost, realized) in states.items()
    }


def expected_positions(fills, marks: dict) -> dict:
    """Independent decimal average-cost replay, only for the synthetic benchmark."""
    states = defaultdict(lambda: (Decimal(0), Decimal(0), Decimal(0)))
    for fill in fills:
        order = fill.order
        key = order.book, order.symbol
        qty, cost, realized = states[key]
        states[key] = apply_fill((qty, cost, realized), fill)
    return mark_positions(states, marks)
