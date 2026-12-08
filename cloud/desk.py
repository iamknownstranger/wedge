"""Session-isolated paper OMS, risk checks and latency-aware execution."""

from collections import defaultdict, deque
from dataclasses import dataclass, replace
from decimal import ROUND_DOWN, Decimal
from json import loads
from math import isfinite
from random import uniform
from threading import RLock
from time import monotonic_ns, time_ns
from uuid import uuid4

from cloud.algo import Algo, Execution, ParentPlan, volume_weights
from cloud.pretrade import ZERO, Mode, RiskGateway
from src.wedge.replay import midpoint, route_summary
from src.wedge.router import SCALE, Quote, Report, Route, Router
from src.wedge.scenario import apply_fill, mark_positions

MAX_ORDERS = 120
MAX_REPORTS = 6_000
MAX_CHILDREN = 6_000
PROFILE_SECONDS = 60
MAKER_BPS = {
    "hyperliquid": Decimal("1.5"),
    "dydx": Decimal("1"),
    "extended": Decimal("-0.5"),
    "aevo": Decimal("2"),
    "lighter": ZERO,
    "paradex": ZERO,
    "kraken": Decimal("25"),
    "coinbase": Decimal("40"),
    "bitstamp": Decimal("30"),
}


def size(value):
    return Decimal(str(value)).quantize(SCALE, rounding=ROUND_DOWN)


@dataclass
class Child:
    child_id: str
    parent_id: str
    venue: str
    quantity: Decimal
    due: int
    delay_us: int
    passive: bool
    status: str = "In flight"
    filled: Decimal = ZERO
    ahead: Decimal = ZERO
    arrived: int = 0
    queue_sequence: int = 0

    @property
    def leaves(self):
        return self.quantity - self.filled


class LiveDesk:
    def __init__(
        self,
        risk_config=None,
        fee_config=None,
        *,
        fallback_rtt_ms=50,
        jitter_ms=0,
        clock=lambda: monotonic_ns() // 1000,
        wall=lambda: time_ns() // 1000,
        identifier=lambda: uuid4().hex,
        random_jitter=uniform,
    ):
        self.lock = RLock()
        self.pump = None
        self.gateway = RiskGateway(risk_config)
        config = (
            loads(fee_config) if isinstance(fee_config, str) else (fee_config or {})
        )
        self.fees = {}
        for venue, schedule in config.items():
            if schedule.keys() - {"maker_bps", "taker_tiers"}:
                raise ValueError("Unknown fee schedule field.")
            model = {}
            if "maker_bps" in schedule:
                maker = Decimal(str(schedule["maker_bps"]))
                if not maker.is_finite() or not -10_000 < maker < 10_000:
                    raise ValueError("Invalid maker fee.")
                model["maker_bps"] = maker
            tiers = []
            for threshold, bps in schedule.get("taker_tiers", ()):
                threshold, bps = Decimal(str(threshold)), Decimal(str(bps))
                if (
                    not all(x.is_finite() and x >= 0 for x in (threshold, bps))
                    or bps >= 10_000
                ):
                    raise ValueError("Invalid taker fee tier.")
                tiers.append((threshold, bps))
            model["taker_tiers"] = sorted(tiers)
            self.fees[venue] = model
        if not all(
            isfinite(ms) and 0 <= ms <= 60_000 for ms in (fallback_rtt_ms, jitter_ms)
        ):
            raise ValueError("Latency settings must be between 0 and 60,000 ms.")
        self.fallback_rtt_ms = fallback_rtt_ms
        self.jitter_ms = jitter_ms
        self.clock = clock
        self.wall = wall
        self.identifier = identifier
        self.random_jitter = random_jitter
        self.orders = {}
        self.plans = {}
        self.children = deque(maxlen=MAX_CHILDREN)
        self.active = defaultdict(list)
        self.books = {}
        self.live = {}
        self.marks = {}
        self.positions = defaultdict(lambda: (ZERO, ZERO, ZERO))
        self.reports = deque(maxlen=MAX_REPORTS)
        self.report_count = 0
        self.volume = defaultdict(Decimal)
        self.buckets = defaultdict(lambda: defaultdict(Decimal))
        self.trade_cursor = {}
        self.trade_totals = {}
        self.trade_generations = {}
        self.feed_faults = {}
        self.notional = defaultdict(Decimal)
        self.inventory = defaultdict(Decimal)
        self.tca = deque(maxlen=600)
        self.arrival_marks = {}

    def synchronize(self, markets, *, partial=False):
        # Older sessions can retain children whose parent has already aged out.
        for order_id in self.active.keys() - self.orders.keys():
            self.prune_completed(order_id)
        previous = self.live
        self.live = previous.copy() if partial else {}
        deltas, prints = {}, {}
        wall = self.wall()
        for symbol, rows in markets.items():
            active = self.live[symbol] = {
                row["venue"]: row
                for row in rows
                if row["live"] and self.feed_faults.get(row["venue"], 0) <= self.clock()
            }
            mark = midpoint(list(active.values()))
            if mark is not None:
                self.marks[symbol] = mark
            for venue, row in active.items():
                key = symbol, venue
                version, last_size, remaining = self.books.get(key, (None, {}, {}))
                prior = previous.get(symbol, {}).get(venue)
                continuous = (
                    prior is not None
                    and version is not None
                    and prior.get("connection") == row.get("connection")
                )
                if not continuous or version != row["revision"]:
                    sizes = {
                        (side, Decimal(str(item["price"]))): size(item["qty"])
                        for side, name in ((-1, "bids"), (1, "asks"))
                        for item in row[name]
                    }
                    available = {
                        level: min(
                            qty,
                            max(
                                ZERO,
                                remaining.get(level, ZERO)
                                + qty
                                - last_size.get(level, ZERO),
                            ),
                        )
                        if continuous
                        else qty
                        for level, qty in sizes.items()
                    }
                    self.books[key] = row["revision"], sizes, available
                    if continuous:
                        # Levels pushed beyond the visible window are not depletion.
                        edges = {
                            -1: Decimal(str(row["bids"][-1]["price"])),
                            1: Decimal(str(row["asks"][-1]["price"])),
                        }
                        deltas[key] = {
                            level: qty - sizes.get(level, ZERO)
                            for level, qty in last_size.items()
                            if qty > sizes.get(level, ZERO)
                            and (
                                level in sizes
                                or (level[1] - edges[level[0]]) * level[0] <= 0
                            )
                        }
                generation = row.get("trade_generation")
                if self.trade_generations.get(key) != generation:
                    self.trade_cursor.pop(key, None)
                    self.trade_totals.pop(key, None)
                    self.trade_generations[key] = generation
                cursor = self.trade_cursor.get(key, 0)
                new = [
                    (seq, stamp, side, price, size(qty))
                    for seq, stamp, side, price, qty in row.get("trades", ())
                    if seq > cursor and wall - 60_000_000 <= stamp <= wall + 1_000_000
                ]
                if "trade_volume" in row:
                    total = row["trade_volume"]
                    old_total = self.trade_totals.get(key, total)
                    self.volume[symbol] += max(ZERO, total - old_total)
                    self.trade_totals[key] = total
                if new:
                    self.trade_cursor[key] = max(trade[0] for trade in new)
                    prints[key] = new if continuous else []
                    if "volume_profile" not in row:
                        for _, stamp, _, _, qty in new:
                            if "trade_volume" not in row:
                                self.volume[symbol] += qty
                            self.buckets[symbol][stamp // 1_000_000] += qty
                if not continuous:
                    for parent_id, children in tuple(self.active.items()):
                        order = self.orders[parent_id]
                        if order.symbol == symbol:
                            for child in children:
                                if child.venue == venue and child.status == "Resting":
                                    self.finish_child(
                                        order,
                                        child,
                                        "Venue reconnected; queue priority discarded",
                                    )
        cutoff = wall // 1_000_000 - PROFILE_SECONDS + 1
        for buckets in self.buckets.values():
            for second in tuple(buckets):
                if second < cutoff:
                    del buckets[second]
        for fill in self.tca:
            age = wall - fill["event_ts"]
            if (
                30_000_000 <= age <= 35_000_000
                and "markout_30s_bps" not in fill
                and self.live.get(fill["symbol"])
            ):
                fill["markout_30s_bps"] = (
                    (self.marks[fill["symbol"]] - fill["price"])
                    * fill["side"]
                    * 10_000
                    / fill["price"]
                )
        self.advance(deltas, prints)

    def fee(self, row, maker):
        schedule = self.fees.get(row["venue"], {})
        if maker:
            return schedule.get("maker_bps", MAKER_BPS.get(row["venue"], ZERO))
        fees = Decimal(str(row["fee_bps"]))
        for threshold, rate in schedule.get("taker_tiers", ()):
            if self.notional[row["venue"]] >= threshold:
                fees = rate
        return fees

    def venue_capacity(self, order, venue):
        if order.venue is not None and order.venue != venue:
            return ZERO
        mode = self.gateway.modes.get(f"venue:{venue}", Mode.NORMAL)
        if mode == Mode.HALTED:
            return ZERO
        if mode == Mode.REDUCE_ONLY:
            held = self.inventory[order.book, order.symbol, venue]
            pending = sum(
                c.leaves
                for parent, children in self.active.items()
                if parent != order.order_id
                and (o := self.orders[parent]).book == order.book
                and o.symbol == order.symbol
                and o.side == order.side
                for c in children
                if c.venue == venue and c.status in {"In flight", "Resting"}
            )
            return max(ZERO, -held * order.side - pending)
        return order.leaves

    def quotes(self, order):
        return [
            Quote(
                venue,
                side,
                price,
                qty,
                self.fee(row, False),
                round((row["rtt_ms"] or self.fallback_rtt_ms) * 1000),
            )
            for venue, row in self.live.get(order.symbol, {}).items()
            if self.venue_capacity(order, venue)
            and (order.route != Route.LATENCY or row["rtt_ms"] is not None)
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
            if request.tif == "POST_ONLY" or (
                request.tif == "FOK" and results[name][0] < order.quantity
            ):
                results[name] = ZERO, None, ZERO
        return results

    def record(self, order, event, **fields):
        self.report_count += 1
        self.orders[order.order_id] = order
        report = Report(
            f"{order.order_id}-{self.report_count:012d}",
            order,
            event,
            self.wall(),
            **fields,
        )
        self.reports.append(report)
        if report.quote:
            venue = report.quote.venue
            key = order.book, order.symbol
            self.positions[key] = apply_fill(self.positions[key], report)
            self.notional[venue] += report.quote.price * report.last_qty
            self.inventory[order.book, order.symbol, venue] += (
                order.side * report.last_qty
            )
            mark = self.arrival_marks.get(order.order_id)
            if mark:
                self.tca.append(
                    {
                        "order": order.order_id,
                        "book": order.book,
                        "venue": venue,
                        "symbol": order.symbol,
                        "qty": report.last_qty,
                        "event_ts": report.event_ts,
                        "price": report.quote.price,
                        "side": order.side,
                        "fee": report.fee,
                        "shortfall_usd": (report.quote.price - mark)
                        * order.side
                        * report.last_qty
                        + report.fee,
                    }
                )
            if report.liquidity == "Taker":
                remaining = self.books[order.symbol, venue][2]
                remaining[report.quote.side, report.quote.price] -= report.last_qty

    def check(self, order, now, *, count=True):
        if not self.live.get(order.symbol):
            raise ValueError("No live mark or no eligible live depth.")
        if any(
            qty and symbol not in self.marks
            for (_, symbol), (qty, *_) in self.positions.items()
        ):
            raise ValueError("Risk marks are warming up for recovered positions.")
        self.gateway.check(
            order, self.marks, self.positions, self.orders.values(), now, count=count
        )

    def make_plan(self, order, spec, now):
        spec.validate(order)
        weights = []
        if spec.algo in {Algo.TWAP, Algo.VWAP}:
            slots = len(range(0, spec.duration, spec.interval))
            if spec.algo == Algo.TWAP:
                weights = [Decimal(1)] * slots
            else:
                latest = self.wall() // 1_000_000
                buckets = self.buckets[order.symbol].copy()
                for row in self.live.get(order.symbol, {}).values():
                    for second, quantity in row.get("volume_profile", {}).items():
                        buckets[second] = buckets.get(second, ZERO) + quantity
                weights = volume_weights(
                    [
                        buckets.get(s, ZERO)
                        for s in range(latest - PROFILE_SECONDS + 1, latest + 1)
                    ],
                    slots,
                )
        if spec.algo == Algo.POV and not any(
            row.get("trade_feed") or row.get("trades")
            for row in self.live.get(order.symbol, {}).values()
        ):
            raise ValueError("POV requires a live trade-print subscription.")
        return ParentPlan(
            spec, now, now, self.volume[order.symbol], weights, order.filled
        )

    def submit(self, order, execution=Execution()):
        if order.order_id in self.orders:
            return self.orders[order.order_id]
        if len(self.orders) >= MAX_ORDERS:
            raise ValueError("Session order limit reached.")
        order = replace(order, cl_ord_id=order.order_id, filled=ZERO, status="0")
        now = self.clock()
        try:
            plan = self.make_plan(order, execution, now)
            self.check(order, now)
        except ValueError as exc:
            self.record(replace(order, status="8"), "8", reason=str(exc))
            raise
        self.plans[order.order_id] = plan
        self.arrival_marks[order.order_id] = self.marks[order.symbol]
        self.record(order, "0")
        self.advance()
        return self.orders[order.order_id]

    def prune_completed(self, order_id):
        """Remove a terminal parent and its working indexes. Keep the audit history."""
        order = self.orders.get(order_id)
        if order is not None and order.leaves:
            raise ValueError("A working parent cannot be pruned.")
        for child in self.active.pop(order_id, ()):
            if child.status in {"In flight", "Resting"}:
                child.status = "Canceled"
        self.plans.pop(order_id, None)
        self.arrival_marks.pop(order_id, None)
        self.orders.pop(order_id, None)

    def amend(self, order_id, quantity, limit):
        prior = self.orders[order_id]
        if not prior.leaves or not quantity.is_finite() or quantity <= prior.filled:
            raise ValueError("Replace requires a working parent and positive leaves.")
        order = replace(
            prior, quantity=quantity, limit=limit, cl_ord_id=self.identifier()
        )
        now = self.clock()
        try:
            plan = self.make_plan(order, self.plans[order_id].execution, now)
            self.check(order, now)
        except ValueError as exc:
            self.record(prior, "9", reason=str(exc))
            raise
        self.cancel_children(prior, "Parent replaced")
        self.plans[order_id] = plan
        self.record(order, "5", orig_cl_ord_id=prior.cl_ord_id)
        self.advance()

    def finish_child(self, order, child, reason, status="Canceled"):
        if child.status == "Resting":
            for other in self.queue(order, child.venue):
                if other.queue_sequence > child.queue_sequence:
                    other.ahead = max(ZERO, other.ahead - child.leaves)
        child.status = status
        self.record(order, "D", child_id=child.child_id, reason=reason)

    def cancel_children(self, order, reason):
        for child in self.active.get(order.order_id, ()):
            if child.status in {"In flight", "Resting"}:
                self.finish_child(order, child, reason)
        self.active.pop(order.order_id, None)

    def cancel(self, order_id, reason="Canceled by desk"):
        prior = self.orders[order_id]
        if not prior.leaves:
            raise ValueError("Cancel requires a working parent.")
        self.cancel_children(prior, reason)
        order = replace(prior, status="4", cl_ord_id=self.identifier())
        self.record(order, "4", orig_cl_ord_id=prior.cl_ord_id, reason=reason)

    def set_mode(self, scope, mode):
        mode = Mode(mode)
        self.gateway.set_mode(scope, mode)
        if mode != Mode.NORMAL:
            for order in tuple(self.orders.values()):
                targeted = scope.startswith("venue:") and any(
                    scope == f"venue:{child.venue}"
                    for child in self.active.get(order.order_id, ())
                )
                if order.leaves and (self.gateway.includes(scope, order) or targeted):
                    self.cancel(order.order_id, f"{scope} kill switch: {mode.name}")

    def ranked(self, order, venue=None):
        quotes = [
            q
            for q in self.quotes(order)
            if q.side == order.side
            and (venue is None or q.venue == venue)
            and (q.price - order.limit) * order.side <= 0
        ]
        depth = defaultdict(Decimal)
        for q in quotes:
            depth[q.venue] += q.size

        def priority(q):
            cost = q.effective() * order.side
            primary = {
                Route.COST: cost,
                Route.FEE: q.fee_bps,
                Route.LATENCY: q.latency_us,
                Route.FILL: -depth[q.venue],
            }
            return primary[order.route], cost, q.latency_us, q.venue

        return sorted(quotes, key=priority)

    def passive_venue(self, order):
        venues = [
            row
            for row in self.live.get(order.symbol, {}).values()
            if (order.route != Route.LATENCY or row["rtt_ms"] is not None)
            and not self.crosses(order, row)
            and self.venue_capacity(order, row["venue"]) > 0
        ]
        if not venues:
            return None
        return min(
            venues,
            key=lambda row: (
                (row["rtt_ms"] or self.fallback_rtt_ms)
                if order.route == Route.LATENCY
                else self.fee(row, True),
                row["venue"],
            ),
        )["venue"]

    @staticmethod
    def crosses(order, row):
        best = Decimal(str(row["ask"] if order.side == 1 else row["bid"]))
        return (best - order.limit) * order.side <= 0

    def new_child(self, order, venue, qty, passive, now):
        row = self.live[order.symbol][venue]
        rtt = row["rtt_ms"] if row["rtt_ms"] is not None else self.fallback_rtt_ms
        delay = round(
            max(0, rtt / 2 + self.random_jitter(-self.jitter_ms, self.jitter_ms)) * 1000
        )
        child = Child(
            self.identifier(), order.order_id, venue, qty, now + delay, delay, passive
        )
        self.children.append(child)
        self.active[order.order_id].append(child)
        self.record(order, "A", child_id=child.child_id, reason=f"Sent to {venue}")
        return child

    def stage(self, order, qty, now):
        leaves = qty
        allocations = defaultdict(Decimal)
        if order.tif != "POST_ONLY":
            for quote in self.ranked(order):
                take = min(
                    leaves,
                    quote.size,
                    self.venue_capacity(order, quote.venue) - allocations[quote.venue],
                )
                if not take:
                    continue
                allocations[quote.venue] += take
                leaves -= take
                if not leaves:
                    break
        if order.tif == "FOK" and leaves:
            self.cancel(order.order_id, "FOK: insufficient depth at dispatch")
            return
        for venue, amount in allocations.items():
            self.new_child(order, venue, amount, False, now)
        if leaves and order.tif in {"GTC", "POST_ONLY"}:
            venue = self.passive_venue(order)
            if (
                venue is not None
                and self.venue_capacity(order, venue) > allocations[venue]
            ):
                self.new_child(
                    order,
                    venue,
                    min(leaves, self.venue_capacity(order, venue) - allocations[venue]),
                    True,
                    now,
                )
            elif order.tif == "POST_ONLY":
                self.record(
                    replace(order, status="8"),
                    "8",
                    reason="Post-only would cross or no eligible venue.",
                )

    def taker_fills(self, order, child):
        remaining = min(child.leaves, self.venue_capacity(order, child.venue))
        if not remaining:
            return []
        fills = []
        for quote in self.ranked(order, child.venue):
            qty = min(remaining, quote.size)
            fills.append((quote, qty))
            remaining -= qty
            if not remaining:
                break
        return fills

    def fill(self, order, child, quote, qty, liquidity):
        if liquidity == "Taker":
            row = self.live[order.symbol][child.venue]
            quote = replace(quote, fee_bps=self.fee(row, False))
        child.filled += qty
        if not child.leaves:
            child.status = "Filled"
        filled = order.filled + qty
        order = replace(
            order, filled=filled, status="2" if filled == order.quantity else "1"
        )
        self.record(
            order,
            "F",
            quote=quote,
            last_qty=qty,
            child_id=child.child_id,
            liquidity=liquidity,
        )
        return order

    def rest(self, order, child, row):
        displayed = self.books[order.symbol, child.venue][1].get(
            (-order.side, order.limit), ZERO
        )
        prior = list(self.queue(order, child.venue))
        child.ahead = max(
            displayed + sum(other.leaves for other in prior),
            max((other.ahead + other.leaves for other in prior), default=ZERO),
        )
        child.arrived = self.wall()
        child.queue_sequence = self.report_count
        child.status = "Resting"
        self.record(
            order, "W", child_id=child.child_id, reason=f"Queue ahead {child.ahead:f}"
        )

    def queue(self, order, venue):
        for parent_id, children in self.active.items():
            resting = self.orders[parent_id]
            if (resting.symbol, resting.side, resting.limit) == (
                order.symbol,
                order.side,
                order.limit,
            ):
                yield from (
                    c for c in children if c.venue == venue and c.status == "Resting"
                )

    def consume_queue(self, children, amount):
        for child in children:
            if child.status != "Resting":
                continue
            order = self.orders[child.parent_id]
            qty = min(
                child.leaves,
                self.venue_capacity(order, child.venue),
                max(ZERO, amount - child.ahead),
            )
            child.ahead = max(ZERO, child.ahead - amount)
            if qty:
                row = self.live[order.symbol][child.venue]
                quote = Quote(
                    child.venue,
                    order.side,
                    order.limit,
                    qty,
                    self.fee(row, True),
                    child.delay_us * 2,
                )
                self.fill(order, child, quote, qty, "Maker")

    def match_passive(self, deltas, prints, now):
        queues = defaultdict(lambda: defaultdict(list))
        for parent_id, children in tuple(self.active.items()):
            order = self.orders[parent_id]
            resting = [c for c in children if c.status == "Resting"]
            if not resting:
                continue
            try:
                if self.live.get(order.symbol):
                    self.check(order, now, count=False)
            except ValueError as exc:
                self.cancel(parent_id, str(exc))
                continue
            for child in resting:
                key = order.symbol, child.venue
                if child.venue not in self.live.get(order.symbol, {}):
                    self.finish_child(
                        order, child, "Venue lost; queue priority discarded"
                    )
                else:
                    queues[key][order.side, order.limit].append(child)

        for key, levels in queues.items():
            symbol, venue = key
            for children in levels.values():
                children.sort(key=lambda child: child.queue_sequence)
            # Trade flow can reach multiple price levels. Reuse it only within
            # the same level, where each child's queue-ahead includes prior orders.
            for _, stamp, aggressor, price, amount in sorted(
                prints.get(key, ()), key=lambda trade: (trade[1], trade[0])
            ):
                side = -aggressor
                eligible = sorted(
                    (
                        limit
                        for resting_side, limit in levels
                        if resting_side == side and (price - limit) * side <= 0
                    ),
                    reverse=side > 0,
                )
                for limit in eligible:
                    children = [
                        c
                        for c in levels[side, limit]
                        if c.status == "Resting" and stamp > c.arrived
                    ]
                    consumed = max((c.ahead + c.leaves for c in children), default=ZERO)
                    self.consume_queue(children, amount)
                    amount -= min(amount, consumed)
                    if not amount:
                        break
            if not self.live[symbol][venue].get("trade_feed") and not prints.get(key):
                for (side, limit), children in levels.items():
                    amount = deltas.get(key, {}).get((-side, limit), ZERO)
                    if amount:
                        self.consume_queue(children, amount)

    def match_arrivals(self, order, children, now):
        ready = [c for c in children if c.status == "In flight" and now >= c.due]
        if not ready or (order.tif == "FOK" and len(ready) < len(children)):
            return
        if not self.live.get(order.symbol) and order.tif in {"GTC", "POST_ONLY"}:
            for child in ready:
                self.finish_child(order, child, "No fresh depth at arrival")
            return
        try:
            self.check(order, now, count=False)
        except ValueError as exc:
            self.cancel(order.order_id, str(exc))
            return
        if order.tif == "FOK":
            plans = [(child, self.taker_fills(order, child)) for child in ready]
            if any(
                sum(qty for _, qty in fills) != child.leaves for child, fills in plans
            ):
                self.cancel(order.order_id, "FOK: insufficient depth at arrival")
                return
            for child, fills in plans:
                for quote, qty in fills:
                    order = self.fill(order, child, quote, qty, "Taker")
            return
        for child in ready:
            row = self.live.get(order.symbol, {}).get(child.venue)
            if row is None:
                self.finish_child(order, child, "No fresh depth at arrival")
                continue
            if order.tif == "POST_ONLY" and self.crosses(order, row):
                self.finish_child(
                    order, child, "Post-only would take liquidity", "Rejected"
                )
                self.record(
                    replace(order, status="8"),
                    "8",
                    reason="Post-only would take liquidity.",
                )
                continue
            for quote, qty in (
                self.taker_fills(order, child) if order.tif != "POST_ONLY" else ()
            ):
                order = self.fill(order, child, quote, qty, "Taker")
            if child.leaves:
                if order.tif in {"GTC", "POST_ONLY"} and not self.crosses(order, row):
                    self.rest(order, child, row)
                else:
                    self.finish_child(order, child, "Unfilled child residual")

    def advance(self, deltas=None, prints=None):
        now = self.clock()
        if deltas is not None:
            self.match_passive(deltas, prints, now)
        for order_id, order in tuple(self.orders.items()):
            if not order.leaves:
                self.active.pop(order_id, None)
                continue
            plan = self.plans[order_id]
            spec = plan.execution
            if (
                spec.algo in {Algo.TWAP, Algo.VWAP, Algo.POV}
                and now >= plan.started + spec.duration * 1_000_000
            ):
                self.cancel(order_id, "Execution window ended")
                continue
            children = self.active[order_id]
            children[:] = [c for c in children if c.status in {"In flight", "Resting"}]
            if not children and self.live.get(order.symbol):
                qty = plan.target(order, now, self.volume[order.symbol])
                if qty:
                    try:
                        self.check(order, now, count=False)
                    except ValueError as exc:
                        self.cancel(order_id, str(exc))
                        continue
                    self.stage(order, qty, now)
            if self.orders[order_id].leaves:
                self.match_arrivals(self.orders[order_id], children, now)
            if any(c.status in {"In flight", "Resting"} for c in children):
                self.active[order_id] = [
                    c for c in children if c.status in {"In flight", "Resting"}
                ]
            else:
                self.active.pop(order_id, None)
                order = self.orders[order_id]
                if (
                    order.leaves
                    and spec.algo == Algo.DIRECT
                    and order.tif in {"IOC", "FOK"}
                ):
                    self.cancel(order_id, "Unfilled immediate order residual")

    def next_delay(self):
        now = self.clock()
        pending = []
        for parent_id, children in self.active.items():
            deadlines = [c.due for c in children if c.status == "In flight"]
            if deadlines:
                pending.append(
                    max(deadlines)
                    if self.orders[parent_id].tif == "FOK"
                    else min(deadlines)
                )
        delay = (min(pending) - now) / 1_000_000 if pending else 0.05
        return max(0.001, min(delay, 0.05))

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
