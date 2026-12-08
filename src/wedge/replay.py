"""Compact venue book rollups and browser-session paper replay."""

from collections import Counter
from dataclasses import replace
from decimal import ROUND_DOWN, Decimal

from .instruments import DEFAULT_FEES, LIVE_INSTRUMENTS, VENUES
from .router import SCALE, Quote, Report, Route, Router
from .scenario import expected_positions

MAX_FRAMES = 360
MAX_LEVELS = 5
MAX_AGE_MS = 5_000


class BookRollup:
    """Sample the most recent eligible book per symbol and venue at each bucket end."""

    def __init__(self, interval_ms=10_000, max_frames=MAX_FRAMES):
        if interval_ms < 1_000 or not 1 <= max_frames <= MAX_FRAMES:
            raise ValueError("Invalid replay interval or frame limit")
        self.interval = interval_ms
        self.latest = {}
        self.counts = Counter()
        self.frames = []
        self.bucket = None
        self.records = 0
        self.max_frames = max_frames

    def _close(self):
        end = self.bucket + self.interval
        quotes = {}
        for (symbol, venue), tick in self.latest.items():
            age = end - tick["received_ns"] // 1_000_000
            if not 0 <= age <= MAX_AGE_MS or not tick["bids"] or not tick["asks"]:
                continue
            bids = [
                [float(row["price"]), float(row["qty"])]
                for row in tick["bids"][:MAX_LEVELS]
            ]
            asks = [
                [float(row["price"]), float(row["qty"])]
                for row in tick["asks"][:MAX_LEVELS]
            ]
            if bids[0][0] >= asks[0][0]:
                continue
            source_time = tick.get("source_timestamp_ms")
            lag = (
                (tick["received_ns"] // 1_000_000 - source_time)
                if source_time is not None
                else None
            )
            quotes.setdefault(symbol, {})[venue] = [
                age,
                lag,
                tick.get("ws_rtt_ms"),
                self.counts[symbol, venue],
                bids,
                asks,
            ]
        self.frames.append({"ts": end, "books": quotes})

    def add(self, event):
        if len(self.frames) >= self.max_frames:
            return
        symbol = event["instrument"].replace("/", "-")
        venue = event["venue"]
        if (
            symbol not in LIVE_INSTRUMENTS
            or venue not in VENUES
            or venue in LIVE_INSTRUMENTS[symbol].unavailable
        ):
            return
        stamp = event["received_ns"] // 1_000_000
        bucket = stamp - stamp % self.interval
        if self.bucket is None:
            self.bucket = bucket
        if bucket < self.bucket:
            return
        if bucket > self.bucket:
            self._close()
            if len(self.frames) >= self.max_frames:
                return
            # Skip empty buckets after an interruption without inventing market data.
            self.bucket = bucket
            self.counts.clear()
        key = symbol, venue
        self.counts[key] += 1
        self.records += 1
        if (
            key not in self.latest
            or event["received_ns"] >= self.latest[key]["received_ns"]
        ):
            self.latest[key] = event

    def result(self, source):
        return {
            "version": 1,
            "source": source,
            "interval_ms": self.interval,
            "input_records": self.records,
            "frames": self.frames,
        }


def venue_books(frame, symbol, interval_ms):
    books = frame["books"].get(symbol, {})
    rows = []
    for venue, name in VENUES.items():
        if venue not in books:
            continue
        age, lag, rtt, updates, bids, asks = books[venue]
        bid, ask = bids[0][0], asks[0][0]
        rows.append(
            {
                "venue": venue,
                "name": name,
                "live": True,
                "bid": bid,
                "ask": ask,
                "spread_bps": (ask - bid) * 20000 / (ask + bid),
                "bids": [{"price": price, "qty": qty} for price, qty in bids],
                "asks": [{"price": price, "qty": qty} for price, qty in asks],
                "rtt_ms": rtt,
                "fee_bps": DEFAULT_FEES[venue],
                "age_ms": age,
                "event_lag_ms": lag,
                "updates_per_s": updates * 1000 / interval_ms,
            }
        )
    return rows


def midpoint(venues):
    if not venues:
        return None
    bid = max(row["bid"] for row in venues)
    ask = min(row["ask"] for row in venues)
    if bid > ask:
        freshest = min(venues, key=lambda row: row["age_ms"])
        bid, ask = freshest["bid"], freshest["ask"]
    return (Decimal(str(bid)) + Decimal(str(ask))) / 2


def route_summary(reports):
    fills = [report for report in reports if report.quote is not None]
    qty = sum((report.last_qty for report in fills), Decimal(0))
    fee = sum((report.fee for report in fills), Decimal(0))
    if not qty:
        return qty, None, fee
    total = sum(report.last_qty * report.quote.price for report in fills)
    return qty, (total + reports[0].order.side * fee) / qty, fee


class PaperReplay:
    """Session-local IOC ledger over sampled books, using Wedge's shared router."""

    def __init__(self):
        self.router = Router()
        self.fills: list[Report] = []
        self.reports: list[Report] = []
        self.frames = {}
        self.last_execution = -1

    def _quotes(self, frame, symbol, venues):
        if self.frames.get(symbol) == frame:
            return self.router.quotes[symbol]
        return [
            Quote(
                row["venue"],
                side,
                Decimal(str(level["price"])),
                Decimal(str(level["qty"])).quantize(SCALE, rounding=ROUND_DOWN),
                row["fee_bps"],
                round(row["rtt_ms"] * 1000) if row["rtt_ms"] is not None else 0,
            )
            for row in venues
            for side, levels in ((1, row["asks"]), (-1, row["bids"]))
            for level in levels
        ]

    @staticmethod
    def _eligible(order, quotes):
        if order.route == Route.LATENCY:
            return [quote for quote in quotes if quote.latency_us]
        return quotes

    def preview(self, frame, order, venues):
        quotes = self._quotes(frame, order.symbol, venues)
        policies = {"Selected route": (order, self._eligible(order, quotes))}
        for venue in venues:
            policies[venue["name"]] = (
                replace(order, route=Route.COST),
                [quote for quote in quotes if quote.venue == venue["venue"]],
            )
        result = {}
        for name, (route, available) in policies.items():
            router = Router()
            router.update(order.symbol, available)
            result[name] = route_summary(router.submit(route, frame))
        return result

    def submit(self, frame, order, venues):
        if frame < self.last_execution or len(self.router.orders) >= 120:
            raise ValueError(
                "Move to the latest traded frame or reset the paper session."
            )
        if order.tif != "IOC":
            raise ValueError("The replay desk only supports IOC orders.")
        quotes = self._quotes(frame, order.symbol, venues)
        eligible = self._eligible(order, quotes)
        self.router.update(order.symbol, eligible)
        reports = self.router.submit(order, frame)
        self.router.quotes[order.symbol] += [
            quote for quote in quotes if quote not in eligible
        ]
        self.frames[order.symbol] = frame
        self.last_execution = frame
        self.fills.extend(report for report in reports if report.quote is not None)
        self.reports.extend(reports)
        return reports

    def positions(self, frame, marks):
        return expected_positions(
            [
                fill
                for fill in self.fills
                if fill.event_ts <= frame and fill.order.symbol in marks
            ],
            marks,
        )
