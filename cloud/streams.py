"""Shared, bounded public order-book streams for the hosted execution desk."""

import asyncio
import json
import logging
import threading
import time
from collections import deque
from decimal import Decimal, InvalidOperation

from sortedcontainers import SortedDict
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from src.ingestion.tls import tls_context

LOG = logging.getLogger(__name__)
SYMBOLS = ("BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD", "LINK-USD")
FEEDS = {
    "hyperliquid": ("Hyperliquid", "wss://api.hyperliquid.xyz/ws", 4.5),
    "dydx": ("dYdX", "wss://indexer.dydx.trade/v4/ws", 5),
}
DEPTH = 10
MAX_BOOK_LEVELS = 20_000
MAX_AGE = 10
IDLE_AFTER = 120


def level(price, size):
    price, size = Decimal(price), Decimal(size)
    if not (
        price.is_finite() and size.is_finite() and 0 < price < 1e7 and 0 <= size < 1e18
    ):
        raise ValueError("Invalid order book level")
    return price, size


def snapshot_levels(rows, price_key="price", size_key="size"):
    return (level(row[price_key], row[size_key]) for row in rows)


class DydxBooks:
    def __init__(self):
        self.books = {}

    def apply(self, message):
        symbol, kind = message.get("id"), message.get("type")
        if message.get("channel") != "v4_orderbook" or symbol not in SYMBOLS:
            return None
        if kind == "subscribed":
            contents = message["contents"]
            self.books[symbol] = [
                SortedDict(
                    (price, size)
                    for price, size in snapshot_levels(contents[side])
                    if size
                )
                for side in ("bids", "asks")
            ]
        elif kind == "channel_data" and symbol in self.books:
            for name, side in zip(("bids", "asks"), self.books[symbol]):
                for price, size in message["contents"].get(name, []):
                    price, size = level(price, size)
                    if size:
                        side[price] = size
                    else:
                        side.pop(price, None)
        else:
            return None
        bids, asks = self.books[symbol]
        if max(len(bids), len(asks)) > MAX_BOOK_LEVELS:
            raise ValueError("dYdX order book capacity exceeded")
        return (
            symbol,
            (
                list(reversed(bids.items()[-DEPTH:])),
                list(asks.items()[:DEPTH]),
            ),
            None,
        )


def hyperliquid_book(message):
    if message.get("channel") != "l2Book":
        return None
    data = message["data"]
    symbol = data["coin"] + "-USD"
    if symbol not in SYMBOLS:
        return None
    return (
        symbol,
        tuple(
            [
                (price, size)
                for price, size in snapshot_levels(side[:DEPTH], "px", "sz")
                if size
            ]
            for side in data["levels"]
        ),
        int(data["time"]),
    )


class VenueStreams:
    def __init__(self):
        self.lock = threading.Lock()
        self.worker = None
        self.last_read = 0.0
        self.books = {}
        self.counts = {venue: 0 for venue in FEEDS}
        self.windows = {
            (symbol, venue): deque(maxlen=60) for symbol in SYMBOLS for venue in FEEDS
        }
        self.connected = set()
        self.revision = 0

    def record(self, venue, parsed, rtt):
        symbol, (bids, asks), event_ms = parsed
        now = time.monotonic()
        with self.lock:
            self.revision += 1
            self.counts[venue] += 1
            window = self.windows[symbol, venue]
            second = int(now)
            if window and window[-1][0] == second:
                window[-1][1] += 1
            else:
                window.append([second, 1])
            self.books[symbol, venue] = (
                now,
                self.revision,
                bids,
                asks,
                rtt,
                time.time() * 1000 - event_ms if event_ms is not None else None,
            )

    def snapshot(self):
        with self.lock:
            now = time.monotonic()
            self.last_read = now
            if self.worker is None or not self.worker.is_alive():
                self.worker = threading.Thread(
                    target=self.run, name="wedge-market-streams", daemon=True
                )
                self.worker.start()
            rates = {
                key: sum(count for sec, count in window if sec > now - 60) / 60
                for key, window in self.windows.items()
            }
            markets = {}
            for symbol in SYMBOLS:
                rows = []
                for venue, (name, _, fee) in FEEDS.items():
                    tick = self.books.get((symbol, venue))
                    stamp, revision, bids, asks, rtt, delay = tick or (
                        now,
                        0,
                        [],
                        [],
                        None,
                        None,
                    )
                    bid = float(bids[0][0]) if bids else None
                    ask = float(asks[0][0]) if asks else None
                    age = (now - stamp) * 1000 if tick else None
                    rows.append(
                        dict(
                            venue=venue,
                            name=name,
                            revision=revision,
                            live=(
                                venue in self.connected
                                and age is not None
                                and age <= MAX_AGE * 1000
                                and (delay is None or -10_000 <= delay + age <= 10_000)
                                and bid is not None
                                and ask is not None
                                and bid < ask
                            ),
                            bid=bid,
                            ask=ask,
                            bids=[dict(price=float(p), qty=float(q)) for p, q in bids],
                            asks=[dict(price=float(p), qty=float(q)) for p, q in asks],
                            spread_bps=(ask - bid) * 20_000 / (ask + bid)
                            if bid and ask
                            else None,
                            rtt_ms=rtt,
                            fee_bps=fee,
                            age_ms=age,
                            event_lag_ms=delay,
                            updates_per_s=rates[symbol, venue],
                        )
                    )
                markets[symbol] = rows
            return markets, dict(self.counts)

    async def stream(self, venue):
        _, endpoint, _ = FEEDS[venue]
        backoff = 1
        while time.monotonic() - self.last_read < IDLE_AFTER:
            decode = hyperliquid_book if venue == "hyperliquid" else DydxBooks().apply
            try:
                async with connect(
                    endpoint,
                    ssl=tls_context(),
                    open_timeout=5,
                    close_timeout=2,
                    ping_interval=5,
                    ping_timeout=5,
                    max_size=4 * 1024 * 1024,
                    max_queue=8,
                ) as ws:
                    for symbol in SYMBOLS:
                        message = (
                            {
                                "method": "subscribe",
                                "subscription": {
                                    "type": "l2Book",
                                    "coin": symbol.split("-")[0],
                                },
                            }
                            if venue == "hyperliquid"
                            else {
                                "type": "subscribe",
                                "channel": "v4_orderbook",
                                "id": symbol,
                            }
                        )
                        await ws.send(json.dumps(message))
                    with self.lock:
                        for symbol in SYMBOLS:
                            self.books.pop((symbol, venue), None)
                        self.connected.add(venue)
                    while time.monotonic() - self.last_read < IDLE_AFTER:
                        parsed = decode(
                            json.loads(await asyncio.wait_for(ws.recv(), 15))
                        )
                        if parsed is not None:
                            self.record(venue, parsed, ws.latency * 1000 or None)
                            backoff = 1
            except (
                OSError,
                TimeoutError,
                WebSocketException,
                ValueError,
                TypeError,
                KeyError,
                InvalidOperation,
            ) as exc:
                LOG.warning(
                    "%s market stream reconnecting (%s)", venue, type(exc).__name__
                )
            finally:
                with self.lock:
                    self.connected.discard(venue)
            if time.monotonic() - self.last_read < IDLE_AFTER:
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    def run(self):
        async def streams():
            await asyncio.gather(*(self.stream(venue) for venue in FEEDS))

        asyncio.run(streams())
