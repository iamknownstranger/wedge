"""Shared, bounded public order-book streams for the hosted execution desk."""

import asyncio
import json
import logging
import threading
import time
from collections import Counter, deque
from datetime import datetime
from decimal import Decimal, InvalidOperation
from itertools import cycle

import requests
from sortedcontainers import SortedDict
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from src.ingestion.tls import tls_context
from src.wedge.trade_tape import TradeTape

LOG = logging.getLogger(__name__)
SYMBOLS = ("BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD", "LINK-USD")
FEEDS = {
    "hyperliquid": ("Hyperliquid", "wss://api.hyperliquid.xyz/ws", 4.5),
    "dydx": ("dYdX", "wss://indexer.dydx.trade/v4/ws", 5),
    "lighter": ("Lighter", "wss://mainnet.zklighter.elliot.ai/stream", 0),
    "extended": (
        "Extended",
        "wss://api.starknet.extended.exchange/stream.extended.exchange/v1/orderbooks/",
        2.5,
    ),
    "paradex": ("Paradex", "https://api.prod.paradex.trade/v1/orderbook/", 0),
    "aevo": ("Aevo", "https://api.aevo.xyz/orderbook", 5),
}
PERPETUAL_VENUES = tuple(FEEDS)
FEEDS.update(
    {
        "kraken": ("Kraken", "wss://ws.kraken.com/v2", 40),
        "coinbase": ("Coinbase", "wss://ws-feed.exchange.coinbase.com", 60),
        "bitstamp": ("Bitstamp", "wss://ws.bitstamp.net", 40),
    }
)
SPOT_VENUES = ("kraken", "coinbase", "bitstamp")
LIGHTER_MARKETS = dict(
    zip(
        ("ETH-USD", "BTC-USD", "SOL-USD", "DOGE-USD", "XRP-USD", "LINK-USD"),
        (0, 1, 2, 3, 7, 8),
        strict=True,
    )
)
TRADE_VENUES = frozenset({"hyperliquid", "dydx"})
HTTP_VENUES = frozenset({"aevo", "paradex", "coinbase"})
DEPTH = 10
MAX_BOOK_LEVELS = 20_000
MAX_AGE = 10
IDLE_AFTER = 120
POLL_INTERVAL = 1
MAX_SNAPSHOT_BYTES = 256 * 1024
FEED_ERRORS = (
    OSError,
    TimeoutError,
    WebSocketException,
    requests.RequestException,
    ValueError,
    TypeError,
    KeyError,
    InvalidOperation,
)


def level(price, size):
    price, size = Decimal(price), Decimal(size)
    if not (
        price.is_finite() and size.is_finite() and 0 < price < 1e7 and 0 <= size < 1e18
    ):
        raise ValueError("Invalid order book level")
    return price, size


def snapshot_levels(rows, price_key="price", size_key="size"):
    return (level(row[price_key], row[size_key]) for row in rows)


class BookLevels:
    """Preserve levels behind the visible ten so deletes can reveal deeper quotes."""

    def __init__(self):
        self.sides = SortedDict(), SortedDict()

    def apply(self, updates, *, snapshot=False):
        for book, rows in zip(self.sides, updates, strict=True):
            if snapshot:
                book.clear()
            for price, size in rows:
                if size:
                    book[price] = size
                else:
                    book.pop(price, None)
            if len(book) > MAX_BOOK_LEVELS:
                raise ValueError("Order book capacity exceeded")
        bids, asks = self.sides
        return list(reversed(bids.items()[-DEPTH:])), list(asks.items()[:DEPTH])


class DydxBooks:
    def __init__(self):
        self.books = {}

    def apply(self, message):
        symbol, kind = message.get("id"), message.get("type")
        if message.get("channel") != "v4_orderbook" or symbol not in SYMBOLS:
            return None
        if kind == "subscribed":
            book = self.books[symbol] = BookLevels()
            levels = book.apply(
                (
                    snapshot_levels(message["contents"][side])
                    for side in ("bids", "asks")
                ),
                snapshot=True,
            )
        elif kind == "channel_data" and symbol in self.books:
            levels = self.books[symbol].apply(
                (
                    (
                        level(price, size)
                        for price, size in message["contents"].get(side, [])
                    )
                    for side in ("bids", "asks")
                )
            )
        else:
            return None
        return symbol, levels, None


class LighterBooks:
    def __init__(self):
        self.books = {}
        self.nonces = {}
        self.symbols = {
            f"order_book:{market}": symbol for symbol, market in LIGHTER_MARKETS.items()
        }

    def apply(self, message):
        symbol = self.symbols.get(message.get("channel"))
        kind = message.get("type")
        if symbol is None or kind not in {"subscribed/order_book", "update/order_book"}:
            return None
        data = message["order_book"]
        snapshot = kind == "subscribed/order_book"
        if snapshot:
            self.books[symbol] = BookLevels()
        elif (
            symbol not in self.nonces or int(data["begin_nonce"]) != self.nonces[symbol]
        ):
            raise ValueError("Lighter order book nonce gap")
        self.nonces[symbol] = int(data["nonce"])
        levels = self.books[symbol].apply(
            (snapshot_levels(data[side]) for side in ("bids", "asks")),
            snapshot=snapshot,
        )
        return symbol, levels, int(message["last_updated_at"]) // 1000


class ExtendedBook:
    def __init__(self, symbol):
        self.symbol = symbol
        self.book = BookLevels()
        self.sequence = None

    def apply(self, message):
        kind = message.get("type")
        if kind not in {"SNAPSHOT", "DELTA"}:
            return None
        data = message["data"]
        if data["m"] != self.symbol:
            raise ValueError("Extended order book market mismatch")
        sequence = int(message["seq"])
        snapshot = kind == "SNAPSHOT"
        if not snapshot and (self.sequence is None or sequence != self.sequence + 1):
            raise ValueError("Extended order book sequence gap")
        self.sequence = sequence
        levels = self.book.apply(
            (
                (level(row["p"], row["q" if snapshot else "c"]) for row in data[side])
                for side in ("b", "a")
            ),
            snapshot=snapshot,
        )
        return self.symbol, levels, int(message["ts"])


def poll_book(session, venue, symbol):
    endpoint = FEEDS[venue][1]
    if venue == "paradex":
        url, params = f"{endpoint}{symbol}-PERP", {"depth": DEPTH}
    else:
        url, params = endpoint, {"instrument_name": f"{symbol.split('-')[0]}-PERP"}
    started = time.monotonic()
    with session.get(
        url, params=params, timeout=(2, 3), stream=True, allow_redirects=False
    ) as response:
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError("Unexpected market snapshot status")
        payload = bytearray()
        for chunk in response.iter_content(chunk_size=16_384):
            payload.extend(chunk)
            if len(payload) > MAX_SNAPSHOT_BYTES:
                raise ValueError("Market snapshot exceeded size limit")
        data = json.loads(payload)
    if venue == "paradex":
        if data["market"] != f"{symbol}-PERP":
            raise ValueError("Paradex order book market mismatch")
        stamp = int(data["last_updated_at"])
    else:
        if (
            data["instrument_name"] != params["instrument_name"]
            or data["instrument_type"] != "PERPETUAL"
        ):
            raise ValueError("Aevo order book market mismatch")
        stamp = int(data["last_updated"]) // 1_000_000
    levels = tuple(
        [level(row[0], row[1]) for row in data[side][:DEPTH]]
        for side in ("bids", "asks")
    )
    return (symbol, levels, stamp), (time.monotonic() - started) * 1000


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


def trade_ticks(venue, message):
    if venue == "hyperliquid" and message.get("channel") == "trades":
        for row in message["data"]:
            symbol = row["coin"] + "-USD"
            if symbol in SYMBOLS:
                stamp = int(row["time"]) * 1000
                price, qty = level(row["px"], row["sz"])
                yield (
                    symbol,
                    (stamp, row["tid"]),
                    stamp,
                    {"B": 1, "A": -1}[row["side"]],
                    price,
                    qty,
                )
    elif (
        venue == "dydx"
        and message.get("channel") == "v4_trades"
        and message.get("type") == "channel_data"
    ):
        symbol = message["id"]
        if symbol in SYMBOLS:
            for row in message["contents"]["trades"]:
                stamp = round(
                    datetime.fromisoformat(row["createdAt"]).timestamp() * 1_000_000
                )
                price, qty = level(row["price"], row["size"])
                yield (
                    symbol,
                    row["id"],
                    stamp,
                    {"BUY": 1, "SELL": -1}[row["side"]],
                    price,
                    qty,
                )


class VenueStreams:
    def __init__(self, venues=PERPETUAL_VENUES):
        self.venues = tuple(venues)
        self.lock = threading.Lock()
        self.worker = None
        self.last_read = 0.0
        self.books = {}
        self.counts = {venue: 0 for venue in self.venues}
        self.windows = {
            (symbol, venue): deque(maxlen=60)
            for symbol in SYMBOLS
            for venue in self.venues
        }
        self.connected = set()
        self.connected_pairs = set()
        self.failed_feeds = set()
        self.revision = 0
        self.connection = {}
        self.sequence_gaps = Counter()
        self.tapes = {}

    def record_trades(self, venue, ticks):
        ticks = list(ticks)
        if not ticks:
            return
        now = time.time_ns() // 1000
        with self.lock:
            for symbol, *trade in ticks:
                key = symbol, venue
                if key not in self.tapes:
                    self.tapes[key] = TradeTape()
                self.tapes[key].record(*trade, now)

    def record(self, venue, parsed, latency):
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
                latency,
                time.time() * 1000 - event_ms if event_ms is not None else None,
            )

    def snapshot(self, *, symbols=None):
        with self.lock:
            now = time.monotonic()
            self.last_read = now
            if self.worker is None or not self.worker.is_alive():
                self.worker = threading.Thread(
                    target=self.run, name="wedge-market-streams", daemon=True
                )
                self.worker.start()
            markets = {}
            for symbol in SYMBOLS if symbols is None else symbols:
                rows = []
                for venue in self.venues:
                    name, _, fee = FEEDS[venue]
                    tick = self.books.get((symbol, venue))
                    stamp, revision, bids, asks, latency, delay = tick or (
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
                    key = (symbol, venue)
                    https = venue in HTTP_VENUES
                    connected = venue in self.connected or key in self.connected_pairs
                    live = (
                        connected
                        and age is not None
                        and age <= MAX_AGE * 1000
                        and (delay is None or -10_000 <= delay + age <= 10_000)
                        and bid is not None
                        and ask is not None
                        and bid < ask
                    )
                    if live:
                        feed_state = "Live"
                    elif venue in self.failed_feeds or key in self.failed_feeds:
                        feed_state = "Poll failed" if https else "Reconnecting"
                    elif tick:
                        feed_state = "Stale"
                    else:
                        feed_state = (
                            "Waiting for snapshot"
                            if https or connected
                            else "Connecting"
                        )
                    rows.append(
                        dict(
                            venue=venue,
                            name=name,
                            revision=revision,
                            live=live,
                            feed_state=feed_state,
                            feed_transport="https" if https else "websocket",
                            bid=bid,
                            ask=ask,
                            bids=[dict(price=float(p), qty=float(q)) for p, q in bids],
                            asks=[dict(price=float(p), qty=float(q)) for p, q in asks],
                            spread_bps=(ask - bid) * 20_000 / (ask + bid)
                            if bid and ask
                            else None,
                            rtt_ms=None if venue in HTTP_VENUES else latency,
                            **({"request_ms": latency} if venue in HTTP_VENUES else {}),
                            fee_bps=fee,
                            age_ms=age,
                            event_lag_ms=delay,
                            updates_per_s=sum(
                                count
                                for sec, count in self.windows[symbol, venue]
                                if sec > now - 60
                            )
                            / 60,
                            connection=self.connection.get((symbol, venue)),
                            sequence_gaps=self.sequence_gaps[venue],
                            **(
                                self.tapes[symbol, venue].snapshot()
                                if (symbol, venue) in self.tapes
                                else {"trade_feed": venue in TRADE_VENUES}
                            ),
                        )
                    )
                markets[symbol] = rows
            return markets, dict(self.counts)

    @staticmethod
    def socket_reader(venue, symbol):
        if venue == "hyperliquid":
            return hyperliquid_book, [
                {
                    "method": "subscribe",
                    "subscription": {"type": channel, "coin": item.split("-")[0]},
                }
                for item in SYMBOLS
                for channel in ("l2Book", "trades")
            ]
        if venue == "dydx":
            return DydxBooks().apply, [
                {"type": "subscribe", "channel": channel, "id": item}
                for item in SYMBOLS
                for channel in ("v4_orderbook", "v4_trades")
            ]
        if venue == "lighter":
            return LighterBooks().apply, [
                {"type": "subscribe", "channel": f"order_book/{market}"}
                for market in LIGHTER_MARKETS.values()
            ]
        return ExtendedBook(symbol).apply, []

    async def stream(self, venue, tls, symbol=None):
        endpoint = FEEDS[venue][1]
        if symbol:
            endpoint += symbol
        backoff = 1
        connected, key = (
            (self.connected_pairs, (symbol, venue))
            if symbol
            else (self.connected, venue)
        )
        while self.active():
            decode, subscriptions = self.socket_reader(venue, symbol)
            try:
                async with connect(
                    endpoint,
                    ssl=tls,
                    open_timeout=5,
                    close_timeout=2,
                    ping_interval=10 if symbol else 5,
                    ping_timeout=12 if symbol else 5,
                    max_size=MAX_SNAPSHOT_BYTES if symbol else 4 * 1024 * 1024,
                    max_queue=4,
                ) as ws:
                    for message in subscriptions:
                        await ws.send(json.dumps(message))
                    with self.lock:
                        for item in (symbol,) if symbol else SYMBOLS:
                            self.books.pop((item, venue), None)
                            self.connection[item, venue] = (
                                self.connection.get((item, venue), 0) + 1
                            )
                        connected.add(key)
                        self.failed_feeds.discard(key)
                    while self.active():
                        message = json.loads(await asyncio.wait_for(ws.recv(), 20))
                        if venue == "lighter" and message.get("type") == "ping":
                            await ws.send('{"type":"pong"}')
                            continue
                        if venue in TRADE_VENUES:
                            self.record_trades(venue, trade_ticks(venue, message))
                        parsed = decode(message)
                        if parsed is not None:
                            self.record(venue, parsed, ws.latency * 1000 or None)
                            backoff = 1
            except FEED_ERRORS as exc:
                with self.lock:
                    self.failed_feeds.add(key)
                    connected.discard(key)
                    if " gap" in str(exc).lower():
                        self.sequence_gaps[venue] += 1
                LOG.warning(
                    "%s %s market stream reconnecting: %s", venue, symbol or "", exc
                )
            finally:
                with self.lock:
                    connected.discard(key)
            if self.active():
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    def active(self):
        return time.monotonic() - self.last_read < IDLE_AFTER

    async def poll(self, venue):
        with requests.Session() as session:
            session.headers["Cache-Control"] = "no-cache"
            for symbol in cycle(SYMBOLS):
                if not self.active():
                    return
                started = time.monotonic()
                delay = POLL_INTERVAL
                try:
                    update, latency = await asyncio.to_thread(
                        poll_book, session, venue, symbol
                    )
                    self.record(venue, update, latency)
                    with self.lock:
                        self.connected_pairs.add((symbol, venue))
                        self.failed_feeds.discard((symbol, venue))
                except FEED_ERRORS as exc:
                    with self.lock:
                        self.connected_pairs.discard((symbol, venue))
                        self.failed_feeds.add((symbol, venue))
                    LOG.warning("%s %s market snapshot failed: %s", venue, symbol, exc)
                    if (
                        isinstance(exc, requests.HTTPError)
                        and exc.response is not None
                        and exc.response.status_code == 429
                    ):
                        retry_after = exc.response.headers.get("Retry-After", "")
                        delay = (
                            max(15, min(int(retry_after), 120))
                            if retry_after.isdecimal()
                            else 30
                        )
                await asyncio.sleep(max(0, delay - (time.monotonic() - started)))

    def run(self):
        async def streams():
            tls = tls_context()
            tasks = []
            for venue in self.venues:
                if venue == "extended":
                    tasks.extend(self.stream(venue, tls, symbol) for symbol in SYMBOLS)
                elif venue in HTTP_VENUES:
                    tasks.append(self.poll(venue))
                else:
                    tasks.append(self.stream(venue, tls))
            await asyncio.gather(*tasks)

        asyncio.run(streams())
