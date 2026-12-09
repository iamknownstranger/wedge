"""Bounded shared public spot order books for the hosted desk."""

import asyncio
import json
import logging
import time
from decimal import Decimal
from itertools import cycle

import requests
from websockets.asyncio.client import connect

from cloud.streams import (
    FEED_ERRORS,
    FEEDS,
    SPOT_VENUES,
    SYMBOLS,
    VenueStreams,
    level,
)
from src.ingestion.l2_streamer import BookSession, book_frame
from src.ingestion.spot_books import Bitstamp

LOG = logging.getLogger(__name__)


class SpotDecoder:
    def __init__(self, venue):
        self.venue = venue
        self.sequence = 0
        if venue == "kraken":
            self.book = BookSession("cloud")
            self.subscriptions = [
                {
                    "method": "subscribe",
                    "params": {
                        "channel": "book",
                        "symbol": [s.replace("-", "/") for s in SYMBOLS],
                        "depth": 10,
                        "snapshot": True,
                    },
                }
            ]
        else:
            self.book = Bitstamp(SYMBOLS)
            self.subscriptions = self.book.subscription()

    def decode(self, message):
        if self.venue == "kraken":
            if message.get("method") == "subscribe" and message.get("success") is False:
                raise ValueError("Kraken subscription rejected")
            if not book_frame(message):
                return []
            self.sequence += 1
            ticks = self.book.ticks(message, self.sequence, time.time_ns())
            return [
                self.convert(
                    tick["instrument"].replace("/", "-"),
                    tick["bids"],
                    tick["asks"],
                    tick.get("timestamp"),
                )
                for tick in ticks
            ]
        snapshot = self.book.receive(message)
        return (
            [
                self.convert(
                    snapshot.symbol, snapshot.bids, snapshot.asks, snapshot.event_ms
                )
            ]
            if snapshot
            else []
        )

    @staticmethod
    def convert(symbol, bids, asks, stamp):
        return (
            symbol,
            tuple(
                [(Decimal(str(row["price"])), Decimal(str(row["qty"]))) for row in side]
                for side in (bids, asks)
            ),
            stamp,
        )


class SpotStreams(VenueStreams):
    def __init__(self):
        super().__init__(SPOT_VENUES)

    async def poll(self, venue):
        with requests.Session() as session:
            for symbol in cycle(SYMBOLS):
                if not self.active():
                    return
                started = time.monotonic()
                try:
                    parsed = await asyncio.to_thread(
                        self.coinbase_snapshot, session, symbol
                    )
                    self.record(venue, parsed, (time.monotonic() - started) * 1000)
                    with self.lock:
                        self.connected_pairs.add((symbol, venue))
                        self.failed_feeds.discard((symbol, venue))
                except FEED_ERRORS as exc:
                    with self.lock:
                        self.connected_pairs.discard((symbol, venue))
                        self.failed_feeds.add((symbol, venue))
                    LOG.warning("Coinbase %s snapshot failed: %s", symbol, exc)
                await asyncio.sleep(max(0.5, 1 - (time.monotonic() - started)))

    @staticmethod
    def coinbase_snapshot(session, symbol):
        url = f"https://api.exchange.coinbase.com/products/{symbol}/book"
        with session.get(
            url, params={"level": 2}, timeout=(2, 3), stream=True, allow_redirects=False
        ) as response:
            response.raise_for_status()
            payload = bytearray()
            for chunk in response.iter_content(chunk_size=16384):
                payload.extend(chunk)
                if len(payload) > 4 * 1024 * 1024:
                    raise ValueError("Coinbase snapshot exceeded size limit")
            data = json.loads(payload)
        sides = tuple(
            [level(row[0], row[1]) for row in data[side][:10]]
            for side in ("bids", "asks")
        )
        return symbol, sides, None

    async def stream(self, venue, tls, symbol=None):
        backoff = 1
        while self.active():
            decoder = SpotDecoder(venue)
            try:
                async with connect(
                    FEEDS[venue][1],
                    ssl=tls,
                    open_timeout=5,
                    close_timeout=2,
                    ping_interval=5,
                    ping_timeout=10,
                    max_size=4 * 1024 * 1024,
                    max_queue=4,
                ) as ws:
                    for subscription in decoder.subscriptions:
                        await ws.send(json.dumps(subscription))
                    with self.lock:
                        for item in SYMBOLS:
                            self.books.pop((item, venue), None)
                            self.connection[item, venue] = (
                                self.connection.get((item, venue), 0) + 1
                            )
                        self.connected.add(venue)
                        self.failed_feeds.discard(venue)
                    while self.active():
                        message = json.loads(
                            await asyncio.wait_for(ws.recv(), 20), parse_float=Decimal
                        )
                        for parsed in decoder.decode(message):
                            self.record(venue, parsed, ws.latency * 1000 or None)
                            backoff = 1
            except FEED_ERRORS as exc:
                with self.lock:
                    self.failed_feeds.add(venue)
                LOG.warning("%s spot stream reconnecting: %s", venue, exc)
            finally:
                with self.lock:
                    self.connected.discard(venue)
            if self.active():
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)
