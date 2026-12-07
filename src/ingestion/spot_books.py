"""Public USD spot-book adapters for Bitstamp, Bitfinex and Gemini."""

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from uuid import uuid4

import websockets

from .l2_streamer import publish_tick
from .tls import tls_context

LOG = logging.getLogger(__name__)
DEPTH = 10


@dataclass(frozen=True)
class Snapshot:
    symbol: str
    bids: list
    asks: list
    event_ms: int | None


def levels(rows, descending):
    result = []
    for raw_price, raw_size in rows:
        price, size = Decimal(raw_price), Decimal(raw_size)
        if not price.is_finite() or not size.is_finite() or price <= 0 or size <= 0:
            raise ValueError("Invalid public book level")
        result.append({"price": float(price), "qty": float(size)})
    result.sort(key=lambda level: level["price"], reverse=descending)
    return result[:DEPTH]


class SnapshotFeed:
    def __init__(self, products):
        self.products = {
            product.lower().replace("-", ""): product for product in products
        }
        self.latest = {}

    def accept(self, key, seq, event_ms, data):
        symbol = self.products.get(key)
        if symbol is None or seq <= self.latest.get(symbol, -1):
            return None
        bids, asks = levels(data["bids"], True), levels(data["asks"], False)
        self.latest[symbol] = seq
        return Snapshot(symbol, bids, asks, event_ms)


class Bitstamp(SnapshotFeed):
    url = "wss://ws.bitstamp.net"

    def subscription(self):
        return [
            {"event": "bts:subscribe", "data": {"channel": f"order_book_{key}"}}
            for key in self.products
        ]

    def receive(self, message):
        event = message.get("event")
        if event in {"bts:error", "bts:request_reconnect"}:
            raise ValueError(f"Bitstamp requested resubscription ({event})")
        if event != "data":
            return None
        channel = message["channel"]
        prefix = "order_book_"
        if not channel.startswith(prefix):
            return None
        data = message["data"]
        exchange_time = int(data["microtimestamp"])
        return self.accept(
            channel[len(prefix) :], exchange_time, exchange_time // 1000, data
        )


class Gemini(SnapshotFeed):
    url = "wss://ws.gemini.com"

    def subscription(self):
        return [
            {
                "method": "SUBSCRIBE",
                "params": [f"{key}@depth10" for key in self.products],
                "id": 1,
            }
        ]

    def receive(self, message):
        if "status" in message and message["status"] != 200:
            raise ValueError("Gemini rejected the depth subscription")
        if "lastUpdateId" not in message:
            return None
        # Partial depth snapshots omit an exchange event timestamp.
        return self.accept(
            message["symbol"].lower(), int(message["lastUpdateId"]), None, message
        )


class Bitfinex:
    url = "wss://api-pub.bitfinex.com/ws/2"
    sequence_flags = 65536 | 32768

    def __init__(self, products):
        self.products = {}
        for product in products:
            base, quote = product.split("-")
            separator = ":" if len(base) > 3 or len(quote) > 3 else ""
            self.products[f"t{base}{separator}{quote}"] = product
        self.channels = {}
        self.books = {}
        self.last_sequence = None

    def subscription(self):
        return [
            {"event": "conf", "flags": self.sequence_flags},
            *[
                {
                    "event": "subscribe",
                    "channel": "book",
                    "symbol": key,
                    "prec": "P0",
                    "len": "25",
                    "freq": "F0",
                }
                for key in self.products
            ],
        ]

    def control(self, message):
        event = message.get("event")
        if (
            event == "error"
            or (event == "conf" and message.get("status") != "OK")
            or (
                event == "info"
                and (
                    message.get("code") in {20051, 20060, 20061}
                    or message.get("platform", {}).get("status", 1) != 1
                )
            )
        ):
            raise ValueError("Bitfinex subscription requires a new snapshot")
        if event == "subscribed" and message.get("channel") == "book":
            self.channels[message["chanId"]] = self.products[message["symbol"]]

    def receive(self, message):
        if isinstance(message, dict):
            self.control(message)
            return None
        channel, payload, sequence, event_ms = message
        if self.last_sequence is not None and sequence != self.last_sequence + 1:
            raise ValueError("Bitfinex WebSocket sequence gap")
        self.last_sequence = sequence
        symbol = self.channels.get(channel)
        if symbol is None or payload == "hb":
            return None
        if not payload or isinstance(payload[0], list):
            self.books[symbol] = ({}, {})
            updates = payload
        else:
            if symbol not in self.books:
                raise ValueError("Bitfinex update arrived before snapshot")
            updates = [payload]

        bids, asks = self.books[symbol]
        for raw_price, count, amount in updates:
            price, size = Decimal(raw_price), Decimal(amount)
            if (
                not price.is_finite()
                or not size.is_finite()
                or price <= 0
                or size == 0
                or count < 0
            ):
                raise ValueError("Invalid Bitfinex level")
            book = bids if size > 0 else asks
            if count > 0:
                book[price] = abs(size)
            else:
                book.pop(price, None)
        return Snapshot(
            symbol, levels(bids.items(), True), levels(asks.items(), False), event_ms
        )


ADAPTERS = {"bitstamp": Bitstamp, "bitfinex": Bitfinex, "gemini": Gemini}


async def stream(publisher, venue, products):
    delay = 1
    while True:
        adapter = ADAPTERS[venue](products)
        session = uuid4().hex
        sequence = 0
        try:
            async with websockets.connect(
                adapter.url,
                ssl=tls_context(),
                ping_interval=5,
                max_size=4 * 1024 * 1024,
            ) as ws:
                for subscription in adapter.subscription():
                    await ws.send(json.dumps(subscription))
                async for frame in ws:
                    received = time.time_ns()
                    snapshot = adapter.receive(json.loads(frame, parse_float=Decimal))
                    if snapshot is None:
                        continue
                    sequence += 1
                    await publish_tick(
                        publisher,
                        {
                            "asset": snapshot.symbol.split("-")[0],
                            "instrument": snapshot.symbol.replace("-", "/"),
                            "venue": venue,
                            "timestamp": (
                                snapshot.event_ms
                                if snapshot.event_ms is not None
                                else received // 1_000_000
                            ),
                            "source_timestamp_ms": snapshot.event_ms,
                            "ws_rtt_ms": ws.latency * 1000 if ws.latency else None,
                            "event_id": f"{session}:{sequence:016}",
                            "received_ns": received,
                            "bids": snapshot.bids,
                            "asks": snapshot.asks,
                        },
                    )
                    delay = 1
                raise ConnectionError("WebSocket closed")
        except (
            OSError,
            websockets.exceptions.WebSocketException,
            InvalidOperation,
            ValueError,
            KeyError,
            TypeError,
        ) as exc:
            LOG.warning(
                "%s feed interrupted: %s. Reconnecting in %ss.", venue, exc, delay
            )
        finally:
            publisher.mark_disconnected(venue)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 30)
