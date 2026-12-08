"""Kraken WebSocket v2 L2 order books to Kafka."""

import argparse
import asyncio
import json
import logging
import os
import signal
import time
import zlib
from datetime import datetime
from decimal import Decimal
from uuid import uuid4

import websockets

from .kafka_producer import KafkaPublisher
from .tls import tls_context

LOG = logging.getLogger(__name__)
TOPIC = "l2_orderbook"


def now_ms():
    return time.time_ns() // 1_000_000


def event_ms(value, fallback_ms=None):
    if not value:
        return now_ms() if fallback_ms is None else fallback_ms
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


class OrderBook:
    def __init__(self):
        self.bids = {}
        self.asks = {}
        self.ready = False

    def apply(self, kind, data, fallback_ms=None):
        if kind == "snapshot":
            self.bids.clear()
            self.asks.clear()
            self.ready = True
        elif not self.ready:
            raise ValueError("book update received before snapshot")
        for side in ("bids", "asks"):
            book = getattr(self, side)
            for level in data.get(side, []):
                price, qty = Decimal(level["price"]), Decimal(level["qty"])
                if qty == 0:
                    book.pop(price, None)
                else:
                    # Replace the key too, preserving the latest transmitted scale.
                    book.pop(price, None)
                    book[price] = qty
            ordered = sorted(book, reverse=(side == "bids"))
            for price in ordered[10:]:
                del book[price]
        if "checksum" in data and self.checksum() != data["checksum"]:
            raise ValueError(f"book checksum mismatch for {data['symbol']}")
        return {
            "asset": data["symbol"].split("/")[0],
            "instrument": data["symbol"],
            "venue": "kraken",
            "timestamp": event_ms(data.get("timestamp"), fallback_ms),
            "bids": self.levels("bids"),
            "asks": self.levels("asks"),
        }

    def levels(self, side):
        book = getattr(self, side)
        return [
            {"price": float(price), "qty": float(book[price])}
            for price in sorted(book, reverse=(side == "bids"))
        ]

    def checksum(self):
        def digits(value):
            return format(value, "f").replace(".", "").lstrip("0")

        parts = []
        for side in ("asks", "bids"):
            book = getattr(self, side)
            for price in sorted(book, reverse=(side == "bids")):
                parts.extend((digits(price), digits(book[price])))
        return zlib.crc32("".join(parts).encode())


class BookSession:
    def __init__(self, identifier):
        self.identifier = identifier
        self.books = {}

    def ticks(self, message, sequence, received_ns):
        for index, data in enumerate(message["data"]):
            symbol = data["symbol"]
            if symbol not in self.books:
                self.books[symbol] = OrderBook()
            tick = self.books[symbol].apply(
                message["type"], data, received_ns // 1_000_000
            )
            tick.update(
                event_id=f"{self.identifier}:{sequence:016}:{index:03}",
                received_ns=received_ns,
            )
            yield tick


def book_frame(message):
    return message.get("channel") == "book" and message.get("type") in (
        "snapshot",
        "update",
    )


async def publish_tick(publisher, tick, topic=TOPIC, timestamp=None):
    key = f"{tick.get('venue', 'kraken')}:{tick.get('instrument') or tick['asset']}"
    await publisher.publish(
        topic,
        key.encode(),
        json.dumps(tick, separators=(",", ":")).encode(),
        timestamp=timestamp,
    )


async def stream(publisher, symbols, capture=None, *, metrics=False, trades=None):
    delay = 1
    while True:
        try:
            session = BookSession(uuid4().hex)
            sequence = 0
            pending = []
            async with websockets.connect(
                "wss://ws.kraken.com/v2",
                ping_interval=5 if metrics else 20,
                ssl=tls_context(),
            ) as ws:
                await ws.send(
                    json.dumps(
                        {
                            "method": "subscribe",
                            "params": {
                                "channel": "book",
                                "symbol": symbols,
                                "depth": 10,
                                "snapshot": True,
                            },
                        }
                    )
                )
                if trades is not None:
                    await ws.send(
                        json.dumps(
                            {
                                "method": "subscribe",
                                "params": {
                                    "channel": "trade",
                                    "symbol": symbols,
                                    "snapshot": False,
                                },
                            }
                        )
                    )
                async for raw in ws:
                    received_ns = time.time_ns()
                    publisher.poll()
                    message = json.loads(raw, parse_float=Decimal, parse_int=Decimal)
                    if (
                        message.get("method") == "subscribe"
                        and message.get("success") is False
                    ):
                        raise ValueError(
                            f"subscription rejected: {message.get('error')}"
                        )
                    if trades is not None and message.get("channel") == "trade":
                        for row in message["data"]:
                            trades(row, received_ns // 1000)
                        continue
                    if not book_frame(message):
                        continue
                    sequence += 1
                    if capture is not None:
                        pending.append(
                            json.dumps(
                                {
                                    "version": 1,
                                    "session": session.identifier,
                                    "sequence": sequence,
                                    "received_ns": received_ns,
                                    "frame": raw
                                    if isinstance(raw, str)
                                    else raw.decode(),
                                }
                            )
                            + "\n"
                        )
                        if len(pending) == 128:
                            capture.writelines(pending)
                            pending.clear()
                    for tick, data in zip(
                        session.ticks(message, sequence, received_ns), message["data"]
                    ):
                        if metrics:
                            tick.update(
                                source_timestamp_ms=tick["timestamp"]
                                if data.get("timestamp")
                                else None,
                                ws_rtt_ms=ws.latency * 1000 if ws.latency else None,
                            )
                        await publish_tick(publisher, tick)
                    delay = 1
                raise ConnectionError("Kraken websocket closed")
        except (
            OSError,
            websockets.exceptions.WebSocketException,
            ValueError,
            KeyError,
        ) as exc:
            LOG.warning(
                "Kraken stream interrupted: %s; reconnecting in %ss", exc, delay
            )
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)
        finally:
            if capture is not None:
                capture.writelines(pending)
                capture.flush()


async def mock(publisher):
    i = 0
    identifier = uuid4().hex
    while True:
        price = 60000 + (i % 20) * 10
        received_ns = time.time_ns()
        tick = {
            "asset": "BTC",
            "instrument": "BTC/USD",
            "timestamp": received_ns // 1_000_000,
            "event_id": f"{identifier}:{i:016}",
            "received_ns": received_ns,
            "bids": [
                {"price": price - j, "qty": round(1 + j / 10 + (i % 8) / 10, 2)}
                for j in range(10)
            ],
            "asks": [
                {
                    "price": price + 1 + j,
                    "qty": round(1 + j / 10 + ((7 - i % 8) / 10), 2),
                }
                for j in range(10)
            ],
        }
        await publish_tick(publisher, tick)
        i += 1
        await asyncio.sleep(1)


async def main(mock_mode, capture=None):
    publisher = KafkaPublisher()
    loop = asyncio.get_running_loop()
    symbols = [
        s.strip()
        for s in os.getenv("OPENALPHA_SYMBOLS", "BTC/USD,ETH/USD,SOL/USD").split(",")
        if s.strip()
    ]
    task = asyncio.create_task(
        mock(publisher) if mock_mode else stream(publisher, symbols, capture)
    )
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        pass
    finally:
        await publisher.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--mock", action="store_true")
    mode.add_argument(
        "--capture", help="record raw Kraken book frames to a new JSONL file"
    )
    args = parser.parse_args()
    if args.capture:
        with open(args.capture, "x", encoding="utf-8") as capture:
            asyncio.run(main(False, capture))
    else:
        asyncio.run(main(args.mock))
