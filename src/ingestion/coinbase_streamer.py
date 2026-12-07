"""Coinbase Exchange public Level 2 batch feed to Kafka."""

import asyncio
import json
import logging
import os
import signal
import time
from decimal import Decimal, InvalidOperation
from uuid import uuid4

import websockets
from sortedcontainers import SortedDict

from .kafka_producer import KafkaPublisher
from .l2_streamer import event_ms, publish_tick
from .tls import tls_context

LOG = logging.getLogger(__name__)
URL = "wss://ws-feed.exchange.coinbase.com"


class CoinbaseBook:
    def __init__(self):
        self.bids = SortedDict()
        self.asks = SortedDict()
        self.ready = False

    def apply(self, message):
        if message["type"] == "snapshot":
            self.bids.clear()
            self.asks.clear()
            for price, quantity in message["bids"]:
                self.update(self.bids, price, quantity)
            for price, quantity in message["asks"]:
                self.update(self.asks, price, quantity)
            self.ready = True
        elif self.ready:
            sides = {"buy": self.bids, "sell": self.asks}
            for side, price, quantity in message["changes"]:
                self.update(sides[side], price, quantity)
        else:
            raise ValueError("Coinbase update received before snapshot.")

    @staticmethod
    def update(book, price, quantity):
        price, quantity = Decimal(price), Decimal(quantity)
        if (
            not price.is_finite()
            or not quantity.is_finite()
            or price <= 0
            or quantity < 0
        ):
            raise ValueError("Invalid Coinbase price level.")
        if quantity == 0:
            book.pop(price, None)
        else:
            book[price] = quantity

    def top(self):
        def rows(items):
            return [
                {"price": float(price), "qty": float(quantity)}
                for price, quantity in items
            ]

        return rows(reversed(self.bids.items()[-10:])), rows(self.asks.items()[:10])


async def stream(publisher, products, *, metrics=False):
    delay = 1
    while True:
        try:
            session = uuid4().hex
            books = {product: CoinbaseBook() for product in products}
            sequence = 0
            async with websockets.connect(
                URL,
                ssl=tls_context(),
                ping_interval=5 if metrics else 20,
                max_size=16 * 1024 * 1024,
            ) as ws:
                await ws.send(
                    json.dumps(
                        {
                            "type": "subscribe",
                            "product_ids": products,
                            "channels": ["level2_batch"],
                        }
                    )
                )
                async for payload in ws:
                    received = time.time_ns()
                    message = json.loads(payload)
                    kind = message.get("type")
                    if kind == "error":
                        raise ValueError(
                            message.get("message", "Coinbase subscription failed.")
                        )
                    if kind not in ("snapshot", "l2update"):
                        continue
                    product = message["product_id"]
                    book = books[product]
                    book.apply(message)
                    bids, asks = book.top()
                    sequence += 1
                    tick = {
                        "asset": product.split("-")[0],
                        "instrument": product.replace("-", "/", 1),
                        "venue": "coinbase",
                        "timestamp": event_ms(
                            message.get("time"), received // 1_000_000
                        ),
                        "event_id": f"{session}:{sequence:016}",
                        "received_ns": received,
                        "bids": bids,
                        "asks": asks,
                    }
                    if metrics:
                        tick.update(
                            source_timestamp_ms=tick["timestamp"]
                            if message.get("time")
                            else None,
                            ws_rtt_ms=ws.latency * 1000 if ws.latency else None,
                        )
                    await publish_tick(publisher, tick)
                    delay = 1
                raise ConnectionError("Coinbase WebSocket closed.")
        except (
            OSError,
            websockets.exceptions.WebSocketException,
            KeyError,
            ValueError,
            InvalidOperation,
        ) as exc:
            LOG.warning(
                "Coinbase feed interrupted: %s. Reconnecting in %ss.", exc, delay
            )
            await asyncio.sleep(delay)
            delay = min(30, delay * 2)


async def main():
    publisher = KafkaPublisher()
    products = [
        product.strip()
        for product in os.getenv(
            "OPENDEX_COINBASE_PRODUCTS", "BTC-USD,ETH-USD,SOL-USD"
        ).split(",")
        if product.strip()
    ]
    if not products:
        raise ValueError("Set at least one Coinbase product.")
    task = asyncio.create_task(stream(publisher, products))
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        pass
    finally:
        await publisher.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
