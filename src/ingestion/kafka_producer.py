"""Nonblocking Kafka publishing with bounded librdkafka queues."""

import asyncio
import os


class KafkaPublisher:
    def __init__(self, broker=None):
        from confluent_kafka import Producer

        self.producer = Producer(
            {
                "bootstrap.servers": broker
                or os.getenv(
                    "OPENDEX_BROKER", os.getenv("OPENALPHA_BROKER", "localhost:9092")
                ),
                "enable.idempotence": True,
                "compression.type": "zstd",
                "linger.ms": 20,
                "queue.buffering.max.messages": 100000,
                "queue.buffering.max.kbytes": 65536,
            }
        )
        self.failure = None
        self.delivered_messages = 0

    def _delivery(self, error, message):
        if error is not None:
            self.failure = RuntimeError(f"Kafka delivery failed: {error}")
            return
        self.delivered_messages += 1

    def poll(self):
        self.producer.poll(0)
        if self.failure:
            raise self.failure

    async def publish(self, topic, key, value, timestamp=None):
        while True:
            self.poll()
            try:
                kwargs = {
                    "topic": topic,
                    "key": key,
                    "value": value,
                    "on_delivery": self._delivery,
                }
                if timestamp is not None:
                    kwargs["timestamp"] = timestamp
                self.producer.produce(**kwargs)
                return
            except BufferError:
                await asyncio.sleep(0.05)

    async def flush(self):
        flushing = asyncio.create_task(asyncio.to_thread(self.producer.flush, 10))
        try:
            remaining = await asyncio.shield(flushing)
        except asyncio.CancelledError:
            await flushing
            raise
        if self.failure:
            raise self.failure
        if remaining:
            raise RuntimeError(f"Kafka flush left {remaining} messages undelivered")

    async def close(self):
        await self.flush()
