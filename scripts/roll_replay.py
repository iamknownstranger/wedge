"""Write a bounded Wedge demo tape from synthetic inputs or retained Kafka books."""

import argparse
import gzip
import json
import random
import time
from pathlib import Path
from uuid import uuid4

from src.wedge.instruments import LIVE_INSTRUMENTS, VENUES
from src.wedge.replay import MAX_FRAMES, BookRollup

SEED_PRICES = (47_000, 1550, 62, 0.8, 0.075, 64, 0.42, 13, 21, 495)


def synthetic(seconds):
    rng = random.Random(8026)
    first = 1_788_710_400_000
    prices = dict(zip(LIVE_INSTRUMENTS, SEED_PRICES, strict=True))
    for seq in range(seconds + 1):
        stamp = first + seq * 1_000
        for symbol, instrument in LIVE_INSTRUMENTS.items():
            tick = float(instrument.price_step)
            price = prices[symbol] * (1 + rng.gauss(0, 0.00007))
            prices[symbol] = price
            for n, venue in enumerate(VENUES):
                if venue in instrument.unavailable:
                    continue
                premium = ((n - 2) * 0.000025 + rng.gauss(0, 0.000016)) * price
                mid = max(3, round((price + premium) / tick))
                half_spread = max(1, round(price * 0.000075 / tick))
                lot = max(0.001, min(50.0, 8000 / price))
                yield {
                    "instrument": symbol,
                    "venue": venue,
                    "received_ns": stamp * 1_000_000,
                    "source_timestamp_ms": stamp - (10 + rng.randint(0, 42)),
                    "ws_rtt_ms": round(18 + n * 12 + rng.random() * 8, 1),
                    "bids": [
                        {
                            "price": round(
                                (mid - half_spread - i) * tick, instrument.price_places
                            ),
                            "qty": round(lot * rng.uniform(0.2, 1.4), 6),
                        }
                        for i in range(5)
                    ],
                    "asks": [
                        {
                            "price": round(
                                (mid + half_spread + i) * tick, instrument.price_places
                            ),
                            "qty": round(lot * rng.uniform(0.2, 1.4), 6),
                        }
                        for i in range(5)
                    ],
                }


def retained_books(broker, topic, seconds):
    from confluent_kafka import Consumer, KafkaError, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": f"wedge-replay-{uuid4().hex}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
        }
    )
    try:
        metadata = consumer.list_topics(topic=topic, timeout=10)
        if list(metadata.topics[topic].partitions) != [0]:
            raise ValueError(
                "Replay export expects Wedge's single-partition venue_books topic"
            )
        _, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=5)
        lookback = int(time.time() * 1000) - seconds * 1_000
        start = consumer.offsets_for_times(
            [TopicPartition(topic, 0, lookback)], timeout=5
        )[0]
        if start.offset < 0 or start.offset >= high:
            return
        consumer.assign([start])
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if error := message.error():
                if (
                    error.code() == KafkaError._PARTITION_EOF
                    and message.offset() >= high
                ):
                    return
                raise RuntimeError(str(error))
            if message.offset() >= high:
                return
            yield json.loads(message.value())
            if message.offset() + 1 >= high:
                return
        raise TimeoutError("Replay export exceeded its 90-second read window")
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, default=Path("cloud/data/wedge-replay.json.gz")
    )
    parser.add_argument("--seconds", type=int, default=900)
    parser.add_argument("--bucket-seconds", type=int, default=10)
    parser.add_argument("--broker")
    parser.add_argument("--topic")
    args = parser.parse_args()
    if (
        args.bucket_seconds < 1
        or args.seconds < args.bucket_seconds * 2
        or args.seconds // args.bucket_seconds > MAX_FRAMES
        or bool(args.broker) != bool(args.topic)
    ):
        parser.error(
            "Supply a bounded window of 2–360 buckets and provide both --broker and --topic for capture."
        )
    if args.broker and args.output.resolve().is_relative_to(
        Path("cloud/data").resolve()
    ):
        parser.error("Write captured venue data to a separate path outside cloud/data.")
    rollup = BookRollup(args.bucket_seconds * 1000)
    events = (
        retained_books(args.broker, args.topic, args.seconds)
        if args.broker
        else synthetic(args.seconds)
    )
    for event in events:
        rollup.add(event)
    tape = rollup.result("captured" if args.broker else "synthetic")
    if len(tape["frames"]) < 2:
        raise SystemExit("At least two completed frames are required.")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(tape, separators=(",", ":"), allow_nan=False).encode()
    packed = gzip.compress(payload, mtime=0)
    temp = args.output.with_suffix(".tmp")
    temp.write_bytes(packed)
    temp.replace(args.output)
    print(
        f"{tape['input_records']:,} events → {len(tape['frames'])} frames, {len(packed):,} compressed bytes"
    )


if __name__ == "__main__":
    main()
