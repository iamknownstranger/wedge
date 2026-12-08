import gzip
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from scripts.roll_storage import (
    OffsetRange,
    archive,
    disk_used_percent,
    maintain,
    roll_topic,
    topic_name,
)


class StorageRollTests(unittest.TestCase):
    def test_pressure_uses_available_space_and_includes_exact_threshold(self):
        args = SimpleNamespace(
            data_dir=Path("/data"),
            apply=False,
            broker="kafka",
            run="demo",
            archive_dir=Path("/archive"),
            keep_minutes=10,
            batch_records=5,
        )
        with patch(
            "scripts.roll_storage.os.statvfs",
            return_value=SimpleNamespace(f_blocks=110, f_bfree=20, f_bavail=10),
        ):
            self.assertEqual(disk_used_percent(args.data_dir), 90)
            with patch(
                "scripts.roll_storage.roll_topic", return_value={"status": "plan"}
            ) as roll:
                self.assertEqual(maintain(args), {"used_percent": 90, "status": "plan"})
                roll.assert_called_once()
        with patch("scripts.roll_storage.disk_used_percent", return_value=89.99):
            with patch("scripts.roll_storage.roll_topic") as roll:
                self.assertEqual(maintain(args)["status"], "below_threshold")
                roll.assert_not_called()

    def test_archive_restarts_from_receipt_and_checks_integrity(self):
        offsets = OffsetRange("cluster", "topic_id", "wedge-demo-venue_books", 4, 6)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            rows = [
                {"offset": 4, "value_base64": "QQ=="},
                {"offset": 5, "value_base64": "Qg=="},
            ]
            self.assertEqual(archive(path, offsets, iter(rows)), 6)
            (packed,) = path.glob("*.jsonl.gz")
            with gzip.open(packed) as file:
                self.assertEqual([json.loads(line) for line in file], rows)
            self.assertEqual(archive(path, offsets, iter(())), 6)
            packed.write_bytes(b"corrupt")
            with self.assertRaisesRegex(ValueError, "verification"):
                archive(path, offsets, iter(()))

    def test_incomplete_range_creates_no_receipt(self):
        offsets = OffsetRange("cluster", "topic", "wedge-demo-venue_books", 4, 6)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            with self.assertRaisesRegex(ValueError, "entire requested range"):
                archive(path, offsets, iter([{"offset": 4}]))
            self.assertEqual(list(path.iterdir()), [])


@unittest.skipUnless(
    os.getenv("WEDGE_TEST_BROKER"), "requires a disposable Kafka topic"
)
class StorageRollBrokerTests(unittest.TestCase):
    def test_archive_then_reclaim_preserves_recent_offsets(self):
        broker = os.environ["WEDGE_TEST_BROKER"]
        run = "storage_test_" + uuid4().hex[:10]
        topic = topic_name(run)
        admin = AdminClient({"bootstrap.servers": broker})
        admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=10)[topic].result()
        producer = Producer({"bootstrap.servers": broker})
        now = int(time.time() * 1000)
        for i in range(4):
            producer.produce(
                topic,
                key=b"test",
                value=str(i).encode(),
                timestamp=now - 3_600_000 if i < 3 else now,
            )
        self.assertEqual(producer.flush(10), 0)
        consumer = Consumer({"bootstrap.servers": broker, "group.id": run})
        try:
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory)
                self.assertEqual(
                    roll_topic(broker, run, path, 10, 20)["end_exclusive"], 3
                )
                self.assertEqual(list(path.iterdir()), [])
                result = roll_topic(broker, run, path, 10, 20, apply=True)
                self.assertEqual(result["end_exclusive"], 3)
                self.assertEqual(
                    consumer.get_watermark_offsets(
                        TopicPartition(topic, 0), timeout=10
                    ),
                    (3, 4),
                )
                (packed,) = path.glob("*.jsonl.gz")
                with gzip.open(packed) as file:
                    self.assertEqual(
                        [json.loads(line)["offset"] for line in file], [0, 1, 2]
                    )
        finally:
            consumer.close()
            admin.delete_topics([topic], request_timeout=10)[topic].result()
