"""Archive old Wedge venue-book records when the broker filesystem reaches 90%."""

import argparse
import base64
import fcntl
import gzip
import hashlib
import json
import os
import re
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, TopicCollection, TopicPartition
from confluent_kafka.admin import AdminClient

THRESHOLD = 90
PARTITION = 0


@dataclass(frozen=True)
class OffsetRange:
    cluster: str
    topic_id: str
    topic: str
    start: int
    end: int

    def identity(self):
        return self.cluster, self.topic_id

    def filename(self):
        return f"{self.topic}.{self.cluster}.{self.topic_id}.{self.start:020d}"


def disk_used_percent(path):
    stats = os.statvfs(path)
    used = stats.f_blocks - stats.f_bfree
    total = used + stats.f_bavail
    if total <= 0:
        raise OSError("Cannot measure available broker storage")
    return 100 * used / total


def topic_name(run):
    if not re.fullmatch("[a-z0-9_]{1,40}", run):
        raise ValueError("Invalid Wedge run ID")
    return f"wedge-{run}-venue_books"


def identity(admin, topic):
    metadata = admin.list_topics(timeout=5)
    if topic not in metadata.topics or set(metadata.topics[topic].partitions) != {
        PARTITION
    }:
        raise ValueError("Expected an existing single-partition raw venue book topic")
    detail = admin.describe_topics(TopicCollection([topic]), request_timeout=8)[
        topic
    ].result()
    uuid = detail.topic_id
    if uuid is None or not (
        uuid.get_most_significant_bits() or uuid.get_least_significant_bits()
    ):
        raise RuntimeError("Kafka did not provide a stable topic identity")
    to_urlsafe = str.maketrans("+/", "-_")
    cluster = (metadata.cluster_id or "").translate(to_urlsafe)
    topic_id = str(uuid).translate(to_urlsafe)
    if (
        not cluster
        or not topic_id
        or not all(
            re.fullmatch("[A-Za-z0-9_-]+", value) for value in (cluster, topic_id)
        )
    ):
        raise RuntimeError("Kafka did not provide a stable topic identity")
    return cluster, topic_id


def encode_bytes(value):
    return base64.b64encode(value).decode("ascii") if value is not None else None


def raw_records(consumer, offsets):
    consumer.assign([TopicPartition(offsets.topic, PARTITION, offsets.start)])
    expected = offsets.start
    deadline = time.monotonic() + 120
    while expected < offsets.end and time.monotonic() < deadline:
        message = consumer.poll(1)
        if message is None:
            continue
        if error := message.error():
            raise RuntimeError(f"Kafka read failed: {error}")
        if (
            message.offset() != expected
            or message.topic() != offsets.topic
            or message.partition() != PARTITION
        ):
            raise RuntimeError(
                f"Unexpected record at offset {expected}; refusing to reclaim data"
            )
        yield {
            "offset": expected,
            "timestamp": message.timestamp(),
            "key_base64": encode_bytes(message.key()),
            "value_base64": encode_bytes(message.value()),
            "headers": [
                (name, encode_bytes(value)) for name, value in (message.headers() or ())
            ],
        }
        expected += 1
    if expected != offsets.end:
        raise TimeoutError("Kafka archive read did not finish within 120 seconds")


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def archive(directory, offsets, records):
    stem = offsets.filename()
    target = directory / f"{stem}.jsonl.gz"
    receipt = directory / f"{stem}.manifest.json"
    if receipt.is_file():
        manifest = json.loads(receipt.read_text())
        end = manifest["end_exclusive"]
        if (
            manifest.get("version") != 1
            or manifest.get("cluster") != offsets.cluster
            or manifest.get("topic_id") != offsets.topic_id
            or manifest.get("topic") != offsets.topic
            or manifest.get("partition") != PARTITION
            or manifest.get("start") != offsets.start
            or not offsets.start < end <= offsets.end
            or manifest.get("records") != end - offsets.start
            or manifest.get("sha256") != sha256(target)
        ):
            raise ValueError("Existing archive receipt failed verification")
        # A previous invocation may have stopped just before syncing the directory.
        sync_directory(directory)
        return end
    temporary = []
    try:
        with tempfile.NamedTemporaryFile(
            dir=directory, prefix=".roll-", delete=False
        ) as file:
            tmp = Path(file.name)
            temporary.append(tmp)
            expected = offsets.start
            with gzip.GzipFile(
                filename="", mode="wb", fileobj=file, mtime=0, compresslevel=3
            ) as packed:
                for row in records:
                    if row["offset"] != expected or expected >= offsets.end:
                        raise ValueError("Cannot archive a noncontiguous offset range")
                    packed.write(
                        json.dumps(row, separators=(",", ":")).encode() + b"\n"
                    )
                    expected += 1
            if expected != offsets.end:
                raise ValueError("Archive did not receive the entire requested range")
            file.flush()
            os.fsync(file.fileno())
        manifest = {
            "version": 1,
            "cluster": offsets.cluster,
            "topic_id": offsets.topic_id,
            "topic": offsets.topic,
            "partition": PARTITION,
            "start": offsets.start,
            "end_exclusive": offsets.end,
            "records": offsets.end - offsets.start,
            "sha256": sha256(tmp),
        }
        with tempfile.NamedTemporaryFile(
            dir=directory, mode="w", prefix=".roll-", delete=False
        ) as file:
            manifest_tmp = Path(file.name)
            temporary.append(manifest_tmp)
            json.dump(manifest, file, indent=2)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        tmp.replace(target)
        # Make the archive name durable before publishing its receipt.
        sync_directory(directory)
        manifest_tmp.replace(receipt)
        if sha256(target) != manifest["sha256"]:
            raise OSError("Cold archive checksum verification failed")
        sync_directory(directory)
        return offsets.end
    finally:
        for path in temporary:
            path.unlink(missing_ok=True)


def roll_topic(broker, run, directory, keep_minutes, batch_records, *, apply=False):
    topic = topic_name(run)
    admin = AdminClient({"bootstrap.servers": broker})
    cluster, topic_id = identity(admin, topic)
    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": f"wedge-archive-{uuid4().hex}",
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
            "isolation.level": "read_committed",
        }
    )
    try:
        low, high = consumer.get_watermark_offsets(
            TopicPartition(topic, PARTITION), timeout=5
        )
        cutoff_ms = int(time.time() * 1000) - keep_minutes * 60_000
        cutoff = consumer.offsets_for_times(
            [TopicPartition(topic, PARTITION, cutoff_ms)], timeout=5
        )[0]
        if cutoff.error is not None:
            raise RuntimeError(f"Kafka timestamp lookup failed: {cutoff.error}")
        # A -1 with no error means the cutoff is newer than the newest record.
        end = min(
            high, cutoff.offset if cutoff.offset >= 0 else high, low + batch_records
        )
        if end <= low:
            return {
                "topic": topic,
                "status": "no_eligible_offsets",
                "low": low,
                "high": high,
            }
        offsets = OffsetRange(cluster, topic_id, topic, low, end)
        if not apply:
            return {
                "topic": topic,
                "status": "plan",
                "start": low,
                "end_exclusive": end,
            }
        end = archive(directory, offsets, raw_records(consumer, offsets))
        if identity(admin, topic) != offsets.identity():
            raise RuntimeError(
                "Topic identity changed after archive; refusing to reclaim data"
            )
        partition = TopicPartition(topic, PARTITION, end)
        outcome = admin.delete_records(
            [partition], operation_timeout=10, request_timeout=15
        )[partition].result()
        if outcome.low_watermark < end:
            raise RuntimeError("Kafka has not advanced to the archived offset")
        return {
            "topic": topic,
            "status": "archived",
            "start": low,
            "end_exclusive": end,
            "broker_low": outcome.low_watermark,
        }
    finally:
        consumer.close()


def maintain(args):
    usage = disk_used_percent(args.data_dir)
    if usage < THRESHOLD:
        return {"used_percent": round(usage, 2), "status": "below_threshold"}
    if args.apply:
        if args.data_dir.stat().st_dev == args.archive_dir.stat().st_dev:
            raise ValueError(
                "Archive path must be on a separate filesystem from broker data"
            )
        with (args.archive_dir / f".{topic_name(args.run)}.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = roll_topic(
                args.broker,
                args.run,
                args.archive_dir,
                args.keep_minutes,
                args.batch_records,
                apply=True,
            )
    else:
        result = roll_topic(
            args.broker,
            args.run,
            args.archive_dir,
            args.keep_minutes,
            args.batch_records,
        )
    return {"used_percent": round(usage, 2), **result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", default=os.getenv("WEDGE_RUN"))
    parser.add_argument("--broker", default=os.getenv("WEDGE_BROKER", "127.0.0.1:9092"))
    parser.add_argument(
        "--data-dir",
        type=Path,
        required=True,
        help="Broker data directory on the monitored filesystem",
    )
    parser.add_argument(
        "--archive-dir", type=Path, required=True, help="Existing archive mount"
    )
    parser.add_argument("--keep-minutes", type=int, default=30)
    parser.add_argument("--batch-records", type=int, default=250_000)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Archive and reclaim offsets. Default is plan only.",
    )
    parser.add_argument("--watch", action="store_true", help="Check every 60 seconds.")
    args = parser.parse_args()
    if (
        not args.run
        or args.keep_minutes < 1
        or not 1 <= args.batch_records <= 1_000_000
        or not args.data_dir.is_dir()
        or not args.archive_dir.is_dir()
    ):
        parser.error(
            "Supply a run ID, existing data and archive directories, and valid retention bounds."
        )
    try:
        topic_name(args.run)
    except ValueError as exc:
        parser.error(str(exc))
    while True:
        try:
            print(json.dumps(maintain(args)), flush=True)
        except Exception as exc:
            print(
                f"Storage rollover stopped this cycle: {exc}",
                file=sys.stderr,
                flush=True,
            )
            if not args.watch:
                raise SystemExit(1) from exc
        if not args.watch:
            return
        time.sleep(60)


if __name__ == "__main__":
    main()
