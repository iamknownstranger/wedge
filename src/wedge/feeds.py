"""Wedge Kafka protocol and PostgreSQL reference-change outbox."""

import json
import struct

import pyarrow as pa
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.error import KafkaException

TIME = pa.timestamp("us", tz="UTC")
MONEY = pa.decimal128(38, 8)
TEXT = pa.string()
CLOCKS = [("event_ts", TIME), ("ingest_ts", TIME)]


def schema(fields: list) -> pa.Schema:
    return pa.schema([pa.field(name, kind, nullable=False) for name, kind in fields])


SCHEMAS = {
    "market_ticks": schema(
        [
            ("symbol", TEXT),
            ("bid", MONEY),
            ("ask", MONEY),
            ("mid", MONEY),
            *CLOCKS,
        ]
    ),
    "fills": schema(
        [
            ("trade_id", TEXT),
            ("book_id", TEXT),
            ("symbol", TEXT),
            ("side", pa.int8()),
            ("qty", MONEY),
            ("price", MONEY),
            ("ccy", TEXT),
            *CLOCKS,
            ("weight", pa.int64()),
        ]
    ),
    "ref_books": schema(
        [
            ("book_id", TEXT),
            ("pm_id", TEXT),
            ("strategy", TEXT),
            ("desk", TEXT),
            *CLOCKS,
            ("weight", pa.int64()),
        ]
    ),
}
TOPICS = (
    *SCHEMAS,
    "l1_tape",
    "venue_depth",
    "venue_books",
    "execution_reports",
    "security_master",
)


class Feed:
    def __init__(
        self,
        broker: str,
        run: str,
        create: bool = False,
        transactional_id: str | None = None,
    ):
        self.prefix = f"wedge-{run}-"
        config = {
            "bootstrap.servers": broker,
            "enable.idempotence": True,
            "linger.ms": 0,
            "message.timeout.ms": 10_000,
        }
        if transactional_id:
            config["transactional.id"] = transactional_id
        self.producer = Producer(config)
        if transactional_id:
            self.producer.init_transactions(15)
        self.errors = []
        if create:
            admin = AdminClient({"bootstrap.servers": broker})
            topics = [
                NewTopic(
                    self.prefix + name,
                    1,
                    1,
                    config={
                        "segment.bytes": str(64 * 1024 * 1024),
                        "segment.ms": "300000",
                    }
                    if name == "venue_books"
                    else {},
                )
                for name in TOPICS
            ]
            for future in admin.create_topics(topics, request_timeout=10).values():
                try:
                    future.result()
                except KafkaException as exc:
                    if exc.args[0].name() != "TOPIC_ALREADY_EXISTS":
                        raise

    def _send(self, name: str, value: bytes, key: bytes | None = None) -> None:
        self.producer.produce(
            self.prefix + name,
            value=value,
            key=key,
            partition=0,
            on_delivery=lambda error, _: self.errors.append(error) if error else None,
        )
        self.producer.poll(0)

    def arrow(self, name: str, rows: list[dict]) -> None:
        if rows:
            contract = SCHEMAS["market_ticks" if name == "l1_tape" else name]
            batch = pa.RecordBatch.from_pylist(rows, schema=contract)
            with pa.BufferOutputStream() as buffer:
                with pa.ipc.new_stream(buffer, contract) as writer:
                    writer.write_batch(batch)
                self._send(name, buffer.getvalue().to_pybytes())

    def raw(self, name: str, rows: list[dict]) -> None:
        for row in rows:
            self._send(
                name, json.dumps(row, default=str, separators=(",", ":")).encode()
            )

    def watermark(self, ts: int) -> None:
        self._send("market_ticks", struct.pack("<qq", ts, ts), b"tundra.watermark")

    def flush(self) -> None:
        pending = self.producer.flush(12)
        if pending or self.errors:
            raise RuntimeError(
                f"Kafka delivery incomplete ({pending} pending, {self.errors})"
            )


REFERENCE_DDL = """
CREATE TABLE IF NOT EXISTS security_master (
    symbol text PRIMARY KEY, quote_ccy text NOT NULL, tick_size numeric NOT NULL CHECK (tick_size > 0)
);
CREATE TABLE IF NOT EXISTS book (
    book_id text PRIMARY KEY, pm_id text NOT NULL, strategy text NOT NULL, desk text NOT NULL,
    version_us bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS reference_changes (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    entity text NOT NULL, before_row jsonb, after_row jsonb, changed_us bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS reference_cursor (
    singleton boolean PRIMARY KEY CHECK (singleton), seq bigint NOT NULL
);
INSERT INTO reference_cursor VALUES (true, 0) ON CONFLICT DO NOTHING;
CREATE OR REPLACE FUNCTION set_book_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(current_schema(), 0));
    NEW.version_us := (extract(epoch FROM clock_timestamp()) * 1000000)::bigint;
    IF TG_OP = 'UPDATE' THEN
        NEW.version_us := greatest(NEW.version_us, OLD.version_us + 1);
    END IF;
    RETURN NEW;
END
$$;
CREATE OR REPLACE TRIGGER book_version BEFORE INSERT OR UPDATE ON book
FOR EACH ROW EXECUTE FUNCTION set_book_version();
CREATE OR REPLACE FUNCTION capture_reference_change() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    -- Serialize writers before assigning sequence numbers so a cursor cannot skip an earlier,
    -- uncommitted change. This outbox is intentionally for low-volume reference writes.
    PERFORM pg_advisory_xact_lock(hashtextextended(current_schema(), 0));
    INSERT INTO reference_changes(entity, before_row, after_row, changed_us)
    VALUES (TG_TABLE_NAME, to_jsonb(OLD), to_jsonb(NEW),
            (extract(epoch FROM clock_timestamp()) * 1000000)::bigint);
    RETURN NULL;
END
$$;
CREATE OR REPLACE TRIGGER book_change AFTER INSERT OR UPDATE OR DELETE ON book
FOR EACH ROW EXECUTE FUNCTION capture_reference_change();
CREATE OR REPLACE TRIGGER security_change AFTER INSERT OR UPDATE OR DELETE ON security_master
FOR EACH ROW EXECUTE FUNCTION capture_reference_change();
"""


def publish_reference(conn, feed: Feed) -> int:
    """Advance the outbox cursor after Kafka confirms delivery."""
    with conn.transaction():
        cursor = conn.execute(
            "SELECT seq FROM reference_cursor WHERE singleton FOR UPDATE"
        ).fetchone()[0]
        changes = conn.execute(
            "SELECT seq, entity, before_row, after_row, changed_us FROM reference_changes WHERE seq > %s ORDER BY seq",
            (cursor,),
        ).fetchall()
        for seq, entity, before, after, ts in changes:
            if entity == "security_master":
                feed.raw(
                    "security_master",
                    [{"seq": seq, "before": before, "after": after, "event_ts": ts}],
                )
            else:
                rows = [
                    {
                        **row,
                        "event_ts": row["version_us"],
                        "ingest_ts": max(ts, row["version_us"]),
                        "weight": weight,
                    }
                    for row, weight in ((before, -1), (after, 1))
                    if row is not None
                ]
                feed.arrow("ref_books", rows)
        if changes:
            feed.flush()
            conn.execute(
                "UPDATE reference_cursor SET seq = %s WHERE singleton",
                (changes[-1][0],),
            )
    return len(changes)
