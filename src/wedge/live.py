"""Live exchange connectivity and isolated IOC paper execution."""

import argparse
import asyncio
import json
import logging
import os
import re
import time
from collections import Counter, OrderedDict, defaultdict, deque
from dataclasses import replace
from decimal import ROUND_DOWN, Decimal, InvalidOperation
from hashlib import sha256
from secrets import compare_digest
from uuid import uuid4

import psycopg
from aiohttp import web
from confluent_kafka import Consumer, KafkaError, TopicPartition
from psycopg import sql

from src.ingestion import coinbase_streamer, l2_streamer, spot_books
from src.ingestion.kafka_producer import KafkaPublisher

from .benchmark import reference_setup
from .feeds import Feed, publish_reference
from .instruments import DEFAULT_FEES, LIVE_INSTRUMENTS, VENUES
from .router import SCALE, Order, Quote, Route, Router
from .scenario import BOOKS

BOOK_IDS = frozenset(row[0] for row in BOOKS)
FRESH_NS = 5_000_000_000
RECENT_REQUEST_LIMIT = 4096
LOG = logging.getLogger(__name__)


class Market:
    def __init__(
        self, fees: dict, publisher=None, topic=None, symbols=LIVE_INSTRUMENTS
    ):
        self.fees = fees
        self.symbols = tuple(
            symbol
            for symbol in symbols
            if fees.keys() - LIVE_INSTRUMENTS[symbol].unavailable
        )
        self.publisher = publisher
        self.topic = topic
        self.books = {}
        self.disconnected = set()
        self.received = Counter()
        self.history = defaultdict(deque)
        self.router = Router()

    def poll(self):
        if self.publisher:
            self.publisher.poll()

    async def publish(self, topic, key, value, timestamp=None):
        message = json.loads(value, parse_float=Decimal)
        self.update(message)
        if self.publisher:
            await self.publisher.publish(self.topic, key, value)

    def products(self, venue):
        return [
            symbol
            for symbol in self.symbols
            if venue not in LIVE_INSTRUMENTS[symbol].unavailable
        ]

    def mark_disconnected(self, venue):
        self.disconnected.update((symbol, venue) for symbol in self.products(venue))

    def update(self, tick):
        symbol = tick["instrument"].replace("/", "-")
        venue = tick["venue"]
        key = symbol, venue
        self.disconnected.discard(key)
        self.received[venue] += 1
        previous = self.books.get(key)
        self.books[key] = tick
        received_ms = tick["received_ns"] // 1_000_000
        recent = self.history[key]
        recent.append(received_ms)
        while recent and recent[0] <= received_ms - 60_000:
            recent.popleft()

        quotes = self.router.quotes.get(symbol, [])
        remaining = {(q.side, q.price): q.size for q in quotes if q.venue == venue}
        updated = [q for q in quotes if q.venue != venue]
        latency = tick.get("ws_rtt_ms")
        same_session = (
            previous
            and previous["event_id"].split(":", 1)[0]
            == tick["event_id"].split(":", 1)[0]
        )
        if (
            tick["bids"]
            and tick["asks"]
            and tick["bids"][0]["price"] < tick["asks"][0]["price"]
        ):
            for side, field in ((1, "asks"), (-1, "bids")):
                old_sizes = (
                    {
                        Decimal(str(row["price"])): Decimal(str(row["qty"])).quantize(
                            SCALE, rounding=ROUND_DOWN
                        )
                        for row in previous[field]
                    }
                    if same_session
                    else {}
                )
                for row in tick[field]:
                    price = Decimal(str(row["price"]))
                    size = Decimal(str(row["qty"])).quantize(SCALE, rounding=ROUND_DOWN)
                    if price in old_sizes and (side, price) in remaining:
                        # An update to another price level cannot replenish a
                        # level already consumed by a paper order.
                        size = max(
                            Decimal(0), remaining[side, price] + size - old_sizes[price]
                        )
                    updated.append(
                        Quote(
                            venue,
                            side,
                            price,
                            size,
                            self.fees[venue],
                            round(latency * 1000) if latency is not None else 0,
                        )
                    )
        self.router.update(symbol, updated)

    def fresh(self, symbol, venue, now_ns):
        tick = self.books.get((symbol, venue))
        return (
            tick is not None
            and (symbol, venue) not in self.disconnected
            and now_ns - tick["received_ns"] <= FRESH_NS
            and bool(tick["bids"] and tick["asks"])
            and tick["bids"][0]["price"] < tick["asks"][0]["price"]
        )

    def eligible(self, symbol, route, now_ns):
        return [
            quote
            for quote in self.router.quotes.get(symbol, [])
            if self.fresh(symbol, quote.venue, now_ns)
            and (
                route != Route.LATENCY
                or self.books[symbol, quote.venue]["ws_rtt_ms"] is not None
            )
        ]

    def snapshot(self, symbol, now_ns):
        rows = []
        for venue in self.fees:
            if venue in LIVE_INSTRUMENTS[symbol].unavailable:
                continue
            label = VENUES[venue]
            tick = self.books.get((symbol, venue))
            recent = self.history[symbol, venue]
            while recent and recent[0] <= now_ns // 1_000_000 - 60_000:
                recent.popleft()
            bid = tick["bids"][0]["price"] if tick and tick["bids"] else None
            ask = tick["asks"][0]["price"] if tick and tick["asks"] else None
            event_ms = tick.get("source_timestamp_ms") if tick else None
            receipt_age = (now_ns - tick["received_ns"]) / 1e6 if tick else None
            lag_ms = (
                tick["received_ns"] // 1_000_000 - event_ms
                if event_ms is not None
                else None
            )
            rows.append(
                {
                    "venue": venue,
                    "name": label,
                    "live": self.fresh(symbol, venue, now_ns),
                    "age_ms": receipt_age,
                    "event_lag_ms": lag_ms,
                    "rtt_ms": tick.get("ws_rtt_ms") if tick else None,
                    "updates_per_s": len(recent) / 60,
                    "fee_bps": self.fees[venue],
                    "bid": bid,
                    "ask": ask,
                    "spread_bps": (ask - bid) * 20000 / (ask + bid)
                    if bid and ask
                    else None,
                    "bids": tick["bids"] if tick else [],
                    "asks": tick["asks"] if tick else [],
                }
            )
        return rows

    def marks(self, now_ns, cutoff):
        rows = []
        for symbol in self.symbols:
            active = [row for row in self.snapshot(symbol, now_ns) if row["live"]]
            if not active:
                continue
            bid, ask = (
                max(Decimal(str(row["bid"])) for row in active),
                min(Decimal(str(row["ask"])) for row in active),
            )
            if bid > ask:
                # An asynchronous cross is not a valid two-sided mark. Use the
                # freshest complete venue book until the composite is uncrossed.
                latest = min(active, key=lambda row: row["age_ms"])
                bid, ask = Decimal(str(latest["bid"])), Decimal(str(latest["ask"]))
            rows.append(
                dict(
                    symbol=symbol,
                    bid=bid.quantize(SCALE),
                    ask=ask.quantize(SCALE),
                    mid=((bid + ask) / 2).quantize(SCALE),
                    event_ts=cutoff,
                    ingest_ts=cutoff,
                )
            )
        return rows


def size_and_limit(data):
    qty, limit = Decimal(str(data["quantity"])), Decimal(str(data["limit"]))
    if (
        not qty.is_finite()
        or not limit.is_finite()
        or not 0 < qty <= 100
        or not 0 < limit <= 10_000_000
        or qty.quantize(SCALE) != qty
        or limit.quantize(SCALE) != limit
    ):
        raise ValueError("Invalid quantity or limit.")
    return qty, limit


def order_from(data):
    try:
        symbol, book = data["symbol"], data["book"]
        side = {"buy": 1, "sell": -1}[data["side"]]
        qty, limit = size_and_limit(data)
        route = Route(data["policy"])
        tif = data.get("tif", "IOC")
        if (
            symbol not in LIVE_INSTRUMENTS
            or book not in BOOK_IDS
            or tif not in {"GTC", "IOC"}
        ):
            raise ValueError
    except (AttributeError, TypeError, KeyError, ValueError, InvalidOperation):
        raise web.HTTPBadRequest(
            text="Choose a valid instrument, book, side, policy, quantity, limit and time in force."
        ) from None
    return Order(uuid4().hex, book, symbol, side, qty, limit, route, tif=tif)


def order_state(order):
    return {
        "order_id": order.order_id,
        "symbol": order.symbol,
        "book": order.book,
        "quantity": str(order.quantity),
        "limit": str(order.limit),
        "filled": str(order.filled),
        "leaves": str(order.leaves),
        "status": order.status,
        "side": "buy" if order.side == 1 else "sell",
        "policy": order.route.value,
        "tif": order.tif,
    }


def execution_report(report):
    order = report.order
    quote = report.quote
    return {
        "35": "8",
        "37": order.order_id,
        "17": report.exec_id,
        "39": order.status,
        "11": order.cl_ord_id,
        "41": report.orig_cl_ord_id,
        "150": report.exec_type,
        "55": order.symbol,
        "1": order.book,
        "event_ts": report.event_ts,
        "54": 1 if order.side == 1 else 2,
        "38": str(order.quantity),
        "44": str(order.limit),
        "14": str(order.filled),
        "151": str(order.leaves),
        "59": "1" if order.tif == "GTC" else "3",
        "32": str(report.last_qty),
        "31": str(quote.price) if quote else None,
        "30": quote.venue if quote else None,
        "fee": str(report.fee),
        "policy": order.route.value,
        "fee_bps": quote.fee_bps if quote else None,
        "ws_rtt_ms": quote.latency_us / 1000 if quote and quote.latency_us else None,
    }


def read_execution_reports(broker, run):
    """Replay committed reports to recover working orders and recent executions."""
    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": f"wedge-{run}-oms-recovery",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "enable.partition.eof": True,
        }
    )
    topic = f"wedge-{run}-execution_reports"
    try:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
        consumer.assign([TopicPartition(topic, 0, low)])
        deadline = time.monotonic() + 30
        while low < high:
            if time.monotonic() > deadline:
                raise RuntimeError("Timed out replaying the paper order journal")
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                if (
                    msg.error().code() == KafkaError._PARTITION_EOF
                    and msg.offset() >= high
                ):
                    break
                raise RuntimeError(str(msg.error()))
            low = msg.offset() + 1
            row = json.loads(msg.value())
            if "59" in row:
                yield row
    finally:
        consumer.close()


def order_fingerprint(order):
    fields = [
        order.symbol,
        order.book,
        order.side,
        str(order.quantity.normalize()),
        str(order.limit.normalize()),
        order.route.value,
        order.tif,
    ]
    return sha256(json.dumps(fields, separators=(",", ":")).encode()).hexdigest()


def fill_summary(reports):
    filled = sum((report.last_qty for report in reports), Decimal(0))
    notional = sum(
        (report.last_qty * report.quote.price for report in reports if report.quote),
        Decimal(0),
    )
    fees = sum((report.fee for report in reports), Decimal(0))
    side = reports[0].order.side
    return {
        "filled": str(filled),
        "notional": str(notional),
        "fee": str(fees),
        "all_in_per_unit": str((notional + side * fees) / filled) if filled else None,
        "fills": [
            {
                "venue": report.quote.venue,
                "qty": str(report.last_qty),
                "price": str(report.quote.price),
                "fee": str(report.fee),
                "rtt_ms": report.quote.latency_us / 1000
                if report.quote.latency_us
                else None,
            }
            for report in reports
            if report.quote
        ],
    }


def preview(order, quotes):
    router = Router()
    router.update(order.symbol, quotes)
    return fill_summary(router.submit(order, 0))


class Desk:
    def __init__(self, market, feed, execution_feed):
        self.market = market
        self.feed = feed
        self.execution_feed = execution_feed
        self.matcher = Router()
        self.recent = deque(maxlen=200)
        self.requests = OrderedDict()
        self.counts = Counter()
        self.lock = asyncio.Lock()
        self.failed = False
        self.report_count = 0
        self.last_mark_us = None

    def record(self, row):
        self.report_count += 1
        if receipt := row.get("submission"):
            key = receipt["key"]
            self.requests[key] = (receipt["fingerprint"], receipt["response"])
            self.requests.move_to_end(key)
            if len(self.requests) > RECENT_REQUEST_LIMIT:
                self.requests.popitem(last=False)
        order_id = row["37"]
        if row["30"]:
            self.counts[row["30"]] += 1
        self.recent.appendleft(row)
        self.matcher.sequence = max(
            self.matcher.sequence, int(row["17"].rsplit("-", 1)[1])
        )
        if row["39"] in {"0", "1"} and row["59"] == "1":
            self.matcher.orders[order_id] = Order(
                order_id,
                row["1"],
                row["55"],
                1 if row["54"] == 1 else -1,
                Decimal(row["38"]),
                Decimal(row["44"]),
                Route(row["policy"]),
                Decimal(row["14"]),
                row["39"],
                row["11"],
                "GTC",
            )
        else:
            self.matcher.orders.pop(order_id, None)

    def execute(self, order, now, action):
        eligible = self.market.eligible(order.symbol, order.route, now)
        prior = self.market.router.quotes.get(order.symbol, [])
        self.matcher.update(order.symbol, eligible)
        try:
            return action(now // 1000)
        finally:
            inactive = [quote for quote in prior if quote not in eligible]
            self.market.router.update(
                order.symbol, inactive + self.matcher.quotes[order.symbol]
            )

    def commit(self, reports, rows):
        producer = self.execution_feed.producer
        producer.begin_transaction()
        try:
            self.execution_feed.arrow(
                "fills",
                [
                    {
                        "trade_id": r.exec_id,
                        "book_id": r.order.book,
                        "symbol": r.order.symbol,
                        "side": r.order.side,
                        "qty": r.last_qty,
                        "price": r.accounting_price,
                        "ccy": "USD",
                        "event_ts": r.event_ts,
                        "ingest_ts": r.event_ts,
                        "weight": 1,
                    }
                    for r in reports
                    if r.quote
                ],
            )
            self.execution_feed.raw("execution_reports", rows)
            self.execution_feed.flush()
            producer.commit_transaction(10)
        except Exception:
            try:
                producer.abort_transaction(5)
            except Exception:
                LOG.exception("Could not abort paper execution transaction")
            raise

    async def publish(self, reports, submission=None):
        rows = [execution_report(report) for report in reports]
        if submission is not None:
            rows[-1]["submission"] = submission
        try:
            await asyncio.to_thread(self.commit, reports, rows)
        except Exception:
            self.failed = True
            LOG.exception("Live paper execution publication failed")
            raise web.HTTPServiceUnavailable(
                text="Paper execution paused after a journal publication error."
            ) from None
        for row in rows:
            self.record(row)
        # Identifiers are generated by the desk. Committed reports retain the chain.
        self.matcher.commands.clear()

    async def match_working(self):
        while True:
            await asyncio.sleep(0.25)
            async with self.lock:
                if self.failed or not self.matcher.orders:
                    continue
                reports = []
                now = time.time_ns()
                for order in list(self.matcher.orders.values()):
                    reports.extend(
                        self.execute(
                            order,
                            now,
                            lambda ts: self.matcher.match(order.order_id, ts),
                        )
                    )
                if reports:
                    await self.publish(reports)

    async def mark_loop(self):
        while True:
            async with self.lock:
                now = time.time_ns()
                cutoff = now // 1000
                marks = self.market.marks(now, cutoff)
                if marks:
                    self.feed.arrow("market_ticks", marks)
                    self.feed.watermark(cutoff)
                    await asyncio.to_thread(self.feed.flush)
                    self.last_mark_us = cutoff
                self.market.poll()
            await asyncio.sleep(2)

    async def overview(self, request):
        return web.json_response(
            {
                symbol: self.market.snapshot(symbol, time.time_ns())
                for symbol in self.market.symbols
            },
            dumps=lambda value: json.dumps(value, default=float),
        )

    @staticmethod
    async def request_data(request):
        if request.content_type != "application/json":
            raise web.HTTPUnsupportedMediaType(text="Use an application/json order.")
        try:
            return await request.json()
        except (ValueError, UnicodeError):
            raise web.HTTPBadRequest(text="Invalid JSON order.") from None

    def require_writable(self, request):
        if request.headers.get("Origin"):
            raise web.HTTPForbidden()
        if self.failed:
            raise web.HTTPServiceUnavailable(
                text="Paper execution is paused after a publication error."
            )

    async def route(self, request):
        order = order_from(await self.request_data(request))
        if order.symbol not in self.market.symbols:
            raise web.HTTPBadRequest(
                text="This instrument is unavailable on the enabled venues."
            )
        if request.path == "/preview":
            now = time.time_ns()
            routable = self.market.eligible(order.symbol, order.route, now)
            all_quotes = self.market.eligible(order.symbol, Route.COST, now)
            return web.json_response(
                {
                    "route": preview(order, routable),
                    "venues": {
                        venue: preview(
                            replace(order, route=Route.COST),
                            [q for q in all_quotes if q.venue == venue],
                        )
                        for venue in self.market.fees
                        if venue not in LIVE_INSTRUMENTS[order.symbol].unavailable
                    },
                }
            )
        if request.headers.get("Origin"):
            raise web.HTTPForbidden()
        request_key = request.headers.get("Idempotency-Key")
        if request_key is not None and not re.fullmatch(
            r"[A-Za-z0-9_-]{1,64}", request_key
        ):
            raise web.HTTPBadRequest(text="Invalid Idempotency-Key.")
        fingerprint = order_fingerprint(order)
        async with self.lock:
            prior = self.requests.get(request_key)
            if prior is not None:
                if prior[0] != fingerprint:
                    raise web.HTTPConflict(
                        text="This submission key was used for different order details."
                    )
                return web.json_response(prior[1])
            self.require_writable(request)
            if len(self.matcher.orders) >= 256 and order.tif == "GTC":
                raise web.HTTPConflict(
                    text="The desk has reached its working order limit."
                )
            now = time.time_ns()
            if order.tif == "IOC" and not self.market.eligible(
                order.symbol, order.route, now
            ):
                raise web.HTTPConflict(
                    text="No fresh eligible venue for this routing policy."
                )
            reports = self.execute(
                order, now, lambda ts: self.matcher.submit(order, ts)
            )
            response = {**fill_summary(reports), **order_state(reports[-1].order)}
            submission = (
                {"key": request_key, "fingerprint": fingerprint, "response": response}
                if request_key is not None
                else None
            )
            await self.publish(reports, submission)
            return web.json_response(response)

    async def change_order(self, request):
        action = request.match_info["action"]
        data = await self.request_data(request)
        async with self.lock:
            self.require_writable(request)
            order_id = request.match_info["order_id"]
            order = self.matcher.orders.get(order_id)
            if order is None:
                raise web.HTTPConflict(text="This order has no working quantity.")
            command = uuid4().hex
            now = time.time_ns()
            if action == "cancel":
                reports = [self.matcher.cancel(order_id, command, now // 1000)]
            else:
                try:
                    qty, limit = size_and_limit(data)
                    reports = self.execute(
                        order,
                        now,
                        lambda ts: self.matcher.amend(
                            order_id, command, qty, limit, ts
                        ),
                    )
                except (TypeError, KeyError, ValueError, InvalidOperation) as exc:
                    raise web.HTTPBadRequest(text=str(exc)) from None
            await self.publish(reports)
            return web.json_response(order_state(reports[-1].order))

    async def pipeline_status(self, request):
        publisher = self.market.publisher
        return web.json_response(
            {
                "received_by_venue": dict(self.market.received),
                "venue_books_acked": publisher.delivered_messages if publisher else 0,
                "execution_reports_committed": self.report_count,
                "last_watermark_us": self.last_mark_us,
                "execution_paused": self.failed,
            }
        )

    async def activity(self, request):
        async with self.lock:
            return web.json_response(
                {
                    "working": [order_state(o) for o in self.matcher.orders.values()],
                    "reports": [
                        {
                            key: value
                            for key, value in row.items()
                            if key != "submission"
                        }
                        for row in self.recent
                    ],
                    "venue_fills": dict(self.counts),
                }
            )


@web.middleware
async def local_request(request, handler):
    if not re.fullmatch(
        r"(?:localhost|127\.0\.0\.1)(?::[0-9]+)?", request.host, re.IGNORECASE
    ):
        raise web.HTTPForbidden(text="Use the local Wedge endpoint.")
    return await handler(request)


def make_app(desk, export_token=None, export_venues=()):
    app = web.Application(client_max_size=4096, middlewares=[local_request])
    app.add_routes(
        [
            web.get("/venues", desk.overview),
            web.get("/activity", desk.activity),
            web.get("/pipeline", desk.pipeline_status),
            web.post("/preview", desk.route),
            web.post("/orders", desk.route),
            web.post(
                r"/orders/{order_id:[a-f0-9]+}/{action:amend|cancel}", desk.change_order
            ),
        ]
    )
    if export_token:
        if (
            len(export_token) < 32
            or not export_venues
            or set(export_venues) - desk.market.fees.keys()
        ):
            raise ValueError(
                "Market export requires a 32-character token and an explicit list of enabled venues."
            )

        async def market_snapshot(request):
            supplied = request.headers.get("Authorization", "")
            if not compare_digest(supplied.encode(), f"Bearer {export_token}".encode()):
                raise web.HTTPUnauthorized(headers={"WWW-Authenticate": "Bearer"})
            now = time.time_ns()
            fields = (
                "venue",
                "name",
                "live",
                "bid",
                "ask",
                "age_ms",
                "rtt_ms",
                "fee_bps",
                "spread_bps",
                "updates_per_s",
                "event_lag_ms",
            )
            markets = {
                symbol: [
                    {
                        **{field: row[field] for field in fields},
                        "revision": desk.market.books[symbol, row["venue"]][
                            "received_ns"
                        ],
                        "bids": row["bids"][:10],
                        "asks": row["asks"][:10],
                    }
                    for row in desk.market.snapshot(symbol, now)
                    if row["venue"] in export_venues and row["live"]
                ]
                for symbol in desk.market.symbols
            }
            return web.json_response(
                {
                    "as_of_unix": now / 1e9,
                    "markets": markets,
                    "received_by_venue": {
                        venue: desk.market.received[venue] for venue in export_venues
                    },
                },
                dumps=lambda value: json.dumps(value, default=float),
                headers={"Cache-Control": "private, no-store"},
            )

        app.router.add_get("/market-snapshot", market_snapshot)
    return app


async def serve(args):
    feed = await asyncio.to_thread(Feed, args.broker, args.run, True)
    publisher = KafkaPublisher(args.broker)
    fees = {venue: getattr(args, f"{venue}_fee") for venue in args.venues}
    market = Market(fees, publisher, f"wedge-{args.run}-venue_books", args.instruments)
    if not market.symbols:
        raise ValueError("No selected instrument has a supported venue")
    with psycopg.connect(args.reference, autocommit=True, connect_timeout=5) as conn:
        namespace = "wedge_" + args.run
        if (
            conn.execute("SELECT to_regnamespace(%s)", (namespace,)).fetchone()[0]
            is None
        ):
            reference_setup(conn, args.run)
        else:
            conn.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(namespace))
            )
        with conn.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO security_master (symbol, quote_ccy, tick_size) VALUES (%s, 'USD', %s)
                   ON CONFLICT (symbol) DO UPDATE SET tick_size = EXCLUDED.tick_size
                   WHERE security_master.tick_size IS DISTINCT FROM EXCLUDED.tick_size""",
                [
                    (symbol, LIVE_INSTRUMENTS[symbol].price_step)
                    for symbol in market.symbols
                ],
            )
        publish_reference(conn, feed)
    execution_feed = await asyncio.to_thread(
        Feed, args.broker, args.run, False, f"wedge-{args.run}-oms"
    )
    desk = Desk(market, feed, execution_feed)

    def recover():
        for row in read_execution_reports(args.broker, args.run):
            desk.record(row)

    await asyncio.to_thread(recover)
    export_venues = tuple(os.environ.get("WEDGE_MARKET_EXPORT_VENUES", "").split())
    app = make_app(desk, os.environ.get("WEDGE_MARKET_EXPORT_TOKEN"), export_venues)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", args.port).start()
    try:
        async with asyncio.TaskGroup() as tasks:
            for venue in fees:
                products = market.products(venue)
                if not products:
                    continue
                if venue == "kraken":
                    stream = l2_streamer.stream(
                        market, [s.replace("-", "/") for s in products], metrics=True
                    )
                elif venue == "coinbase":
                    stream = coinbase_streamer.stream(market, products, metrics=True)
                else:
                    stream = spot_books.stream(market, venue, products)
                tasks.create_task(stream)
            tasks.create_task(desk.mark_loop())
            tasks.create_task(desk.match_working())
    finally:
        await runner.cleanup()
        await publisher.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", default=os.getenv("WEDGE_RUN"))
    parser.add_argument("--broker", default=os.getenv("WEDGE_BROKER", "127.0.0.1:9092"))
    parser.add_argument(
        "--reference",
        default=os.getenv("WEDGE_REFERENCE", "postgresql://localhost:5544/postgres"),
    )
    parser.add_argument("--port", type=int, default=8018)
    parser.add_argument(
        "--venues", nargs="+", choices=tuple(VENUES), default=list(VENUES)
    )
    parser.add_argument(
        "--instruments",
        nargs="+",
        choices=tuple(LIVE_INSTRUMENTS),
        default=list(LIVE_INSTRUMENTS),
    )
    for venue, fee in DEFAULT_FEES.items():
        parser.add_argument(f"--{venue}-fee", type=int, default=fee)
    args = parser.parse_args()
    if not args.run or not re.fullmatch("[a-z0-9_]{1,40}", args.run):
        parser.error("--run must contain 1–40 lowercase letters, digits or underscores")
    if any(not 0 <= getattr(args, f"{venue}_fee") <= 1000 for venue in args.venues):
        parser.error("Fee assumptions must be between 0 and 1,000 basis points")
    logging.basicConfig(level=logging.INFO)
    asyncio.run(serve(args))


if __name__ == "__main__":
    main()
