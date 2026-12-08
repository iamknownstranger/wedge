import json
import time
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

from streamlit.testing.v1 import AppTest

from cloud.desk import LiveDesk
from cloud.streams import (
    DydxBooks,
    ExtendedBook,
    LighterBooks,
    VenueStreams,
    hyperliquid_book,
    poll_book,
)
from cloud.terminal import streams
from src.wedge.market_view import chart_segments, depth_rows, quote_price_rows
from src.wedge.router import Order, Route

SYMBOL = "BTC-USD"


def book(revision=1, size=1, live=True, ask=100, bid=99, venue="hyperliquid"):
    return {
        "venue": venue,
        "name": "Hyperliquid" if venue == "hyperliquid" else "dYdX",
        "bid": bid,
        "ask": ask,
        "bids": [{"price": bid, "qty": size}],
        "asks": [{"price": ask, "qty": size}],
        "revision": revision,
        "live": live,
        "rtt_ms": 25 if venue == "hyperliquid" else 8,
        "event_lag_ms": None,
        "age_ms": 10,
        "fee_bps": 4.5 if venue == "hyperliquid" else 5,
        "updates_per_s": 10,
        "spread_bps": 100,
    }


def order(order_id, quantity=1, limit=100, route=Route.COST, **kwargs):
    return Order(
        order_id,
        kwargs.get("book", "macro"),
        SYMBOL,
        kwargs.get("side", 1),
        Decimal(quantity),
        Decimal(limit),
        route,
        tif=kwargs.get("tif", "IOC"),
    )


class LiveDeskTests(unittest.TestCase):
    def test_partial_gtc_replenishes_only_incremental_depth_and_cancels(self):
        desk = LiveDesk()
        desk.synchronize({SYMBOL: [book()]})
        working = desk.submit(order("gtc", 3, tif="GTC"))
        self.assertEqual(working.filled, 1)
        desk.synchronize({SYMBOL: [book(2)]})
        self.assertEqual(desk.router.orders["gtc"].filled, 1)
        desk.synchronize({SYMBOL: [book(3, 2)]})
        self.assertEqual(desk.router.orders["gtc"].filled, 2)
        desk.cancel("gtc")
        desk.synchronize({SYMBOL: [book(4, 3)]})
        self.assertEqual(desk.router.orders["gtc"].filled, 2)
        self.assertEqual(desk.router.orders["gtc"].status, "4")

    def test_fee_and_latency_routing_and_offsetting_books(self):
        desk = LiveDesk()
        desk.synchronize({SYMBOL: [book(ask=100), book(venue="dydx", ask=101)]})
        self.assertLess(desk.preview(order("cost"))["Hyperliquid"][1], Decimal("101"))
        desk.submit(order("low_latency", limit=101, route=Route.LATENCY))
        self.assertEqual(desk.reports[-1].quote.venue, "dydx")
        desk.submit(order("hedge", side=-1, limit=99, book="hedge"))
        positions, books = desk.risk()
        self.assertEqual(len(positions), 2)
        self.assertEqual(sum(row["net"] for row in books), 0)
        self.assertGreater(sum(row["gross"] for row in books), 0)
        desk.synchronize({})
        self.assertTrue(
            all(row["mark_status"] == "Last available" for row in desk.risk()[0])
        )
        with self.assertRaisesRegex(ValueError, "no eligible live depth"):
            desk.submit(order("stale"))

    def test_gtc_amend_crosses_while_using_original_order_id(self):
        desk = LiveDesk()
        desk.synchronize({SYMBOL: [book()]})
        self.assertEqual(desk.submit(order("working", limit=98, tif="GTC")).leaves, 1)
        desk.amend("working", Decimal(1), Decimal(100))
        self.assertEqual(desk.router.orders["working"].status, "2")
        self.assertEqual([report.exec_type for report in desk.reports], ["0", "5", "F"])


class StreamTests(unittest.TestCase):
    def test_lighter_nonce_gap_fails_closed_after_contiguous_delta(self):
        books = LighterBooks()
        header = {"channel": "order_book:1", "last_updated_at": 1_796_713_000_000_000}
        snapshot = {
            "nonce": 30,
            "bids": [{"price": "99", "size": "3"}],
            "asks": [{"price": "100", "size": "2"}],
        }
        self.assertEqual(
            books.apply(
                header | {"type": "subscribed/order_book", "order_book": snapshot}
            )[0],
            SYMBOL,
        )
        delta = {
            "type": "update/order_book",
            "order_book": {
                "nonce": 33,
                "begin_nonce": 30,
                "bids": [{"price": "99", "size": "0"}, {"price": "98", "size": "4"}],
                "asks": [],
            },
        }
        self.assertEqual(books.apply(header | delta)[1][0], [(Decimal(98), Decimal(4))])
        with self.assertRaisesRegex(ValueError, "nonce gap"):
            books.apply(header | delta)

    def test_extended_uses_absolute_delta_and_detects_sequence_gap(self):
        book = ExtendedBook(SYMBOL)
        initial = {
            "type": "SNAPSHOT",
            "seq": 1,
            "ts": 100,
            "data": {
                "m": SYMBOL,
                "b": [{"p": "99", "q": "2"}],
                "a": [{"p": "100", "q": "3"}],
            },
        }
        book.apply(initial)
        delta = {
            "type": "DELTA",
            "seq": 2,
            "ts": 101,
            "data": {"m": SYMBOL, "b": [], "a": [{"p": "100", "q": "-1", "c": "2"}]},
        }
        self.assertEqual(book.apply(delta)[1][1], [(Decimal(100), Decimal(2))])
        with self.assertRaisesRegex(ValueError, "sequence gap"):
            book.apply(delta | {"seq": 4})

    def test_polled_book_uses_exchange_timestamp_and_separate_latency(self):
        session = MagicMock()
        response = session.get.return_value.__enter__.return_value
        response.status_code = 200
        stamp = int(time.time() * 1000)
        response.iter_content.return_value = [
            json.dumps(
                {
                    "instrument_name": "BTC-PERP",
                    "instrument_type": "PERPETUAL",
                    "last_updated": str(stamp * 1_000_000),
                    "bids": [["99", "1"]],
                    "asks": [["100", "1"]],
                }
            ).encode()
        ]
        parsed, request_ms = poll_book(session, "aevo", SYMBOL)
        self.assertEqual(parsed[2], stamp)
        publisher = VenueStreams(("aevo",))
        publisher.connected_pairs.add((SYMBOL, "aevo"))
        publisher.record("aevo", parsed, request_ms)
        with patch("cloud.streams.threading.Thread"):
            markets, counts = publisher.snapshot()
        (row,) = markets[SYMBOL]
        self.assertTrue(row["live"])
        self.assertIsNone(row["rtt_ms"])
        self.assertEqual(row["request_ms"], request_ms)
        self.assertEqual(counts, {"aevo": 1})

    def test_dydx_snapshot_then_delta_removes_top_level(self):
        books = DydxBooks()
        frame = {"id": SYMBOL, "channel": "v4_orderbook"}
        books.apply(
            frame
            | {
                "type": "subscribed",
                "contents": {
                    "bids": [
                        {"price": "99", "size": "1"},
                        {"price": "98", "size": "10"},
                    ],
                    "asks": [{"price": "100", "size": "2"}],
                },
            }
        )
        result = books.apply(
            frame
            | {
                "type": "channel_data",
                "contents": {"bids": [["99", "0"], ["97", "3"]]},
            }
        )
        self.assertEqual(
            result[1][0], [(Decimal(98), Decimal(10)), (Decimal(97), Decimal(3))]
        )
        self.assertEqual(result[1][1], [(Decimal(100), Decimal(2))])

    def test_hyperliquid_snapshot_expires_and_disconnects_fail_closed(self):
        publisher = VenueStreams()
        parsed = hyperliquid_book(
            {
                "channel": "l2Book",
                "data": {
                    "coin": "BTC",
                    "time": int(time.time() * 1000) - 15_000,
                    "levels": [[{"px": "99", "sz": "1"}], [{"px": "100", "sz": "1"}]],
                },
            }
        )
        publisher.connected.add("hyperliquid")
        publisher.record("hyperliquid", parsed, 2)
        with patch("cloud.streams.threading.Thread"):
            markets, _ = publisher.snapshot()
            self.assertFalse(markets[SYMBOL][0]["live"])
            publisher.record("hyperliquid", (*parsed[:2], None), 2)
            self.assertTrue(publisher.snapshot()[0][SYMBOL][0]["live"])
            publisher.connected.clear()
            self.assertFalse(publisher.snapshot()[0][SYMBOL][0]["live"])


class TerminalTests(unittest.TestCase):
    def test_depth_combines_prices_and_skips_stale_venues(self):
        venue_books = [
            book(ask=100, size=2),
            book(ask=100, size=3, venue="dydx"),
            book(ask=102, size=4, venue="dydx"),
            book(ask=101, size=10, live=False),
        ]
        asks = [row for row in depth_rows(venue_books) if row["side"] == "Asks"]
        self.assertEqual(
            [(row["price"], row["depth"]) for row in asks], [(100, 5), (102, 9)]
        )

    def test_chart_separates_quote_runs_at_gaps(self):
        samples = [{"epoch": epoch} for epoch in (0, 2, 6, 14, 15)]
        self.assertEqual(
            [row["segment"] for row in chart_segments(samples)], [0, 0, 0, 1, 1]
        )

    def test_chart_keeps_midpoints_and_gaps_independent_by_venue(self):
        hyperliquid = {"venue": "Hyperliquid", "bid": 100, "ask": 102}
        dydx = {"venue": "dYdX", "bid": 103, "ask": 104}
        samples = [
            {"epoch": epoch, "ts": f"2026-12-08T06:00:0{epoch}+00:00", "venues": venues}
            for epoch, venues in enumerate(
                ([hyperliquid, dydx], [dydx], [hyperliquid, dydx])
            )
        ]
        rows = list(quote_price_rows(samples))
        first, last = [row for row in rows if row["series"] == "Hyperliquid"]
        self.assertEqual(first["price"], 101)
        self.assertEqual(first["time_utc"], "06:00:00")
        self.assertNotEqual(first["segment"], last["segment"])
        continuous = [row for row in rows if row["series"] == "dYdX"]
        self.assertEqual(continuous[0]["price"], 103.5)
        self.assertEqual(len({row["segment"] for row in continuous}), 1)

    def test_chart_best_quotes_keep_their_source_and_show_a_cross(self):
        homes = [
            {"venue": "Hyperliquid", "bid": 100, "ask": 101},
            {"venue": "dYdX", "bid": 103, "ask": 104},
        ]
        rows = list(
            quote_price_rows(
                [
                    {"epoch": 0, "ts": "2026-12-08T06:00:00+00:00", "venues": homes},
                    {"epoch": 2, "ts": "2026-12-08T06:00:02+00:00", "venues": []},
                    {"epoch": 4, "ts": "2026-12-08T06:00:04+00:00", "venues": homes},
                ]
            )
        )
        bids = [row for row in rows if row["series"] == "Best bid"]
        asks = [row for row in rows if row["series"] == "Best ask"]
        self.assertEqual((bids[0]["venue"], bids[0]["price"]), ("dYdX", 103))
        self.assertEqual((asks[0]["venue"], asks[0]["price"]), ("Hyperliquid", 101))
        self.assertNotEqual(bids[0]["segment"], bids[1]["segment"])

    def test_live_trade_default_then_replay(self):
        streams.clear()
        with patch("cloud.terminal.VenueStreams") as fake:
            fake.return_value.snapshot.return_value = (
                {SYMBOL: [book()]},
                {"hyperliquid": 12},
            )
            app = AppTest.from_file(
                str(Path(__file__).resolve().parents[1] / "cloud" / "app.py"),
                default_timeout=15,
            ).run()
            self.assertFalse(app.exception)
            self.assertEqual(app.get("button_group")[0].value, "Trade")
            self.assertEqual(app.get("button_group")[1].value, "Price")
            self.assertIsNone(app.number_input[1].value)
            self.assertEqual(app.number_input[0].proto.step, 0.00000001)
            app.number_input[0].set_value(0.0055)
            fake.return_value.snapshot.return_value = (
                {SYMBOL: [book(revision=2, ask=105)]},
                {"hyperliquid": 13},
            )
            submit = next(
                button for button in app.button if button.label == "Submit order"
            )
            submit.click().run()
            self.assertFalse(app.exception)
            self.assertTrue(app.success)
            desk = app.session_state["cloud_desk"]
            (filled,) = desk.router.orders.values()
            self.assertEqual(filled.status, "2")
            self.assertEqual(filled.limit, Decimal(105))
            self.assertEqual(filled.filled, Decimal("0.0055"))
            app.number_input[1].set_value(98.0)
            next(
                button for button in app.button if button.label == "Review route"
            ).click().run()
            self.assertFalse(app.exception)
            self.assertEqual(len(desk.router.orders), 1)
            self.assertEqual(app.session_state["live_review"][1].limit, Decimal(98))
            next(
                button for button in app.button if button.label == "Use best ask"
            ).click().run()
            self.assertFalse(app.exception)
            self.assertEqual(app.number_input[1].value, 105.0)
            app.get("button_group")[0].set_value("Portfolio").run()
            self.assertFalse(app.exception)
            self.assertTrue(
                any(metric.label == "Gross exposure" for metric in app.metric)
            )
            app.get("button_group")[0].set_value("Replay").run()
            self.assertFalse(app.exception)
            self.assertTrue(
                any(slider.label == "Replay frame" for slider in app.slider)
            )
        streams.clear()
