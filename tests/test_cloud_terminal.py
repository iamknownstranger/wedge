import json
import time
import unittest
from decimal import Decimal
from html import escape
from pathlib import Path
from unittest.mock import MagicMock, patch

from streamlit.testing.v1 import AppTest

from cloud.streams import (
    DydxBooks,
    ExtendedBook,
    LighterBooks,
    VenueStreams,
    hyperliquid_book,
    poll_book,
)
from cloud.terminal import streams
from src.wedge.market_view import (
    book as render_book,
)
from src.wedge.market_view import (
    chart_segments,
    depth_rows,
    feed_status,
    quote_price_rows,
    quote_strip,
    websocket_rtt,
)
from src.wedge.presentation import (
    bps_label,
    latency_label,
    percent_label,
    rate_label,
    symbol_label,
    venue_name,
)
from tests.test_cloud_execution import SYMBOL, Clock, book, make_desk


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
        self.assertEqual(websocket_rtt(row), "HTTPS only")
        self.assertEqual(feed_status(row), "Live")

    def test_lighter_missing_rtt_distinguishes_pong_from_retry(self):
        publisher = VenueStreams(("lighter",))
        tick = (
            SYMBOL,
            ([(Decimal(99), Decimal(1))], [(Decimal(100), Decimal(1))]),
            None,
        )
        publisher.connected.add("lighter")
        publisher.record("lighter", tick, None)
        with patch("cloud.streams.threading.Thread"):
            (live,) = publisher.snapshot()[0][SYMBOL]
            self.assertEqual(feed_status(live), "Live")
            self.assertEqual(websocket_rtt(live), "Awaiting pong")
            publisher.record("lighter", tick, 104.37)
            (measured,) = publisher.snapshot()[0][SYMBOL]
            self.assertEqual(websocket_rtt(measured), "104.4 ms")
            publisher.connected.clear()
            publisher.failed_feeds.add("lighter")
            (retrying,) = publisher.snapshot()[0][SYMBOL]
            self.assertFalse(retrying["live"])
            self.assertEqual(feed_status(retrying), "Reconnecting")
            self.assertEqual(websocket_rtt(retrying), "—")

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
    def test_render_labels_and_cross_magnitude(self):
        self.assertEqual(symbol_label("btc-usd"), "BTC/USD")
        self.assertEqual(venue_name("dydx"), "dYdX")
        self.assertEqual(percent_label(Decimal("0.667")), "66.7%")
        self.assertEqual(rate_label(31.5), "31.5/s")
        self.assertEqual(latency_label(104.37), "104.4 ms")
        self.assertEqual(bps_label(Decimal("3.675")), "3.68 bps")
        with patch("src.wedge.market_view.st.html") as html:
            quote_strip(
                [book(ask=100), book(bid=100.042, ask=101, venue="dydx")], SYMBOL
            )
            rendered = html.call_args.args[0]
            self.assertIn("BTC/USD", rendered)
            self.assertIn("Crossed (-4.22 bps)", rendered)
            render_book([], SYMBOL)
            self.assertIn("Awaiting live L2 depth", html.call_args.args[0])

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
        clock = Clock()
        with (
            patch("cloud.terminal.VenueStreams") as fake,
            patch(
                "cloud.terminal.LiveDesk",
                side_effect=lambda **options: make_desk(clock, **options),
            ),
            patch.dict(
                "os.environ",
                {"WEDGE_PAPER_EXECUTION_PUMP": "off", "WEDGE_BOT_FLOOR": "off"},
            ),
        ):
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
            self.assertEqual(app.get("button_group")[2].value, "Price")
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
            (working,) = desk.orders.values()
            self.assertEqual(working.status, "0")
            clock.step(0.05)
            app.run()
            (filled,) = desk.orders.values()
            self.assertEqual(filled.status, "2")
            self.assertEqual(filled.limit, Decimal(105))
            self.assertEqual(filled.filled, Decimal("0.0055"))
            app.number_input[1].set_value(98.0)
            next(
                button for button in app.button if button.label == "Review route"
            ).click().run()
            self.assertFalse(app.exception)
            self.assertEqual(len(desk.orders), 1)
            self.assertEqual(app.session_state["live_review"][1].limit, Decimal(98))
            next(
                button for button in app.button if button.label == "Use best ask"
            ).click().run()
            self.assertFalse(app.exception)
            self.assertEqual(app.number_input[1].value, 105.0)
            ticket_side = next(
                widget
                for widget in app.get("button_group")
                if widget.key == "ticket_side"
            )
            ticket_side.set_value("Sell").run()
            next(
                button for button in app.button if button.label == "Use best bid"
            ).click().run()
            self.assertFalse(app.exception)
            self.assertEqual(app.number_input[1].value, 99.0)
            self.assertEqual(
                app.session_state[f"live_order_False_{SYMBOL}_Sell_price"], 99.0
            )
            desk.positions["stat_arb", SYMBOL] = (Decimal(1), Decimal(99), Decimal(2))
            desk.positions["mm_passive", SYMBOL] = (
                Decimal(-1),
                Decimal(100),
                Decimal(0),
            )
            desk.positions["exec_rebal", SYMBOL] = (
                Decimal(0),
                Decimal(0),
                Decimal("1.25"),
            )
            app.run()
            bot_card = next(
                widget.proto.body
                for widget in app.get("html")
                if "Total bot P&amp;L" in widget.proto.body
            )
            for label, amount in (
                ("stat_arb", "$5.00"),
                ("mm_passive", "-$2.00"),
                ("exec_rebal", "$1.25"),
                ("Total bot P&L", "$4.25"),
            ):
                row = bot_card.split(f"<dt>{escape(label)}", 1)[1].split("</div>", 1)[0]
                self.assertIn(f">{amount}</dd>", row)
            app.get("button_group")[0].set_value("Orders").run()
            self.assertFalse(app.exception)
            self.assertFalse(
                any("Current ·" in caption.value for caption in app.caption)
            )
            self.assertTrue(
                any(entry.label == "Trading mode" for entry in app.selectbox)
            )
            self.assertEqual(len(app.dataframe), 4)
            persona = next(
                entry for entry in app.selectbox if entry.label == "Desk persona"
            )
            persona.set_value("CRO / Risk Manager").run()
            self.assertFalse(app.exception)
            self.assertTrue(
                any(
                    panel.label == "Pre-trade risk and kill switches"
                    and panel.proto.expanded
                    for panel in app.expander
                )
            )
            next(
                entry for entry in app.selectbox if entry.label == "Desk persona"
            ).set_value("Execution Trader / PM").run()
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
            self.assertEqual(app.query_params["persona"], "Execution Trader / PM")
            self.assertEqual(app.query_params["tab"], "Replay")
        streams.clear()

    def test_risk_quick_actions_require_confirmation_and_honor_query_params(self):
        from cloud.pretrade import Mode

        streams.clear()
        clock = Clock()
        with (
            patch("cloud.terminal.VenueStreams") as fake,
            patch(
                "cloud.terminal.LiveDesk",
                side_effect=lambda **options: make_desk(clock, **options),
            ),
            patch.dict(
                "os.environ",
                {"WEDGE_PAPER_EXECUTION_PUMP": "off", "WEDGE_BOT_FLOOR": "off"},
            ),
        ):
            fake.return_value.snapshot.return_value = (
                {SYMBOL: [book()]},
                {"hyperliquid": 12},
            )
            app = AppTest.from_file(
                str(Path(__file__).resolve().parents[1] / "cloud" / "app.py"),
                default_timeout=15,
            )
            app.query_params["persona"] = "CRO / Risk Manager"
            app.query_params["tab"] = "Risk"
            app.run()
            self.assertFalse(app.exception)
            self.assertEqual(app.get("button_group")[0].value, "Risk")
            desk = app.session_state["cloud_desk"]
            self.assertEqual(desk.gateway.modes.get("global", Mode.NORMAL), Mode.NORMAL)
            next(
                button for button in app.button if button.label == "Halt and cancel"
            ).click().run()
            self.assertEqual(desk.gateway.modes.get("global", Mode.NORMAL), Mode.NORMAL)
            next(
                button
                for button in app.button
                if button.label == "Confirm halt and cancel"
            ).click().run()
            self.assertEqual(desk.gateway.modes.get("global"), Mode.HALTED)
            mode_picker = next(
                widget for widget in app.selectbox if widget.label == "Trading mode"
            )
            self.assertEqual(mode_picker.value, Mode.HALTED)
            mode_picker.set_value(Mode.REDUCE_ONLY).run()
            next(
                button for button in app.button if button.label == "Apply mode"
            ).click().run()
            self.assertEqual(desk.gateway.modes.get("global"), Mode.HALTED)
            next(
                button for button in app.button if button.label == "Confirm reduce only"
            ).click().run()
            self.assertEqual(desk.gateway.modes.get("global"), Mode.REDUCE_ONLY)
        streams.clear()
