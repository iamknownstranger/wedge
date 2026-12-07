import unittest
from decimal import Decimal

from src.ingestion.spot_books import Bitfinex, Bitstamp, Gemini
from src.wedge.live import Market


class SpotBooksTests(unittest.TestCase):
    def test_bitstamp_snapshots_skip_old_packets(self):
        feed = Bitstamp(["BTC-USD"])
        msg = {
            "event": "data",
            "channel": "order_book_btcusd",
            "data": {
                "microtimestamp": "1750000123456789",
                "bids": [["99", "1"], ["100", ".5"]],
                "asks": [["101", "2"]],
            },
        }
        snapshot = feed.receive(msg)
        self.assertEqual(snapshot.event_ms, 1750000123456)
        self.assertEqual(snapshot.bids[0], {"price": 100, "qty": 0.5})
        self.assertIsNone(feed.receive(msg))

    def test_gemini_partial_snapshot_has_no_event_clock(self):
        feed = Gemini(["ETH-USD"])
        snapshot = feed.receive(
            {
                "symbol": "ethusd",
                "lastUpdateId": 42,
                "bids": [["99", ".5"]],
                "asks": [["100", "1"]],
            }
        )
        self.assertEqual(snapshot.symbol, "ETH-USD")
        self.assertIsNone(snapshot.event_ms)

    def test_bitfinex_delta_and_sequence_gap(self):
        feed = Bitfinex(["BTC-USD"])
        feed.receive(
            {"event": "subscribed", "channel": "book", "chanId": 3, "symbol": "tBTCUSD"}
        )
        snapshot = feed.receive([3, [[99, 1, 1], [100, 1, -2]], 1, 10001])
        self.assertEqual(snapshot.asks[0]["qty"], 2)
        snapshot = feed.receive([3, [100, 0, -1], 2, 10002])
        self.assertEqual(snapshot.asks, [])
        self.assertIsNone(feed.receive([3, "hb", 3, 10003]))
        with self.assertRaisesRegex(ValueError, "sequence gap"):
            feed.receive([3, [101, 1, -1], 5, 10005])

    def test_routing_depth_respects_finance_fill_precision(self):
        market = Market({"gemini": 40})
        market.update(
            {
                "instrument": "BTC/USD",
                "venue": "gemini",
                "received_ns": 1,
                "event_id": "test:1",
                "bids": [{"price": 99, "qty": 1}],
                "asks": [{"price": 100, "qty": 0.1234567892}],
                "ws_rtt_ms": 10,
            }
        )
        self.assertIn(
            Decimal(".12345678"), {q.size for q in market.router.quotes["BTC-USD"]}
        )
        self.assertTrue(market.fresh("BTC-USD", "gemini", 2))
        market.mark_disconnected("gemini")
        self.assertFalse(market.fresh("BTC-USD", "gemini", 2))

    def test_bitfinex_uses_colon_for_long_base_codes(self):
        feed = Bitfinex(["DOGE-USD", "AVAX-USD"])
        symbols = [message["symbol"] for message in feed.subscription()[1:]]
        self.assertEqual(symbols, ["tDOGE:USD", "tAVAX:USD"])
