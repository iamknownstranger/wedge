import unittest
from decimal import Decimal

from src.wedge.live import FRESH_NS, Desk, Market, execution_report, order_from, preview
from src.wedge.live_view import preset_limit
from src.wedge.router import Route


class LiveRoutingTests(unittest.TestCase):
    def update(self, venue, ts, ask, qty=1, rtt=10, session="session"):
        self.market.update(
            {
                "instrument": "BTC/USD",
                "venue": venue,
                "received_ns": ts,
                "source_timestamp_ms": ts // 1_000_000 - 5,
                "ws_rtt_ms": rtt,
                "event_id": f"{session}:{ts}",
                "bids": [{"price": 99, "qty": 3}],
                "asks": [{"price": ask, "qty": qty}],
            }
        )

    def setUp(self):
        self.market = Market({"kraken": 20, "coinbase": 60})
        self.order = order_from(
            {
                "symbol": "BTC-USD",
                "book": "macro",
                "side": "buy",
                "quantity": "1",
                "limit": "105",
                "policy": "cost",
            }
        )

    def test_fee_adjusted_route_excludes_stale_venue(self):
        self.update("kraken", 10, 100.1, rtt=50)
        self.update("coinbase", FRESH_NS, 100, rtt=5)
        quotes = self.market.eligible("BTC-USD", Route.COST, FRESH_NS)
        self.assertEqual(preview(self.order, quotes)["fills"][0]["venue"], "kraken")
        quotes = self.market.eligible("BTC-USD", Route.COST, FRESH_NS + 11)
        self.assertEqual(preview(self.order, quotes)["fills"][0]["venue"], "coinbase")

    def test_unchanged_book_update_preserves_consumed_depth(self):
        self.update("kraken", 1, 100)
        self.market.router.submit(self.order, 1)
        self.update("kraken", 2, 100)
        quotes = self.market.eligible("BTC-USD", Route.COST, 3)
        self.assertEqual(Decimal(preview(self.order, quotes)["filled"]), 0)
        self.update("kraken", 3, 100, qty=1.25)
        quotes = self.market.eligible("BTC-USD", Route.COST, 3)
        self.assertEqual(Decimal(preview(self.order, quotes)["filled"]), Decimal(".25"))
        self.update("kraken", 4, 100, session="reconnected")
        self.assertEqual(
            Decimal(
                preview(self.order, self.market.eligible("BTC-USD", Route.COST, 4))[
                    "filled"
                ]
            ),
            1,
        )

    def test_latency_route_requires_observed_rtt(self):
        self.update("kraken", 1, 100, rtt=None)
        self.assertEqual(self.market.eligible("BTC-USD", Route.LATENCY, 1), [])
        self.assertEqual(self.market.snapshot("BTC-USD", 1)[0]["event_lag_ms"], 5)

    def test_depth_policy_prioritizes_larger_executable_capacity(self):
        self.update("kraken", 1, 100, qty=1, rtt=5)
        self.update("coinbase", 1, 101, qty=3, rtt=50)
        order = order_from(
            {
                "symbol": "BTC-USD",
                "book": "macro",
                "side": "buy",
                "quantity": "2",
                "limit": "105",
                "policy": "fill",
            }
        )
        plan = preview(order, self.market.eligible("BTC-USD", Route.FILL, 1))
        self.assertEqual([r["venue"] for r in plan["fills"]], ["coinbase"])
        self.assertEqual(Decimal(plan["filled"]), Decimal(2))

    def test_journal_recovers_working_residual_after_partial_fill_then_cancel(self):
        desk = Desk(self.market, None, None)
        order = order_from(
            {
                "symbol": "BTC-USD",
                "book": "macro",
                "side": "buy",
                "quantity": "2",
                "limit": "105",
                "policy": "cost",
                "tif": "GTC",
            }
        )
        created = desk.execute(order, 1000, lambda ts: desk.matcher.submit(order, ts))
        self.assertEqual([r.exec_type for r in created], ["0"])
        self.update("kraken", 2000, 100, qty=1)
        trades = desk.execute(
            order, 2000, lambda ts: desk.matcher.match(order.order_id, ts)
        )
        self.assertEqual([r.exec_type for r in trades], ["F"])

        restored = Desk(self.market, None, None)
        for report in [*created, *trades]:
            restored.record(execution_report(report))
        working = restored.matcher.orders[order.order_id]
        self.assertEqual(
            (working.status, working.filled, working.leaves),
            ("1", Decimal(1), Decimal(1)),
        )
        self.assertEqual(restored.counts["kraken"], 1)
        cancel = restored.matcher.cancel(order.order_id, "cancel-request", 3)
        restored.record(execution_report(cancel))
        self.assertNotIn(order.order_id, restored.matcher.orders)
        self.assertEqual(Decimal(restored.recent[0]["14"]), Decimal(1))

    def test_low_price_presets_keep_orders_marketable(self):
        tick = Decimal("0.000001")
        self.assertEqual(preset_limit(0.0854402, tick, buy=True), 0.085441)
        self.assertEqual(preset_limit(0.0854409, tick, buy=False), 0.085440)

    def test_products_filter_two_unsupported_venue_pairs(self):
        market = Market({"gemini": 40, "bitfinex": 20}, symbols=("ADA-USD", "BCH-USD"))
        self.assertEqual(market.products("gemini"), ["BCH-USD"])
        self.assertEqual(market.products("bitfinex"), ["ADA-USD"])
        self.assertEqual(
            [v["venue"] for v in market.snapshot("ADA-USD", 1)], ["bitfinex"]
        )
