import math
import unittest
from decimal import Decimal

import pyarrow as pa

from src.wedge.analytics import SignalWindow
from src.wedge.router import Order, Quote, Route, Router


class WedgeTests(unittest.TestCase):
    def test_route_objectives_choose_different_first_venues(self):
        quotes = [
            Quote("Fast", 1, Decimal("101"), Decimal("5"), 9, 10),
            Quote("Cheap", 1, Decimal("100"), Decimal("5"), 7, 30),
            Quote("LowFee", 1, Decimal("102"), Decimal("5"), 1, 40),
        ]
        for route, expected in (
            (Route.COST, "Cheap"),
            (Route.FEE, "LowFee"),
            (Route.LATENCY, "Fast"),
        ):
            with self.subTest(route=route):
                router = Router()
                router.update("BTC", quotes)
                _, execution = router.submit(
                    Order("order", "risk", "BTC", 1, Decimal(1), Decimal(103), route), 1
                )
                self.assertEqual(execution.quote.venue, expected)

    def test_replace_partial_order_and_cancel_leaves_consumes_depth_once(self):
        router = Router()
        router.update(
            "BTC",
            [
                Quote("A", 1, Decimal(100), Decimal(2), 1, 10),
                Quote("B", 1, Decimal(101), Decimal(3), 2, 20),
            ],
        )
        initial = router.submit(
            Order("one", "b", "BTC", 1, Decimal(8), Decimal(100), Route.COST), 1
        )
        self.assertEqual(
            [(r.exec_type, r.order.leaves) for r in initial], [("0", 8), ("F", 6)]
        )
        self.assertEqual(initial[-1].accounting_price, Decimal("100.01000000"))
        replacement = router.amend("one", "replace", Decimal(7), Decimal(101), 2)
        self.assertEqual(
            [(r.exec_type, r.order.leaves) for r in replacement], [("5", 5), ("F", 2)]
        )
        self.assertEqual(replacement[0].orig_cl_ord_id, "one")
        cancel = router.cancel("one", "cancel", 3)
        self.assertEqual(
            (cancel.orig_cl_ord_id, cancel.order.filled, cancel.order.leaves),
            ("replace", 5, 0),
        )
        self.assertEqual(router.match("one", 4), [])

    def test_rolling_windows_cross_batch_and_expire_observations(self):
        window = SignalWindow()

        def push(rows):
            return window.update(
                pa.RecordBatch.from_pylist(
                    [
                        {
                            "symbol": "BTC",
                            "event_ts": ts,
                            "mid": px,
                            "trade_px": px,
                            "trade_size": qty,
                        }
                        for ts, px, qty in rows
                    ]
                )
            )

        self.assertIsNone(push([(1, 100.0, 1.0)])["volatility_60s"].item())
        result = push([(2, 101.0, 3.0), (60_000_001, 98.0, 1.0)])
        self.assertAlmostEqual(result["vwap_60s"][-1], (303 + 98) / 4)
        self.assertAlmostEqual(
            result["volatility_60s"][-1],
            abs(math.log(101 / 100) - math.log(98 / 101)) / math.sqrt(2),
        )
        self.assertAlmostEqual(
            push([(120_000_001, 103.0, 5.0)])["vwap_60s"].item(), 103
        )
