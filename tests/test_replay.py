import gzip
import json
import unittest
from decimal import Decimal
from pathlib import Path

from src.wedge.replay import BookRollup, PaperReplay, venue_books
from src.wedge.router import Order, Route


def tick(ms, ask=100, bid=99):
    return {
        "instrument": "BTC-USD",
        "venue": "kraken",
        "received_ns": ms * 1_000_000,
        "bids": [{"price": bid, "qty": 1}],
        "asks": [{"price": ask, "qty": 1}],
        "ws_rtt_ms": 14,
    }


class ReplayTests(unittest.TestCase):
    def test_rollup_keeps_fresh_book_and_caps_frames(self):
        roll = BookRollup(10_000, max_frames=2)
        for stamp, price in [
            (1000, 100),
            (9000, 101),
            (11000, 102),
            (23000, 103),
            (34000, 104),
            (45000, 105),
        ]:
            roll.add(tick(stamp, price))
        frames = roll.result("synthetic")["frames"]
        self.assertEqual([frame["ts"] for frame in frames], [10000, 20000])
        self.assertEqual(venue_books(frames[0], "BTC-USD", 10000)[0]["ask"], 101)
        self.assertEqual(venue_books(frames[1], "BTC-USD", 10000), [])

    def test_ioc_reuses_router_and_cannot_double_consume_frame(self):
        roll = BookRollup(1_000)
        roll.add(tick(0))
        roll.add(tick(1_000))
        books = venue_books(roll.result("synthetic")["frames"][0], "BTC-USD", 1_000)
        desk = PaperReplay()
        buy = Order(
            "buy",
            "macro",
            "BTC-USD",
            1,
            Decimal(1),
            Decimal(102),
            Route.COST,
            tif="IOC",
        )
        self.assertEqual(desk.preview(1, buy, books)["Selected route"][0], Decimal(1))
        fills = desk.submit(1, buy, books)
        self.assertEqual(fills[-1].order.filled, Decimal(1))
        second = Order(
            "buy-2",
            "macro",
            "BTC-USD",
            1,
            Decimal(1),
            Decimal(102),
            Route.COST,
            tif="IOC",
        )
        self.assertEqual(
            desk.preview(1, second, books)["Selected route"][0], Decimal(0)
        )
        with self.assertRaises(ValueError):
            desk.submit(0, second, books)
        self.assertEqual(desk.positions(0, {"BTC-USD": Decimal(100)}), {})
        self.assertEqual(
            desk.positions(1, {"BTC-USD": Decimal(100)})[("macro", "BTC-USD")][2],
            Decimal("-.4"),
        )

    def test_public_fixture_is_small_and_synthetic(self):
        path = Path(__file__).resolve().parents[1] / "cloud/data/wedge-replay.json.gz"
        self.assertLess(path.stat().st_size, 1_000_000)
        with gzip.open(path, "rb") as fixture:
            tape = json.load(fixture)
        self.assertEqual(tape["source"], "synthetic")
        self.assertEqual(len(tape["frames"]), 90)
        self.assertEqual(len(tape["frames"][0]["books"]), 10)
        for symbol in tape["frames"][0]["books"]:
            books = [
                venue_books(frame, symbol, tape["interval_ms"])
                for frame in tape["frames"]
            ]
            crosses = sum(
                max(row["bid"] for row in rows) > min(row["ask"] for row in rows)
                for rows in books
            )
            self.assertLess(crosses, len(books) // 10, symbol)
