import gzip
import json
import unittest
from decimal import Decimal
from pathlib import Path

from cloud.pretrade import Mode
from cloud.twin import Twin
from tests.test_cloud_execution import SYMBOL, Clock, book, make_desk, order

TAPE = Path(__file__).resolve().parents[1] / "cloud/data/wedge-replay.json.gz"


class DeskPersonaTests(unittest.TestCase):
    def test_replay_same_prefix_and_changed_branch(self):
        with gzip.open(TAPE, "rt") as stream:
            tape = json.load(stream)
        tape["frames"] = tape["frames"][:24]
        left = Twin(tape)
        right = Twin(tape)
        left.advance(5)
        fork = left.branch(5, "exec_rebal", {"order_usd": 1})
        self.assertEqual(list(left.desk.reports), list(fork.desk.reports))
        left.advance(23)
        right.advance(23)
        fork.advance(23)
        self.assertEqual(list(left.desk.reports), list(right.desk.reports))
        self.assertEqual(list(left.equity), list(right.equity))
        self.assertTrue(
            any(
                r.exec_type == "8" and "notional" in r.reason for r in fork.desk.reports
            )
        )

    def test_pm_and_venue_switches_cancel_only_affected_parents(self):
        clock = Clock()
        desk = make_desk(clock)
        markets = {SYMBOL: [book(venue="kraken"), book(venue="coinbase", ask=101)]}
        desk.synchronize(markets)
        desk.submit(order("pm", book="macro"))
        desk.submit(order("other", book="relative", limit=101))
        desk.set_mode("pm-stone", Mode.HALTED)
        self.assertEqual(desk.orders["pm"].status, "4")
        self.assertEqual(desk.orders["other"].status, "0")
        desk.set_mode("venue:kraken", Mode.HALTED)
        self.assertEqual(desk.orders["other"].status, "4")
        desk.submit(order("route", book="relative", limit=101))
        clock.step(0.1)
        desk.synchronize(markets)
        self.assertEqual(desk.reports[-1].quote.venue, "coinbase")
        desk.set_mode(f"symbol:{SYMBOL}", Mode.REDUCE_ONLY)
        with self.assertRaisesRegex(ValueError, "Reduce-only"):
            desk.submit(order("blocked", book="relative", limit=101))
        self.assertEqual(desk.inventory["relative", SYMBOL, "coinbase"], Decimal(1))
