import time
import unittest
from decimal import Decimal

from cloud.algo import Algo, Execution
from cloud.desk import LiveDesk
from cloud.pretrade import Mode
from cloud.pump import ExecutionPump
from cloud.strategy import BotFloor
from cloud.streams import trade_ticks
from src.wedge.router import Order, Route

D = Decimal
SYMBOL = "BTC-USD"


class Clock:
    def __init__(self):
        self.now = 1_800_000_000_000_000

    def __call__(self):
        return self.now

    def step(self, seconds):
        self.now += round(seconds * 1_000_000)


def make_desk(clock, **options):
    return LiveDesk(clock=clock, wall=clock, **options)


def book(
    revision=1, size=1, live=True, ask=100, bid=99, venue="hyperliquid", rtt=20, **extra
):
    return {
        "venue": venue,
        "name": venue.title(),
        "bid": bid,
        "ask": ask,
        "bids": [{"price": bid, "qty": size}],
        "asks": [{"price": ask, "qty": size}],
        "revision": revision,
        "live": live,
        "rtt_ms": rtt,
        "event_lag_ms": None,
        "age_ms": 10,
        "fee_bps": 4.5,
        "updates_per_s": 10,
        "spread_bps": 100,
        **extra,
    }


def order(
    order_id,
    quantity=1,
    limit=100,
    route=Route.COST,
    *,
    book="macro",
    side=1,
    tif="IOC",
):
    return Order(order_id, book, SYMBOL, side, D(quantity), D(limit), route, tif=tif)


class ExecutionTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.desk = make_desk(self.clock)

    def books(self, *rows, step=0):
        self.clock.step(step)
        self.desk.synchronize({SYMBOL: rows})

    def fills(self):
        return [r for r in self.desk.reports if r.quote]

    def test_smart_router_splits_three_spot_venues_and_matches_at_venue_arrival(self):
        venues = (
            book(ask=100, venue="kraken", rtt=20),
            book(ask=101, venue="coinbase", rtt=40),
            book(ask=102, venue="bitstamp", rtt=60),
        )
        self.books(*venues)
        initial = self.desk.submit(order("split", 3, 102))
        self.assertEqual(initial.filled, 0)
        self.assertEqual(
            [c.delay_us for c in self.desk.children], [10_000, 20_000, 30_000]
        )
        self.books(*venues, step=0.009)
        self.assertFalse(self.fills())
        self.books(*venues, step=0.001)
        self.assertEqual(self.desk.orders["split"].filled, 1)
        self.books(*venues, step=0.020)
        self.assertEqual(
            [r.quote.venue for r in self.fills()], ["kraken", "coinbase", "bitstamp"]
        )
        self.assertEqual(self.desk.orders["split"].status, "2")
        self.assertEqual(self.desk.risk()[0][0]["quantity"], 3)
        self.assertEqual(len({r.child_id for r in self.fills()}), 3)

    def test_moving_depth_and_atomic_fok(self):
        a, b = book(ask=100, venue="kraken"), book(ask=101, venue="coinbase", rtt=40)
        self.books(a, b)
        self.desk.submit(order("fok", 2, 101, tif="FOK"))
        self.books(a, b, step=0.01)
        self.assertFalse(self.fills())
        b = dict(b, ask=102, asks=[{"price": 102, "qty": 1}], revision=2)
        self.books(a, b, step=0.01)
        self.assertFalse(self.fills())
        self.assertIn("at arrival", self.desk.reports[-1].reason)
        self.desk.submit(order("atomic", 2, 102, tif="FOK"))
        self.books(a, b, step=0.02)
        self.assertEqual(self.desk.orders["atomic"].filled, 2)
        self.desk.submit(order("empty", 1, 102, tif="FOK"))
        self.assertEqual(self.desk.orders["empty"].filled, 0)

    def test_inline_risk_reservations_pm_scope_rate_and_kill_switch(self):
        self.desk = make_desk(
            self.clock,
            risk_config={
                "pm-stone": {"gross_usd": 150},
                "macro": {"orders_per_minute": 2, "collar_bps": 200, "order_usd": 110},
            },
        )
        tick = book(size=10)
        self.books(tick)
        with self.assertRaisesRegex(ValueError, "collar"):
            self.desk.submit(order("collar", limit=110))
        with self.assertRaisesRegex(ValueError, "notional"):
            self.desk.submit(order("notional", quantity=2))
        self.assertFalse(self.desk.children)
        self.desk.submit(order("first"))
        with self.assertRaisesRegex(ValueError, "pm-stone projected gross"):
            self.desk.submit(order("opposing", book="hedge", side=-1, limit=99))
        self.desk.set_mode("macro", Mode.HALTED)
        self.books(tick, step=0.02)
        self.assertFalse(self.fills())
        self.assertEqual(self.desk.children[0].status, "Canceled")
        with self.assertRaisesRegex(ValueError, "halted"):
            self.desk.submit(order("halted"))
        self.desk.set_mode("macro", Mode.NORMAL)
        self.desk.submit(order("opening"))
        self.books(tick, step=0.02)
        with self.assertRaisesRegex(ValueError, "rate limit"):
            self.desk.submit(order("rate"))
        self.clock.step(60)
        self.desk.set_mode("global", Mode.REDUCE_ONLY)
        with self.assertRaisesRegex(ValueError, "Reduce-only"):
            self.desk.submit(order("larger", side=-1, limit=99, quantity=2))
        self.desk.submit(order("close", side=-1, limit=99))
        with self.assertRaisesRegex(ValueError, "Reduce-only"):
            self.desk.submit(order("duplicate-close", side=-1, limit=99))
        self.books(tick, step=0.02)
        self.assertEqual(self.desk.risk()[0][0]["quantity"], 0)

    def test_post_only_rejects_if_quote_moves_before_arrival_and_amend_requeues(self):
        self.books(book(bid=98, ask=101))
        self.desk.submit(order("post", limit=100, tif="POST_ONLY"))
        self.books(book(2, bid=98, ask=100), step=0.01)
        self.assertFalse(self.fills())
        self.assertEqual(self.desk.orders["post"].status, "8")
        self.desk.submit(order("amend", limit=98, tif="GTC"))
        self.books(book(2, bid=98, ask=100), step=0.01)
        self.assertEqual(self.desk.children[-1].status, "Resting")
        self.desk.amend("amend", D(1), D(100))
        self.assertEqual(self.desk.children[-2].status, "Canceled")
        self.books(book(2, bid=98, ask=100), step=0.01)
        self.assertEqual(self.desk.orders["amend"].filled, 1)

    def test_trade_prints_share_volume_and_iceberg_replenishes(self):
        self.desk = make_desk(
            self.clock, fee_config={"hyperliquid": {"maker_bps": "-1"}}
        )
        empty = book(bid=98, trade_feed=True)
        self.books(empty)
        self.desk.submit(
            order("reserve", 3, 99, tif="POST_ONLY"),
            Execution(Algo.ICEBERG, display=D(1)),
        )
        self.desk.submit(order("later", limit=98, tif="POST_ONLY"))
        self.books(empty, step=0.01)
        self.assertEqual(self.desk.children[0].quantity, 1)
        report = (1, self.clock() + 1000, -1, D(98), D(2))
        self.books(dict(empty, trades=[report]), step=0.02)
        self.assertEqual(self.desk.orders["reserve"].filled, 1)
        self.assertEqual(self.desk.orders["later"].filled, 0)
        self.assertEqual(self.desk.children[-1].quantity, 1)
        self.assertEqual(self.fills()[0].liquidity, "Maker")
        self.assertEqual(self.fills()[0].fee, D("-0.0099"))
        self.books(dict(empty, trades=[report]), step=0.03)
        self.assertEqual(len(self.fills()), 1)

    def test_l2_depletion_requires_queue_consumption(self):
        tick = book(bid=99, venue="kraken", size=2)
        self.books(tick)
        self.desk.submit(order("passive", limit=99, tif="GTC"))
        self.books(tick, step=0.01)
        self.books(book(2, size=1, venue="kraken"), step=0.01)
        self.assertEqual(self.desk.children[-1].ahead, 1)
        self.books(book(3, size=3, venue="kraken"), step=0.01)
        self.books(book(4, size=1, venue="kraken"), step=0.01)
        self.assertEqual(self.desk.orders["passive"].filled, 1)

    def test_bot_prunes_filled_passive_parent_before_reconnect(self):
        tick = book(bid=98, trade_feed=True, connection=1)
        self.books(tick)
        self.desk.submit(order("passive", limit=99, tif="POST_ONLY", book="mm_passive"))
        self.books(tick, step=0.01)
        old_child = self.desk.children[-1]
        self.assertEqual(old_child.status, "Resting")

        trade = (1, self.clock() + 1_000, -1, D(99), D(1))
        self.books(dict(tick, trades=[trade]), step=0.02)
        self.assertEqual(self.desk.orders["passive"].status, "2")
        self.assertNotIn("passive", self.desk.active)

        for index in range(12):
            self.desk.submit(order(f"completed-{index}", limit=97, book="mm_passive"))
        BotFloor().tick(self.desk)
        self.assertNotIn("passive", self.desk.orders)
        self.books(dict(tick, revision=2, connection=2), step=0.02)
        self.assertEqual(old_child.status, "Filled")
        self.assertEqual(len(self.fills()), 1)
        self.assertTrue(self.desk.active.keys() <= self.desk.orders.keys())

    def test_refresh_repairs_an_orphan_already_in_session(self):
        for connection in (1, 2):
            with self.subTest(reconnect=connection == 2):
                clock = Clock()
                desk = make_desk(clock)
                tick = book(bid=98, connection=1)
                desk.synchronize({SYMBOL: [tick]})
                desk.submit(order("orphan", limit=98, tif="GTC"))
                clock.step(0.01)
                desk.synchronize({SYMBOL: [tick]})
                child = desk.children[-1]
                self.assertEqual(child.status, "Resting")
                desk.orders.pop("orphan")

                clock.step(0.02)
                desk.synchronize(
                    {SYMBOL: [dict(tick, revision=2, connection=connection)]}
                )
                self.assertNotIn("orphan", desk.active)
                self.assertEqual(child.status, "Canceled")
                self.assertFalse(any(report.quote for report in desk.reports))

    def test_twap_and_fee_tiers(self):
        self.desk = make_desk(
            self.clock, fee_config={"hyperliquid": {"taker_tiers": [[0, 4], [100, 2]]}}
        )
        tick = book(size=5)
        self.books(tick)
        self.desk.submit(order("twap", 3), Execution(Algo.TWAP, duration=3, interval=1))
        self.books(tick, step=0.01)
        self.assertEqual(self.desk.orders["twap"].filled, 1)
        self.books(tick, step=0.99)
        self.books(tick, step=0.01)
        self.books(tick, step=0.99)
        self.books(tick, step=0.01)
        self.assertEqual(self.desk.orders["twap"].filled, 3)
        self.assertEqual([r.quote.fee_bps for r in self.fills()], [4, 2, 2])

    def test_vwap_profile_and_pov_volume_budget(self):
        latest = self.clock() // 1_000_000
        tick = book(
            size=20,
            trade_feed=True,
            trade_volume=D(8),
            volume_profile={latest - 50: D(2), latest - 5: D(6)},
        )
        self.books(tick)
        self.desk.submit(order("vwap", 4), Execution(Algo.VWAP, duration=4, interval=2))
        self.desk.submit(
            order("pov", 10),
            Execution(Algo.POV, duration=4, interval=1, participation=D("0.25")),
        )
        self.books(tick, step=0.01)
        self.assertEqual(self.desk.orders["vwap"].filled, 1)
        self.assertEqual(self.desk.orders["pov"].filled, 0)
        tick = dict(tick, trade_volume=D(12))
        self.books(tick, step=0.99)
        self.books(tick, step=0.01)
        self.assertEqual(self.desk.orders["pov"].filled, 1)
        self.books(tick, step=2.99)
        self.assertEqual(self.desk.orders["pov"].status, "4")

    def test_stream_subscription_tick_normalization(self):
        tick = {
            "coin": "BTC",
            "tid": 42,
            "time": 1800000000000,
            "side": "A",
            "px": "99",
            "sz": "0.2",
        }
        (trade,) = trade_ticks("hyperliquid", {"channel": "trades", "data": [tick]})
        self.assertEqual(
            trade,
            (SYMBOL, (1800000000000000, 42), 1800000000000000, -1, D(99), D("0.2")),
        )

    def test_pump_runs_independently_of_browser_refresh(self):
        tick = book()

        class Source:
            def snapshot(self, *, symbols):
                return {symbol: [tick] for symbol in symbols}, {}

        desk = LiveDesk()
        with desk.lock:
            desk.synchronize({SYMBOL: [tick]})
            desk.submit(order("async"))
            pump = ExecutionPump(desk, Source())
            pump.renew()
        deadline = time.monotonic() + 1
        while pump.thread is not None and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(desk.orders["async"].filled, 1)
        self.assertIsNone(pump.thread)
