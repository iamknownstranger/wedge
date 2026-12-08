import time
import unittest
from decimal import Decimal
from unittest.mock import patch

from cloud.live_prices import POOLS, Pool, marginal_price, read_pools


class LivePoolsTests(unittest.TestCase):
    def test_v3_token_order_and_decimals(self):
        pool = Pool("WBTC/USDC", "Uniswap v3", "", 5, 8, 6, True)
        square_root = (1 << 96) // 2
        self.assertEqual(marginal_price(pool, f"0x{square_root:064x}"), Decimal(25))

    def test_v2_reserves_and_inverse_token_order(self):
        pool = POOLS[2]
        usdc = 2000 * 10**6
        weth = 10**18
        data = f"0x{usdc:064x}{weth:064x}"
        self.assertEqual(marginal_price(pool, data), Decimal(2000))

    def test_stale_rpc_falls_back_and_pools_share_one_block(self):
        stale = {"result": {"number": "0x12", "timestamp": hex(int(time.time()) - 600)}}
        fresh = {"result": {"number": "0x13", "timestamp": hex(int(time.time()))}}
        encoded = f"0x{1 << 96:064x}"
        with patch(
            "cloud.live_prices._rpc",
            side_effect=[stale, fresh, [{"id": 0, "result": encoded}]],
        ) as rpc:
            result = read_pools()
        self.assertIsNotNone(result)
        self.assertEqual(result[0], 19)
        self.assertEqual(
            {call["params"][1] for call in rpc.call_args.args[1]}, {"0x13"}
        )
