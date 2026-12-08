import json
import time
import unittest
from decimal import Decimal
from unittest.mock import MagicMock, patch

from cloud.live_prices import read_authorized_depth


def snapshot(stamp=None):
    return {
        "as_of_unix": time.time() if stamp is None else stamp,
        "received_by_venue": {"kraken": 650, "unknown": 100},
        "markets": {
            "BTC-USD": [
                {
                    "venue": "kraken",
                    "live": True,
                    "age_ms": 100,
                    "fee_bps": 12,
                    "revision": 123,
                    "rtt_ms": 72,
                    "updates_per_s": 3,
                    "event_lag_ms": None,
                    "bids": [{"price": 101, "qty": 1}, {"price": 102, "qty": 2}],
                    "asks": [{"price": 103, "qty": 2}, {"price": 104, "qty": 5}],
                }
            ]
        },
    }


class AuthorizedSpotTests(unittest.TestCase):
    def read(self, payload):
        response = MagicMock(status_code=200)
        response.iter_content.return_value = [json.dumps(payload).encode()]
        with patch("cloud.live_prices.requests.get") as get:
            get.return_value.__enter__.return_value = response
            result = read_authorized_depth(
                "https://quotes.example.org/market-snapshot", "token"
            )
            self.assertFalse(get.call_args.kwargs["allow_redirects"])
            self.assertEqual(
                get.call_args.kwargs["headers"]["Authorization"], "Bearer token"
            )
        return result

    def test_depth_normalizes_book_and_venue_counts(self):
        markets, counts = self.read(snapshot())
        self.assertEqual(counts, {"kraken": 650})
        self.assertEqual(len(markets["BTC-USD"]), 1)
        row = markets["BTC-USD"][0]
        self.assertEqual((row["bid"], row["ask"]), (102, 103))
        self.assertEqual(row["name"], "Kraken")
        self.assertGreaterEqual(row["age_ms"], 100)

    def test_authenticated_spot_prints_preserve_exact_values(self):
        payload = snapshot()
        stamp = int(payload["as_of_unix"] * 1_000_000)
        payload["markets"]["BTC-USD"][0].update(
            connection="market-socket",
            trade_feed=True,
            trade_generation="worker-generation",
            trade_volume="12.00000001",
            trades=[[1, stamp, -1, "102.00000001", "0.00000001"]],
            volume_profile={stamp // 1_000_000: "12.00000001"},
        )
        (row,) = self.read(payload)[0]["BTC-USD"]
        self.assertEqual(row["trade_volume"], Decimal("12.00000001"))
        self.assertEqual(
            row["trades"],
            [(1, stamp, -1, Decimal("102.00000001"), Decimal("0.00000001"))],
        )
        self.assertEqual(
            row["volume_profile"][stamp // 1_000_000], Decimal("12.00000001")
        )

    def test_stale_or_crossed_depth_cannot_route(self):
        self.assertEqual(self.read(snapshot(time.time() - 10)), ({}, {}))
        invalid = snapshot()
        invalid["markets"]["BTC-USD"][0]["asks"][0]["price"] = 100
        self.assertEqual(self.read(invalid)[0]["BTC-USD"], [])

    def test_cleartext_url_does_not_transmit_token(self):
        with patch("cloud.live_prices.requests.get") as get:
            self.assertEqual(
                read_authorized_depth("http://example.org", "token"), ({}, {})
            )
            get.assert_not_called()
