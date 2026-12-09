import json
import unittest
from decimal import Decimal
from unittest.mock import MagicMock

from cloud.spot_streams import SpotDecoder, SpotStreams


class SpotFeedTests(unittest.TestCase):
    def test_kraken_snapshot_then_update(self):
        decoder = SpotDecoder("kraken")
        snapshot = {
            "channel": "book",
            "type": "snapshot",
            "data": [
                {
                    "symbol": "BTC/USD",
                    "bids": [{"price": "100", "qty": "2"}],
                    "asks": [{"price": "102", "qty": "3"}],
                }
            ],
        }
        symbol, (bids, asks), _ = decoder.decode(snapshot)[0]
        self.assertEqual(symbol, "BTC-USD")
        self.assertEqual(
            (bids, asks),
            ([(Decimal("100"), Decimal("2"))], [(Decimal("102"), Decimal("3"))]),
        )
        update = {
            "channel": "book",
            "type": "update",
            "data": [
                {
                    "symbol": "BTC/USD",
                    "bids": [{"price": "100", "qty": "0"}, {"price": "99", "qty": "1"}],
                }
            ],
        }
        self.assertEqual(
            decoder.decode(update)[0][1][0], [(Decimal("99"), Decimal("1"))]
        )

    def test_coinbase_snapshot_limits_depth_and_rejects_invalid_prices(self):
        session = MagicMock()
        response = session.get.return_value.__enter__.return_value
        response.iter_content.return_value = [
            json.dumps(
                {"bids": [["100", "2", 1]] * 12, "asks": [["101", "3", 1]]}
            ).encode()
        ]
        symbol, (bids, asks), timestamp = SpotStreams.coinbase_snapshot(
            session, "BTC-USD"
        )
        self.assertEqual(
            (symbol, len(bids), len(asks), timestamp), ("BTC-USD", 10, 1, None)
        )
        response.iter_content.return_value = [b'{"bids":[["-1","2",1]],"asks":[]}']
        with self.assertRaises(ValueError):
            SpotStreams.coinbase_snapshot(session, "BTC-USD")
