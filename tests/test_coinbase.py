import unittest

from src.ingestion.coinbase_streamer import CoinbaseBook


class CoinbaseTests(unittest.TestCase):
    def test_snapshot_required_and_updates_replace_sizes(self):
        book = CoinbaseBook()
        with self.assertRaises(ValueError):
            book.apply({"type": "l2update", "changes": []})
        book.apply(
            {
                "type": "snapshot",
                "bids": [["99", "2"], ["100", "3"]],
                "asks": [["101", "4"], ["102", "5"]],
            }
        )
        book.apply(
            {
                "type": "l2update",
                "changes": [
                    ["buy", "100", "0"],
                    ["buy", "100.5", "1"],
                    ["sell", "101", "2"],
                ],
            }
        )
        bids, asks = book.top()
        self.assertEqual(bids[0], {"price": 100.5, "qty": 1})
        self.assertEqual(asks[0], {"price": 101, "qty": 2})
