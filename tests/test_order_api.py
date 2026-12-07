import time
from decimal import Decimal
from unittest import IsolatedAsyncioTestCase

from aiohttp.test_utils import TestClient, TestServer

from src.wedge.live import Desk, Market, make_app


class OrderApiTests(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        market = Market({"kraken": 40}, symbols=("BTC-USD",))
        market.update(
            {
                "instrument": "BTC/USD",
                "venue": "kraken",
                "received_ns": time.time_ns(),
                "event_id": "api:1",
                "ws_rtt_ms": 10,
                "bids": [{"price": 99, "qty": 2}],
                "asks": [{"price": 100, "qty": 2}],
            }
        )
        self.desk = Desk(market, None, None)
        self.journal = []
        self.desk.commit = lambda reports, rows: self.journal.extend(rows)
        self.client = TestClient(TestServer(make_app(self.desk)))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)
        self.order = {
            "symbol": "BTC-USD",
            "book": "macro",
            "side": "buy",
            "quantity": "1",
            "limit": "101",
            "policy": "cost",
            "tif": "IOC",
        }

    async def test_submission_retry_survives_journal_replay(self):
        headers = {"Idempotency-Key": "order-attempt"}
        first = await self.client.post("/orders", json=self.order, headers=headers)
        self.assertEqual(first.status, 200)
        receipt = await first.json()
        self.assertEqual(Decimal(receipt["filled"]), Decimal("1"))
        self.assertEqual(len(self.journal), 2)

        self.desk.requests.clear()
        for event in self.journal:
            self.desk.record(event)
        retry = await self.client.post(
            "/orders", json={**self.order, "quantity": "1.0000"}, headers=headers
        )
        self.assertEqual(retry.status, 200)
        self.assertEqual(await retry.json(), receipt)
        self.assertEqual(len(self.journal), 2)

        conflict = await self.client.post(
            "/orders", json={**self.order, "limit": "102"}, headers=headers
        )
        self.assertEqual(conflict.status, 409)
        self.assertEqual(len(self.journal), 2)

    async def test_rejects_nonlocal_host_and_browser_origin(self):
        bad_host = await self.client.get("/venues", headers={"Host": "example.com"})
        self.assertEqual(bad_host.status, 403)
        bad_origin = await self.client.post(
            "/orders", json=self.order, headers={"Origin": "https://example.com"}
        )
        self.assertEqual(bad_origin.status, 403)
        self.assertEqual(self.journal, [])
