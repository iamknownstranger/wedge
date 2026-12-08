import time
from datetime import UTC, datetime
from decimal import Decimal
from unittest import IsolatedAsyncioTestCase

from aiohttp.test_utils import TestClient, TestServer

from src.wedge.live import Desk, Market, make_app
from src.wedge.native_paper import NativePaper
from src.wedge.sdk import WedgeClient
from tests.test_cloud_execution import Clock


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

    async def test_market_export_is_optional_authenticated_and_depth_bounded(self):
        hidden = await self.client.get("/market-snapshot")
        self.assertEqual(hidden.status, 404)
        token = "market-export-token-at-least-32-bytes"
        client = TestClient(TestServer(make_app(self.desk, token, ("kraken",))))
        await client.start_server()
        self.addAsyncCleanup(client.close)
        self.assertEqual((await client.get("/market-snapshot")).status, 401)
        now = datetime.now(UTC)
        self.desk.market.record_kraken_trade(
            {
                "symbol": "BTC/USD",
                "trade_id": 77,
                "timestamp": now.isoformat(),
                "side": "sell",
                "price": Decimal(100),
                "qty": Decimal("0.005"),
            },
            round(now.timestamp() * 1_000_000),
        )
        response = await client.get(
            "/market-snapshot", headers={"Authorization": f"Bearer {token}"}
        )
        self.assertEqual(response.status, 200)
        body = await response.json()
        self.assertGreater(body["as_of_unix"], 0)
        (row,) = body["markets"]["BTC-USD"]
        self.assertLessEqual(len(row["asks"]), 10)
        self.assertEqual(row["bids"][0]["price"], row["bid"])
        self.assertGreater(row["revision"], 0)
        self.assertEqual(set(body["received_by_venue"]), {"kraken"})
        self.assertEqual(row["name"], "Kraken")
        self.assertTrue(row["trade_feed"])
        self.assertEqual(row["trades"][0][2:], [-1, 100.0, 0.005])

    async def test_native_sdk_rbac_fix_and_transactional_parent_reports(self):
        self.desk.paper = NativePaper(self.desk.gateway, bots=False)
        clock = Clock()
        self.desk.paper.state.clock = clock
        token, cro = "pm-test-token".ljust(32, "x"), "cro-test-token".ljust(32, "x")
        server = TestServer(
            make_app(
                self.desk,
                access={
                    token: {"role": "pm", "name": "pm-stone"},
                    cro: {"role": "cro"},
                },
            )
        )
        client = TestClient(server)
        await client.start_server()
        self.addAsyncCleanup(client.close)
        response = await client.get("/activity")
        self.assertEqual(response.status, 401)
        headers = {"Authorization": f"Bearer {token}"}
        response = await client.post(
            "/orders", headers=headers, json=self.order | {"book": "relative"}
        )
        self.assertEqual(response.status, 403)
        response = await client.post(
            "/risk/mode", headers=headers, json={"scope": "global", "mode": "HALTED"}
        )
        self.assertEqual(response.status, 403)
        async with WedgeClient(
            "macro", url=str(client.make_url("/")).rstrip("/"), token=token
        ) as sdk:
            receipt = await sdk.submit("BTC-USD", "buy", "1", "101", key="pm-order")
            self.assertEqual(receipt["status"], "0")
            clock.step(0.05)
            self.desk.paper.snapshot(self.desk.market)
            await self.desk.publish_parents()
            async with sdk.stream() as stream:
                packet = await stream.receive_json()
                fills = [r for r in packet["reports"] if r["150"] == "F"]
                self.assertEqual(len(fills), 1)
                self.assertEqual(fills[0]["1"], "macro")
                self.assertTrue(fills[0]["child_id"])
            self.assertEqual(
                await sdk.submit("BTC-USD", "buy", "1", "101", key="pm-order"), receipt
            )
        fix = {
            "35": "D",
            "11": "fix-order",
            "1": "macro",
            "55": "BTC-USD",
            "54": "1",
            "38": "1",
            "44": "101",
        }
        response = await client.post("/fix", json=fix, headers=headers)
        self.assertEqual(response.status, 200)
        response = await client.post(
            "/risk/mode",
            json={"scope": "pm-stone", "mode": "HALTED"},
            headers={"Authorization": f"Bearer {cro}"},
        )
        self.assertEqual(response.status, 200)
        self.assertEqual((await response.json())["canceled"], 1)
        restored = NativePaper(self.desk.gateway, bots=False)
        for row in self.journal:
            restored.restore(row)
        self.assertEqual(restored.state.positions["macro", "BTC-USD"][0], Decimal(1))
        self.assertFalse(any(order.leaves for order in restored.state.orders.values()))
