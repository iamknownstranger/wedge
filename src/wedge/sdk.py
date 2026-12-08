"""Async client for Wedge's native paper desk. All quantities cross the wire as strings."""

from contextlib import asynccontextmanager

from aiohttp import ClientSession, ClientTimeout


class WedgeClient:
    def __init__(self, book, *, url="http://127.0.0.1:8018", token=None):
        self.url = url.rstrip("/")
        self.book = book
        self.token = token
        self.session = None

    async def __aenter__(self):
        headers = {"Authorization": f"Bearer {self.token}"} if self.token else {}
        self.session = ClientSession(headers=headers, timeout=ClientTimeout(total=10))
        return self

    async def __aexit__(self, *_):
        await self.session.close()

    async def request(self, path, data=None, *, key=None):
        headers = {"Idempotency-Key": key} if key else {}
        method = "POST" if data is not None else "GET"
        async with self.session.request(
            method, self.url + path, json=data, headers=headers, allow_redirects=False
        ) as response:
            response.raise_for_status()
            return await response.json()

    async def submit(
        self,
        symbol,
        side,
        quantity,
        limit,
        *,
        policy="cost",
        tif="IOC",
        key=None,
        algo="Direct",
        **schedule,
    ):
        return await self.request(
            "/orders",
            dict(
                book=self.book,
                symbol=symbol,
                side=side,
                quantity=str(quantity),
                limit=str(limit),
                policy=policy,
                tif=tif,
                algo=algo,
                **schedule,
            ),
            key=key,
        )

    async def cancel(self, order_id):
        return await self.request(f"/orders/{order_id}/cancel", {})

    async def amend(self, order_id, quantity, limit):
        return await self.request(
            f"/orders/{order_id}/amend",
            {"quantity": str(quantity), "limit": str(limit)},
        )

    async def books(self):
        return await self.request("/venues")

    @asynccontextmanager
    async def stream(self, after=0):
        async with self.session.ws_connect(
            self.url + "/stream",
            params={"after": str(after)},
            heartbeat=15,
            max_msg_size=2**20,
        ) as socket:
            yield socket
