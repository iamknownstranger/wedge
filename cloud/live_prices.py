"""Read-only market data sources for the hosted Wedge dashboard."""

import json
import math
import time
from dataclasses import dataclass
from decimal import Decimal, localcontext
from urllib.parse import urlsplit

import requests

from src.wedge.instruments import LIVE_INSTRUMENTS

RPC_ENDPOINTS = ("https://ethereum-rpc.publicnode.com", "https://1rpc.io/eth")
MAX_JSON = 1_000_000
BLOCK_MAX_AGE = 90
QUOTE_MAX_AGE = 15


@dataclass(frozen=True)
class Pool:
    pair: str
    venue: str
    address: str
    fee_bps: int
    decimals0: int
    decimals1: int
    base_first: bool
    selector: str = "0x3850c7bd"


POOLS = (
    Pool(
        "WETH/USDC",
        "Uniswap v3",
        "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640",
        5,
        6,
        18,
        False,
    ),
    Pool(
        "WETH/USDC",
        "Uniswap v3",
        "0x8ad599c3a0ff1de082011efddc58f1908eb6e6d8",
        30,
        6,
        18,
        False,
    ),
    Pool(
        "WETH/USDC",
        "SushiSwap v2",
        "0x397ff1542f962076d0bfe58ea045ffa2d347aca0",
        30,
        6,
        18,
        False,
        "0x0902f1ac",
    ),
    Pool(
        "WBTC/USDC",
        "Uniswap v3",
        "0x9a772018fbd77fcd2d25657e5c547baff3fd7d16",
        5,
        8,
        6,
        True,
    ),
    Pool(
        "WBTC/USDC",
        "Uniswap v3",
        "0x99ac8ca7087fa4a2a1fb6357269965a2014abc35",
        30,
        8,
        6,
        True,
    ),
)


def _read_json(response):
    if response.status_code != 200:
        raise ValueError("Market data request failed")
    data = bytearray()
    for chunk in response.iter_content(chunk_size=65536):
        data.extend(chunk)
        if len(data) > MAX_JSON:
            raise ValueError("Market data response exceeds size limit")
    return json.loads(data)


def _rpc(endpoint, payload):
    with requests.post(
        endpoint, json=payload, timeout=(3, 5), stream=True, allow_redirects=False
    ) as response:
        return _read_json(response)


def _call(call_id, method, params):
    return {"jsonrpc": "2.0", "id": call_id, "method": method, "params": params}


def marginal_price(pool, encoded):
    if not isinstance(encoded, str) or not encoded.startswith("0x"):
        raise ValueError("Malformed pool result")
    data = encoded[2:]
    words = 1 if pool.selector == "0x3850c7bd" else 2
    if len(data) < words * 64:
        raise ValueError("Incomplete pool result")
    first = int(data[:64], 16)
    second = int(data[64:128], 16) if words == 2 else None
    if not first or second == 0 or (second is None and first >= 1 << 160):
        raise ValueError("Invalid pool state")
    with localcontext() as context:
        context.prec = 55
        ratio = (
            Decimal(second) / first
            if second is not None
            else (Decimal(first) / (1 << 96)) ** 2
        )
        adjusted = ratio * Decimal(10) ** (pool.decimals0 - pool.decimals1)
        return adjusted if pool.base_first else 1 / adjusted


def read_pools():
    for endpoint in RPC_ENDPOINTS:
        try:
            block = _rpc(endpoint, _call(0, "eth_getBlockByNumber", ["latest", False]))[
                "result"
            ]
            number = int(block["number"], 16)
            stamp = int(block["timestamp"], 16)
            if not -10 <= time.time() - stamp <= BLOCK_MAX_AGE:
                continue
            calls = [
                _call(
                    i,
                    "eth_call",
                    [{"to": pool.address, "data": pool.selector}, block["number"]],
                )
                for i, pool in enumerate(POOLS)
            ]
            values = {
                item["id"]: item["result"]
                for item in _rpc(endpoint, calls)
                if "result" in item
            }
            rows = [
                {
                    "Pair": pool.pair,
                    "Pool": pool.venue,
                    "Fee · bps": pool.fee_bps,
                    "USDC per token": float(marginal_price(pool, values[i])),
                    "address": pool.address,
                }
                for i, pool in enumerate(POOLS)
                if i in values
            ]
            if rows:
                return number, stamp, rows
        except (
            requests.RequestException,
            ValueError,
            TypeError,
            KeyError,
            ArithmeticError,
        ):
            continue
    return None


def read_authorized_books(url, token):
    """Read the compact Wedge venue snapshot contract from an operator-owned HTTPS origin."""
    try:
        dest = urlsplit(url)
        if (
            dest.scheme != "https"
            or not dest.hostname
            or dest.username is not None
            or dest.password is not None
            or dest.fragment
            or not token
        ):
            return None
        with requests.get(
            url,
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            timeout=(3, 5),
            stream=True,
            allow_redirects=False,
        ) as response:
            result = _read_json(response)
        stamp = float(result["as_of_unix"])
        if not -5 <= time.time() - stamp <= QUOTE_MAX_AGE:
            return None
        markets = {}
        for symbol, venues in result["markets"].items():
            if symbol not in LIVE_INSTRUMENTS or not isinstance(venues, list):
                continue
            rows = []
            for row in venues[:8]:
                bid, ask = float(row["bid"]), float(row["ask"])
                age = float(row["age_ms"]) + max(0, time.time() - stamp) * 1000
                if not (
                    0 < bid <= ask < 1e7
                    and 0 <= age <= QUOTE_MAX_AGE * 1000
                    and row["live"] is True
                ):
                    continue
                rtt = row.get("rtt_ms")
                rows.append(
                    {
                        "Venue": str(row["name"])[:32],
                        "Bid · USD": bid,
                        "Ask · USD": ask,
                        "Spread · bps": (ask - bid) / ((ask + bid) / 2) * 10_000,
                        "Quote age · s": age / 1000,
                        "RTT · ms": float(rtt)
                        if isinstance(rtt, (int, float)) and math.isfinite(rtt)
                        else None,
                    }
                )
            if rows:
                markets[symbol] = rows
        return (stamp, markets) if markets else None
    except (
        requests.RequestException,
        ValueError,
        TypeError,
        KeyError,
        OverflowError,
    ):
        return None
