"""Authenticated market-depth reads for the optional hosted spot desk."""

import json
import math
import time
from decimal import Decimal, InvalidOperation
from urllib.parse import urlsplit

import requests

from src.wedge.instruments import LIVE_INSTRUMENTS, VENUES

MAX_JSON = 1_000_000


def _read_json(response):
    if response.status_code != 200:
        raise ValueError("Market data request failed")
    data = bytearray()
    for chunk in response.iter_content(chunk_size=65536):
        data.extend(chunk)
        if len(data) > MAX_JSON:
            raise ValueError("Market data response exceeds size limit")
    return json.loads(data)


def trade_snapshot(row):
    if row.get("trade_feed") is not True:
        return {}
    trades = []
    for seq, stamp, side, price, qty in row["trades"][-256:]:
        px, size = Decimal(str(price)), Decimal(str(qty))
        if (
            type(seq) is int
            and seq > 0
            and type(stamp) is int
            and type(side) is int
            and side in {-1, 1}
            and px.is_finite()
            and size.is_finite()
            and 0 < px < 1e7
            and 0 < size < 1e18
        ):
            trades.append((seq, stamp, side, px, size))
    total = Decimal(str(row["trade_volume"]))
    profile = {
        int(second): Decimal(str(size))
        for second, size in row["volume_profile"].items()
    }
    if (
        not total.is_finite()
        or total < 0
        or len(profile) > 62
        or any(not size.is_finite() or size < 0 for size in profile.values())
    ):
        raise ValueError("Invalid exported volume profile")
    return dict(
        trade_feed=True,
        trade_generation=str(row["trade_generation"]),
        trades=trades,
        trade_volume=total,
        volume_profile=profile,
    )


def read_authorized_depth(url, token):
    """Return only fresh, routable depth from an authenticated Wedge market export."""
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
            return {}, {}
        with requests.get(
            url,
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            timeout=(2, 3),
            stream=True,
            allow_redirects=False,
        ) as response:
            result = _read_json(response)
        transport_age = (time.time() - float(result["as_of_unix"])) * 1000
        if not -5000 <= transport_age <= 5000:
            return {}, {}
        elapsed = max(0, transport_age)
        markets = {}
        for symbol, rows in result["markets"].items():
            if symbol not in LIVE_INSTRUMENTS:
                continue
            markets[symbol] = []
            seen = set()
            for row in rows[: len(VENUES)]:
                venue = row.get("venue")
                if venue not in VENUES or venue in seen or row.get("live") is not True:
                    continue
                age = float(row["age_ms"]) + elapsed
                fee = float(row["fee_bps"])
                if not (0 <= age <= 5000 and 0 <= fee <= 10_000):
                    continue
                book = {
                    side: sorted(
                        (
                            dict(price=float(item["price"]), qty=float(item["qty"]))
                            for item in row[side][:10]
                            if 0 < float(item["price"]) < 1e7
                            and 0 < float(item["qty"]) < 1e18
                        ),
                        key=lambda item: item["price"],
                        reverse=side == "bids",
                    )
                    for side in ("bids", "asks")
                }
                if not book["bids"] or not book["asks"]:
                    continue
                bid, ask = book["bids"][0]["price"], book["asks"][0]["price"]
                if bid >= ask:
                    continue
                rtt = row.get("rtt_ms")
                delay = row.get("event_lag_ms")
                seen.add(venue)
                markets[symbol].append(
                    dict(
                        venue=venue,
                        name=VENUES[venue],
                        live=True,
                        feed_transport=row.get("feed_transport"),
                        bid=bid,
                        ask=ask,
                        age_ms=age,
                        fee_bps=fee,
                        revision=int(row["revision"]),
                        rtt_ms=float(rtt)
                        if isinstance(rtt, (int, float))
                        and math.isfinite(rtt)
                        and rtt > 0
                        else None,
                        event_lag_ms=float(delay)
                        if isinstance(delay, (int, float)) and math.isfinite(delay)
                        else None,
                        spread_bps=(ask - bid) * 20000 / (ask + bid),
                        updates_per_s=max(0, float(row["updates_per_s"])),
                        connection=row.get("connection"),
                        **trade_snapshot(row),
                        **book,
                    )
                )
        counts = {
            venue: count
            for venue, count in result.get("received_by_venue", {}).items()
            if venue in VENUES and isinstance(count, int) and count >= 0
        }
        return markets, counts
    except (
        requests.RequestException,
        ValueError,
        TypeError,
        KeyError,
        OverflowError,
        AttributeError,
        InvalidOperation,
    ):
        return {}, {}
