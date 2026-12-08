"""Display labels for instruments, venues, and numeric units."""

from decimal import Decimal

from .instruments import VENUES

VENUE_LABELS = {
    **VENUES,
    "hyperliquid": "Hyperliquid",
    "dydx": "dYdX",
    "lighter": "Lighter",
    "extended": "Extended",
    "paradex": "Paradex",
    "aevo": "Aevo",
}


def symbol_label(symbol):
    return (
        symbol.upper().replace("-", "/") if "-" in symbol or "/" in symbol else symbol
    )


def venue_name(venue):
    return VENUE_LABELS.get(venue.casefold(), venue)


def rate_label(value):
    return f"{value:,.1f}/s" if value is not None else "—"


def latency_label(value):
    return f"{value:,.1f} ms" if value is not None else "—"


def bps_label(value):
    return f"{value:,.2f} bps" if value is not None else "—"


def percent_label(fraction, *, signed=False):
    return format(fraction, "+.1%" if signed else ".1%")


def usd_label(value: Decimal):
    return f"${value:,.2f}"
