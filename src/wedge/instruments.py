"""USD spot instruments offered by the live Wedge desk."""

from dataclasses import dataclass
from decimal import Decimal


@dataclass(frozen=True)
class Instrument:
    price_places: int
    default_quantity: float
    unavailable: frozenset[str] = frozenset()

    @property
    def price_step(self) -> Decimal:
        return Decimal(1).scaleb(-self.price_places)


LIVE_INSTRUMENTS = {
    "BTC-USD": Instrument(2, 0.005),
    "ETH-USD": Instrument(2, 0.05),
    "SOL-USD": Instrument(3, 1.0),
    "XRP-USD": Instrument(5, 10.0),
    "DOGE-USD": Instrument(6, 50.0),
    "LTC-USD": Instrument(3, 1.0),
    "ADA-USD": Instrument(6, 10.0, frozenset({"gemini"})),
    "LINK-USD": Instrument(4, 2.0),
    "AVAX-USD": Instrument(4, 2.0),
    "BCH-USD": Instrument(3, 0.5, frozenset({"bitfinex"})),
}


VENUES = {
    "kraken": "Kraken",
    "coinbase": "Coinbase",
    "bitstamp": "Bitstamp",
    "bitfinex": "Bitfinex",
    "gemini": "Gemini",
}
DEFAULT_FEES = {
    "kraken": 40,
    "coinbase": 60,
    "bitstamp": 40,
    "bitfinex": 20,
    "gemini": 40,
}
