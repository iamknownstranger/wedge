"""Parent scheduling and a bounded Polars profile of observed trade volume."""

from dataclasses import dataclass
from decimal import ROUND_DOWN, Decimal
from enum import StrEnum

from src.wedge.router import SCALE

ZERO = Decimal(0)


class Algo(StrEnum):
    DIRECT = "Direct"
    TWAP = "TWAP"
    VWAP = "VWAP"
    POV = "POV"
    ICEBERG = "Iceberg"


@dataclass(frozen=True)
class Execution:
    algo: Algo = Algo.DIRECT
    duration: int = 60
    interval: int = 5
    participation: Decimal = Decimal("0.1")
    display: Decimal = Decimal("0.001")

    def validate(self, order):
        if order.tif not in {"IOC", "GTC", "FOK", "POST_ONLY"}:
            raise ValueError("Invalid time in force.")
        if self.algo in {Algo.TWAP, Algo.VWAP, Algo.POV}:
            if order.tif != "IOC" or not 1 <= self.interval <= self.duration <= 3600:
                raise ValueError(
                    "Scheduled algorithms require IOC and a valid schedule."
                )
        if self.algo == Algo.POV and not (
            self.participation.is_finite() and ZERO < self.participation <= 1
        ):
            raise ValueError("Participation must be greater than 0 and at most 100%.")
        if self.algo == Algo.ICEBERG and (
            order.tif not in {"GTC", "POST_ONLY"}
            or not (
                self.display.is_finite()
                and order.leaves.is_finite()
                and SCALE <= self.display < order.leaves
            )
        ):
            raise ValueError(
                "Iceberg requires GTC or Post-Only and a display size below leaves."
            )


def volume_weights(buckets, slots):
    """Fit recent one-second volume into chronological execution slots."""
    import polars as pl

    volumes = (
        pl.DataFrame({"volume": [float(value) for value in buckets]})
        .with_row_index("second")
        .group_by((pl.col("second") * slots // len(buckets)).alias("slot"))
        .agg(pl.col("volume").sum())
    )
    by_slot = {slot: Decimal(str(qty)) for slot, qty in volumes.iter_rows()}
    total = sum(by_slot.values(), ZERO)
    if not total:
        raise ValueError("VWAP requires recent live trade volume.")
    return [by_slot.get(slot, ZERO) for slot in range(slots)]


@dataclass
class ParentPlan:
    execution: Execution
    started: int
    next_slice: int
    initial_volume: Decimal
    weights: list[Decimal]
    base_filled: Decimal = ZERO

    def target(self, order, now, volume):
        spec = self.execution
        if spec.algo == Algo.DIRECT:
            return order.leaves
        if spec.algo == Algo.ICEBERG:
            return min(spec.display, order.leaves)
        if now < self.next_slice:
            return ZERO
        cadence = spec.interval * 1_000_000
        slot = (now - self.started) // cadence + 1
        self.next_slice = self.started + slot * cadence
        if spec.algo == Algo.POV:
            target = (
                self.base_filled + (volume - self.initial_volume) * spec.participation
            )
        else:
            slots = len(self.weights)
            remaining = order.quantity - self.base_filled
            if slot >= slots:
                target = order.quantity
            elif spec.algo == Algo.TWAP:
                target = self.base_filled + remaining * slot / slots
            else:
                target = self.base_filled + remaining * sum(self.weights[:slot]) / sum(
                    self.weights
                )
        return min(order.leaves, max(ZERO, target - order.filled)).quantize(
            SCALE, rounding=ROUND_DOWN
        )
