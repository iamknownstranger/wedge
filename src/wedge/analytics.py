"""Arrow/Polars market signals and the local Iceberg close."""

from datetime import date
from pathlib import Path

import polars as pl
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

WINDOW_US = 60_000_000


def _signals(frame: pl.DataFrame) -> pl.DataFrame:
    def roll(expr: pl.Expr) -> pl.Expr:
        return expr.rolling_sum_by("event_ts", "60s").over("symbol")

    return (
        frame.sort(["symbol", "event_ts"])
        .with_columns(
            pl.from_epoch("event_ts", time_unit="us").dt.replace_time_zone("UTC"),
            pl.col("mid").log().diff().over("symbol").alias("log_return"),
        )
        .with_columns(
            (
                roll(pl.col("trade_px") * pl.col("trade_size"))
                / roll(pl.col("trade_size"))
            ).alias("vwap_60s"),
            roll(pl.col("log_return").fill_null(0)).alias("return_sum"),
            roll(pl.col("log_return").fill_null(0).pow(2)).alias("return_squares"),
            roll(pl.col("log_return").is_not_null().cast(pl.Float64)).alias(
                "return_count"
            ),
        )
        .with_columns(
            pl.when(pl.col("return_count") > 1)
            .then(
                (
                    (
                        pl.col("return_squares")
                        - pl.col("return_sum").pow(2) / pl.col("return_count")
                    )
                    / (pl.col("return_count") - 1)
                )
                .clip(lower_bound=0)
                .sqrt()
            )
            .alias("volatility_60s")
        )
        .select("symbol", "event_ts", "mid", "vwap_60s", "volatility_60s")
    )


class SignalWindow:
    """Carry a minute of observations and one predecessor per symbol."""

    def __init__(self) -> None:
        self.history: pl.DataFrame | None = None
        self.last_us: int | None = None

    def update(self, batch: pa.RecordBatch) -> pl.DataFrame:
        current = pl.from_arrow(batch, rechunk=False)
        first, last = current.select(
            pl.col("event_ts").min().alias("first"), pl.col("event_ts").max()
        ).row(0)
        if first is None or (self.last_us is not None and first <= self.last_us):
            raise ValueError(
                "Signal batches must be nonempty and ordered by event time"
            )
        # Arrow numeric buffers are borrowed at import. Derived windows allocate.
        combined = (
            current
            if self.history is None
            else pl.concat([self.history, current], rechunk=False)
        )
        result = _signals(combined).filter(pl.col("event_ts").dt.epoch("us") >= first)
        cutoff = last - WINDOW_US
        expired = combined.filter(pl.col("event_ts") <= cutoff)
        predecessors = expired.sort("event_ts").group_by("symbol").tail(1)
        self.history = pl.concat(
            [predecessors, combined.filter(pl.col("event_ts") > cutoff)], rechunk=False
        )
        self.last_us = last
        return result


def close_session(root: Path, run: str, session: date, positions: pa.Table) -> int:
    """Append one Iceberg close for the run and return its committed snapshot ID."""
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog(
        "wedge",
        uri=f"sqlite:///{root / 'catalog.db'}",
        warehouse=(root / "warehouse").as_uri(),
    )
    catalog.create_namespace_if_not_exists("wedge")
    data = positions.append_column(
        "session_date", pa.array([session] * len(positions), type=pa.date32())
    )
    data = data.append_column(
        "benchmark_run", pa.array([run] * len(data), type=pa.string())
    )
    table = catalog.create_table_if_not_exists("wedge.eod_risk", data.schema)
    for snapshot in table.snapshots():
        if (
            snapshot.summary is not None
            and snapshot.summary.get("wedge.session") == f"{session}/{run}"
        ):
            return snapshot.snapshot_id
    table.append(data, snapshot_properties={"wedge.session": f"{session}/{run}"})
    snapshot = table.current_snapshot()
    if snapshot is None:
        raise RuntimeError("Iceberg close did not commit")
    return snapshot.snapshot_id
