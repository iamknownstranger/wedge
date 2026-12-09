"""Wedge benchmark terminal."""

import json
import os
from collections import deque
from decimal import Decimal
from pathlib import Path

import polars as pl
import streamlit as st
from adbc_driver_flightsql import dbapi
from adbc_driver_manager import Error

from src.wedge import live_view, market_view
from src.wedge.copilot import exact_stress
from src.wedge.instruments import LIVE_INSTRUMENTS
from src.wedge.presentation import (
    latency_label,
    rate_label,
    symbol_label,
    usd_label,
    venue_name,
)

st.set_page_config(page_title="Wedge · Trading desk", layout="wide")
st.html(Path(__file__).with_name("terminal.css"))

STATE = Path(os.environ.get("WEDGE_STATE", ".wedge"))
FLIGHT = os.environ.get("WEDGE_FLIGHT_URI", "flightsql://127.0.0.1:50054?transport=tcp")
LIVE_HTTP = os.environ.get("WEDGE_LIVE_URL", "http://127.0.0.1:8018")
LIVE_FLIGHT = os.environ.get(
    "WEDGE_LIVE_FLIGHT_URI", "flightsql://127.0.0.1:50057?transport=tcp"
)
LEVELS = {0: "Book", 1: "PM", 2: "Strategy", 3: "Desk"}


def read_json(path: Path, fallback):
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return fallback


def read_reports(path: Path) -> list:
    if not path.exists():
        return []
    with path.open() as reports:
        return [
            json.loads(line)
            for line in deque(reports, maxlen=200)
            if line.endswith("\n")
        ]


def query(statement: str, flight=FLIGHT) -> pl.DataFrame:
    with (
        dbapi.connect(flight, autocommit=True) as connection,
        connection.cursor() as cursor,
    ):
        cursor.execute(statement)
        return pl.from_arrow(cursor.fetch_arrow_table(), rechunk=False)


def exact(frame: pl.DataFrame) -> pl.DataFrame:
    return frame.with_columns(
        *[
            pl.col(column).cast(pl.String)
            for column, dtype in frame.schema.items()
            if dtype == pl.Decimal
        ]
    )


def show_risk(flight=FLIGHT):
    try:
        positions = query(
            "SELECT book_id, symbol, net_qty, vwap_cost, mark_price, realized_pnl, "
            "unrealized_pnl, net_exposure, gross_exposure "
            "FROM live_positions ORDER BY book_id, symbol",
            flight,
        )
        rollup = (
            query(
                "SELECT level, desk, strategy, pm_id, book_id, realized_pnl, unrealized_pnl, "
                "net_exposure, gross_exposure, drawdown FROM book_pnl_rollup "
                "ORDER BY level DESC, desk, strategy, pm_id, book_id",
                flight,
            )
            .with_columns(
                pl.col("level")
                .replace_strict(LEVELS, return_dtype=pl.String)
                .alias("scope")
            )
            .drop("level")
        )
    except Error:
        st.warning("The risk service is unavailable.")
        return
    if positions.is_empty():
        st.info("Positions appear here after the first paper fill.")
        return
    books = sorted(positions["book_id"].unique().to_list())
    book = st.segmented_control(
        "Book", ["All books", *books], default="All books", key=f"risk_{flight}"
    )
    if book and book != "All books":
        positions = positions.filter(pl.col("book_id") == book)
    metrics = [
        ("Realized P&L", "realized_pnl"),
        ("Unrealized P&L", "unrealized_pnl"),
        ("Net exposure", "net_exposure"),
        ("Gross exposure", "gross_exposure"),
    ]
    for column, (label, field) in zip(st.columns(4, gap="small"), metrics):
        values = positions[field]
        value = f"${values.sum():,.2f}" if not values.null_count() else "—"
        column.metric(label, value)
    with st.container(key="panel_positions"):
        market_view.heading("Positions", "USD")
        st.dataframe(
            exact(
                positions.with_columns(pl.col("symbol").str.replace("-", "/")).rename(
                    {
                        "book_id": "Book",
                        "symbol": "Instrument",
                        "net_qty": "Quantity",
                        "vwap_cost": "Avg cost",
                        "mark_price": "Mark",
                        "realized_pnl": "Realized",
                        "unrealized_pnl": "Unrealized",
                        "net_exposure": "Net exposure",
                        "gross_exposure": "Gross exposure",
                    }
                )
            ),
            hide_index=True,
            width="stretch",
        )
    with st.container(key="panel_exposure"):
        market_view.heading("Exposure rollups", "USD")
        scopes = ["Desk", "Strategy", "PM", "Book"]
        scope = st.segmented_control(
            "Scope", scopes, default="Desk", key=f"rollup_{flight}"
        )
        st.dataframe(
            exact(rollup.filter(pl.col("scope") == (scope or "Desk"))),
            hide_index=True,
            width="stretch",
        )


run = os.environ.get("WEDGE_RUN")


@st.fragment(run_every="2s")
def terminal() -> None:
    root = STATE / run
    result = read_json(root / "benchmark.json", {})
    progress = result or read_json(root / "progress.json", {})
    counts = progress.get("counts", {})
    timing = progress.get(
        "visible_mark_to_pg_ms", progress.get("checkpointed_mark_to_pg_ms", {})
    )
    volume, fills, throughput, latency = st.columns(4)
    volume.metric("Market ticks", f"{counts.get('ticks', 0):,}")
    fills.metric("Venue fills", f"{counts.get('fills', 0):,}")
    throughput.metric(
        "Market ticks", rate_label(progress.get("tick_rows_per_second", 0))
    )
    latency.metric("Mark-to-query p99", latency_label(timing.get("p99")))

    market, execution, risk = st.tabs(["Market", "Execution", "Portfolio risk"])
    with market:
        book = read_json(root / "market.json", [])
        symbols = sorted({row["symbol"] for row in book})
        if symbols:
            symbol = st.selectbox("Instrument", symbols, format_func=symbol_label)
            bid, ask = st.columns(2)
            for column, side, label in ((bid, -1, "Bids"), (ask, 1, "Asks")):
                with column:
                    st.subheader(label)
                    rows = [
                        {
                            key: quote[key]
                            for key in (
                                "venue",
                                "price",
                                "size",
                                "fee_bps",
                                "latency_us",
                            )
                        }
                        for quote in book
                        if quote["symbol"] == symbol and quote["side"] == side
                    ]
                    st.dataframe(
                        sorted(rows, key=lambda row: side * float(row["price"])),
                        hide_index=True,
                    )
            try:
                literal = symbol.replace("'", "''")
                latest = query(
                    "SELECT event_ts, mid, vwap_60s, volatility_60s FROM market_signals "
                    f"WHERE symbol = '{literal}' "
                    "ORDER BY event_ts DESC LIMIT 300"
                ).sort("event_ts")
                st.line_chart(latest, x="event_ts", y=["mid", "vwap_60s"], height=260)
                st.line_chart(latest, x="event_ts", y="volatility_60s", height=150)
            except Error:
                st.caption("Waiting for the Flight SQL market signals.")
    with execution:
        reports = read_reports(root / "order_flow.jsonl")
        if progress.get("venue_fill_counts"):
            st.bar_chart(progress["venue_fill_counts"], horizontal=True, height=150)
        st.dataframe(
            [
                {
                    "Order": row["37"],
                    "Book": row["1"],
                    "Instrument": symbol_label(row["55"]),
                    "Event": {"0": "New", "4": "Cancel", "5": "Replace", "F": "Trade"}[
                        row["150"]
                    ],
                    "Status": {
                        "0": "Working",
                        "1": "Partially filled",
                        "2": "Filled",
                        "4": "Canceled",
                    }[row["39"]],
                    "Venue": row["30"],
                    "Policy": row["policy"],
                    "Filled": row["32"],
                    "Price": row["31"],
                    "Fee": row["fee"],
                }
                for row in reversed(reports)
            ],
            hide_index=True,
            height=440,
        )
    with risk:
        show_risk()
        if result:
            st.caption(
                f"UTC close {result['session_utc']} · Iceberg snapshot {result['iceberg_snapshot_id']}"
            )


st.html("""
<header class="w-brand">
  <div class="w-wordmark"><i class="w-logo" aria-hidden="true"></i>
    <div><h1>Wedge</h1><small>Multi-venue trading · Intraday P&L and risk</small></div>
  </div>
  <div class="w-chip"><i class="w-dot" aria-hidden="true"></i>PAPER TRADING</div>
</header>
""")


@st.cache_data(ttl=5, show_spinner=False)
def current_identity():
    try:
        return live_view.get(LIVE_HTTP, "/identity")
    except ValueError:
        return {"role": "local"}


role = current_identity()["role"]
DESKS = {
    "Execution Trader / PM": ["Trade", "Venues", "Orders", "Portfolio", "Benchmark"],
    "Quant / Strategy": ["Strategy SDK", "Orders", "Portfolio", "Benchmark"],
    "CRO / Risk Manager": ["Risk", "Copilot"],
    "Desk Ops / SRE": ["Operations", "Venues", "Pipeline"],
}
available = {
    "pm": ("Execution Trader / PM", "Quant / Strategy"),
    "cro": ("CRO / Risk Manager",),
    "ops": ("Desk Ops / SRE",),
}.get(role, tuple(DESKS))
workspace = market_view.workspace_selector(
    {
        persona: [
            name for name in DESKS[persona] if role != "pm" or name != "Benchmark"
        ]
        for persona in available
    }
)


@st.cache_data(ttl=1, show_spinner=False)
def snapshot():
    return live_view.get(LIVE_HTTP, "/venues")


@st.fragment(run_every="2s")
def live_quotes(symbol):
    try:
        market_view.quote_strip(snapshot()[symbol], symbol)
    except ValueError as exc:
        st.warning(str(exc))


@st.fragment(run_every="2s")
def live_market(symbol, view):
    try:
        venues = snapshot()[symbol]
    except ValueError as exc:
        st.warning(str(exc))
        return
    market_view.market_chart(venues, symbol, view)
    market_view.book(venues, symbol)
    with st.container():
        market_view.venues_panel(venues)


@st.fragment(run_every="3s")
def live_pipeline():
    market_view.heading("Live pipeline", "Kafka · Tundra · IglooDB")
    live_view.pipeline(LIVE_HTTP)
    try:
        status = query("SELECT * FROM wedge_publication", LIVE_FLIGHT).row(
            0, named=True
        )
    except (Error, IndexError):
        st.caption("Publication epoch metrics are available in optimistic mode.")
    else:
        visible, durable, lag = st.columns(3)
        visible.metric("Visible epoch", str(status["visible_epoch"]))
        durable.metric("Durable epoch", str(status["durable_epoch"]))
        lag.metric(
            "Checkpoint lag · events",
            str(status["visible_epoch"] - status["durable_epoch"]),
        )


def select_instrument(container, key):
    try:
        choices = list(snapshot())
    except ValueError:
        choices = list(LIVE_INSTRUMENTS)
    return container.selectbox(
        "Instrument",
        choices,
        key=key,
        label_visibility="collapsed",
        format_func=symbol_label,
    )


if workspace == "Trade":
    controls_left, controls_right = st.columns([3, 2], gap="small")
    symbol = select_instrument(controls_left, "trade_symbol_picker")
    view = (
        controls_right.segmented_control(
            "Chart", ["Depth", "Price"], default="Depth", label_visibility="collapsed"
        )
        or "Depth"
    )
    live_quotes(symbol)
    chart, order = st.columns([1.63, 1], gap="medium")
    with chart.container(key="panel_market"):
        market_view.heading(
            "Liquidity depth" if view == "Depth" else "Live quotes",
            "Displayed L2" if view == "Depth" else "This session",
        )
        live_market(symbol, view)
    with order.container(key="panel_ticket"):
        market_view.heading("Order ticket", symbol_label(symbol))
        try:
            identity = current_identity()
            live_view.ticket(
                LIVE_HTTP,
                snapshot()[symbol],
                symbol,
                books=identity.get("books", ("macro", "hedge", "relative")),
                parents=identity.get("parent_execution", False),
            )
        except ValueError as exc:
            st.warning(str(exc))
elif workspace == "Venues":
    symbol = select_instrument(st, "venue_symbol_picker")

    @st.fragment(run_every="2s")
    def exchanges():
        try:
            venues = snapshot()[symbol]
        except ValueError as exc:
            st.warning(str(exc))
            return
        with st.container(key=f"panel_venue_{symbol}"):
            market_view.heading(symbol_label(symbol), "Spot liquidity")
            market_view.venues_panel(venues)

    exchanges()
elif workspace == "Orders":
    with st.container(key="panel_orders"):
        live_view.orders(LIVE_HTTP)
        st.button("Refresh orders")
elif workspace == "Portfolio":
    if role == "pm":
        try:
            rows = live_view.get(LIVE_HTTP, "/risk/read/positions")
            st.dataframe(
                [dict(row, symbol=symbol_label(row["symbol"])) for row in rows],
                hide_index=True,
            )
        except ValueError as exc:
            st.warning(str(exc))
    else:
        show_risk(LIVE_FLIGHT)
    st.button("Refresh portfolio")
elif workspace in {"Risk", "Copilot"}:
    view = "rollups" if workspace == "Risk" else "positions"
    try:
        rows = live_view.get(LIVE_HTTP, f"/risk/read/{view}")
    except ValueError as exc:
        st.warning(str(exc))
    else:
        if workspace == "Copilot":
            asset, scenario = st.columns(2, gap="small")
            symbol = asset.selectbox(
                "Instrument",
                ["All", *sorted({row["symbol"] for row in rows})],
                format_func=symbol_label,
            )
            shock = scenario.number_input("Price shock · %", -100, 100, -12)
            pnl, gross, incomplete = exact_stress(rows, symbol, Decimal(shock) / 100)
            change, exposure = st.columns(2, gap="small")
            change.metric("Marked P&L change", usd_label(pnl))
            exposure.metric("Stressed firm gross", usd_label(gross))
            if incomplete:
                st.caption(f"{incomplete} positions are missing a valid mark.")
            st.dataframe(
                [dict(row, symbol=symbol_label(row["symbol"])) for row in rows],
                hide_index=True,
                width="stretch",
            )
        else:
            st.dataframe(rows, hide_index=True, width="stretch")
            st.subheader("Risk breaches")
            try:
                st.dataframe(
                    live_view.get(LIVE_HTTP, "/risk/read/breaches"), hide_index=True
                )
            except ValueError as exc:
                st.warning(str(exc))
            try:
                markets = snapshot()
                venues = sorted(
                    {row["venue"] for rows in markets.values() for row in rows}
                )
                scope = st.selectbox(
                    "Kill switch scope",
                    (
                        "global",
                        "pm-stone",
                        "pm-park",
                        "macro",
                        "hedge",
                        "relative",
                        *(f"symbol:{s}" for s in markets),
                        *(f"venue:{v}" for v in venues),
                    ),
                )
                a, b, c = st.columns(3)
                for column, label, mode in zip(
                    (a, b, c),
                    ("Reduce only", "Halt and cancel", "Resume"),
                    ("REDUCE_ONLY", "HALTED", "NORMAL"),
                    strict=True,
                ):
                    if column.button(label):
                        result = live_view.get(
                            LIVE_HTTP, "/risk/mode", {"scope": scope, "mode": mode}
                        )
                        st.success(f"{scope} · {mode} · {result['canceled']} canceled")
            except ValueError as exc:
                st.warning(str(exc))
elif workspace == "Operations":
    live_pipeline()
    try:
        markets = snapshot()
        rows = [
            dict(
                Instrument=symbol_label(s),
                Venue=venue_name(r["name"]),
                Status=market_view.feed_status(r),
                RTT=market_view.websocket_rtt(r),
                Age=latency_label(r["age_ms"]),
            )
            for s, entries in markets.items()
            for r in entries
        ]
        st.dataframe(rows, hide_index=True)
        venues = sorted(
            {row["venue"] for entries in markets.values() for row in entries}
        )
        if venues:
            venue = st.selectbox("Chaos target", venues, format_func=venue_name)
            a, b = st.columns(2)
            inject, restore = (
                a.button("Simulate 15-second outage"),
                b.button("Restore venue"),
            )
            if inject or restore:
                seconds = 0 if restore else 15
                live_view.get(
                    LIVE_HTTP, "/ops/chaos", {"venue": venue, "seconds": seconds}
                )
                st.success(
                    f"{venue_name(venue)} · {'restored' if not seconds else 'isolated'}"
                )
    except ValueError as exc:
        st.warning(str(exc))
elif workspace == "Strategy SDK":
    st.subheader("Headless strategy access")
    st.write(
        "Use the Python SDK to stream L2 books and committed execution reports, then submit or amend paper orders for an authorized book."
    )
    st.code("from src.wedge.sdk import WedgeClient", language="python")
    try:
        for strategy in live_view.get(LIVE_HTTP, "/strategies"):
            book = strategy["book"]
            action, status = st.columns([1, 3], vertical_alignment="center")
            label = f"Pause {book}" if strategy["enabled"] else f"Start {book}"
            if action.button(label):
                live_view.get(
                    LIVE_HTTP,
                    "/strategies",
                    {"book": book, "enabled": not strategy["enabled"]},
                )
                st.rerun()
            status.caption(
                f"{strategy['decisions']} decisions · {strategy['rejected']} rejected"
            )
    except ValueError as exc:
        st.warning(str(exc))
elif workspace == "Pipeline":
    with st.container(key="panel_pipeline"):
        live_pipeline()
elif run:
    terminal()
else:
    st.info("Set WEDGE_RUN to the benchmark run to view.")
