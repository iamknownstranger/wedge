"""Wedge's standalone Community Cloud market dashboard and paper replay."""

import gzip
import json
import os
import sys
import time
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import altair as alt
import streamlit as st
from streamlit.errors import StreamlitSecretNotFoundError

# Community Cloud runs the script from this subdirectory on the repository root.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cloud.live_prices import (  # noqa: E402
    BLOCK_MAX_AGE,
    QUOTE_MAX_AGE,
    read_authorized_books,
    read_pools,
)
from src.wedge import market_view  # noqa: E402
from src.wedge.instruments import LIVE_INSTRUMENTS  # noqa: E402
from src.wedge.live_view import POLICIES, preset_limit  # noqa: E402
from src.wedge.replay import MAX_FRAMES, PaperReplay, midpoint, venue_books  # noqa: E402
from src.wedge.router import Order, Route  # noqa: E402

BUNDLED = Path(__file__).with_name("data") / "wedge-replay.json.gz"
MAX_TAPE_BYTES = 24_000_000

st.set_page_config(page_title="Wedge · Live markets", layout="wide")
st.html(ROOT / "src" / "wedge" / "terminal.css")


@st.cache_data(show_spinner=False, max_entries=2)
def read_tape(path, modified_ns):
    with gzip.open(path, "rb") as tape:
        data = tape.read(MAX_TAPE_BYTES + 1)
    if len(data) > MAX_TAPE_BYTES:
        raise ValueError("The replay exceeds the supported uncompressed size.")
    result = json.loads(data)
    frames = result["frames"]
    if (
        result["version"] != 1
        or not 2 <= len(frames) <= MAX_FRAMES
        or result["interval_ms"] < 1_000
        or result["source"] not in {"synthetic", "captured"}
        or any(
            current["ts"] >= future["ts"] for current, future in zip(frames, frames[1:])
        )
    ):
        raise ValueError("Invalid Wedge replay tape.")
    if path == BUNDLED and result["source"] != "synthetic":
        raise ValueError("The bundled public demo must contain a synthetic tape.")
    return result


def value_rows(result, unit):
    return [
        {
            "Route": venue,
            f"Fillable · {unit}": float(quantity),
            "All-in USD/unit": float(price) if price is not None else None,
            "Fee · USD": float(fee),
        }
        for venue, (quantity, price, fee) in result.items()
    ]


def show_ticket(desk, index, symbol, venues):
    settings = LIVE_INSTRUMENTS[symbol]
    unit = symbol.split("-")[0]
    market_view.heading("Order ticket", "IOC · Paper")
    side = st.segmented_control("Side", ["Buy", "Sell"], default="Buy") or "Buy"
    buy = side == "Buy"
    changing = (index, symbol, side)
    best = (
        (min(v["ask"] for v in venues) if buy else max(v["bid"] for v in venues))
        if venues
        else None
    )
    reference = preset_limit(best, settings.price_step, buy)
    if not venues:
        st.info("This frame has no fresh books for the selected market.")
        return
    with st.form(
        f"replay_{symbol}_{side}_{index}", enter_to_submit=False, border=False
    ):
        qty, price = st.columns(2, gap="small")
        quantity = qty.number_input(
            f"Quantity · {unit}",
            min_value=0.00000001,
            max_value=100.0,
            value=settings.default_quantity,
            step=0.001,
            format="%.8f",
        )
        limit = price.number_input(
            "Limit · USD",
            min_value=float(settings.price_step),
            max_value=10_000_000.0,
            value=reference,
            step=float(settings.price_step),
            format=f"%.{settings.price_places}f",
        )
        policy = st.selectbox("Routing policy", list(POLICIES))
        book = st.selectbox(
            "Book", ["macro", "hedge", "relative"], format_func=str.title
        )
        review = st.form_submit_button("Review route", type="primary", width="stretch")
    if review and limit is not None and quantity is not None:
        st.session_state["replay_intent"] = (
            changing,
            Order(
                uuid4().hex,
                book,
                symbol,
                1 if buy else -1,
                Decimal(f"{quantity:.8f}"),
                Decimal(f"{limit:.{settings.price_places}f}"),
                Route(POLICIES[policy]),
                tif="IOC",
            ),
        )
        st.session_state.pop("replay_receipt", None)
    if receipt := st.session_state.get("replay_receipt"):
        if receipt[0] == changing:
            st.success(f"Paper fill · {receipt[1]:f} {unit}")
    saved = st.session_state.get("replay_intent")
    if not saved or saved[0] != changing:
        return
    order = saved[1]
    routes = desk.preview(index, order, venues)
    fillable = routes["Selected route"][0]
    st.caption(
        f"Reviewed {side.lower()} · {order.quantity:f} {unit} · {order.limit:f} USD limit"
    )
    st.dataframe(
        value_rows(routes, unit),
        hide_index=True,
        width="stretch",
        height=248,
        column_config={
            "All-in USD/unit": st.column_config.NumberColumn(
                format=f"$%.{max(4, settings.price_places)}f"
            )
        },
    )

    def execute():
        if order.order_id in desk.router.orders:
            return
        reports = desk.submit(index, order, venues)
        st.session_state["replay_receipt"] = (changing, reports[-1].order.filled)
        st.session_state.pop("replay_intent", None)

    st.button(
        "Submit reviewed paper order",
        on_click=execute,
        type="primary",
        width="stretch",
        disabled=not fillable
        or index < desk.last_execution
        or len(desk.router.orders) >= 120,
    )
    if index < desk.last_execution:
        st.caption("Move to the latest traded frame to submit another order.")


def chart(samples, symbol):
    if len(samples) < 2:
        st.caption("Advance the replay to see price history.")
        return
    fmt = f",.{LIVE_INSTRUMENTS[symbol].price_places}f"
    trend = (
        alt.Chart(alt.Data(values=samples))
        .mark_line(color="#93afff", strokeWidth=2)
        .encode(
            x=alt.X(
                "ts:T",
                title="UTC",
                scale=alt.Scale(type="utc"),
                axis=alt.Axis(format="%H:%M", tickCount=4),
            ),
            y=alt.Y(
                "mid:Q",
                title="Midpoint · USD",
                scale=alt.Scale(zero=False),
                axis=alt.Axis(format=fmt),
            ),
            tooltip=[
                alt.Tooltip("ts:T", title="UTC", format="%H:%M:%S"),
                alt.Tooltip("mid:Q", format=fmt),
            ],
        )
        .properties(height=190)
    )
    st.altair_chart(market_view.chart_theme(trend), width="stretch")


def positions_at(desk, frames, index, interval):
    marks = {}
    for frame in reversed(frames[: index + 1]):
        for symbol in LIVE_INSTRUMENTS.keys() - marks.keys():
            mark = midpoint(venue_books(frame, symbol, interval))
            if mark is not None:
                marks[symbol] = mark
        if len(marks) == len(LIVE_INSTRUMENTS):
            break
    positions = desk.positions(index, marks)
    return [
        {
            "Book": book,
            "Instrument": symbol,
            "Net quantity": qty,
            "Realized · USD": realized,
            "Unrealized · USD": unrealized,
            "Net exposure · USD": qty * marks[symbol],
        }
        for (book, symbol), (qty, realized, unrealized) in sorted(positions.items())
    ]


def show_data(tape, path):
    frames = tape["frames"]
    incoming, samples, storage = st.columns(3)
    incoming.metric("Input book updates", f"{tape['input_records']:,}")
    samples.metric("Replay frames", f"{len(frames):,}")
    storage.metric("Compressed tape", f"{path.stat().st_size / 1024:,.0f} KiB")
    st.caption(
        f"Samples every {tape['interval_ms'] / 1000:g}s · up to five levels per side · "
        f"{len(LIVE_INSTRUMENTS)} market definitions"
    )
    st.write(
        "The rollup keeps one fresh book per venue and instrument at the end of each time bucket. "
        "Order review uses the sampled depth and the shared Wedge router. Paper positions use "
        "average-cost accounting and stay in this browser session."
    )
    st.write(
        "The full Wedge deployment uses Kafka, Tundra and IglooDB for continuous ingestion, "
        "checkpoint recovery and risk serving."
    )


def paper_replay():
    path = (
        Path(os.environ["WEDGE_REPLAY_PATH"]).expanduser().resolve()
        if "WEDGE_REPLAY_PATH" in os.environ
        else BUNDLED
    )
    try:
        tape = read_tape(path, path.stat().st_mtime_ns)
    except (OSError, ValueError, TypeError, KeyError) as exc:
        st.error(f"Replay unavailable. {exc}")
        return
    frames, interval = tape["frames"], tape["interval_ms"]
    source = (
        "Synthetic market data"
        if tape["source"] == "synthetic"
        else "Captured market replay"
    )
    desk = st.session_state.setdefault("paper_replay", PaperReplay())
    work, replay = st.columns([1.1, 1], gap="medium")
    with work:
        workspace = (
            st.segmented_control(
                "Workspace",
                ["Trade", "Orders", "Portfolio", "Data"],
                default="Trade",
            )
            or "Trade"
        )
    with replay:
        index = st.slider("Replay frame", 1, len(frames), min(10, len(frames))) - 1
    frame = frames[index]
    as_of = datetime.fromtimestamp(frame["ts"] / 1000, UTC)
    st.caption(
        f"{source} · Frame {index + 1}/{len(frames)} · {as_of:%Y-%m-%d %H:%M:%S} UTC"
    )
    if workspace == "Trade":
        symbol = st.selectbox(
            "Instrument",
            list(LIVE_INSTRUMENTS),
            format_func=lambda value: value.replace("-", "/"),
        )
        venues = venue_books(frame, symbol, interval)
        market_view.quote_strip(venues, symbol, feed_label="Sampled venues")
        market, ticket = st.columns([1.65, 1], gap="medium")
        with market.container(key="panel_replay_market"):
            market_view.heading("Price replay", "Sampled midpoint · USD")
            prices = []
            for sample in frames[: index + 1]:
                if (mid := midpoint(venue_books(sample, symbol, interval))) is not None:
                    prices.append(
                        {
                            "ts": datetime.fromtimestamp(
                                sample["ts"] / 1000, UTC
                            ).isoformat(),
                            "mid": float(mid),
                        }
                    )
            chart(prices, symbol)
            market_view.book(venues, symbol)
            market_view.venues_panel(
                venues, detail="Sampled books", live_label="Sampled"
            )
        with ticket.container(key="panel_ticket"):
            show_ticket(desk, index, symbol, venues)
    elif workspace == "Orders":
        market_view.heading("Execution reports", "Paper replay")
        st.dataframe(
            [
                {
                    "Order": report.order.order_id[:8],
                    "Frame": report.event_ts + 1,
                    "Book": report.order.book,
                    "Instrument": report.order.symbol,
                    "Event": {"0": "New", "4": "Canceled", "F": "Trade"}[
                        report.exec_type
                    ],
                    "Venue": report.quote.venue.title() if report.quote else "",
                    "Quantity": report.last_qty,
                    "USD price": report.quote.price if report.quote else None,
                }
                for report in reversed(desk.reports)
                if report.event_ts <= index
            ],
            hide_index=True,
            width="stretch",
        )
    elif workspace == "Portfolio":
        market_view.heading("Paper positions", "USD · At selected replay frame")
        rows = positions_at(desk, frames, index, interval)
        if rows:
            st.dataframe(rows, hide_index=True, width="stretch")
        else:
            st.caption("No paper fills through this replay frame.")
    else:
        show_data(tape, path)
    if desk.reports and st.button("Reset paper session"):
        st.session_state.pop("replay_intent", None)
        st.session_state.pop("replay_receipt", None)
        st.session_state["paper_replay"] = PaperReplay()
        st.rerun()


@st.cache_data(ttl=20, max_entries=1, show_spinner=False)
def live_pools():
    return read_pools()


@st.cache_data(ttl=5, max_entries=2, show_spinner=False)
def live_venue_quotes(url, token):
    return read_authorized_books(url, token)


def setting(name):
    if value := os.getenv(name):
        return value
    try:
        return st.secrets.get(name)
    except StreamlitSecretNotFoundError:
        return None


@st.fragment(run_every="10s")
def live_markets():
    url = setting("WEDGE_LIVE_BOOK_URL")
    token = setting("WEDGE_LIVE_BOOK_TOKEN")
    if url and token:
        result = live_venue_quotes(url, token)
        if result and time.time() - result[0] <= QUOTE_MAX_AGE:
            stamp, markets = result
            market_view.heading("Live venue quotes", "Authorized market feed")
            symbol = st.selectbox("Instrument", list(markets), key="cloud_live_symbol")
            st.caption(f"Snapshot · {datetime.fromtimestamp(stamp, UTC):%H:%M:%S} UTC")
            st.dataframe(markets[symbol], hide_index=True, width="stretch")
            return
        st.warning(
            "The authorized venue feed is unavailable or stale. Showing on-chain markets."
        )

    market_view.heading(
        "Live on-chain markets", "Ethereum · refreshed every 20 seconds"
    )
    result = live_pools()
    if result is not None:
        st.session_state["onchain_last"] = result
    else:
        result = st.session_state.get("onchain_last")
    if result is None:
        st.warning(
            "Ethereum RPC is temporarily unavailable. Paper replay remains available."
        )
        return
    block, stamp, rows = result
    age = max(0, round(time.time() - stamp))
    if age > BLOCK_MAX_AGE:
        st.warning("Stale snapshot. Waiting for a fresh Ethereum block.")
    st.caption(
        f"Block {block:,} · {datetime.fromtimestamp(stamp, UTC):%H:%M:%S} UTC · {age}s old"
    )
    for pair in dict.fromkeys(row["Pair"] for row in rows):
        with st.container(key=f"panel_onchain_{pair.replace('/', '_')}"):
            market_view.heading(pair, "Marginal pool prices")
            pool_rows = [
                {
                    key: value
                    for key, value in row.items()
                    if key not in {"Pair", "address"}
                }
                for row in rows
                if row["Pair"] == pair
            ]
            st.dataframe(
                pool_rows,
                hide_index=True,
                width="stretch",
                column_config={
                    "USDC per token": st.column_config.NumberColumn(format="%.4f")
                },
            )
    st.caption(
        "Pool prices are quoted in USDC. They exclude swap fees, price impact and gas."
    )


def main():
    st.html("""
    <header class="w-brand">
      <div class="w-wordmark"><i class="w-logo" aria-hidden="true"></i>
        <div><h1>Wedge</h1><small>Market data and execution replay</small></div>
      </div>
    </header>
    """)
    mode = st.radio(
        "Mode",
        ["Live markets", "Paper replay"],
        horizontal=True,
        label_visibility="collapsed",
    )
    if mode == "Live markets":
        live_markets()
    else:
        paper_replay()


main()
