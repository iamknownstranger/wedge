"""Wedge execution terminal with live markets and an independent replay workspace."""

import gzip
import importlib
import json
import os
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import altair as alt
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
# Streamlit watches the entrypoint directory and PYTHONPATH directories.
# Include the repository root so changes to sibling modules trigger reloads.
watch_path = os.environ.get("PYTHONPATH", "")
if str(ROOT) not in watch_path.split(os.pathsep):
    os.environ["PYTHONPATH"] = os.pathsep.join(filter(None, (str(ROOT), watch_path)))

# Cloud can rerun the entrypoint before imported sibling modules are evicted.
from src.wedge import presentation  # noqa: E402

if not hasattr(presentation, "symbol_label"):
    importlib.reload(presentation)

from src.wedge import market_view  # noqa: E402

if not hasattr(market_view, "confirm_action"):
    importlib.reload(market_view)

from cloud.sandbox import sandbox  # noqa: E402
from cloud.terminal import instrument_price, live_terminal  # noqa: E402
from src.wedge.instruments import LIVE_INSTRUMENTS  # noqa: E402
from src.wedge.live_view import POLICIES, preset_limit  # noqa: E402
from src.wedge.presentation import symbol_label, venue_name  # noqa: E402
from src.wedge.replay import MAX_FRAMES, PaperReplay, midpoint, venue_books  # noqa: E402
from src.wedge.router import SCALE, Order, Route  # noqa: E402

BUNDLED = Path(__file__).with_name("data") / "wedge-replay.json.gz"
MAX_TAPE_BYTES = 24_000_000

st.set_page_config(page_title="Wedge · Execution terminal", layout="wide")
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
            step=float(SCALE),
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
        policy_col, book_col = st.columns(2, gap="small")
        policy = policy_col.selectbox("Routing policy", list(POLICIES))
        book = book_col.selectbox(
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
        height=175,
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
                axis=alt.Axis(format="%H:%M:%S", tickCount=4),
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
        .properties(height=195)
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
            "Book": book.title(),
            "Instrument": symbol_label(symbol),
            "Net quantity": qty,
            "Realized · USD": float(realized),
            "Unrealized · USD": float(unrealized),
            "Net exposure · USD": float(qty * marks[symbol]),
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


def paper_replay(*, strategy=False):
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
    if strategy:
        sandbox(tape)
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
                "Replay view",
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
        with st.container(key="cloud_ticker_bar"):
            top_sym, top_strip = st.columns(
                [1.0, 4.4], gap="small", vertical_alignment="center"
            )
            symbol = top_sym.selectbox(
                "Instrument",
                list(LIVE_INSTRUMENTS),
                format_func=symbol_label,
                label_visibility="collapsed",
            )
            venues = venue_books(frame, symbol, interval)
            with top_strip, st.container(key="cloud_ticker_strip"):
                market_view.quote_strip(venues, symbol, feed_label="Sampled venues")
        with st.container(key="cloud_trade_layout"):
            market, feeds, ticket = st.columns([1.34, 1.14, 1.04], gap="small")
        with market.container(key="panel_market"):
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
        with feeds.container(key="panel_feeds"):
            market_view.venues_panel(
                venues,
                symbol=symbol,
                detail="Sampled books",
                live_label="Sampled",
                detail_height=180,
            )
        with ticket.container(key="panel_ticket"):
            show_ticket(desk, index, symbol, venues)
    elif workspace == "Orders":
        market_view.heading("Execution reports", "Paper replay")
        rows = [
            {
                "Order": report.order.order_id[:8],
                "Frame": report.event_ts + 1,
                "Book": report.order.book.title(),
                "Instrument": symbol_label(report.order.symbol),
                "Event": {"0": "New", "4": "Canceled", "F": "Trade"}[report.exec_type],
                "Venue": venue_name(report.quote.venue) if report.quote else "",
                "Quantity": report.last_qty,
                "USD price": instrument_price(report.quote.price, report.order.symbol)
                if report.quote
                else "",
            }
            for report in reversed(desk.reports)
            if report.event_ts <= index
        ]
        if rows:
            st.dataframe(rows, hide_index=True, width="stretch", height=360)
        else:
            st.caption("No orders through this replay frame.")
    elif workspace == "Portfolio":
        market_view.heading("Paper positions", "USD · At selected replay frame")
        rows = positions_at(desk, frames, index, interval)
        if rows:
            st.dataframe(
                rows,
                hide_index=True,
                width="stretch",
                height=360,
                column_config={
                    label: st.column_config.NumberColumn(format="dollar")
                    for label in (
                        "Realized · USD",
                        "Unrealized · USD",
                        "Net exposure · USD",
                    )
                },
            )
        else:
            st.caption("No paper fills through this replay frame.")
    else:
        show_data(tape, path)
    if desk.reports and market_view.confirm_action(
        "reset_paper_session",
        "Reset paper session",
        confirm_label="Confirm reset",
    ):
        st.session_state.pop("replay_intent", None)
        st.session_state.pop("replay_receipt", None)
        st.session_state["paper_replay"] = PaperReplay()
        st.rerun()


def main():
    brand_html = """
        <header class="w-brand w-brand-inline">
          <div class="w-wordmark"><i class="w-logo" aria-hidden="true"></i>
            <div><h1 translate="no">Wedge</h1><small>Multi-venue trading · Intraday P&L and risk</small></div>
          </div>
        </header>
        """
    badge_html = '<div class="w-chip" translate="no"><i class="w-dot" aria-hidden="true"></i>PAPER TRADING</div>'
    workspaces = {
        "Execution Trader / PM": [
            "Trade",
            "Venues",
            "Orders",
            "Portfolio",
            "Pipeline",
            "Replay",
        ],
        "Quant / Strategy": ["Strategies", "Replay sandbox", "Orders", "Portfolio"],
        "CRO / Risk Manager": ["Risk", "Portfolio", "Copilot"],
        "Desk Ops / SRE": ["Operations", "Venues", "Pipeline"],
    }
    workspace = market_view.workspace_selector(
        workspaces, brand_html=brand_html, badge_html=badge_html
    )
    if workspace in {"Replay", "Replay sandbox"}:
        paper_replay(strategy=workspace == "Replay sandbox")
    else:
        live_terminal(workspace)


main()
