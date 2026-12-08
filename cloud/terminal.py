"""Live Community Cloud workspace using the Wedge terminal layout."""

import os
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from html import escape
from uuid import uuid4

import streamlit as st
from streamlit.errors import StreamlitSecretNotFoundError

from cloud.desk import MAX_ORDERS, LiveDesk
from cloud.live_prices import read_authorized_depth
from cloud.streams import FEEDS, SYMBOLS, VenueStreams
from src.wedge import market_view
from src.wedge.instruments import LIVE_INSTRUMENTS, VENUES
from src.wedge.live_view import POLICIES, preset_limit
from src.wedge.router import SCALE, Order, Route

BOOKS = ("macro", "hedge", "relative")
STATUS = {"0": "Working", "1": "Partially filled", "2": "Filled", "4": "Canceled"}
EVENT = {"0": "New", "4": "Canceled", "5": "Replaced", "F": "Trade"}


@st.cache_resource
def streams(venues=tuple(FEEDS)):
    return VenueStreams(venues)


def order_fields(container, settings, unit, qty, limit, prefix):
    quantity = container.number_input(
        f"Quantity · {unit}",
        float(SCALE),
        100.0,
        float(qty),
        step=float(SCALE),
        format="%.8f",
        key=f"{prefix}_qty",
    )
    price = container.number_input(
        "Limit · USD",
        float(settings.price_step),
        10_000_000.0,
        None if limit is None else max(float(settings.price_step), float(limit)),
        step=float(settings.price_step),
        format=f"%.{settings.price_places}f",
        key=f"{prefix}_price",
        placeholder="Best available" if limit is None else None,
        required=limit is not None,
    )
    return Decimal(f"{quantity:.8f}"), (
        Decimal(f"{price:.{settings.price_places}f}") if price is not None else None
    )


def use_best_price(spot_settings, symbol, price_key, buy):
    markets, _ = market_snapshot(spot_settings)
    bid, ask, _ = market_view.top_quotes(markets.get(symbol, []))
    reference = ask if buy else bid
    if reference is not None:
        st.session_state[price_key] = preset_limit(
            reference, LIVE_INSTRUMENTS[symbol].price_step, buy
        )


def order_ticket(desk, symbol, spot_settings):
    market_view.heading("Order ticket", symbol.replace("-", "/"))
    settings = LIVE_INSTRUMENTS[symbol]
    unit = symbol.split("-")[0]
    with st.container(key="cloud_ticket_actions"):
        side_column, best = st.columns(
            [2, 1], gap="small", vertical_alignment="center", wrap=False
        )
        side = (
            side_column.segmented_control(
                "Side",
                ["Buy", "Sell"],
                default="Buy",
                key="ticket_side",
                label_visibility="collapsed",
                width="stretch",
            )
            or "Buy"
        )
    buy = side == "Buy"
    scope = spot_settings is not None, symbol, side
    prefix = f"live_order_{scope[0]}_{symbol}_{side}"
    best.button(
        "Use best ask" if buy else "Use best bid",
        on_click=use_best_price,
        args=(spot_settings, symbol, f"{prefix}_price", buy),
        width="stretch",
    )
    with st.form(prefix, border=False, enter_to_submit=False):
        qty, limit = order_fields(
            st, settings, unit, settings.default_quantity, None, prefix
        )
        book_column, tif_column = st.columns(2)
        book = book_column.selectbox("Book", BOOKS, format_func=str.title)
        tif = tif_column.selectbox("Time in force", ("IOC", "GTC"))
        policy = st.selectbox("Routing policy", list(POLICIES))
        primary, secondary = st.columns([1.15, 1], gap="small")
        submit = primary.form_submit_button(
            "Submit order",
            type="primary",
            width="stretch",
            disabled=len(desk.router.orders) >= MAX_ORDERS,
        )
        review = secondary.form_submit_button("Review route", width="stretch")
    if submit or review:
        try:
            order = Order(
                uuid4().hex,
                book,
                symbol,
                1 if buy else -1,
                qty,
                limit if limit is not None else settings.price_step,
                Route(POLICIES[policy]),
                tif=tif,
            )
            prices = [q.price for q in desk.quotes(order) if q.side == order.side]
            if not prices:
                raise ValueError(
                    "No live depth is available for this side and routing policy."
                )
            if limit is None:
                best_price = min(prices) if buy else max(prices)
                order = replace(
                    order,
                    limit=Decimal(
                        str(preset_limit(best_price, settings.price_step, buy))
                    ),
                )
            if submit:
                st.session_state["live_receipt"] = (scope, desk.submit(order))
                st.session_state.pop("live_review", None)
            else:
                st.session_state["live_review"] = (scope, order)
                st.session_state.pop("live_receipt", None)
        except ValueError as exc:
            st.warning(str(exc))
    if (receipt := st.session_state.get("live_receipt")) and receipt[0] == scope:
        order = desk.router.orders[receipt[1].order_id]
        st.success(
            f"{STATUS[order.status]} · {order.filled:f} {unit} filled · {order.order_id[:8]}"
        )
    saved = st.session_state.get("live_review")
    if not saved or saved[0] != scope:
        return
    order = saved[1]
    st.caption(
        f"{side} {order.quantity:f} {unit} · {order.limit:f} USD limit · {order.book.title()} · {order.tif}"
    )
    st.html(
        market_view.table(
            ["Route", "Fillable", "All-in USD", "Fee USD"],
            [
                (
                    escape(name),
                    market_view.display(size, 8).rstrip("0").rstrip("."),
                    market_view.display(price, settings.price_places + 2),
                    usd(fee),
                )
                for name, (size, price, fee) in desk.preview(order).items()
            ],
            "Route comparison",
        )
    )


@st.fragment(run_every="2s")
def trade_quotes(symbol, spot_settings):
    _, markets, _ = refresh_desk(spot_settings)
    market_view.quote_strip(markets.get(symbol, []), symbol)


@st.fragment(run_every="2s")
def trade_market(symbol, chart, spot_settings):
    markets, _ = market_snapshot(spot_settings)
    venues = markets.get(symbol, [])
    spot = spot_settings is not None
    market_view.heading(
        "Liquidity depth" if chart == "Depth" else "Live quotes",
        "Spot · USD" if spot else "Perpetual futures · USD",
    )
    market_view.market_chart(venues, symbol, chart, history_key=f"cloud_{spot}")
    market_view.book(venues, symbol)
    market_view.venues_panel(
        venues,
        symbol=symbol,
        detail="Authorized spot feeds" if spot else "Public market feeds",
    )


def trade(symbol, chart, spot_settings):
    trade_quotes(symbol, spot_settings)
    with st.container(key="cloud_trade_layout"):
        market, ticket = st.columns([1.63, 1], gap="small")
    with market.container(key="panel_market"):
        trade_market(symbol, chart, spot_settings)
    with ticket.container(key="panel_ticket"):
        key = "cloud_spot_desk" if spot_settings else "cloud_desk"
        order_ticket(st.session_state[key], symbol, spot_settings)


def usd(value):
    return f"{'-' if value < 0 else ''}${abs(value):,.2f}"


def instrument_price(value, symbol, extra_places=0):
    places = LIVE_INSTRUMENTS[symbol].price_places
    return market_view.display(value, places + extra_places)


def orders(desk):
    market_view.heading("Orders", "Live paper execution")
    if not desk.router.orders:
        st.info("Submitted paper orders and execution reports will appear here.")
        return
    st.dataframe(
        [
            {
                "Order": order.order_id[:8],
                "Book": order.book.title(),
                "Instrument": order.symbol.replace("-", "/"),
                "Side": "Buy" if order.side == 1 else "Sell",
                "State": STATUS[order.status],
                "Quantity": float(order.quantity),
                "Filled": float(order.filled),
                "Leaves": float(order.leaves),
                "Limit": instrument_price(order.limit, order.symbol),
                "TIF": order.tif,
            }
            for order in reversed(desk.router.orders.values())
        ],
        hide_index=True,
        width="stretch",
    )
    active = {
        order.order_id: order for order in desk.router.orders.values() if order.leaves
    }
    if active:
        order_id = st.selectbox(
            "Working order", active, format_func=lambda value: value[:8]
        )
        order = active[order_id]
        with st.form(f"amend_{order_id}", border=False, enter_to_submit=False):
            quantity, limit = order_fields(
                st,
                LIVE_INSTRUMENTS[order.symbol],
                order.symbol.split("-")[0],
                order.quantity,
                order.limit,
                f"amend_{order_id}",
            )
            amend, cancel = st.columns(2)
            action_amend = amend.form_submit_button("Amend order")
            action_cancel = cancel.form_submit_button("Cancel residual")
        try:
            if action_amend or action_cancel:
                if action_amend:
                    desk.amend(order_id, quantity, limit)
                else:
                    desk.cancel(order_id)
                st.rerun()
        except ValueError as exc:
            st.warning(str(exc))

    market_view.heading("Execution reports", "Last 200 events · UTC")
    st.dataframe(
        [
            {
                "Time": datetime.fromtimestamp(report.event_ts / 1e6, UTC).strftime(
                    "%Y-%m-%d %H:%M:%S.%f"
                )[:-3],
                "Order": report.order.order_id[:8],
                "Event": EVENT[report.exec_type],
                "Venue": venue_name(report.quote.venue) if report.quote else "",
                "Fill size": market_view.display(report.last_qty, 8)
                .rstrip("0")
                .rstrip(".")
                if report.quote
                else "",
                "Fee · USD": usd(report.fee) if report.quote else "",
                "Fill price": instrument_price(report.quote.price, report.order.symbol)
                if report.quote
                else "",
            }
            for report in reversed(desk.reports[-200:])
        ],
        hide_index=True,
        width="stretch",
    )


def portfolio(desk):
    market_view.heading("Portfolio", "Multi-book P&L and exposure · USD")
    positions, books = desk.risk()
    if not positions:
        st.info("Paper fills appear here as marked positions and book risk.")
        return
    columns = st.columns(4)
    labels = {
        "realized": "Realized P&L",
        "unrealized": "Unrealized P&L",
        "net": "Net exposure",
        "gross": "Gross exposure",
    }
    for column, (key, label) in zip(columns, labels.items()):
        column.metric(label, usd(sum(row[key] for row in books)))
    for title, rows, metadata in (
        ("Book risk", books, {"book": "Book"}),
        (
            "Positions",
            positions,
            {
                "book": "Book",
                "symbol": "Instrument",
                "quantity": "Net quantity",
                "mark": "Mark",
                "mark_status": "Mark source",
            },
        ),
    ):
        market_view.heading(title)
        st.dataframe(
            [
                {
                    label: (
                        row[key].title()
                        if key == "book"
                        else row[key].replace("-", "/")
                        if key == "symbol"
                        else instrument_price(row[key], row["symbol"], extra_places=1)
                        if key == "mark"
                        else float(row[key])
                        if isinstance(row[key], Decimal)
                        else row[key]
                    )
                    for key, label in (metadata | labels).items()
                }
                for row in rows
            ],
            hide_index=True,
            width="stretch",
            column_config={
                label: st.column_config.NumberColumn(format="dollar")
                for label in labels.values()
            },
        )
    if any(position["mark_status"] != "Live" for position in positions):
        st.warning("Some positions use the last available mark.")


def venue_name(venue):
    return FEEDS[venue][0] if venue in FEEDS else VENUES[venue]


def pipeline(desk, markets, counts):
    market_view.heading(
        "Live data pipeline", "Venue feeds → L2 books → Router → Book risk"
    )
    rates = {}
    for row in (row for rows in markets.values() for row in rows):
        venue = row["venue"]
        rates[venue] = rates.get(venue, 0) + row["updates_per_s"]
    incoming, rate, reports = st.columns(3)
    incoming.metric("Book updates received", f"{sum(counts.values()):,}")
    rate.metric("Book updates / second", f"{sum(rates.values()):,.1f}")
    reports.metric("Session execution reports", f"{desk.report_count:,}")
    st.dataframe(
        [
            {
                "Venue": venue_name(venue),
                "Book updates": count,
                "Updates/s · 60s": rates.get(venue, 0),
            }
            for venue, count in counts.items()
        ],
        hide_index=True,
        width="stretch",
        column_config={
            "Book updates": st.column_config.NumberColumn(format="localized"),
            "Updates/s · 60s": st.column_config.NumberColumn(format="%.1f"),
        },
    )
    st.caption(
        "The hosted desk keeps the latest ten levels per side and samples the display every two seconds. "
        "The full Wedge benchmark runs Kafka, Tundra and IglooDB on the native backend."
    )


@st.cache_data(ttl=2, max_entries=2, show_spinner=False)
def spot_snapshot(url, token):
    return read_authorized_depth(url, token)


def setting(name):
    if value := os.getenv(name):
        return value
    try:
        return st.secrets.get(name)
    except StreamlitSecretNotFoundError:
        return None


def market_snapshot(spot_settings):
    if spot_settings:
        return spot_snapshot(*spot_settings)
    configured = setting("WEDGE_CLOUD_VENUES")
    if not configured:
        return streams().snapshot()
    names = set(str(configured).lower().replace(",", " ").split())
    selected = tuple(venue for venue in FEEDS if venue in names)
    if not selected or names - FEEDS.keys():
        raise ValueError("WEDGE_CLOUD_VENUES must list supported venue IDs.")
    return streams(selected).snapshot()


def refresh_desk(spot_settings):
    markets, counts = market_snapshot(spot_settings)
    spot = spot_settings is not None
    key = "cloud_spot_desk" if spot else "cloud_desk"
    if key not in st.session_state:
        st.session_state[key] = LiveDesk()
    desk = st.session_state[key]
    desk.synchronize(markets)
    market_view.remember_quotes(markets, f"cloud_{spot}")
    return desk, markets, counts


@st.fragment(run_every="2s")
def live_workspace(workspace, symbol, spot_settings):
    desk, markets, counts = refresh_desk(spot_settings)
    if spot_settings and not any(markets.values()):
        st.warning("The authorized spot feed is unavailable or stale.")
    if workspace == "Venues":
        with st.container(key="panel_cloud_venues"):
            market_view.venues_panel(
                markets.get(symbol, []),
                symbol=symbol,
                detail="Authorized spot feeds"
                if spot_settings
                else "Public market feeds",
            )
            st.caption(
                "RTT measures WebSocket ping-to-pong time. HTTPS request times are shown in feed detail. "
                "Fees are modeled taker fees."
            )
    elif workspace == "Orders":
        orders(desk)
    elif workspace == "Portfolio":
        portfolio(desk)
    else:
        pipeline(desk, markets, counts)


def live_terminal(workspace):
    url, token = setting("WEDGE_LIVE_BOOK_URL"), setting("WEDGE_LIVE_BOOK_TOKEN")
    spot = (
        bool(url and token)
        and st.segmented_control(
            "Market source",
            ["Spot", "Perpetual futures"],
            default="Spot",
            label_visibility="collapsed",
        )
        != "Perpetual futures"
    )
    symbols = tuple(LIVE_INSTRUMENTS) if spot else SYMBOLS
    symbol, chart = symbols[0], "Price"
    if workspace in {"Trade", "Venues"}:
        instrument, view = st.columns([3, 2], gap="small", vertical_alignment="center")
        symbol = instrument.selectbox(
            "Instrument",
            symbols,
            format_func=lambda value: value.replace("-", "/"),
            label_visibility="collapsed",
            key=f"trade_symbol_picker_{spot}",
        )
        if workspace == "Trade":
            with view, st.container(horizontal=True, horizontal_alignment="right"):
                chart = (
                    st.segmented_control(
                        "Chart",
                        ["Price", "Depth"],
                        default="Price",
                        label_visibility="collapsed",
                    )
                    or "Price"
                )
    spot_settings = (url, token) if spot else None
    if workspace == "Trade":
        trade(symbol, chart, spot_settings)
    else:
        live_workspace(workspace, symbol, spot_settings)
