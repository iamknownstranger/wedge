"""Live Community Cloud workspace using the Wedge terminal layout."""

import os
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from html import escape
from uuid import uuid4

import streamlit as st
from streamlit.errors import StreamlitSecretNotFoundError

from cloud.algo import Algo, Execution
from cloud.desk import MAX_ORDERS, LiveDesk
from cloud.live_prices import read_authorized_depth
from cloud.personas import (
    copilot,
    internal_crosses,
    ops,
    quant,
    risk_officer,
    venue_inventory,
)
from cloud.pretrade import HIERARCHY, PM_BY_BOOK, Mode
from cloud.pump import ExecutionPump
from cloud.spot_streams import SpotStreams
from cloud.strategy import BOT_BOOKS, BotFloor
from cloud.streams import FEEDS, PERPETUAL_VENUES, SYMBOLS, VenueStreams
from src.wedge import market_view
from src.wedge.instruments import LIVE_INSTRUMENTS, VENUES
from src.wedge.live_view import POLICIES, preset_limit
from src.wedge.presentation import (
    latency_label,
    percent_label,
    rate_label,
    symbol_label,
    venue_name,
)
from src.wedge.router import SCALE, Order, Route

BOOKS = tuple(PM_BY_BOOK)
STATUS = {
    "0": "Working",
    "1": "Partially filled",
    "2": "Filled",
    "4": "Canceled",
    "8": "Rejected",
}
EVENT = {
    "0": "Parent accepted",
    "4": "Parent canceled",
    "5": "Replaced",
    "8": "Rejected",
    "9": "Replace rejected",
    "A": "Child sent",
    "W": "Child resting",
    "D": "Child closed",
    "F": "Trade",
}


@st.cache_resource
def streams(venues=PERPETUAL_VENUES):
    return VenueStreams(venues)


@st.cache_resource
def spot_streams():
    return SpotStreams()


def order_fields(container, settings, unit, qty, limit, prefix):
    qty_col, price_col = container.columns(2, gap="small")
    quantity = qty_col.number_input(
        f"Quantity · {unit}",
        float(SCALE),
        1_000_000_000.0,
        float(qty),
        step=float(SCALE),
        format="%.8f",
        key=f"{prefix}_qty",
    )
    price = price_col.number_input(
        "Limit · USD",
        float(settings.price_step),
        10_000_000.0,
        None if limit is None else max(float(settings.price_step), float(limit)),
        step=float(settings.price_step),
        format=f"%.{settings.price_places}f",
        key=f"{prefix}_price",
        placeholder="Best quote…" if limit is None else None,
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
        st.session_state.pop("live_review", None)


@st.fragment(run_every=0.5)
def order_ticket(symbol, spot_settings):
    desk, markets, _ = refresh_desk(spot_settings)
    render_order_ticket(desk, markets, symbol, spot_settings)


@st.fragment(run_every=0.5)
def bot_pnl_panel(spot_settings):
    desk, _, _ = refresh_desk(spot_settings)
    with st.container(key="panel_bot_pnl"):
        bot_pnl(desk, spot_settings)


def bot_pnl(desk, spot_settings):
    market_view.heading("Trading bot P&L", "Realized + unrealized · USD")
    floor_key = "cloud_spot_desk_floor" if spot_settings else "cloud_desk_floor"
    floor = st.session_state[floor_key]
    enabled = setting("WEDGE_BOT_FLOOR") != "off"
    with desk.lock:
        _, books = desk.risk()
        pnl = {row["book"]: row["realized"] + row["unrealized"] for row in books}
    values = [pnl.get(book, Decimal(0)) for book in BOT_BOOKS]

    def row(label, value, state="", total=False):
        color = "w-pos" if value > 0 else "w-neg" if value < 0 else ""
        status = f'<span class="w-bot-state">{state}</span>' if state else ""
        return (
            f'<div class="w-bot-row{" w-bot-total" if total else ""}">'
            f'<dt>{escape(label)}{status}</dt><dd class="{color}">{usd(value)}</dd></div>'
        )

    rows = [
        row(book, value, "Enabled" if enabled and floor.enabled[book] else "Paused")
        for book, value in zip(BOT_BOOKS, values, strict=True)
    ]
    rows.append(row("Total bot P&L", sum(values), total=True))
    st.html(
        f'<dl class="w-bot-pnl" translate="no" style="margin:0;padding:0;padding-inline-start:0">{"".join(rows)}</dl>'
    )


def resolve_order(
    desk, settings, book, symbol, buy, qty, limit, policy, tif, *, strict=True
):
    """Build an Order using an explicit limit or the best live quote for preview/submit."""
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
    with desk.lock:
        prices = [q.price for q in desk.quotes(order) if q.side == order.side]
    if not prices and limit is None:
        if strict:
            raise ValueError(
                "No live depth is available for this side and routing policy."
            )
        return None
    if limit is None and tif in {"GTC", "POST_ONLY"} and strict:
        raise ValueError("Enter an explicit limit for a resting order.")
    if limit is None:
        best_price = min(prices) if buy else max(prices)
        order = replace(
            order,
            limit=Decimal(str(preset_limit(best_price, settings.price_step, buy))),
        )
    return order


def render_order_ticket(desk, markets, symbol, spot_settings):
    mode = desk.gateway.modes.get("global", Mode.NORMAL)
    if mode != Mode.NORMAL:
        st.warning(f"Desk risk mode · {mode.name.replace('_', ' ')}")
    market_view.heading(
        "Order ticket", symbol_label(symbol), anchor="wedge-order-ticket"
    )
    settings = LIVE_INSTRUMENTS[symbol]
    unit = symbol.split("-")[0]
    with st.container(key="cloud_ticket_actions"):
        side_column, best = st.columns(
            [1.35, 1], gap="small", vertical_alignment="center", wrap=False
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
    bid, ask, _ = market_view.top_quotes(markets.get(symbol, []))
    best.button(
        "Use best ask" if buy else "Use best bid",
        disabled=(ask if buy else bid) is None,
        on_click=use_best_price,
        args=(spot_settings, symbol, f"{prefix}_price", buy),
        width="stretch",
    )
    exec_col, policy_col = st.columns(2, gap="small")
    algo = Algo(exec_col.selectbox("Execution", list(Algo), key=f"{prefix}_algo"))
    policy = policy_col.selectbox(
        "Routing policy", list(POLICIES), key=f"{prefix}_policy"
    )
    with st.form(prefix, border=False, enter_to_submit=False):
        qty, limit = order_fields(
            st, settings, unit, settings.default_quantity, None, prefix
        )
        book_column, tif_column = st.columns(2, gap="small")
        book = book_column.selectbox("Book", BOOKS, format_func=str.title)
        tifs = {
            Algo.DIRECT: ("IOC", "GTC", "FOK", "POST_ONLY"),
            Algo.ICEBERG: ("GTC", "POST_ONLY"),
        }.get(algo, ("IOC",))
        tif = tif_column.selectbox(
            "Time in force",
            tifs,
            format_func=lambda value: "Post-only" if value == "POST_ONLY" else value,
        )
        duration, interval, participation, display = 60, 5, Decimal("0.1"), SCALE
        if algo in {Algo.TWAP, Algo.VWAP, Algo.POV}:
            window, cadence = st.columns(2)
            duration = window.number_input("Duration · s", 1, 3600, 60)
            interval = cadence.number_input("Slice interval · s", 1, 3600, 5)
        if algo == Algo.POV:
            participation = (
                Decimal(str(st.number_input("Participation · %", 0.1, 100.0, 10.0)))
                / 100
            )
        if algo == Algo.ICEBERG:
            display = Decimal(
                str(
                    st.number_input(
                        f"Display size · {unit}",
                        float(SCALE),
                        1_000_000_000.0,
                        float(settings.default_quantity / 10),
                        step=float(SCALE),
                        format="%.8f",
                    )
                )
            )
        execution = Execution(algo, duration, interval, participation, display)
        with st.container(key=f"ticket_submit_{'buy' if buy else 'sell'}"):
            primary, secondary = st.columns([1.15, 1], gap="small")
            submit = primary.form_submit_button(
                "Submit order",
                type="primary",
                width="stretch",
                disabled=len(desk.orders) >= MAX_ORDERS or mode == Mode.HALTED,
            )
            review = secondary.form_submit_button("Review route", width="stretch")
        if mode == Mode.HALTED:
            st.caption("Trading is halted by desk risk controls.")
        elif len(desk.orders) >= MAX_ORDERS:
            st.caption(f"Session limit reached ({MAX_ORDERS} paper orders).")
    if submit or review:
        try:
            order = resolve_order(
                desk, settings, book, symbol, buy, qty, limit, policy, tif
            )
            if submit:
                with desk.lock:
                    receipt = desk.submit(order, execution)
                    if desk.pump:
                        desk.pump.renew()
                st.session_state["live_receipt"] = (scope, receipt)
                st.session_state.pop("live_review", None)
            else:
                st.session_state["live_review"] = (scope, order)
                st.session_state.pop("live_receipt", None)
        except ValueError as exc:
            st.warning(str(exc))
    if (receipt := st.session_state.get("live_receipt")) and receipt[0] == scope:
        with desk.lock:
            order = desk.orders[receipt[1].order_id]
            detail = (
                next(
                    (
                        report.reason
                        for report in reversed(desk.reports)
                        if report.order.order_id == order.order_id
                        and report.exec_type in {"4", "8"}
                    ),
                    "",
                )
                if order.status in {"4", "8"}
                else ""
            )
        feedback = st.warning if order.status == "8" else st.success
        filled = f"{STATUS[order.status]} · {order.filled:f} {unit} filled · {order.order_id[:8]}"
        feedback(f"{filled} · {detail}" if detail else filled)
    saved = st.session_state.get("live_review")
    if saved and saved[0] == scope:
        preview_order = saved[1]
    else:
        preview_order = resolve_order(
            desk, settings, book, symbol, buy, qty, limit, policy, tif, strict=False
        )
    if preview_order is None:
        st.html('<div class="w-empty">Awaiting live depth for route preview…</div>')
        return
    qty_display = (
        market_view.display(preview_order.quantity, 8).rstrip("0").rstrip(".") or "0"
    )
    st.caption(
        f"{side} {qty_display} {unit} · "
        f"{instrument_price(preview_order.limit, symbol)} USD limit · "
        f"{preview_order.book.title()} · {preview_order.tif}"
    )
    with desk.lock:
        comparison = desk.preview(preview_order)
    st.html(
        '<div class="w-route-table">'
        + market_view.table(
            ["Route", "Fillable", "All-in USD", "Fee USD"],
            [
                (
                    escape(name),
                    market_view.display(size, 8).rstrip("0").rstrip("."),
                    market_view.display(price, settings.price_places + 2),
                    usd(fee),
                )
                for name, (size, price, fee) in comparison.items()
            ],
            "Route comparison",
        )
        + "</div>"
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
    market_view.market_chart(venues, symbol, chart, history_key=f"cloud_{spot}")
    market_view.book(venues, symbol)


@st.fragment(run_every="2s")
def trade_feeds(symbol, spot_settings):
    markets, _ = market_snapshot(spot_settings)
    venues = markets.get(symbol, [])
    spot = spot_settings is not None
    market_view.venues_panel(
        venues,
        symbol=symbol,
        detail="Spot market feeds" if spot else "Public market feeds",
        detail_height=190,
    )
    st.html(
        '<p class="w-feeds-note">WS ping/pong RTT · HTTPS request latency in detail · Modeled taker fees</p>'
    )


def trade(symbol, spot_settings):
    with st.container(key="cloud_trade_layout"):
        market, feeds, ticket = st.columns([1.36, 1.14, 1.02], gap="small")
    with market.container(key="panel_market"):
        hdr_col, toggle_col = st.columns(
            [1.65, 1], gap="small", vertical_alignment="center"
        )
        chart = (
            toggle_col.segmented_control(
                "Chart",
                ["Price", "Depth"],
                default="Price",
                label_visibility="collapsed",
                key="trade_chart_switch",
                width="stretch",
            )
            or "Price"
        )
        with hdr_col:
            market_view.heading(
                "Liquidity depth" if chart == "Depth" else "Live quotes",
                "Spot · USD"
                if spot_settings is not None
                else "Perpetual futures · USD",
            )
        trade_market(symbol, chart, spot_settings)
    with feeds:
        bot_pnl_panel(spot_settings)
        with st.container(key="panel_feeds"):
            trade_feeds(symbol, spot_settings)
    with ticket.container(key="panel_ticket"):
        order_ticket(symbol, spot_settings)


def usd(value):
    if abs(value) < Decimal("0.005"):
        value = Decimal(0)
    return f"{'-' if value < 0 else ''}${abs(value):,.2f}"


def instrument_price(value, symbol, extra_places=0):
    places = LIVE_INSTRUMENTS[symbol].price_places
    return market_view.display(value, places + extra_places)


def risk_scope_label(scope):
    kind, separator, value = scope.partition(":")
    if separator:
        label = symbol_label(value) if kind == "symbol" else venue_name(value)
        return f"{kind.title()} · {label}"
    return "Firm" if scope == "global" else scope


def risk_controls(desk, *, quick=False, table_height=165, expanded=True):
    with st.expander("Pre-trade risk and kill switches", expanded=expanded):
        st.caption(
            "Applying Reduce only or Halted cancels working parents and children in the selected scope."
        )
        scopes, modes, action = st.columns([1, 1, 1], vertical_alignment="bottom")
        choices = (
            "global",
            *dict.fromkeys(PM_BY_BOOK.values()),
            *BOOKS,
            *(f"symbol:{symbol}" for symbol in LIVE_INSTRUMENTS),
            *(f"venue:{venue}" for venue in sorted(set(FEEDS) | set(VENUES))),
        )
        scope = scopes.selectbox(
            "Scope",
            choices,
            format_func=risk_scope_label,
        )
        current = desk.gateway.modes.get(scope, Mode.NORMAL)
        target = modes.selectbox(
            "Trading mode",
            list(Mode),
            index=current,
            format_func=lambda mode: mode.name.replace("_", " ").title(),
            key=f"risk_mode_{scope}_{current.name.lower()}",
        )
        if target != current and target != Mode.NORMAL:
            apply = market_view.confirm_action(
                f"risk_apply_{scope}_{target.name.lower()}",
                "Apply mode",
                confirm_label=f"Confirm {target.name.replace('_', ' ').lower()}",
                container=action,
                width="stretch",
            )
        else:
            apply = action.button(
                "Apply mode", disabled=target == current, width="stretch"
            )
        if apply:
            with desk.lock:
                desk.set_mode(scope, target)
            st.rerun()
        if quick:
            actions = st.columns(2)
            for column, label, mode in zip(
                actions,
                ("Reduce only", "Halt and cancel"),
                (Mode.REDUCE_ONLY, Mode.HALTED),
                strict=True,
            ):
                if market_view.confirm_action(
                    f"risk_quick_{scope}_{mode.name.lower()}",
                    label,
                    container=column,
                    width="stretch",
                ):
                    desk.set_mode(scope, mode)
                    st.rerun()
        st.dataframe(
            [
                {
                    "Scope": level,
                    "Mode": (
                        (
                            desk.gateway.modes.get("global", Mode.NORMAL)
                            if level == "global"
                            else desk.gateway.mode(level)
                        )
                        .name.replace("_", " ")
                        .title()
                    ),
                    "Collar · bps": float(
                        (limits := desk.gateway.rules(level)).collar_bps
                    ),
                    "Order cap · USD": float(limits.order_usd),
                    "Net cap · USD": float(limits.net_usd),
                    "Gross cap · USD": float(limits.gross_usd),
                    "Orders / min": limits.orders_per_minute,
                    "Working cap": limits.working_orders,
                }
                for level in ("global", *dict.fromkeys(PM_BY_BOOK.values()), *BOOKS)
            ],
            hide_index=True,
            width="stretch",
            height=table_height,
        )


def orders(desk):
    if not desk.orders:
        market_view.heading("Orders", "Live paper execution")
        risk_controls(desk, table_height=220)
        st.info("Submitted paper orders and execution reports will appear here.")
        return
    market_view.heading("Orders", "Live paper execution")
    st.dataframe(
        [
            {
                "Order": order.order_id[:8],
                "Book": order.book.title(),
                "PM": HIERARCHY[order.book][2],
                "Instrument": symbol_label(order.symbol),
                "Side": "Buy" if order.side == 1 else "Sell",
                "State": STATUS[order.status],
                "Quantity": float(order.quantity),
                "Filled": float(order.filled),
                "Fill progress": percent_label(order.filled / order.quantity)
                if order.quantity.is_finite() and order.quantity > 0
                else None,
                "Leaves": float(order.leaves),
                "Limit": instrument_price(order.limit, order.symbol),
                "TIF": order.tif,
                "Algorithm": str(plan.execution.algo)
                if (plan := desk.plans.get(order.order_id))
                else "—",
            }
            for order in reversed(desk.orders.values())
        ],
        hide_index=True,
        width="stretch",
        height=145,
    )
    active = {order.order_id: order for order in desk.orders.values() if order.leaves}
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
            amend, cancel = st.columns(2, gap="small")
            action_amend = amend.form_submit_button("Amend order", width="stretch")
            action_cancel = cancel.form_submit_button(
                "Cancel residual", width="stretch"
            )
        try:
            if action_amend or action_cancel:
                if action_amend:
                    desk.amend(order_id, quantity, limit)
                else:
                    desk.cancel(order_id)
                st.rerun()
        except ValueError as exc:
            st.warning(str(exc))

    if desk.children:
        market_view.heading("Venue child orders", "Last 200 children")
        st.dataframe(
            [
                {
                    "Parent": child.parent_id[:8],
                    "Child": child.child_id[:8],
                    "Venue": venue_name(child.venue),
                    "State": child.status,
                    "Quantity": float(child.quantity),
                    "Filled": float(child.filled),
                    "Modeled delay": latency_label(child.delay_us / 1000),
                    "Queue ahead": float(child.ahead)
                    if child.status == "Resting"
                    else None,
                }
                for child in list(desk.children)[-200:][::-1]
            ],
            hide_index=True,
            width="stretch",
            height=145,
        )
    market_view.heading("Execution reports", "Last 200 events · UTC")
    st.dataframe(
        [
            {
                "Time": datetime.fromtimestamp(report.event_ts / 1e6, UTC).strftime(
                    "%Y-%m-%d %H:%M:%S.%f"
                )[:-3],
                "Order": report.order.order_id[:8],
                "Child": report.child_id[:8],
                "Event": EVENT[report.exec_type],
                "Liquidity": report.liquidity,
                "Detail": report.reason,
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
            for report in reversed(list(desk.reports)[-200:])
        ],
        hide_index=True,
        width="stretch",
        height=145,
    )
    internal_crosses(desk)
    risk_controls(desk, table_height=180, expanded=False)


def clean_float(value):
    if abs(value) < Decimal("0.005"):
        return 0.0
    return float(value)


def portfolio(desk):
    market_view.heading("Portfolio", "Multi-book P&L and exposure · USD")
    positions, books = desk.risk()
    if not positions:
        st.info("Paper fills appear here as marked positions and book risk.")
        return
    columns = st.columns(4, gap="small")
    labels = {
        "realized": "Realized P&L",
        "unrealized": "Unrealized P&L",
        "net": "Net exposure",
        "gross": "Gross exposure",
    }
    for column, (key, label) in zip(columns, labels.items()):
        column.metric(label, usd(sum(row[key] for row in books)))
    market_view.heading("Positions")
    pos_height = min(220, 38 + 35 * len(positions))
    st.dataframe(
        [
            {
                label: (
                    row[key].title()
                    if key == "book"
                    else symbol_label(row[key])
                    if key == "symbol"
                    else instrument_price(row[key], row["symbol"], extra_places=1)
                    if key == "mark"
                    else (clean_float(row[key]) if key in labels else float(row[key]))
                    if isinstance(row[key], Decimal)
                    else row[key]
                )
                for key, label in (
                    {
                        "book": "Book",
                        "symbol": "Instrument",
                        "quantity": "Net quantity",
                        "mark": "Mark",
                        "mark_status": "Mark source",
                    }
                    | labels
                ).items()
            }
            for row in positions
        ],
        hide_index=True,
        width="stretch",
        height=pos_height,
        column_config={
            label: st.column_config.NumberColumn(format="dollar")
            for label in labels.values()
        },
    )
    book_height = min(205, 38 + 35 * len(books))
    has_inventory = any(desk.inventory.values())
    if has_inventory:
        left, right = st.columns([1.15, 1], gap="small")
        with left:
            market_view.heading("Book risk")
            st.dataframe(
                [
                    {
                        label: (
                            row[key].title()
                            if key == "book"
                            else clean_float(row[key])
                            if isinstance(row[key], Decimal)
                            else row[key]
                        )
                        for key, label in ({"book": "Book"} | labels).items()
                    }
                    for row in books
                ],
                hide_index=True,
                width="stretch",
                height=book_height,
                column_config={
                    label: st.column_config.NumberColumn(format="dollar")
                    for label in labels.values()
                },
            )
        with right:
            venue_inventory(desk, height=220)
    else:
        market_view.heading("Book risk")
        st.dataframe(
            [
                {
                    label: (
                        row[key].title()
                        if key == "book"
                        else clean_float(row[key])
                        if isinstance(row[key], Decimal)
                        else row[key]
                    )
                    for key, label in ({"book": "Book"} | labels).items()
                }
                for row in books
            ],
            hide_index=True,
            width="stretch",
            height=book_height,
            column_config={
                label: st.column_config.NumberColumn(format="dollar")
                for label in labels.values()
            },
        )
    if any(position["mark_status"] != "Live" for position in positions):
        st.warning("Some positions use the last available mark.")


def pipeline(desk, markets, counts):
    market_view.heading(
        "Live data pipeline", "Venue feeds → L2 books → Router → Book risk"
    )
    rates = {}
    for row in (row for rows in markets.values() for row in rows):
        venue = row["venue"]
        rates[venue] = rates.get(venue, 0) + row["updates_per_s"]
    incoming, rate, reports = st.columns(3, gap="small")
    incoming.metric("Book updates received", f"{sum(counts.values()):,}")
    rate.metric("Book updates / second", rate_label(sum(rates.values())))
    reports.metric("Session execution reports", f"{desk.report_count:,}")
    st.dataframe(
        [
            {
                "Venue": venue_name(venue),
                "Book updates": count,
                "Updates · 60s": rate_label(rates.get(venue, 0)),
            }
            for venue, count in counts.items()
        ],
        hide_index=True,
        width="stretch",
        height=248,
        column_config={
            "Book updates": st.column_config.NumberColumn(format="localized"),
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


def market_source():
    configured = setting("WEDGE_CLOUD_VENUES")
    if not configured:
        return streams()
    names = set(str(configured).lower().replace(",", " ").split())
    selected = tuple(venue for venue in PERPETUAL_VENUES if venue in names)
    if not selected or names - set(PERPETUAL_VENUES):
        raise ValueError("WEDGE_CLOUD_VENUES must list supported venue IDs.")
    return streams(selected)


def market_snapshot(spot_settings):
    if spot_settings is None:
        return market_source().snapshot()
    if spot_settings[0]:
        return spot_snapshot(*spot_settings)
    return spot_streams().snapshot()


def refresh_desk(spot_settings):
    spot = spot_settings is not None
    key = "cloud_spot_desk" if spot else "cloud_desk"
    if key not in st.session_state:
        st.session_state[key] = LiveDesk(
            risk_config=setting("WEDGE_RISK_LIMITS"),
            fee_config=setting("WEDGE_FEE_SCHEDULES"),
            fallback_rtt_ms=float(setting("WEDGE_PAPER_FALLBACK_RTT_MS") or 50),
            jitter_ms=float(setting("WEDGE_PAPER_JITTER_MS") or 0),
        )
    desk = st.session_state[key]
    floor_key = f"{key}_floor"
    if floor_key not in st.session_state:
        st.session_state[floor_key] = BotFloor()
    with desk.lock:
        markets, counts = market_snapshot(spot_settings)
        desk.synchronize(markets)
        if setting("WEDGE_BOT_FLOOR") != "off":
            st.session_state[floor_key].tick(desk)
        if (not spot or not spot_settings[0]) and setting(
            "WEDGE_PAPER_EXECUTION_PUMP"
        ) != "off":
            if desk.pump is None:
                desk.pump = ExecutionPump(
                    desk, spot_streams() if spot else market_source()
                )
            desk.pump.renew()
    market_view.remember_quotes(markets, f"cloud_{spot}")
    return desk, markets, counts


@st.fragment(run_every="2s")
def live_workspace(workspace, symbol, spot_settings):
    desk, markets, counts = refresh_desk(spot_settings)
    if spot_settings and spot_settings[0] and not any(markets.values()):
        st.warning("The authorized spot feed is unavailable or stale.")
    if workspace == "Venues":
        with st.container(key="panel_cloud_venues"):
            market_view.venues_panel(
                markets.get(symbol, []),
                symbol=symbol,
                detail="Spot market feeds" if spot_settings else "Public market feeds",
                expanded=True,
                detail_height=252,
            )
            st.caption(
                "RTT measures WebSocket ping-to-pong time. HTTPS request times are shown in feed detail. "
                "Fees are modeled taker fees."
            )
    elif workspace == "Orders":
        with desk.lock:
            orders(desk)
    elif workspace == "Portfolio":
        with desk.lock:
            portfolio(desk)
    elif workspace == "Risk":
        with desk.lock:
            left, right = st.columns([1.05, 1], gap="small")
            with left:
                risk_controls(desk, quick=True, table_height=165)
                risk_officer(desk, show_matrix=False)
            with right:
                risk_officer(desk, show_summary=False)
    elif workspace == "Copilot":
        with desk.lock:
            copilot(desk)
    elif workspace == "Strategies":
        with desk.lock:
            quant(
                desk,
                st.session_state[
                    "cloud_spot_desk_floor" if spot_settings else "cloud_desk_floor"
                ],
            )
    elif workspace == "Operations":
        with desk.lock:
            ops(desk, markets)
    else:
        pipeline(desk, markets, counts)


def select_market():
    market = (
        st.segmented_control(
            "Market source",
            ["Perpetual futures", "Spot"],
            default=st.session_state.get("cloud_selected_market", "Perpetual futures"),
            label_visibility="collapsed",
            width="stretch",
            key="cloud_market_control",
        )
        or "Perpetual futures"
    )
    st.session_state["cloud_selected_market"] = market
    return market == "Spot"


def live_terminal(workspace):
    url, token = setting("WEDGE_LIVE_BOOK_URL"), setting("WEDGE_LIVE_BOOK_TOKEN")
    if workspace == "Trade":
        with st.container(key="cloud_ticker_bar"):
            left_ctrl, strip = st.columns(
                [1.1, 4.1], gap="small", vertical_alignment="center"
            )
            with left_ctrl:
                spot = select_market()
                symbols = tuple(LIVE_INSTRUMENTS) if spot and url and token else SYMBOLS
                spot_settings = (
                    (url, token)
                    if spot and url and token
                    else ("", "")
                    if spot
                    else None
                )
                symbol = st.selectbox(
                    "Instrument",
                    symbols,
                    format_func=symbol_label,
                    label_visibility="collapsed",
                    key=f"trade_symbol_picker_{spot}",
                )
            with strip, st.container(key="cloud_ticker_strip"):
                trade_quotes(symbol, spot_settings)
        st.html(
            '<a class="w-ticket-jump" href="#wedge-order-ticket">Go to order ticket</a>'
        )
        trade(symbol, spot_settings)
    else:
        spot = select_market()
        symbols = tuple(LIVE_INSTRUMENTS) if spot and url and token else SYMBOLS
        symbol = symbols[0]
        spot_settings = (
            (url, token) if spot and url and token else ("", "") if spot else None
        )
        if workspace == "Venues":
            symbol_col, _ = st.columns([1.2, 3.8], gap="small")
            symbol = symbol_col.selectbox(
                "Instrument",
                symbols,
                format_func=symbol_label,
                label_visibility="collapsed",
                key=f"trade_symbol_picker_{spot}",
            )
        live_workspace(workspace, symbol, spot_settings)
