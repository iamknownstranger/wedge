"""Role-specific views over the same paper ledger."""

from collections import defaultdict
from decimal import Decimal

import streamlit as st

from cloud.pretrade import HIERARCHY, PM_BY_BOOK
from cloud.strategy import BOT_BOOKS, performance
from src.wedge import market_view
from src.wedge.instruments import LIVE_INSTRUMENTS
from src.wedge.presentation import (
    bps_label,
    percent_label,
    rate_label,
    symbol_label,
    usd_label,
    venue_name,
)

ZERO = Decimal(0)


def rollups(positions):
    grouped = defaultdict(lambda: dict(net=ZERO, gross=ZERO, pnl=ZERO))
    for row in positions:
        firm, desk, pm, book, strategy = HIERARCHY[row["book"]]
        for scope, name in (
            ("Firm", firm),
            ("Desk", desk.title()),
            ("PM", pm),
            ("Book", book),
            ("Strategy", strategy),
        ):
            totals = grouped[scope, name]
            totals["net"] += row["net"]
            totals["gross"] += row["gross"]
            totals["pnl"] += row["realized"] + row["unrealized"]
    return [
        dict(scope=scope, name=name, **values)
        for (scope, name), values in grouped.items()
    ]


def stress(positions, symbol, shock):
    pnl = gross = ZERO
    for row in positions:
        change = row["net"] * shock if symbol in {"All", row["symbol"]} else ZERO
        pnl += change
        gross += abs(row["net"] + change)
    return pnl, gross


def venue_inventory(desk, *, height=175):
    items = [
        (book, symbol, venue, qty)
        for (book, symbol, venue), qty in sorted(desk.inventory.items())
        if qty
    ]
    if not items:
        return
    market_view.heading("Venue inventory")
    row_height = min(height, 38 + 35 * len(items))
    st.dataframe(
        [
            {
                "Book": book.title(),
                "Instrument": symbol_label(symbol),
                "Venue": venue_name(venue),
                "Net quantity": market_view.display(qty, 8).rstrip("0").rstrip(".")
                or "0",
            }
            for book, symbol, venue, qty in items
        ],
        hide_index=True,
        width="stretch",
        height=row_height,
    )


def risk_officer(desk, *, show_summary=True, show_matrix=True):
    positions, _ = desk.risk()
    rows = rollups(positions)
    if show_summary:
        market_view.heading("Firm and PM risk")
        if rows:
            st.dataframe(rows, hide_index=True, width="stretch", height=165)
        limits = {"Firm": "global", "PM": None, "Book": None}
        for row in rows:
            if row["scope"] in limits:
                rules = desk.gateway.rules(limits[row["scope"]] or row["name"])
                ratio = row["gross"] / rules.gross_usd
                st.progress(
                    float(min(1, ratio)),
                    text=f"{row['name']} gross utilization · {percent_label(ratio)}",
                )
    if show_matrix:
        market_view.heading("Stress matrix", "Instantaneous price shocks · USD")
        symbols = ["All", *sorted({row["symbol"] for row in positions})]
        shocks = (Decimal("-0.12"), Decimal("-0.05"), Decimal("0.05"), Decimal("0.12"))
        st.dataframe(
            [
                {
                    "Instrument": symbol_label(symbol),
                    "Shock": percent_label(shock, signed=True),
                    "P&L move": usd_label(pnl),
                    "Stressed gross": usd_label(gross),
                }
                for symbol in symbols
                for shock in shocks
                for pnl, gross in [stress(positions, symbol, shock)]
            ],
            hide_index=True,
            width="stretch",
            height=225,
        )
        market_view.heading("Risk events")
        events = [
            {
                "Book": event.order.book,
                "Instrument": symbol_label(event.order.symbol),
                "Order": event.order.order_id[:8],
                "Reason": event.reason,
            }
            for event in reversed(desk.reports)
            if event.exec_type in {"8", "9", "4"} and event.reason
        ][:50]
        if events:
            st.dataframe(events, hide_index=True, width="stretch", height=205)
        else:
            st.caption("No risk or cancellation events.")


def quant(desk, floor):
    market_view.heading("Strategy floor")
    for column, book in zip(st.columns(3, gap="small"), BOT_BOOKS, strict=True):
        enabled = column.toggle(book, value=floor.enabled[book], key=f"bot_{book}")
        if floor.enabled[book] and not enabled:
            for order in tuple(desk.orders.values()):
                if order.book == book and order.leaves:
                    desk.cancel(order.order_id, "Strategy paused")
        floor.enabled[book] = enabled
        column.caption(f"{PM_BY_BOOK[book]} · {floor.runs[book]} decisions")
    marks = {row["book"]: row["realized"] + row["unrealized"] for row in desk.risk()[1]}
    st.dataframe(
        performance(desk, (marks,)), hide_index=True, width="stretch", height=165
    )
    if desk.tca:
        st.dataframe(
            [
                {
                    "Book": row["book"],
                    "Instrument": symbol_label(row["symbol"]),
                    "Venue": venue_name(row["venue"]),
                    "Size": str(row["qty"]),
                    "Fee": usd_label(row["fee"]),
                    "Shortfall": usd_label(row["shortfall_usd"]),
                    "30s markout": bps_label(row.get("markout_30s_bps")),
                }
                for row in list(desk.tca)[-30:][::-1]
            ],
            hide_index=True,
            width="stretch",
            height=265,
        )


def copilot(desk):
    market_view.heading("Desk Copilot", "Read-only · Decimal calculations")
    positions, _ = desk.risk()
    analysis, filter_, parameter = st.columns([1.4, 1, 1], gap="small")
    question = analysis.selectbox(
        "Analysis", ("Drawdown attribution", "Venue markouts", "Firm stress")
    )
    if question in {"Firm stress", "Drawdown attribution"}:
        symbol = filter_.selectbox(
            "Instrument", ["All", *sorted(desk.marks)], format_func=symbol_label
        )
    if question == "Firm stress":
        pct = parameter.number_input("Price shock · %", -100, 100, -12)
        shock = Decimal(pct) / 100
        pnl, gross = stress(positions, symbol, shock)
        result, exposure = st.columns(2, gap="small")
        result.metric("Marked P&L change", usd_label(pnl))
        exposure.metric("Stressed firm gross", usd_label(gross))
        symbols = sorted({row["symbol"] for row in positions})
        if symbols:
            st.dataframe(
                [
                    {
                        "Instrument": symbol_label(asset),
                        "Applied shock": percent_label(applied, signed=True),
                        "P&L move": usd_label(change),
                        "Stressed gross": usd_label(stressed),
                    }
                    for asset in symbols
                    for applied in [shock if symbol in {"All", asset} else ZERO]
                    for change, stressed in [
                        stress(
                            [row for row in positions if row["symbol"] == asset],
                            asset,
                            applied,
                        )
                    ]
                ],
                hide_index=True,
                width="stretch",
                height=260,
            )
    elif question == "Drawdown attribution":
        rows = sorted(
            (row for row in positions if symbol in {"All", row["symbol"]}),
            key=lambda row: row["realized"] + row["unrealized"],
        )
        if not rows:
            st.info("No marked positions for this selection.")
            return
        st.dataframe(
            [
                {
                    "PM": PM_BY_BOOK[row["book"]],
                    "Book": row["book"],
                    "Instrument": symbol_label(row["symbol"]),
                    "Marked P&L": usd_label(row["realized"] + row["unrealized"]),
                }
                for row in rows
            ],
            hide_index=True,
            width="stretch",
        )
    else:
        book = filter_.selectbox("Book", tuple(PM_BY_BOOK), index=len(PM_BY_BOOK) - 1)
        lines = [row for row in desk.tca if row["book"] == book][-20:]
        venues = defaultdict(list)
        for line in lines:
            if line.get("markout_30s_bps") is not None:
                venues[line["venue"]].append(line["markout_30s_bps"])
        if not venues:
            st.info("No 30-second markouts are available for this book yet.")
        else:
            st.dataframe(
                [
                    {
                        "Venue": venue_name(venue),
                        "Sample": len(values),
                        "Mean 30s markout": bps_label(sum(values) / len(values)),
                    }
                    for venue, values in sorted(venues.items())
                ],
                hide_index=True,
                width="stretch",
                height=260,
            )


def ops(desk, markets):
    left, right = st.columns([1.85, 1], gap="small")
    with left:
        market_view.heading("Venue feed health")
        st.dataframe(
            [
                {
                    "Instrument": symbol_label(symbol),
                    "Venue": venue_name(row["name"]),
                    "Feed status": market_view.feed_status(row),
                    "WS RTT": market_view.websocket_rtt(row),
                    "Sequence gaps": row.get("sequence_gaps"),
                    "Updates": rate_label(row["updates_per_s"]),
                }
                for symbol, rows in markets.items()
                for row in rows
            ],
            hide_index=True,
            width="stretch",
            height=380,
        )
    with right:
        market_view.heading("Chaos controls")
        venues = sorted({row["venue"] for rows in markets.values() for row in rows})
        if venues:
            venue = st.selectbox("Chaos target", venues, format_func=venue_name)
            if st.button("Simulate venue outage · 15 seconds", width="stretch"):
                desk.feed_faults[venue] = desk.clock() + 15_000_000
                desk.synchronize(markets)
            if desk.feed_faults.get(venue, 0) > desk.clock():
                st.warning(f"{venue_name(venue)} is isolated from this paper desk.")
                if st.button("Restore venue", width="stretch"):
                    desk.feed_faults.pop(venue, None)
                    desk.synchronize(markets)
        st.caption(
            "Kafka lag and publication epochs are exposed by the native workspace."
        )


def internal_crosses(desk):
    buys = [o for o in desk.orders.values() if o.side == 1 and o.leaves]
    sells = [o for o in desk.orders.values() if o.side == -1 and o.leaves]
    rows = [
        {
            "Instrument": symbol_label(buy.symbol),
            "Buying book": buy.book.title(),
            "Selling book": sell.book.title(),
            "Crossable quantity": market_view.display(min(buy.leaves, sell.leaves), 8)
            .rstrip("0")
            .rstrip(".")
            or "0",
            "Buy limit": market_view.display(
                buy.limit, LIVE_INSTRUMENTS[buy.symbol].price_places
            ),
            "Sell limit": market_view.display(
                sell.limit, LIVE_INSTRUMENTS[sell.symbol].price_places
            ),
        }
        for buy in buys
        for sell in sells
        if buy.book != sell.book
        and buy.symbol == sell.symbol
        and buy.limit >= sell.limit
    ]
    if rows:
        market_view.heading("Potential internal crosses")
        st.dataframe(rows, hide_index=True, width="stretch")
