"""Role-specific views over the same paper ledger."""

from collections import defaultdict
from decimal import Decimal

import streamlit as st

from cloud.pretrade import HIERARCHY, PM_BY_BOOK
from cloud.strategy import BOT_BOOKS, performance
from src.wedge import market_view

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
    selected = [row for row in positions if symbol == "All" or row["symbol"] == symbol]
    return sum((row["net"] * shock for row in selected), ZERO), sum(
        (abs(row["net"] * (1 + shock if row in selected else 1)) for row in positions),
        ZERO,
    )


def venue_inventory(desk):
    if not any(desk.inventory.values()):
        return
    market_view.heading("Venue inventory")
    st.dataframe(
        [
            {
                "Book": book,
                "Instrument": symbol,
                "Venue": venue,
                "Net quantity": str(qty),
            }
            for (book, symbol, venue), qty in sorted(desk.inventory.items())
            if qty
        ],
        hide_index=True,
        width="stretch",
    )


def risk_officer(desk):
    positions, _ = desk.risk()
    rows = rollups(positions)
    market_view.heading("Firm and PM risk")
    if rows:
        st.dataframe(rows, hide_index=True, width="stretch")
    limits = {"Firm": "global", "PM": None, "Book": None}
    for row in rows:
        if row["scope"] in limits:
            rules = desk.gateway.rules(limits[row["scope"]] or row["name"])
            ratio = row["gross"] / rules.gross_usd
            st.progress(
                float(min(1, ratio)),
                text=f"{row['name']} gross utilization · {ratio:.1%}",
            )
    market_view.heading("Stress matrix", "Instantaneous price shocks · USD")
    symbols = ["All", *sorted({row["symbol"] for row in positions})]
    shocks = (Decimal("-0.12"), Decimal("-0.05"), Decimal("0.05"), Decimal("0.12"))
    st.dataframe(
        [
            {
                "Instrument": symbol,
                "Shock": f"{shock:+.0%}",
                "P&L move": str(pnl),
                "Stressed gross": str(gross),
            }
            for symbol in symbols
            for shock in shocks
            for pnl, gross in [stress(positions, symbol, shock)]
        ],
        hide_index=True,
        width="stretch",
    )
    market_view.heading("Risk events")
    events = [
        {
            "Book": event.order.book,
            "Instrument": event.order.symbol,
            "Order": event.order.order_id[:8],
            "Reason": event.reason,
        }
        for event in reversed(desk.reports)
        if event.exec_type in {"8", "9", "4"} and event.reason
    ][:50]
    if events:
        st.dataframe(events, hide_index=True, width="stretch")
    else:
        st.caption("No risk or cancellation events.")


def quant(desk, floor):
    market_view.heading("Strategy floor")
    for column, book in zip(st.columns(3), BOT_BOOKS, strict=True):
        enabled = column.toggle(book, value=floor.enabled[book], key=f"bot_{book}")
        if floor.enabled[book] and not enabled:
            for order in tuple(desk.orders.values()):
                if order.book == book and order.leaves:
                    desk.cancel(order.order_id, "Strategy paused")
        floor.enabled[book] = enabled
        column.caption(f"{PM_BY_BOOK[book]} · {floor.runs[book]} decisions")
    marks = {row["book"]: row["realized"] + row["unrealized"] for row in desk.risk()[1]}
    st.dataframe(performance(desk, (marks,)), hide_index=True, width="stretch")
    if desk.tca:
        st.dataframe(list(desk.tca)[-30:][::-1], hide_index=True, width="stretch")


def copilot(desk):
    market_view.heading("Desk Copilot", "Read-only · Decimal calculations")
    positions, _ = desk.risk()
    question = st.selectbox(
        "Analysis", ("Drawdown attribution", "Venue markouts", "Firm stress")
    )
    if question == "Firm stress":
        symbol = st.selectbox("Instrument", ["All", *sorted(desk.marks)])
        pct = st.number_input("Price shock · %", -100, 100, -12)
        pnl, gross = stress(positions, symbol, Decimal(pct) / 100)
        st.write(f"Marked P&L change {pnl:,.2f} USD · stressed gross {gross:,.2f} USD")
    elif question == "Drawdown attribution":
        symbol = st.selectbox("Instrument", ["All", *sorted(desk.marks)])
        rows = sorted(
            (row for row in positions if symbol in {"All", row["symbol"]}),
            key=lambda row: row["realized"] + row["unrealized"],
        )
        st.dataframe(
            [
                {
                    "PM": PM_BY_BOOK[row["book"]],
                    "Book": row["book"],
                    "Instrument": row["symbol"],
                    "Marked P&L · USD": str(row["realized"] + row["unrealized"]),
                }
                for row in rows
            ],
            hide_index=True,
            width="stretch",
        )
    else:
        book = st.selectbox("Book", tuple(PM_BY_BOOK), index=len(PM_BY_BOOK) - 1)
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
                        "Venue": venue,
                        "Sample": len(values),
                        "Mean 30s markout · bps": str(sum(values) / len(values)),
                    }
                    for venue, values in sorted(venues.items())
                ],
                hide_index=True,
                width="stretch",
            )


def ops(desk, markets):
    market_view.heading("Venue feed health")
    st.dataframe(
        [
            {
                "Instrument": symbol,
                "Venue": row["name"],
                "Fresh": row["live"],
                "RTT · ms": row["rtt_ms"],
                "Sequence gaps": row.get("sequence_gaps"),
                "Rate · updates/s": row["updates_per_s"],
            }
            for symbol, rows in markets.items()
            for row in rows
        ],
        hide_index=True,
        width="stretch",
    )
    venues = sorted({row["venue"] for rows in markets.values() for row in rows})
    if venues:
        venue = st.selectbox("Chaos target", venues)
        if st.button("Simulate venue outage · 15 seconds"):
            desk.feed_faults[venue] = desk.clock() + 15_000_000
            desk.synchronize(markets)
        if desk.feed_faults.get(venue, 0) > desk.clock():
            st.warning(f"{venue} is isolated from this paper desk.")
            if st.button("Restore venue"):
                desk.feed_faults.pop(venue, None)
                desk.synchronize(markets)
    st.caption("Kafka lag and publication epochs are exposed by the native workspace.")


def internal_crosses(desk):
    buys = [o for o in desk.orders.values() if o.side == 1 and o.leaves]
    sells = [o for o in desk.orders.values() if o.side == -1 and o.leaves]
    rows = [
        {
            "Instrument": buy.symbol,
            "Buying book": buy.book,
            "Selling book": sell.book,
            "Crossable quantity": str(min(buy.leaves, sell.leaves)),
            "Buy limit": str(buy.limit),
            "Sell limit": str(sell.limit),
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
