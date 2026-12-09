"""Market summary, live charts, and the venue ladder."""

from collections import deque
from datetime import UTC, datetime
from html import escape
from time import time

import altair as alt
import streamlit as st

from .instruments import LIVE_INSTRUMENTS
from .live_view import display
from .presentation import bps_label, latency_label, rate_label, symbol_label, venue_name


def heading(title, detail="", *, anchor=None):
    target = f' id="{escape(anchor)}" tabindex="-1"' if anchor else ""
    st.html(
        f'<div class="w-title"><h2{target}>{escape(title)}</h2><span>{escape(detail)}</span></div>'
    )


def table(headers, rows, label):
    columns = "".join(f'<th scope="col">{escape(title)}</th>' for title in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows
    )
    return (
        f'<div class="w-table-scroll"><table class="w-table" aria-label="{escape(label)}">'
        f"<thead><tr>{columns}</tr></thead><tbody>{body}</tbody></table></div>"
    )


VENUE_COLORS = {
    "Kraken": "#56d8c9",
    "Coinbase": "#8eafff",
    "Bitstamp": "#78e1ad",
    "Bitfinex": "#eccb73",
    "Gemini": "#7fdded",
    "Hyperliquid": "#78e1ad",
    "dYdX": "#ff9eb5",
    "Lighter": "#eccb73",
    "Extended": "#8eafff",
    "Paradex": "#ffa17c",
    "Aevo": "#66d5e9",
}


def fresh_venues(venues):
    return [
        v for v in venues if v["live"] and v["bid"] is not None and v["ask"] is not None
    ]


def top_quotes(venues):
    fresh = fresh_venues(venues)
    if not fresh:
        return None, None, None
    bid = max(v["bid"] for v in fresh)
    ask = min(v["ask"] for v in fresh)
    if bid > ask:
        latest = min(fresh, key=lambda item: item["age_ms"])
        return bid, ask, (latest["bid"] + latest["ask"]) / 2
    return bid, ask, (bid + ask) / 2


def quote_strip(venues, symbol, *, feed_label="Venue feeds"):
    bid, ask, mid = top_quotes(venues)
    spread = (ask - bid) * 10000 / mid if mid is not None else None
    live = sum(v["live"] for v in venues)
    places = LIVE_INSTRUMENTS[symbol].price_places
    crossed = spread is not None and spread < 0
    mid_label = f"{symbol_label(symbol)} · {'Venue mid' if crossed else 'Mid'}"
    fresh = sorted(fresh_venues(venues), key=lambda venue: venue["age_ms"])
    bid_venue = next((venue["name"] for venue in fresh if venue["bid"] == bid), "")
    ask_venue = next((venue["name"] for venue in fresh if venue["ask"] == ask), "")
    sources = {
        "Best bid": bid_venue,
        "Best ask": ask_venue,
    }
    if crossed:
        sources[mid_label] = fresh[0]["name"]
    cells = [
        (
            mid_label,
            display(mid, places),
            "w-lead",
            "",
        ),
        ("Best bid", display(bid, places), "", "w-pos"),
        ("Best ask", display(ask, places), "", "w-neg"),
        (
            "Spread",
            f"Crossed ({bps_label(spread)})" if crossed else bps_label(spread),
            "",
            "w-warn" if spread is not None and spread < 0 else "",
        ),
        (
            feed_label,
            f"{live}/{len(venues)} live"
            if feed_label == "Venue feeds"
            else f"{live} available",
            "",
            "w-pos" if live else "w-warn",
        ),
    ]
    blocks = []
    for label, value, block, color in cells:
        source = sources.get(label)
        venue = (
            f'<span class="w-source" translate="no">{escape(source)}</span>'
            if source
            else ""
        )
        value_class = f"w-value {color}"
        if label == "Spread":
            value_class += " w-spread"
        sr_attr = ' aria-label="No live quote"' if value == "—" else ""
        blocks.append(
            f'<div class="{block}"><span class="w-label">{escape(label)}</span>'
            f'<span class="{value_class}" translate="no"{sr_attr}>{escape(value)}</span>{venue}</div>'
        )
    body = "".join(blocks)
    st.html(
        f'<div class="w-market" role="region" aria-label="Live market quotes" aria-live="polite">{body}</div>'
    )


def ladder_rows(venues, side, count):
    rows = [
        dict(venue=v["name"], price=lvl["price"], size=lvl["qty"])
        for v in venues
        if v["live"]
        for lvl in v[side]
    ]
    return sorted(rows, key=lambda level: level["price"], reverse=side == "bids")[
        :count
    ]


def venue_label(name):
    name = venue_name(name)
    color = VENUE_COLORS.get(name, "#a8bad1")
    return (
        f'<span class="w-venue" translate="no"><i class="w-dot" aria-hidden="true" style="color:{color}"></i>'
        f"{escape(name)}</span>"
    )


def book(venues, symbol):
    heading("Order book", "Top 5 levels per side")
    bids = ladder_rows(venues, "bids", 5)
    asks = ladder_rows(venues, "asks", 5)
    if not bids and not asks:
        st.html('<div class="w-empty">Awaiting live L2 depth…</div>')
        return
    unit = symbol.split("-")[0]
    both = []
    for side_rows, color, title in ((bids, "w-pos", "Bid"), (asks, "w-neg", "Ask")):
        if not side_rows:
            both.append(f'<div class="w-empty">Awaiting {title.lower()} depth…</div>')
            continue
        rows = [
            (
                venue_label(row["venue"]),
                f'<strong class="{color}">{display(row["price"], LIVE_INSTRUMENTS[symbol].price_places)}</strong>',
                display(row["size"], 5),
            )
            for row in side_rows
        ]
        both.append(table(["Venue", f"{title} · USD", unit], rows, f"{title} levels"))
    st.html('<div class="w-depth">' + "".join(both) + "</div>")


def feed_status(row):
    return row.get("feed_state") or (
        "Live" if row["live"] else "Stale" if row["bid"] is not None else "Waiting"
    )


def websocket_rtt(row):
    if row.get("feed_transport") == "https":
        return "HTTPS only"
    status = feed_status(row)
    if status in {"Reconnecting", "Connecting"}:
        return "—"
    if row.get("rtt_ms") is not None:
        return latency_label(row["rtt_ms"])
    if row.get("feed_transport") == "websocket":
        return "Awaiting pong"
    return "Not reported"


def venues_panel(
    venues,
    *,
    symbol=None,
    detail="Public WebSockets",
    live_label="Live",
    expanded=False,
    detail_height=225,
):
    heading("Venue comparison", detail)
    rows = []
    for v in venues:
        status = live_label if v["live"] else feed_status(v)
        state_color = "w-pos" if v["live"] else "w-warn"
        rows.append(
            (
                venue_label(v["name"]),
                f'<span class="{state_color}">{escape(status)}</span>',
                websocket_rtt(v),
                bps_label(v["fee_bps"]),
                rate_label(v["updates_per_s"]),
            )
        )
    st.html(
        table(
            ["Venue", "Status", "WS RTT", "Fee", "Upd/s"],
            rows,
            "Venue comparison",
        )
    )
    with st.expander("Quote and feed detail", expanded=expanded):
        has_https = any("request_ms" in venue for venue in venues)
        if has_https:
            st.caption("HTTPS feeds report request time instead of WebSocket RTT.")
        if any(venue.get("venue") == "lighter" for venue in venues):
            st.caption(
                "Lighter uses WebSocket ping/pong for RTT. Awaiting pong means no measurement has arrived yet."
            )
        st.dataframe(
            [
                {
                    "Venue": venue_name(v["name"]),
                    "Feed status": live_label if v["live"] else feed_status(v),
                    "WS RTT": websocket_rtt(v),
                    "Bid (USD)": v["bid"],
                    "Ask (USD)": v["ask"],
                    "Spread (bps)": v["spread_bps"],
                    "Feed delay (ms)": v["event_lag_ms"],
                    "Quote age (ms)": v["age_ms"],
                    **(
                        {"HTTPS request (ms)": v.get("request_ms")} if has_https else {}
                    ),
                }
                for v in venues
            ],
            hide_index=True,
            width="stretch",
            height=detail_height,
            column_config={
                **(
                    {
                        label: st.column_config.NumberColumn(
                            format=f"%.{LIVE_INSTRUMENTS[symbol].price_places}f"
                        )
                        for label in ("Bid (USD)", "Ask (USD)")
                    }
                    if symbol
                    else {}
                ),
                "Spread (bps)": st.column_config.NumberColumn(format="%.2f"),
                "Feed delay (ms)": st.column_config.NumberColumn(format="%.1f"),
                "Quote age (ms)": st.column_config.NumberColumn(format="%.1f"),
                "HTTPS request (ms)": st.column_config.NumberColumn(format="%.1f"),
            },
        )


def chart_theme(chart):
    return (
        chart.configure(
            background="transparent",
            padding={"left": 4, "right": 22, "top": 5, "bottom": 4},
        )
        .configure_view(stroke=None)
        .configure_axis(
            domain=False,
            tickColor="#304562",
            gridColor="#25374e",
            labelColor="#abc0d7",
            titleColor="#a2b6ce",
            labelFontSize=10,
            titleFontSize=10,
            titleFontWeight=500,
        )
        .configure_legend(labelColor="#b9c9df", titleColor="#b9c9df", orient="top")
    )


def depth_rows(venues):
    rows = []
    for side, label in (("bids", "Bids"), ("asks", "Asks")):
        sizes = {}
        for level in ladder_rows(venues, side, None):
            price = level["price"]
            sizes[price] = sizes.get(price, 0) + level["size"]
        cumulative = 0
        for price, size in list(sizes.items())[:20]:
            cumulative += size
            rows.append(dict(price=price, depth=cumulative, side=label, size=size))
    return rows


def depth_chart(venues, mid, unit, price_format, *, height=295):
    rows = depth_rows(venues)
    if not rows:
        st.info("Waiting for fresh order-book depth.")
        return
    # The bids accumulate from the inside out, in reverse price order.
    points = alt.Chart(alt.Data(values=rows))
    layers = []
    for label, color, direction in (
        ("Bids", "#62e3bc", "descending"),
        ("Asks", "#ff8596", "ascending"),
    ):
        layers.append(
            points.transform_filter(alt.datum.side == label)
            .mark_area(
                interpolate="step-after",
                opacity=0.24,
                line={"color": color, "strokeWidth": 1.6},
                color=color,
            )
            .encode(
                x=alt.X(
                    "price:Q",
                    title="Price · USD",
                    scale=alt.Scale(zero=False),
                    axis=alt.Axis(tickCount=5, format=price_format),
                ),
                y=alt.Y(
                    "depth:Q",
                    title=f"Cumulative {unit}",
                    axis=alt.Axis(tickCount=4, format="~s"),
                ),
                order=alt.Order("price:Q", sort=direction),
                tooltip=[
                    "side:N",
                    alt.Tooltip("price:Q", format=price_format),
                    alt.Tooltip("size:Q", format=".5f"),
                    alt.Tooltip("depth:Q", format=".5f"),
                ],
            )
        )
    if mid is not None:
        layers.append(
            alt.Chart(alt.Data(values=[{"price": mid}]))
            .mark_rule(color="#a8bad1", strokeDash=[3, 4], opacity=0.75)
            .encode(x="price:Q")
        )
    st.altair_chart(
        chart_theme(alt.layer(*layers).properties(height=height)), width="stretch"
    )


def remember_quotes(markets, history_key):
    now = time()
    history = st.session_state.setdefault(history_key, {})
    for symbol, venues in markets.items():
        fresh = sorted(fresh_venues(venues), key=lambda venue: venue["age_ms"])
        samples = history.setdefault(symbol, deque(maxlen=180))
        has_quote_update = fresh or (samples and samples[-1].get("venues"))
        if has_quote_update and (not samples or now - samples[-1]["epoch"] >= 1.7):
            samples.append(
                {
                    "epoch": now,
                    "ts": datetime.fromtimestamp(now, UTC).isoformat(),
                    "venues": [
                        {
                            "venue": venue["name"],
                            "bid": venue["bid"],
                            "ask": venue["ask"],
                        }
                        for venue in fresh
                    ],
                }
            )
    return history


def chart_segments(samples):
    segment = 0
    last = None
    for sample in samples:
        if last is not None and sample["epoch"] - last > 5:
            segment += 1
        yield dict(sample, segment=segment)
        last = sample["epoch"]


BEST_QUOTE_COLORS = {"Best bid": "#bcf9d9", "Best ask": "#ff8296"}


def quote_price_rows(samples):
    previous = {}
    for index, sample in enumerate(chart_segments(samples)):
        venues = sample.get("venues", ())
        if not venues:
            continue
        series = [
            (quote["venue"], "Midpoint", (quote["bid"] + quote["ask"]) / 2, quote)
            for quote in venues
        ]
        bid = max(venues, key=lambda quote: quote["bid"])
        ask = min(venues, key=lambda quote: quote["ask"])
        series.extend(
            (
                ("Best bid", "Best quote", bid["bid"], bid),
                ("Best ask", "Best quote", ask["ask"], ask),
            )
        )
        for name, kind, price, quote in series:
            global_segment = sample["segment"]
            prior_index, prior_global, segment = previous.get(name, (-1, 0, 0))
            if prior_index != index - 1 or prior_global != global_segment:
                segment += 1
            previous[name] = index, global_segment, segment
            yield {
                **quote,
                "series": name,
                "kind": kind,
                "price": price,
                "ts": sample["ts"],
                "time_utc": sample["ts"][11:19],
                "segment": segment,
            }


def market_chart(
    venues, symbol, view, *, history_key="wedge_quote_history", height=295
):
    _, _, mid = top_quotes(venues)
    samples = remember_quotes({symbol: venues}, history_key)[symbol]
    unit = symbol.split("-")[0]
    places = LIVE_INSTRUMENTS[symbol].price_places
    price_format = f",.{places}f"
    if view == "Depth":
        st.html(
            '<div class="w-legend"><span class="w-pos"><i class="w-dot" aria-hidden="true"></i>Bids</span>'
            '<span class="w-neg"><i class="w-dot" aria-hidden="true"></i>Asks</span></div>'
        )
        depth_chart(venues, mid, unit, price_format, height=height)
        return
    recent = [sample for sample in samples if sample["epoch"] >= time() - 300]
    rows = list(quote_price_rows(recent))
    if not rows:
        st.info("Waiting for fresh quotes.")
        return
    names = [*BEST_QUOTE_COLORS, *sorted({row["venue"] for row in rows})]
    colors = VENUE_COLORS | BEST_QUOTE_COLORS
    chart = (
        alt.Chart(alt.Data(values=rows))
        .mark_line(
            aria=False, strokeWidth=1.55, point=alt.OverlayMarkDef(size=7, aria=False)
        )
        .encode(
            x=alt.X(
                "ts:T",
                title="UTC",
                scale=alt.Scale(type="utc"),
                axis=alt.Axis(format="%H:%M:%S", tickCount=4),
            ),
            y=alt.Y(
                "price:Q",
                title="Price · USD",
                scale=alt.Scale(zero=False),
                axis=alt.Axis(format=price_format, tickCount=5),
            ),
            detail="segment:N",
            strokeDash=alt.StrokeDash(
                "kind:N",
                legend=None,
                scale=alt.Scale(
                    domain=["Midpoint", "Best quote"], range=[[1, 0], [6, 4]]
                ),
            ),
            size=alt.Size(
                "kind:N",
                legend=None,
                scale=alt.Scale(domain=["Midpoint", "Best quote"], range=[1.45, 2.1]),
            ),
            color=alt.Color(
                "series:N",
                title=None,
                legend=alt.Legend(
                    labelFontSize=9.5,
                    symbolType="stroke",
                    symbolSize=50,
                    symbolStrokeWidth=2,
                    columnPadding=7,
                    rowPadding=2,
                    columns=min(4, len(names)),
                    offset=2,
                ),
                scale=alt.Scale(
                    domain=names,
                    range=[colors.get(name, "#a8bad1") for name in names],
                ),
            ),
            tooltip=[
                alt.Tooltip("series:N", title="Series"),
                alt.Tooltip("venue:N", title="Venue"),
                alt.Tooltip("time_utc:N", title="Time (UTC)"),
                alt.Tooltip("price:Q", format=f",.{places + 1}f", title="Price"),
                alt.Tooltip("bid:Q", format=price_format, title="Bid"),
                alt.Tooltip("ask:Q", format=price_format, title="Ask"),
            ],
        )
        .properties(
            height=height,
            description=f"{symbol_label(symbol)} venue midpoints, best bid and best ask over the last five minutes. The quote summary and order book show current prices.",
        )
    )
    st.altair_chart(chart_theme(chart), width="stretch")


def persona_label(persona):
    return {
        "Execution Trader / PM": "Trader / PM",
        "Quant / Strategy": "Quant / Strategy",
        "CRO / Risk Manager": "Risk Manager",
        "Desk Ops / SRE": "Desk Ops / SRE",
    }[persona]


def confirm_action(key, label, *, confirm_label=None, container=st, width="content"):
    """Gate a destructive Streamlit button behind an inline confirmation step."""
    pending_key = f"_confirm_{key}"
    if st.session_state.get(pending_key):
        with container.container(horizontal=True, gap="small"):
            if st.button(
                confirm_label or f"Confirm {label.lower()}",
                key=f"{key}_confirm",
                type="primary",
                width=width,
            ):
                st.session_state.pop(pending_key, None)
                return True
            if st.button("Cancel", key=f"{key}_cancel", width=width):
                st.session_state.pop(pending_key, None)
                st.rerun()
        return False
    if container.button(label, key=f"{key}_trigger", width=width):
        st.session_state[pending_key] = True
        st.rerun()
    return False


def workspace_selector(workspaces, *, brand_html=None, badge_html=None):
    params = st.query_params
    if "_desk_nav_start" not in st.session_state:
        requested_persona = params.get("persona")
        if requested_persona in workspaces and "desk_persona" not in st.session_state:
            st.session_state["desk_persona"] = requested_persona
        starting_persona = st.session_state.get("desk_persona", next(iter(workspaces)))
        st.session_state["_desk_nav_start"] = (starting_persona, params.get("tab"))
    starting_persona, starting_tab = st.session_state["_desk_nav_start"]

    with st.container(
        key="desk_nav",
        horizontal=True,
        horizontal_alignment="left",
        vertical_alignment="center",
        gap="small",
    ):
        if brand_html:
            with st.container(key="desk_brand", width="content"):
                st.html(brand_html)
        if badge_html:
            with st.container(key="desk_badge", width="content"):
                st.html(badge_html)
        tabs = st.container(key="desk_tabs", width="content")
        picker = st.container(key="desk_view_picker", width=158)
        persona = picker.selectbox(
            "Desk persona",
            tuple(workspaces),
            label_visibility="collapsed",
            format_func=persona_label,
            key="desk_persona",
        )
        choices = workspaces[persona]
        default_tab = (
            starting_tab
            if persona == starting_persona and starting_tab in choices
            else choices[0]
        )
        selected = (
            tabs.segmented_control(
                "Workspace",
                choices,
                default=default_tab,
                label_visibility="collapsed",
                key=f"desk_workspace_{persona}",
            )
            or choices[0]
        )
        if params.get("persona") != persona:
            params["persona"] = persona
        if params.get("tab") != selected:
            params["tab"] = selected
        return selected
