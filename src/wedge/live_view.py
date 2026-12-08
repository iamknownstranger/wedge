"""Live venue comparison and paper order ticket."""

import csv
import json
import os
from datetime import UTC, datetime
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from html import escape
from io import StringIO
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

import streamlit as st

from .instruments import LIVE_INSTRUMENTS
from .presentation import latency_label, percent_label, symbol_label, venue_name


def get(url, path, data=None, *, request_key=None):
    headers = {"Content-Type": "application/json"} if data is not None else {}
    if token := os.environ.get("WEDGE_DESK_TOKEN"):
        headers["Authorization"] = f"Bearer {token}"
    if request_key is not None:
        headers["Idempotency-Key"] = request_key
    request = Request(
        url + path,
        data=json.dumps(data).encode() if data is not None else None,
        headers=headers,
    )
    try:
        with urlopen(request, timeout=4) as response:
            return json.load(response)
    except HTTPError as exc:
        raise ValueError(exc.read().decode()) from exc
    except (URLError, TimeoutError) as exc:
        raise ValueError("The live exchange worker is unavailable.") from exc


def display(value, decimals=2):
    return f"{float(value):,.{decimals}f}" if value is not None else "—"


POLICIES = {
    "All-in cost": "cost",
    "Lowest latency": "latency",
    "Lowest fee": "fee",
    "Most executable depth": "fill",
}


def preset_limit(price, step, buy):
    if price is None:
        return None
    rounding = ROUND_CEILING if buy else ROUND_FLOOR
    return float(max(step, Decimal(str(price)).quantize(step, rounding=rounding)))


def set_price(key, price):
    if price is not None:
        st.session_state[key] = price


def ticket(url, venues, symbol, *, books=("macro", "hedge", "relative"), parents=False):
    fresh = [v for v in venues if v["live"]]
    side = (
        st.segmented_control(
            "Side",
            ["Buy", "Sell"],
            default="Buy",
            key="ticket_side",
            label_visibility="collapsed",
        )
        or "Buy"
    )
    unit = symbol.split("-")[0]
    instrument = LIVE_INSTRUMENTS[symbol]
    places = instrument.price_places
    step = float(instrument.price_step)
    touch = (
        (
            min(v["ask"] for v in fresh)
            if side == "Buy"
            else max(v["bid"] for v in fresh)
        )
        if fresh
        else None
    )
    buy = side == "Buy"
    at_touch = preset_limit(touch, instrument.price_step, buy)
    price_key = f"{symbol}_{side}_limit"
    if st.session_state.get(price_key) is None:
        st.session_state[price_key] = at_touch
    review_key = f"review_{symbol}"
    saved = st.session_state.get(review_key)
    if saved and saved[0]["side"] != side.lower():
        st.session_state.pop(review_key)
    first, second = st.columns(2, gap="small")
    first.button(
        "Best ask" if buy else "Best bid",
        width="stretch",
        disabled=touch is None,
        key=f"touch_{symbol}_{side}",
        on_click=set_price,
        args=(price_key, at_touch),
    )
    sweep = touch * (1.001 if buy else 0.999) if touch is not None else None
    second.button(
        "+10 bps" if buy else "−10 bps",
        width="stretch",
        disabled=sweep is None,
        key=f"sweep_{symbol}_{side}",
        on_click=set_price,
        args=(price_key, preset_limit(sweep, instrument.price_step, buy)),
    )

    algo = (
        st.selectbox("Execution", ("Direct", "TWAP", "VWAP", "POV", "Iceberg"))
        if parents
        else "Direct"
    )
    tifs = {
        "Direct": ("IOC", "GTC", "FOK", "POST_ONLY") if parents else ("IOC", "GTC"),
        "Iceberg": ("GTC", "POST_ONLY"),
    }.get(algo, ("IOC",))
    with st.form(f"live_order_{symbol}_{side}", enter_to_submit=False, border=False):
        qty_col, price_col = st.columns(2, gap="small")
        qty = qty_col.number_input(
            f"Quantity · {unit}",
            min_value=0.00000001,
            max_value=100.0,
            value=instrument.default_quantity,
            step=0.001,
            format="%.8f",
        )
        limit = price_col.number_input(
            "Limit · USD",
            min_value=step,
            max_value=10_000_000.0,
            step=step,
            format=f"%.{places}f",
            key=price_key,
        )
        policy = st.selectbox("Routing policy", list(POLICIES))
        book_col, tif_col = st.columns(2, gap="small")
        book = book_col.selectbox("Book", books, format_func=str.title)
        tif = tif_col.selectbox(
            "Time in force",
            tifs,
            format_func=lambda value: "Post-only" if value == "POST_ONLY" else value,
        )
        schedule = {}
        if algo in {"TWAP", "VWAP", "POV"}:
            duration, interval = st.columns(2)
            schedule["duration"] = duration.number_input("Duration · s", 1, 3600, 60)
            schedule["interval"] = interval.number_input(
                "Slice interval · s", 1, 3600, 5
            )
        if algo == "POV":
            schedule["participation"] = str(
                st.number_input("Participation · %", 0.1, 100.0, 10.0) / 100
            )
        if algo == "Iceberg":
            schedule["display"] = str(
                st.number_input(
                    "Display size", min_value=0.00000001, value=0.001, format="%.8f"
                )
            )
        review = st.form_submit_button("Review route", width="stretch", type="primary")
    if review:
        st.session_state.pop(review_key, None)
        st.session_state.pop(f"receipt_{symbol}", None)
        if limit is None:
            st.error("Enter a limit price to review the route.")
        else:
            order = dict(
                symbol=symbol,
                book=book,
                side=side.lower(),
                quantity=f"{qty:.8f}",
                limit=f"{limit:.{places}f}",
                policy=POLICIES[policy],
                tif=tif,
                algo=algo,
                **schedule,
            )
            try:
                st.session_state[review_key] = (
                    order,
                    get(url, "/preview", order),
                    uuid4().hex,
                )
            except ValueError as exc:
                st.error(str(exc))

    saved = st.session_state.get(review_key)
    if saved:
        order, outcome, request_key = saved
        review_order(url, symbol, order, outcome, request_key, bool(fresh))
    receipt = st.session_state.get(f"receipt_{symbol}")
    if receipt:
        status = {
            "0": "Working",
            "1": "Partially filled",
            "2": "Filled",
            "4": "Canceled",
        }
        st.success(
            f"{status[receipt['status']]} · {display(receipt['filled'], 8)} {unit} filled · "
            f"{display(receipt['leaves'], 8)} working"
        )


def review_order(url, symbol, order, outcome, request_key, fresh):
    unit = symbol.split("-")[0]
    plan = outcome["route"]
    target = Decimal(order["quantity"])
    fillable = Decimal(plan["filled"])
    side = order["side"].title()
    places = LIVE_INSTRUMENTS[symbol].price_places
    price = display(order["limit"], places)
    st.html(
        '<div class="w-review">'
        f"<strong>{side} {display(target, 8)} {escape(unit)} · {order['tif']}</strong>"
        f"<span>{escape(order['book'].title())} book · {price} USD limit · "
        f"{display(fillable, 8)} {escape(unit)} fillable now</span></div>"
    )
    costs = [
        {
            "Route": ("Selected" if key == "selected" else venue_name(key)),
            f"Fillable · {unit}": float(result["filled"]),
            "USD/unit": float(result["all_in_per_unit"])
            if result["all_in_per_unit"]
            else None,
            "Fee · USD": float(result["fee"]),
        }
        for key, result in [("selected", plan), *outcome["venues"].items()]
    ]
    comparable = [
        Decimal(row["all_in_per_unit"])
        for row in outcome["venues"].values()
        if row["all_in_per_unit"] and Decimal(row["filled"]) == target
    ]
    if comparable and fillable == target and plan["all_in_per_unit"]:
        best = min(comparable) if side == "Buy" else max(comparable)
        delta = (
            (Decimal(plan["all_in_per_unit"]) - best)
            * (1 if side == "Buy" else -1)
            / best
            * 10_000
        )
        st.caption(f"{delta:+.2f} bps vs best single venue at this size")
    st.dataframe(
        costs,
        hide_index=True,
        width="stretch",
        height=min(250, 38 + 35 * len(costs)),
        column_config={
            f"Fillable · {unit}": st.column_config.NumberColumn(format="%.6f"),
            "USD/unit": st.column_config.NumberColumn(format=f"$%.{max(4, places)}f"),
            "Fee · USD": st.column_config.NumberColumn(format="$%.4f"),
        },
    )
    if plan.get("fills"):
        with st.expander("Planned venue fills"):
            st.dataframe(
                [
                    {
                        **{
                            key: value
                            for key, value in fill.items()
                            if key not in {"venue", "rtt_ms"}
                        },
                        "Venue": venue_name(fill["venue"]),
                        "WS RTT": latency_label(fill.get("rtt_ms")),
                    }
                    for fill in plan["fills"]
                ],
                hide_index=True,
                width="stretch",
            )
    if order["tif"] == "IOC" and not fillable:
        st.caption("No displayed liquidity at the reviewed limit.")
    elif order["tif"] == "GTC" and fillable < target:
        st.caption("Unfilled quantity will stay working.")
    st.button(
        "Submit reviewed paper order",
        type="primary",
        width="stretch",
        key=f"confirm_{symbol}",
        disabled=(
            order["tif"] == "IOC"
            and order.get("algo", "Direct") == "Direct"
            and (not fresh or not fillable)
        ),
        on_click=submit,
        args=(url, symbol, order, request_key),
    )
    if error := st.session_state.pop(f"submit_error_{symbol}", None):
        st.error(error)


def submit(url, symbol, order, request_key):
    try:
        receipt = get(url, "/orders", order, request_key=request_key)
    except ValueError as exc:
        st.session_state[f"submit_error_{symbol}"] = str(exc)
        return
    st.session_state[f"receipt_{symbol}"] = receipt
    st.session_state.pop(f"review_{symbol}", None)


def orders(url):
    try:
        activity = get(url, "/activity")
    except ValueError as exc:
        st.warning(str(exc))
        return
    working = activity["working"]
    transitions = {
        "0": "New",
        "4": "Canceled",
        "5": "Replaced",
        "F": "Trade",
        "8": "Rejected",
        "9": "Replace rejected",
        "A": "Child sent",
        "W": "Child resting",
        "D": "Child closed",
    }
    statuses = {
        "0": "Working",
        "1": "Partially filled",
        "2": "Filled",
        "4": "Canceled",
        "8": "Rejected",
    }
    st.subheader("Working orders")
    if working:
        st.dataframe(
            [
                {
                    "Order": order["order_id"][:8],
                    "Instrument": symbol_label(order["symbol"]),
                    "Book": order["book"],
                    "Side": order["side"].title(),
                    "Limit · USD": float(order["limit"]),
                    "Filled": float(order["filled"]),
                    "Fill progress": percent_label(
                        Decimal(order["filled"]) / Decimal(order["quantity"])
                    ),
                    "Leaves": float(order["leaves"]),
                }
                for order in working
            ],
            hide_index=True,
            width="stretch",
        )
        by_id = {order["order_id"]: order for order in working}
        chosen = st.selectbox(
            "Manage order",
            by_id,
            format_func=lambda key: (
                f"{symbol_label(by_id[key]['symbol'])} · {by_id[key]['side'].title()} · {key[:8]}"
            ),
        )
        order = by_id[chosen]
        places = LIVE_INSTRUMENTS[order["symbol"]].price_places
        with st.form(f"working_{chosen}"):
            quantity = st.number_input(
                "New total quantity", value=float(order["quantity"]), format="%.8f"
            )
            limit = st.number_input(
                "New limit (USD)", value=float(order["limit"]), format=f"%.{places}f"
            )
            replace_order = st.form_submit_button("Amend")
            cancel_order = st.form_submit_button("Cancel remaining quantity")
        if replace_order or cancel_order:
            action = "amend" if replace_order else "cancel"
            data = (
                {"quantity": f"{quantity:.8f}", "limit": f"{limit:.{places}f}"}
                if replace_order
                else {}
            )
            try:
                get(url, f"/orders/{chosen}/{action}", data)
            except ValueError as exc:
                st.error(str(exc))
            else:
                st.rerun(scope="app")
    else:
        st.caption("No working orders.")
    st.subheader("Execution blotter")
    source = activity["reports"]
    symbols = sorted({row["55"] for row in source})
    assets, event = st.columns(2, gap="small")
    symbol = assets.selectbox(
        "Instrument",
        ["All instruments", *symbols],
        format_func=symbol_label,
        key="blotter_symbol",
    )
    kind = event.selectbox(
        "Event", ["All events", *transitions.values()], key="blotter_event"
    )
    rows = [
        {
            "UTC time": datetime.fromtimestamp(row["event_ts"] / 1_000_000, UTC),
            "Order": row["37"],
            "Book": row["1"],
            "Instrument": symbol_label(row["55"]),
            "Event": transitions.get(row["150"], row["150"]),
            "Child": row.get("child_id") or "",
            "Liquidity": row.get("liquidity") or "",
            "Reason": row.get("reason") or "",
            "Status": statuses.get(row["39"], row["39"]),
            "Venue": venue_name(row["30"]) if row["30"] else None,
            "Last fill": float(row["32"]),
            "Cumulative fill": float(row["14"]),
            "Working": float(row["151"]),
            "Price": float(row["31"]) if row["31"] else None,
            "Fee (USD)": float(row["fee"]),
            "Policy": row["policy"],
            "WS RTT": latency_label(row.get("ws_rtt_ms")),
            "Time in force": row.get("tif", "GTC" if row["59"] == "1" else "IOC"),
        }
        for row in source
        if (symbol == "All instruments" or row["55"] == symbol)
        and (kind == "All events" or transitions.get(row["150"]) == kind)
    ]
    if not rows:
        st.caption("No execution reports match these filters.")
        return
    csv_data = StringIO()
    writer = csv.DictWriter(csv_data, list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    st.download_button(
        "Export execution reports",
        csv_data.getvalue(),
        "wedge-executions.csv",
        "text/csv",
    )
    st.dataframe(
        rows,
        hide_index=True,
        width="stretch",
        height=340,
        column_order=[
            "UTC time",
            "Instrument",
            "Event",
            "Venue",
            "Last fill",
            "Price",
            "Fee (USD)",
            "Status",
            "Book",
            "Order",
            "Child",
            "Liquidity",
            "Reason",
        ],
        column_config={
            "UTC time": st.column_config.DatetimeColumn(
                format="HH:mm:ss", timezone="UTC"
            ),
            "Order": st.column_config.TextColumn(width="small"),
        },
    )


def pipeline(url):
    try:
        data = get(url, "/pipeline")
    except ValueError as exc:
        st.warning(str(exc))
        return
    incoming, acknowledged, executions = st.columns(3)
    incoming.metric(
        "Venue books received", f"{sum(data['received_by_venue'].values()):,}"
    )
    acknowledged.metric(
        "Venue books acknowledged by Kafka", f"{data['venue_books_acked']:,}"
    )
    executions.metric(
        "Committed execution reports", f"{data['execution_reports_committed']:,}"
    )
    st.dataframe(
        [
            {"Venue": venue_name(key), "Books received": count}
            for key, count in data["received_by_venue"].items()
        ],
        hide_index=True,
    )
    if data["last_watermark_us"] is not None:
        stamp = datetime.fromtimestamp(data["last_watermark_us"] / 1_000_000, UTC)
        st.caption(
            f"Most recent mark watermark acknowledged by Kafka · {stamp:%H:%M:%S.%f} UTC"
        )
    if data.get("consumer_lag"):
        st.subheader("Kafka consumer lag")
        st.dataframe(data["consumer_lag"], hide_index=True, width="stretch")
    if data["execution_paused"]:
        st.warning("Paper order publication paused.")
