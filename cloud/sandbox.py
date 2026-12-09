"""Streamlit controls for a bounded deterministic strategy replay."""

from datetime import UTC, datetime
from time import monotonic

import streamlit as st

from cloud.strategy import BOT_BOOKS, performance
from cloud.twin import Twin
from src.wedge import market_view


@st.fragment(run_every=0.5)
def sandbox(tape):
    market_view.heading("Strategy replay", "Virtual clock · Shared paper execution")
    key = (tape["source"], tape["frames"][0]["ts"], len(tape["frames"]))
    saved = st.session_state.get("desk_twin")
    if saved is None or saved["key"] != key:
        twin = Twin(tape)
        twin.advance(0)
        saved = {
            "key": key,
            "base": twin,
            "branch": None,
            "until": None,
            "last": monotonic(),
        }
        st.session_state["desk_twin"] = saved
    twin = saved["base"]
    frames = tape["frames"]
    play, step, reset, rate = st.columns([1, 1, 1, 2], vertical_alignment="bottom")
    speed = rate.selectbox("Replay speed", ("1x", "10x", "Max speed"))
    if market_view.confirm_action(
        "reset_replay_sandbox",
        "Reset replay",
        confirm_label="Confirm reset",
        container=reset,
        width="stretch",
    ):
        del st.session_state["desk_twin"]
        st.rerun()
    if play.button("Pause" if saved["until"] is not None else "Play"):
        saved["until"] = (
            None if saved["until"] is not None else frames[twin.index]["ts"]
        )
        saved["last"] = monotonic()
    target = twin.index
    if step.button("Step", disabled=twin.index == len(frames) - 1):
        saved["until"] = None
        target += 1
    if saved["until"] is not None:
        now = monotonic()
        if speed == "Max speed":
            target = min(len(frames) - 1, twin.index + 30)
        else:
            saved["until"] += (now - saved["last"]) * (
                1000 if speed == "1x" else 10_000
            )
            while (
                target + 1 < len(frames) and frames[target + 1]["ts"] <= saved["until"]
            ):
                target += 1
        saved["last"] = now
        if target == len(frames) - 1:
            saved["until"] = None
    twin.advance(target)
    if saved["branch"]:
        saved["branch"].advance(target)
    stamp = datetime.fromtimestamp(frames[target]["ts"] / 1000, UTC)
    st.caption(f"Frame {target + 1} of {len(frames)} · {stamp:%H:%M:%S} UTC")
    st.progress((target + 1) / len(frames))
    left, right = st.columns([0.85, 1.8], gap="small")
    with left:
        with st.expander("Branch this frame", expanded=saved["branch"] is None):
            book = st.selectbox("Risk override book", BOT_BOOKS)
            max_order = st.number_input("Order notional cap · USD", 1, 1_000_000, 100)
            if st.button("Create branch", width="stretch"):
                saved["branch"] = twin.branch(target, book, {"order_usd": max_order})
                saved["branch_frame"] = target
    with right:
        market_view.heading("Strategy comparison")
        if branch := saved["branch"]:
            a, b = st.columns(2, gap="small")
            a.caption("Baseline")
            b.caption(f"Branch from frame {saved['branch_frame'] + 1}")
            a.dataframe(
                performance(twin.desk, twin.equity),
                hide_index=True,
                width="stretch",
                height=190,
            )
            b.dataframe(
                performance(branch.desk, branch.equity),
                hide_index=True,
                width="stretch",
                height=190,
            )
        else:
            st.dataframe(
                performance(twin.desk, twin.equity),
                hide_index=True,
                width="stretch",
                height=210,
            )
