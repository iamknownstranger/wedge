"""Run the Wedge intraday tape and verify the published financial views."""

import argparse
import json
import os
import re
from dataclasses import asdict
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from statistics import quantiles
from time import perf_counter, sleep, time_ns
from urllib.request import Request, urlopen

import polars as pl
import psycopg
import pyarrow as pa
from adbc_driver_flightsql import dbapi
from psycopg import sql

from .analytics import SignalWindow, close_session
from .feeds import REFERENCE_DDL, Feed, publish_reference
from .router import Router
from .scenario import BOOKS, SYMBOLS, depth, expected_positions, orders

POSITION_COLUMNS = "book_id, symbol, net_qty, realized_pnl, unrealized_pnl, mark_price"
POSITION_SQL = f"SELECT {POSITION_COLUMNS} FROM live_positions ORDER BY book_id, symbol"
# IglooDB's current PG encoder lacks native Decimal128. Text casts preserve all digits.
PG_POSITION_SQL = """
SELECT book_id, symbol, CAST(net_qty AS VARCHAR), CAST(realized_pnl AS VARCHAR),
       CAST(unrealized_pnl AS VARCHAR), CAST(mark_price AS VARCHAR)
FROM live_positions ORDER BY book_id, symbol
"""
PG_RISK_SQL = """
SELECT CAST(level AS INTEGER) AS risk_level, book_id, pm_id, CAST(gross_exposure AS VARCHAR), CAST(net_exposure AS VARCHAR)
FROM book_pnl_rollup ORDER BY level, desk, strategy, pm_id, book_id
"""


def pg_positions(rows: list) -> list:
    return [
        (book, symbol, *(None if value is None else Decimal(value) for value in values))
        for book, symbol, *values in rows
    ]


RISK_SQL = (
    "SELECT * FROM book_pnl_rollup ORDER BY level, desk, strategy, pm_id, book_id"
)


def now_us() -> int:
    return time_ns() // 1000


def reference_setup(conn, run: str) -> dict:
    namespace = sql.Identifier("wedge_" + run)
    with conn.transaction():
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(namespace))
        conn.execute(sql.SQL("SET search_path TO {}").format(namespace))
        conn.execute(REFERENCE_DDL)
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO book(book_id, pm_id, strategy, desk) VALUES (%s, %s, %s, %s)",
                BOOKS,
            )
            cur.executemany(
                "INSERT INTO security_master VALUES (%s, %s, %s)",
                [(symbol, "USD", Decimal("0.01")) for symbol in SYMBOLS],
            )
    return {
        symbol: (ccy, tick)
        for symbol, ccy, tick in conn.execute(
            "SELECT symbol, quote_ccy, tick_size FROM security_master"
        )
    }


def wait_for(conn, statement: str, predicate) -> list:
    deadline = perf_counter() + 45
    while True:
        rows = conn.execute(statement).fetchall()
        if predicate(rows):
            return rows
        if perf_counter() >= deadline:
            raise TimeoutError(f"IglooDB did not converge for {statement}: {rows}")
        sleep(0.002)


def percentile(samples: list[float]) -> dict:
    points = (
        quantiles(samples, n=100, method="inclusive")
        if len(samples) > 1
        else samples * 99
    )
    return {f"p{p}": round(points[p - 1], 2) for p in (50, 95, 99)}


def mcp_risk(url: str) -> int:
    token = os.environ["IGLOO_MCP_HTTP_TOKEN"]
    request = Request(
        url,
        data=json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "igloo_query",
                    "arguments": {
                        "sql": "SELECT count(*) AS n FROM book_pnl_rollup",
                        "max_rows": 1,
                    },
                },
            }
        ).encode(),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": "2025-11-25",
        },
    )
    with urlopen(request, timeout=10) as response:
        answer = json.load(response)
    result = answer["result"]
    if result.get("isError"):
        raise RuntimeError(result)
    content = result.get("structuredContent")
    if content is None:
        content = json.loads(result["content"][0]["text"])
    return (
        int(content["rows"][0][0])
        if isinstance(content["rows"][0], list)
        else int(content["rows"][0]["n"])
    )


def _market(round_no: int, count: int, end_ts: int, securities: dict) -> tuple:
    ticks, samples, final_marks = [], [], {}
    for seq in range(count):
        ts = end_ts - count + seq + 1
        for index, (symbol, (_, tick)) in enumerate(securities.items()):
            baseline = Decimal(48_000 if symbol == "BTC-USD" else 2_600)
            mid = baseline + (2 * round_no + seq % 11) * tick
            samples.append(
                {
                    "symbol": symbol,
                    "event_ts": ts,
                    "mid": float(mid),
                    "trade_px": float(mid + tick * (seq % 3 - 1)),
                    "trade_size": float(1 + (seq + index) % 5),
                }
            )
            ticks.append(
                {
                    "symbol": symbol,
                    "bid": mid - tick,
                    "ask": mid + tick,
                    "mid": mid,
                    "event_ts": ts,
                    "ingest_ts": end_ts,
                }
            )
            final_marks[symbol] = mid
    return ticks, samples, final_marks


def write_json(path: Path, value) -> None:
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2, default=str) + "\n")
    temporary.replace(path)


def execute(args, feed: Feed) -> dict:
    root = args.state / args.run
    root.mkdir(parents=True, exist_ok=True)
    router = Router()
    marks, fills, latencies = {}, [], []
    window = SignalWindow()
    signal_rows = 0
    publication = os.getenv("WEDGE_PUBLISH_MODE", "durable")
    metric = (
        "visible_mark_to_pg_ms"
        if publication == "optimistic"
        else "checkpointed_mark_to_pg_ms"
    )
    end_ts = 0
    counts = {
        "ticks": 0,
        "finance_marks": 0,
        "l2_levels": 0,
        "reports": 0,
        "fills": 0,
        "reference_changes": 0,
    }
    by_venue: dict[str, int] = {}
    with (
        psycopg.connect(args.reference, autocommit=True) as reference,
        psycopg.connect(args.pg, autocommit=True, prepare_threshold=None) as pg,
        (root / "order_flow.jsonl").open("x", buffering=1) as audit,
        dbapi.connect(args.flight, autocommit=True) as flight,
    ):
        securities = reference_setup(reference, args.run)
        counts["reference_changes"] += publish_reference(reference, feed)
        started = perf_counter()
        for round_no in range(args.rounds):
            if round_no == 1:
                reference.execute(
                    "UPDATE book SET pm_id = 'pm-park' WHERE book_id = 'hedge'"
                )
            counts["reference_changes"] += publish_reference(reference, feed)
            end_ts = max(now_us(), end_ts + args.batch)
            tick_batch, samples, marks = _market(
                round_no, args.batch, end_ts, securities
            )
            depth_rows = []
            for symbol, mark in marks.items():
                quotes = depth(mark, securities[symbol][1])
                router.update(symbol, quotes)
                depth_rows.extend(
                    {"symbol": symbol, "event_ts": end_ts, **asdict(quote)}
                    for quote in quotes
                )
            reports = orders(router, round_no, marks, end_ts)
            report_rows, fill_rows = [], []
            for report in reports:
                order = report.order
                quote = report.quote
                report_rows.append(
                    {
                        "35": "8",
                        "11": order.cl_ord_id,
                        "37": order.order_id,
                        "17": report.exec_id,
                        "41": report.orig_cl_ord_id,
                        "150": report.exec_type,
                        "39": order.status,
                        "55": order.symbol,
                        "54": 1 if order.side == 1 else 2,
                        "1": order.book,
                        "38": order.quantity,
                        "44": order.limit,
                        "14": order.filled,
                        "151": order.leaves,
                        "32": report.last_qty,
                        "31": quote.price if quote else None,
                        "30": quote.venue if quote else None,
                        "fee": report.fee,
                        "policy": order.route.value,
                        "event_ts": end_ts,
                    }
                )
                if quote is not None:
                    fills.append(report)
                    by_venue[quote.venue] = by_venue.get(quote.venue, 0) + 1
                    fill_rows.append(
                        {
                            "trade_id": report.exec_id,
                            "book_id": order.book,
                            "symbol": order.symbol,
                            "side": order.side,
                            "qty": report.last_qty,
                            "price": report.accounting_price,
                            "ccy": securities[order.symbol][0],
                            "event_ts": end_ts,
                            "ingest_ts": end_ts,
                            "weight": 1,
                        }
                    )
            feed.raw("venue_depth", depth_rows)
            feed.raw("execution_reports", report_rows)
            feed.arrow("fills", fill_rows)
            counts["reports"] += len(reports)
            counts["fills"] += len(fill_rows)
            counts["l2_levels"] += len(depth_rows)
            counts["ticks"] += len(tick_batch)
            for row in report_rows:
                audit.write(json.dumps(row, default=str) + "\n")
            # The timed path starts immediately before the mark is serialized to Kafka.
            # Time until the current mark becomes visible on a reused PG connection.
            probe = perf_counter()
            if args.conflate_marks:
                feed.arrow("l1_tape", tick_batch)
                closing_marks = tick_batch[-len(marks) :]
            else:
                closing_marks = tick_batch
            feed.arrow("market_ticks", closing_marks)
            counts["finance_marks"] += len(closing_marks)
            feed.watermark(end_ts)
            feed.flush()
            wait_for(
                pg,
                PG_POSITION_SQL,
                lambda rows: (
                    bool(rows)
                    and all(
                        row[-1] is not None and Decimal(row[-1]) == marks[row[1]]
                        for row in rows
                    )
                ),
            )
            latencies.append((perf_counter() - probe) * 1000)
            frame = window.update(pa.RecordBatch.from_pylist(samples))
            with flight.cursor() as ingest:
                mode = "append" if signal_rows else "create"
                ingest.adbc_ingest("market_signals", frame.to_arrow(), mode=mode)
            signal_rows += len(frame)
            write_json(root / "market.json", depth_rows)
            write_json(
                root / "progress.json",
                {
                    "counts": counts,
                    "venue_fill_counts": by_venue,
                    metric: percentile(latencies),
                    "tick_rows_per_second": round(
                        counts["ticks"] / (perf_counter() - started), 1
                    ),
                },
            )

        expected = expected_positions(fills, marks)
        actual = pg_positions(
            wait_for(
                pg,
                PG_POSITION_SQL,
                lambda rows: (
                    {
                        (book, symbol): (qty, realized, unrealized)
                        for book, symbol, qty, realized, unrealized, _ in pg_positions(
                            rows
                        )
                    }
                    == expected
                ),
            )
        )
        elapsed = perf_counter() - started
        pg_rollups = wait_for(
            pg,
            PG_RISK_SQL,
            lambda rows: any(row[:3] == (0, "hedge", "pm-park") for row in rows),
        )
        pg_select_ms = []
        for _ in range(60):
            query_start = perf_counter()
            pg.execute(PG_RISK_SQL).fetchall()
            pg_select_ms.append((perf_counter() - query_start) * 1000)
    if len(actual) != len(expected):
        raise RuntimeError("Duplicate positions in PG wire")
    desk = next(row for row in pg_rollups if row[0] == 3)
    notionals = [value[0] * marks[key[1]] for key, value in expected.items()]
    if tuple(map(Decimal, desk[3:5])) != (sum(map(abs, notionals)), sum(notionals)):
        raise RuntimeError(f"Unexpected desk gross/net exposure {desk[3:5]}")

    with dbapi.connect(args.flight, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(RISK_SQL)
        rollups = cur.fetch_arrow_table()
        flight_select_ms = []
        for _ in range(60):
            query_start = perf_counter()
            cur.execute(RISK_SQL)
            cur.fetch_arrow_table()
            flight_select_ms.append((perf_counter() - query_start) * 1000)
    view = pl.read_database_uri(POSITION_SQL, args.flight, engine="adbc")
    if view.rows() != actual:
        raise RuntimeError("Positions differ between Flight SQL and PG wire")
    if (
        pl.read_database_uri(
            "SELECT count(*) AS n FROM market_signals", args.flight, engine="adbc"
        ).item()
        != signal_rows
    ):
        raise RuntimeError("Incomplete market signal publication")
    if len(pg_rollups) != len(rollups):
        raise RuntimeError("Risk view count differs across PG wire, Flight SQL and MCP")
    mcp_count_ms = []
    for _ in range(60):
        query_start = perf_counter()
        count = mcp_risk(args.mcp)
        mcp_count_ms.append((perf_counter() - query_start) * 1000)
        if count != len(rollups):
            raise RuntimeError("MCP risk view count differs from Flight SQL")
    session = datetime.fromtimestamp(end_ts / 1_000_000, tz=UTC).date()
    snapshot_id = close_session(root / "iceberg", args.run, session, rollups)
    result = {
        "run": args.run,
        "session_utc": str(session),
        "counts": counts,
        "venue_fill_counts": by_venue,
        "conflate_marks": args.conflate_marks,
        "publication_mode": publication,
        "position_rows": len(actual),
        "rollup_rows": len(rollups),
        "market_signal_rows": signal_rows,
        metric: percentile(latencies),
        "latency_samples": len(latencies),
        "warm_pg_risk_select_ms": percentile(pg_select_ms),
        "warm_flight_risk_select_ms": percentile(flight_select_ms),
        "mcp_risk_count_ms": percentile(mcp_count_ms),
        "sub_50ms_p99": percentile(latencies)["p99"] < 50,
        "tick_rows_per_second": round(counts["ticks"] / elapsed, 1),
        "scenario_seconds": round(elapsed, 3),
        "iceberg_snapshot_id": str(snapshot_id),
    }
    write_json(root / "benchmark.json", result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("prepare", "run"))
    parser.add_argument("--run", default=os.environ.get("WEDGE_RUN"))
    parser.add_argument(
        "--broker", default=os.environ.get("WEDGE_BROKER", "127.0.0.1:9092")
    )
    parser.add_argument(
        "--reference",
        default=os.environ.get(
            "WEDGE_REFERENCE", "postgresql://localhost:5544/postgres"
        ),
    )
    parser.add_argument(
        "--pg",
        default=os.environ.get(
            "WEDGE_PG_DSN", "postgresql://igloo@localhost:5444/postgres?sslmode=disable"
        ),
    )
    parser.add_argument(
        "--flight",
        default=os.environ.get(
            "WEDGE_FLIGHT_URI", "flightsql://127.0.0.1:50054?transport=tcp"
        ),
    )
    parser.add_argument(
        "--mcp", default=os.environ.get("WEDGE_MCP_URL", "http://127.0.0.1:8014/mcp")
    )
    parser.add_argument(
        "--state", type=Path, default=Path(os.environ.get("WEDGE_STATE", ".wedge"))
    )
    parser.add_argument("--rounds", type=int, default=30)
    parser.add_argument(
        "--batch", type=int, default=128, help="L1 marks per instrument per round"
    )
    parser.add_argument(
        "--conflate-marks",
        action="store_true",
        help="Keep full L1 tape in Kafka and use each round's closing mark per symbol for risk",
    )
    args = parser.parse_args()
    if not args.run or not re.fullmatch("[a-z0-9_]{1,40}", args.run):
        parser.error("--run must contain 1–40 lowercase letters, digits or underscores")
    if args.rounds < 2 or not 1 <= args.batch <= 5000:
        parser.error("--rounds must be at least 2 and --batch between 1 and 5000")
    feed = Feed(args.broker, args.run, create=args.mode == "prepare")
    if args.mode == "run":
        print(json.dumps(execute(args, feed), indent=2))


if __name__ == "__main__":
    main()
