"""Allowlisted, read-only IglooDB MCP queries for the native desk."""

import json
from decimal import Decimal
from urllib.request import Request, urlopen

# Only application-defined statements reach igloo_query.
QUERIES = {
    "positions": (
        "SELECT book_id, symbol, CAST(realized_pnl AS VARCHAR) AS realized, "
        "CAST(unrealized_pnl AS VARCHAR) AS unrealized, "
        "CAST(net_exposure AS VARCHAR) AS net "
        "FROM live_positions {scope} ORDER BY book_id, symbol"
    ),
    "rollups": (
        "SELECT pm_id, book_id, CAST(net_exposure AS VARCHAR) AS net, "
        "CAST(gross_exposure AS VARCHAR) AS gross, CAST(drawdown AS VARCHAR) AS drawdown "
        "FROM book_pnl_rollup WHERE level = 0 {scope} ORDER BY pm_id, book_id"
    ),
    "breaches": (
        "SELECT limit_id, metric, book_id, pm_id, CAST(observed AS VARCHAR) AS observed, "
        "CAST(threshold AS VARCHAR) AS threshold FROM limit_breaches {scope}"
    ),
}


def igloo_read(url, token, view, books=None):
    if not token:
        raise ValueError("The read-only MCP token is not configured.")
    filter_sql = ""
    if books is not None:
        # Books come from authenticated server-side grants, themselves checked
        # against Wedge's reference configuration. Escape SQL literals as defense in depth.
        if not books:
            return []
        names = ", ".join("'" + book.replace("'", "''") + "'" for book in sorted(books))
        join = "AND" if view == "rollups" else "WHERE"
        filter_sql = f"{join} book_id IN ({names})"
    sql = QUERIES[view].format(scope=filter_sql)
    body = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "igloo_query", "arguments": {"sql": sql, "max_rows": 200}},
    }
    request = Request(
        url,
        data=json.dumps(body).encode(),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": "2025-11-25",
        },
    )
    with urlopen(request, timeout=4) as response:
        result = json.loads(response.read(1_048_576))["result"]
    if result.get("isError"):
        raise ValueError("IglooDB declined the read-only query.")
    content = result.get("structuredContent") or json.loads(
        result["content"][0]["text"]
    )
    rows = content["rows"]
    if rows and isinstance(rows[0], list):
        fields = content.get("columns")
        columns = [
            field["name"] if isinstance(field, dict) else field for field in fields
        ]
        return [dict(zip(columns, row, strict=True)) for row in rows]
    return rows


def exact_stress(positions, symbol, fraction):
    pnl = gross = Decimal(0)
    incomplete = 0
    for row in positions:
        if row["net"] is None:
            incomplete += 1
            continue
        current = Decimal(row["net"])
        shock = fraction if symbol in {"All", row["symbol"]} else Decimal(0)
        pnl += current * shock
        gross += abs(current * (1 + shock))
    return pnl, gross, incomplete
