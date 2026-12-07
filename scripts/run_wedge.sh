#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

wedge_live=false
if [[ "${1:-}" == "--live" ]]; then
    wedge_live=true
    shift
fi

if "$wedge_live"; then
    export WEDGE_PG="${WEDGE_PG:-127.0.0.1:5447}"
    export WEDGE_FLIGHT="${WEDGE_FLIGHT:-127.0.0.1:50057}"
    export WEDGE_MCP="${WEDGE_MCP:-127.0.0.1:8017}"
else
    export WEDGE_PG="${WEDGE_PG:-127.0.0.1:5444}"
    export WEDGE_FLIGHT="${WEDGE_FLIGHT:-127.0.0.1:50054}"
    export WEDGE_MCP="${WEDGE_MCP:-127.0.0.1:8014}"
fi
export WEDGE_RUN="${WEDGE_RUN:-run_$(date -u +%Y%m%d_%H%M%S)}"
export WEDGE_STATE="${WEDGE_STATE:-.wedge}"
export IGLOO_ADMIN_USER="${IGLOO_ADMIN_USER:-igloo}"
export IGLOO_ADMIN_PASSWORD="${IGLOO_ADMIN_PASSWORD:-$(openssl rand -hex 24)}"
export IGLOO_MCP_HTTP_TOKEN="${IGLOO_MCP_HTTP_TOKEN:-$(openssl rand -hex 24)}"
export WEDGE_PG_DSN="${WEDGE_PG_DSN:-postgresql://${IGLOO_ADMIN_USER}@${WEDGE_PG}/postgres?sslmode=disable}"
export WEDGE_FLIGHT_URI="${WEDGE_FLIGHT_URI:-flightsql://${WEDGE_FLIGHT}?transport=tcp}"
export WEDGE_MCP_URL="${WEDGE_MCP_URL:-http://${WEDGE_MCP}/mcp}"

wedge_python="${WEDGE_PYTHON:-.venv/bin/python}"
wedge_engine="${WEDGE_ENGINE:-${CARGO_TARGET_DIR:-engine/target}/debug/wedge-engine}"
if [[ -z "${WEDGE_ENGINE:-}" ]]; then
    cargo build --locked --manifest-path engine/Cargo.toml
fi

for address in "$WEDGE_PG" "$WEDGE_FLIGHT" "$WEDGE_MCP"; do
    if nc -z "${address%:*}" "${address##*:}" 2>/dev/null; then
        printf 'Wedge listener already in use at %s\n' "$address" >&2
        exit 1
    fi
done

"$wedge_python" -m src.wedge.benchmark prepare
"$wedge_engine" &
engine_pid=$!
worker_pid=
cleanup() {
    kill "$engine_pid" 2>/dev/null || true
    if [[ -n "$worker_pid" ]]; then
        kill "$worker_pid" 2>/dev/null || true
        wait "$worker_pid" 2>/dev/null || true
    fi
    wait "$engine_pid" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

ready=false
for attempt in {1..300}; do
    if ! kill -0 "$engine_pid" 2>/dev/null; then
        wait "$engine_pid"
        exit 1
    fi
    if nc -z "${WEDGE_PG%:*}" "${WEDGE_PG##*:}" 2>/dev/null &&
        nc -z "${WEDGE_FLIGHT%:*}" "${WEDGE_FLIGHT##*:}" 2>/dev/null &&
        nc -z "${WEDGE_MCP%:*}" "${WEDGE_MCP##*:}" 2>/dev/null; then
        ready=true
        break
    fi
    sleep .1
done
if ! "$ready"; then
    printf 'Wedge query services did not start within 30 seconds.\n' >&2
    exit 1
fi

if "$wedge_live"; then
    "$wedge_python" -m src.wedge.live "$@" --run "$WEDGE_RUN" &
else
    PGPASSWORD="$IGLOO_ADMIN_PASSWORD" "$wedge_python" -m src.wedge.benchmark run "$@" --run "$WEDGE_RUN" &
fi
worker_pid=$!
while kill -0 "$engine_pid" 2>/dev/null && kill -0 "$worker_pid" 2>/dev/null; do
    sleep .25
done
if ! kill -0 "$engine_pid" 2>/dev/null; then
    wait "$engine_pid"
    exit 1
fi
wait "$worker_pid"
worker_pid=
if ! "$wedge_live"; then
    printf 'Wedge run %s completed. Press Ctrl-C to stop the query services.\n' "$WEDGE_RUN"
    wait "$engine_pid"
fi
