# Wedge

Wedge is a multi-venue paper trade routing and execution platform with real-time multi-book P&L and risk. Live mode compares Kraken, Coinbase, Bitstamp, Bitfinex, and Gemini spot order books for ten instruments against USD, including BTC, ETH, SOL, XRP, DOGE, LTC, ADA, LINK, AVAX, and BCH. The benchmark mode replays a deterministic desk scenario across three simulated venues and verifies the financial results.

The Wedge DBSP finance workload lives in `engine/`. The live venue feeds, paper router, reference feed, and dashboard live in `src/`. The Rust manifest pins the [IglooDB revision that extracted the generic Tundra workload API](https://github.com/igloodb/igloodb/commit/daff2afff77ac01d6a945c8c734f466be3c380d3). Cargo fetches it directly, including SlateDB checkpointing and the IglooDB query interfaces. Tundra runs the finance workload and IglooDB registers and serves its published risk tables.

## Live architecture

```mermaid
flowchart TD
    Kraken["Kraken public WebSocket"] --> Books["Normalize L2 books<br/>Quotes, depth, freshness and latency"]
    Coinbase["Coinbase public WebSocket"] --> Books
    Other["Bitstamp, Bitfinex and Gemini public WebSockets"] --> Books
    Books -->|"venue_books"| Kafka["Redpanda / Kafka"]
    Books -->|"Current eligible depth"| Router["Paper order management and routing<br/>IOC, GTC, amend and cancel"]
    Books -->|"Venue comparison and route previews"| UI["Wedge dashboard"]
    UI -->|"Paper order"| Router
    Books -->|"Consolidated marks and watermarks"| Kafka
    Router -->|"Atomic transaction of fills and reports"| Kafka
    PG["PostgreSQL reference data<br/>Security master and book hierarchy"] -->|"Startup outbox publication"| Kafka
    Kafka -->|"Marks, fills and book hierarchy"| Tundra["Tundra / DBSP<br/>P&L and net and gross exposure"]
    Tundra -->|"Checkpoint data and Kafka offsets"| Slate["SlateDB"]
    Tundra -->|"Publish durable risk views"| Igloo["IglooDB<br/>PG wire, Flight SQL and MCP"]
    Igloo -->|"Positions and portfolio risk"| UI
```

IOC walks usable depth up to the limit and cancels the remainder. GTC keeps the remaining quantity working and reevaluates it against fresh public books. The desk supports amendments and cancellation of working quantity. It publishes fill data and FIX-style execution reports in one Kafka transaction and rebuilds working orders from retained committed execution reports after a restart.

## Benchmark architecture

```mermaid
flowchart LR
  L2["Synthetic L1/L2 and venue liquidity"] --> ROUTER["Router and FIX-style execution reports"]
  ROUTER --> K["Redpanda / Kafka"]
  L2 --> K
  PG["PostgreSQL security master and book hierarchy"] --> CDC["Committed reference-change outbox"]
  CDC --> K
  K --> T["Tundra / DBSP and SlateDB checkpoints"]
  T --> V["IglooDB live tables"]
  L2 --> A["Arrow and Polars 60s VWAP / volatility"]
  A --> V
  V --> SQL["PG wire / Flight SQL ADBC / MCP"]
  SQL --> UI["Wedge dashboard and accounting checks"]
  SQL --> EOD["Iceberg UTC session close"]
```

## Streamlit Community Cloud

Deploy repository `iamknownstranger/wedge`, branch `main`, and entrypoint `cloud/app.py`. The cloud app uses `cloud/requirements.txt` and is tested on Python 3.12 and 3.14. An existing Community Cloud deployment tracking that branch and entrypoint can pick up new commits. [Community Cloud deployment guide](https://docs.streamlit.io/deploy/streamlit-community-cloud/deploy-your-app/deploy)

**Trade** opens by default. Select perpetual futures or spot to trade paper orders against public order books. The hosted spot desk uses Kraken and Bitstamp WebSockets and bounded Coinbase HTTPS snapshots for BTC, ETH, SOL, XRP, DOGE, and LINK. Spot and perpetual positions and books are separate. The visible workspace refreshes every two seconds.

| Venues | Market data | Latency shown |
| --- | --- | --- |
| Hyperliquid, dYdX, Lighter, Extended | L2 WebSocket streams | WebSocket ping-to-pong RTT |
| Paradex, Aevo | L2 HTTPS snapshots, staggered at one request per second per venue | HTTPS request time |

One shared feed worker per app process serves all sessions. The full roster opens up to nine sockets and two single-request HTTPS polling loops. Each displayed book keeps ten levels per side, incremental books have a hard level cap, and charts send the latest five minutes. The worker disconnects after two minutes without a viewer requesting snapshots. The optional `WEDGE_CLOUD_VENUES` setting accepts a comma-separated subset of `hyperliquid,dydx,lighter,extended,paradex,aevo`.

### Desk workspaces

| Persona | Workspace |
| --- | --- |
| Trader / PM | Markets, parent and child executions, route preview, book P&L, and venue inventory. |
| Quant / Strategy | The reference bot floor, transaction costs and markouts, and a strategy replay sandbox. |
| Risk Manager | Firm, desk, PM, book and strategy rollups, utilization, stress tests, risk events and kill controls. |
| Desk Ops / SRE | Venue health, RTT, reported sequence gaps, and simulated venue outages. The native workspace also exposes Kafka and checkpoint lag. |

Community Cloud shares one bounded market-data worker per market type and process, started on demand and stopped after inactivity, and keeps one bounded paper desk per market type and session. Switching personas does not create a new book or feed worker. The full Kafka, Tundra and IglooDB pipeline runs on the native backend.

The bot floor starts enabled. `stat_arb` trades cross-venue discrepancies that clear modeled taker fees. Two-leg fills are independent and can leave inventory. `mm_passive` refreshes post-only quotes with inventory skew. `exec_rebal` sends scheduled TWAP parents. Pause individual bots in the hosted Quant workspace or set `WEDGE_BOT_FLOOR=off` to disable boot activity.

The strategy sandbox runs or steps a sampled L2 tape at 1×, 10×, or maximum speed. A branch reconstructs the same prefix, applies a book-notional override, and compares transaction costs, P&L and unannualized sample Sharpe. Live and replay use the same paper OMS, gateway and routing logic. The bundled tape lacks intra-frame events, and branches remain in memory.

### Paper OMS, risk and smart execution

The live Streamlit terminal runs the paper order flow through the OMS, pre-trade risk gateway, venue child scheduler, and fee-inclusive position ledger. In **Trade**, choose an execution algorithm and submit the parent order. **Review route** estimates executable depth and costs from the current books. **Orders** shows the parent blotter, child venue and queue, and execution reports. **Portfolio** reflects fills, average-cost P&L, and book exposures.

| Ticket selection | Paper execution |
| --- | --- |
| Direct · IOC | Slices eligible depth across fresh venues using all-in cost, measured RTT, taker fee, or executable depth. Each child fills from its venue's book at arrival and cancels its residual. |
| Direct · FOK | Checks all assigned venue quantities together at the last child's modeled arrival. If any venue lacks its assigned quantity, the parent cancels without a fill. This models coordinated paper execution across venues. |
| Direct · GTC or Post-only | Works a limit order. A post-only child rejects if its limit crosses at arrival. Working children join behind estimated displayed depth and earlier paper orders. |
| TWAP, VWAP, POV | Sends IOC clips over a configured window. TWAP uses even cumulative targets. VWAP builds a Polars profile from the trailing 60 seconds of observed trade volume. POV caps cumulative fills at the configured share of volume observed after submission. |
| Iceberg | Shows one clip at a time. Each replenishment gets a new venue child and queue position. |

The gateway applies the global, PM, and book limits before routing and rechecks working risk against current marks. It reserves each side of outstanding orders independently, so opposing open orders cannot conceal projected exposure. Defaults at each scope are a 500 bps price collar, $250,000 single-order notional, $1 million net exposure, $2 million gross exposure, 30 new orders or amendments per minute, and 20 working parents. In **Orders → Pre-trade risk and kill switches**, **Reduce only** and **Halted** immediately cancel all working parents and children in scope. Reduce only allows orders that close held positions up to the unreserved position size. The most restrictive mode applies.

The public perpetual desk evaluates a child against current L2 after half of its venue's measured WebSocket RTT, plus optional jitter. A background scheduler runs while the viewer is active. Passive children use deduplicated Hyperliquid and dYdX trade prints where available, and infer queue progress from visible depletion on L2-only venues. The simulator keeps a bounded ledger in each browser session and uses modeled maker fees, rebates, and taker tiers. Funding, margin, liquidation, and durable OMS recovery are outside this simulator. The native Kafka/Tundra/IglooDB path keeps its own durable execution journal and risk pipeline. [Hyperliquid trade subscription](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) · [dYdX trade subscription](https://docs.dydx.xyz/interaction/data/feeds)

Set the following through environment variables or Streamlit secrets. Omitted scopes and fields retain their defaults.

| Setting | Example |
| --- | --- |
| `WEDGE_RISK_LIMITS` | `{"macro":{"order_usd":75000,"collar_bps":200},"pm-stone":{"gross_usd":400000}}` |
| `WEDGE_FEE_SCHEDULES` | `{"hyperliquid":{"maker_bps":"-0.5","taker_tiers":[[0,"4.5"],[100000,"3.5"]]}}` |
| `WEDGE_PAPER_FALLBACK_RTT_MS` | `50` |
| `WEDGE_PAPER_JITTER_MS` | `0` |

Fee tiers use cumulative simulated USD notional per session and venue. Lowest-latency routing requires a live measured RTT. Other routing policies use the configured fallback for venues without one.

### Optional authorized spot books

Set `WEDGE_MARKET_EXPORT_TOKEN` on the live Wedge worker to a random secret of at least 32 characters and set `WEDGE_MARKET_EXPORT_VENUES` to a space-separated allowlist of venues you have permission to display. This activates the bearer-authenticated `GET /market-snapshot` endpoint with up to ten displayed levels per side. Keep the worker on loopback and expose only that exact GET path through an HTTPS reverse proxy. Forward the authorization header and set the upstream Host to `127.0.0.1`.

In Community Cloud app settings, set `WEDGE_LIVE_BOOK_URL` to the HTTPS endpoint and `WEDGE_LIVE_BOOK_TOKEN` to the same secret. This enables a separate Spot desk covering the worker's configured venues. With Kraken, Coinbase, and Bitstamp in the allowlist, the same OMS can split across all three. If Kraken export is enabled, its public trade subscription supplies spot VWAP, POV, and Kraken queue evidence. The spot desk matches on the HTTPS snapshot cadence. When the feed is stale or unreachable, the desk pauses live fills and uses last available position marks. [Kraken trade subscription](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/trade)

**Replay** is a separate workspace with a bundled synthetic 15-minute tape for ten USD spot instruments. It keeps 90 sampled frames and up to five displayed levels per side. Visitors can scrub the tape, compare simulated routes, submit paper IOC orders, and inspect executions and average-cost P&L. Live and replay portfolios are independent.

For a local preview using only the cloud requirements, run from the repository root.

```sh
python3.12 -m venv .venv-cloud
.venv-cloud/bin/python -m pip install -r cloud/requirements.txt
.venv-cloud/bin/streamlit run cloud/app.py
```

### Roll a replay tape

Running `.venv/bin/python -m scripts.roll_replay` regenerates the deterministic synthetic fixture. An installation with the full Python dependencies can also roll retained Kafka books for authorized use. The exporter seeks by broker timestamp, keeps the latest fresh quote per symbol and venue at each bucket end, and writes a gzip tape. It reads only the venue books topic and leaves the source offsets and data in place.

```sh
.venv/bin/python -m scripts.roll_replay --broker 127.0.0.1:9092 \
  --topic wedge-desk_live-venue_books --seconds 60 --bucket-seconds 5 \
  --output .wedge/private-replay.json.gz
WEDGE_REPLAY_PATH=.wedge/private-replay.json.gz .venv/bin/streamlit run cloud/app.py
```

The repository bundles synthetic data for the hosted showcase. Keep private captures outside `cloud/data/` and share captured or derived market data only where the venue terms or your license permit it. [Coinbase market-data terms](https://www.coinbase.com/legal/market_data) · [Gemini market-data agreement](https://www.gemini.com/legal/market-data-agreement)

### Roll raw books at 90% disk usage

Run the storage watcher on the broker host or in a container with access to the broker's mounted data volume. Point it at the live run ID, the actual broker filesystem, and an existing archive mount backed by independent storage capacity.

```sh
uv run --locked python -m scripts.roll_storage --run desk_live \
  --broker 127.0.0.1:9092 --data-dir /mnt/kafka \
  --archive-dir /mnt/wedge-archive --watch
```

The command reports its plan by default. Add `--apply` to enable archive and reclamation. At 90% usage or above, each cycle can archive up to 250,000 offsets from that run's single-partition raw venue-books topic. It keeps a 30-minute hot window by default. It fsyncs and verifies the gzip archive and checksum manifest before asking Kafka to advance the start offset. A verified archive can be reused after an interrupted run. The watcher logs its result every 60 seconds, including when the hot window leaves no eligible offsets.

Rollover covers raw book records still retained by the broker. Execution reports, fills, reference events, and Tundra checkpoints are outside its scope. New raw book topics use smaller, time-bounded segments and ingestion uses Zstandard compression. Offset reclamation is immediate at the broker API, while physical space is released as the broker removes eligible segments. The raw book topic policy and other producers on the volume affect how quickly usage falls. The Community Cloud app keeps a bounded replay and current quotes, so this watcher belongs with the live Wedge backend. [Kafka topic settings](https://kafka.apache.org/44/configuration/topic-configs/)

## Run Wedge locally

Use Python 3.11–3.13, uv, Rust 1.96, a C build toolchain, and Docker Compose. For GCC 15, export `CFLAGS=-std=gnu17` before building. You can also point Wedge at an existing Kafka-compatible broker and a development PostgreSQL instance.

```sh
uv sync --locked
export WEDGE_POSTGRES_PASSWORD="$(openssl rand -hex 24)"
export WEDGE_REFERENCE="postgresql://wedge:${WEDGE_POSTGRES_PASSWORD}@127.0.0.1:5544/wedge"
docker compose up -d --wait
WEDGE_RUN=desk_demo ./scripts/run_wedge.sh --rounds 30 --batch 128
```

Set the same PostgreSQL password again when reusing the Compose volume. Choose a new lowercase run ID for each benchmark. The runner isolates topics and checkpoint state by run and generates temporary IglooDB credentials unless `IGLOO_ADMIN_PASSWORD` and `IGLOO_MCP_HTTP_TOKEN` are set. Set these explicitly to connect from another process. The benchmark defaults to PG wire on port 5444, Flight SQL on 50054, and MCP on 8014. The runner keeps the query endpoints available after the replay. Stop it with Ctrl-C.

From another terminal, start the dashboard with the same run ID. It shows the latest L2 ladder, midpoint and VWAP, execution reports and venue fill counts, position and hierarchy risk views, throughput, and the Iceberg close.

```sh
WEDGE_RUN=desk_demo uv run --locked streamlit run src/wedge/app.py --server.address 127.0.0.1 --server.port 8504
```

[Open the local Wedge dashboard](http://127.0.0.1:8504)

### Start live exchanges

After starting the broker and PostgreSQL as above, launch the live worker and its own IglooDB instance. The live exchange API listens on loopback port 8018. The live query endpoints default to 5447, 50057, and 8017. Use a separate run ID from the benchmark.

```sh
WEDGE_RUN=desk_live ./scripts/run_wedge.sh --live
```

In **Trade**, use the instrument picker and switch between live displayed depth and a quote history collected during the browser session. Use **Venues** to compare feed availability, WebSocket RTT, fee assumptions, and updates per second. **Review route** compares fillable size, fees, and all-in USD per unit across venues for the same quantity and limit. Submit the reviewed order to the paper simulator. **Orders** supports amendments, cancellations, blotter filters, and CSV export. **Portfolio** filters positions by book and rollups by hierarchy level.

Public feeds use no API credentials. The default modeled fees, in basis points, are Kraken 40, Coinbase 60, Bitstamp 40, Bitfinex 20, and Gemini 40. Override them with each venue's `--<venue>-fee` flag. To enable a subset, pass `--live --venues kraken bitstamp gemini --instruments BTC-USD SOL-USD DOGE-USD`. ADA/USD is supported on four configured venues, with Gemini excluded. BCH/USD is supported on four, with Bitfinex excluded. The benchmark retains its two original markets for comparability. Bitstamp and Gemini send depth snapshots. Bitfinex uses a sequenced incremental book and reconnects on a gap. Gemini's partial-depth feed supplies a sequence ID and omits the event timestamp.

**WebSocket RTT** measures ping-to-pong time from the Wedge host. **Feed delay** measures exchange event timestamp to local receipt when the exchange provides a timestamp. **Quote age** tracks time since receipt. Execution excludes quotes older than five seconds. The latency policy also requires an observed RTT. Live orders settle in the paper simulator. Fresh composite marks and paper fills feed the dedicated Tundra risk service through Kafka.

### Native desk API

The native paper OMS commits parent, child and fill events through the Kafka transaction before sending committed reports to subscribers. Fills use the Tundra Arrow contract. Recovery rebuilds inventory and cancels working parents because prior venue queue position cannot be reconstructed. `WEDGE_NATIVE_PAPER=off` selects the legacy IOC/GTC adapter.

Set `WEDGE_DESK_ACCESS` to a JSON map from bearer tokens of at least 32 ASCII characters to identities. Supported identities are `{"role":"pm","name":"pm-stone"}`, `{"role":"cro"}`, and `{"role":"ops"}`. PMs are scoped to the books listed in the service's reference configuration. Risk managers have firm reads and switch controls. Operations has feed and chaos controls. Use `WEDGE_DESK_TOKEN` for the native Streamlit service identity. The single-user loopback setup permits access when the map is absent. Keep direct IglooDB credentials and listeners private.

| Interface | Contract |
| --- | --- |
| `GET /venues`, `GET /activity` | Current L2, working orders and committed execution reports. |
| `POST /orders`, `POST /orders/{id}/amend`, `POST /orders/{id}/cancel` | Paper parents and optional algorithm parameters. Submit accepts an idempotency key. |
| `GET /stream?after=0` | WebSocket snapshots and filtered committed reports with a resume cursor and bounded-window gap flag. |
| `POST /fix` | FIX-tagged JSON NewOrderSingle. The report stream returns FIX-style execution reports. |
| `GET /risk/read/{view}` | Allowlisted IglooDB MCP queries for positions, rollups and breaches. Monetary values use decimal strings. |
| `POST /risk/mode`, `POST /ops/chaos` | Scoped risk controls and bounded paper venue outages. |

The asynchronous Python client lives in `src/wedge/sdk.py`. Rust clients can use the same HTTP and WebSocket contracts. The FIX adapter uses JSON over HTTP with no standalone FIX TCP session. The native Copilot uses existing authenticated MCP query tools. The hosted Copilot answers fixed analyses from the session ledger and computes exact decimal stress and P&L attribution.

### Read the risk views

- **Flight SQL through Polars** uses `pl.read_database_uri("SELECT * FROM book_pnl_rollup", "flightsql://127.0.0.1:50054?transport=tcp", engine="adbc")`.
- **PG wire** uses the IglooDB credentials and the same tables. Cast Decimal128 columns to `VARCHAR` for exact values and `level` to `INTEGER` under a separate alias. This works around the pinned IglooDB PG wire encoder's type coverage.
- **MCP** exposes `igloo_query` against the live catalog. Supply `Authorization: Bearer <token>` with the configured IglooDB MCP token.
- **Iceberg** commits the final risk rollups to `wedge.eod_risk` under `.wedge/<run>/iceberg`. Replay completion acts as the closing bell. The run report records the committed snapshot ID.

### Benchmark contract

- L1 marks, normalized fills, and book changes use Tundra's typed Arrow IPC envelopes. L2 levels, FIX-style execution reports, and security master change events also go to dedicated broker topics. The benchmark uses synthetic market data and simulated execution latency.
- Reference CDC uses a PostgreSQL trigger outbox with before and after images and a delivery cursor. The deliberate hierarchy edit moves the open hedge book to a different PM. The outbox is at least once across the PostgreSQL/Kafka acknowledgement boundary. Tundra stores its Kafka offsets with the DBSP checkpoint.
- Average-cost P&L includes venue fees through the fee-adjusted execution price. Reports retain the actual execution price and fee. Net exposure is signed marked notional. Gross exposure sums absolute marked positions before the hierarchy rolls up. An independent decimal replay checks position quantities, realized and unrealized P&L, and desk gross and net exposure.
- Polars reads the in-process numeric Arrow buffers without a Python row conversion, computes 60-second trade VWAP and sample volatility of log midpoint returns, then publishes results through Flight. Broker serialization and the network hop still copy data. The Flight market signal table is session-local. The DBSP risk tables rehydrate from disk.
- The default run sends all L1 ticks through Tundra. `--conflate-marks` retains each full L1 batch in Kafka and publishes only the round's closing mark per instrument to Tundra, while Polars still sees the full tape. The report distinguishes L1 ticks from finance marks.
- The benchmark measures p50, p95, and p99 from mark submission until the risk view returns that mark over an existing PG wire connection. This includes broker delivery and the fresh query. In durable mode it also includes the checkpoint. After convergence, it separately times 60 risk SELECTs each over existing PG wire and Flight SQL connections, plus 60 MCP calls that count the risk rows over HTTP. The throughput metric covers the closed-loop scenario, including signals and checkpoint waits.
- Durable publication remains the default. `WEDGE_PUBLISH_MODE=optimistic` publishes Arrow views before SlateDB durability. The `wedge_publication` table exposes visible and durable epochs and both watermark pairs. Optimistic mode captures DBSP's logical input state and commits SlateDB asynchronously. Kafka acknowledges only the captured durable offsets. The speculative window is bounded at 4,096 events, and `WEDGE_CHECKPOINT_INTERVAL_MS` defaults to 250. Run reports and execution traces are in `.wedge/<run>/`.

### Interview walkthrough

| Role | Demo | Evidence to discuss |
| --- | --- | --- |
| Front-office quant developer | Compare the same quantity and limit across exchanges. Send an IOC, then place a GTC limit away from the market, amend it, and cancel the residual. Open Portfolio risk after a fill. | Effective buy cost or sell proceeds, depth available within the limit, partial fills, fee-inclusive average cost and realized P&L, and market-data latency versus execution latency. |
| Data engineer or high-throughput systems developer | Run the same benchmark with and without `--conflate-marks`. Inspect the Pipeline tab and both run reports. | Raw venue topics, typed Arrow IPC, Kafka acknowledgements, event-time watermarks, exact decoupling of raw ticks from risk marks, plus p50/p95/p99 for a stated workload. |
| Data platform engineer | Trace a committed fill through Tundra to IglooDB. Restart the process, query the recovered view over Flight SQL or PG wire, and open the benchmark's Iceberg snapshot. | Transactional execution journal, durable offsets, state hydration, the workload/plugin boundary, query contracts, and a reproducible close. |

The legacy benchmark uses displayed L2 liquidity up to the limit. The native and hosted paper OMS model queue position, maker fees and a venue delay. Routing by executable depth prefers larger visible capacity within the limit. Use `--batch` and `--rounds` consistently when comparing pipeline configurations, and report query-only latency separately from durable data freshness.

### Local benchmark results

Both runs used the extracted Wedge engine in a Rust debug build on the same ARM64 macOS host, with local Apache Kafka and PostgreSQL. Each run used 25 rounds of 384 observations per instrument and reconciled 160 fills to six positions and ten risk rollups. Each wrote an Iceberg snapshot.

| Mode | L1 ticks | Tundra marks | L1 ticks/s | Durable mark-to-query p99 | Warm PG query p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Full tape | 19,200 | 19,200 | 575 | 3,468.74 ms | 18.86 ms |
| Closing marks | 19,200 | 50 | 980 | 1,183.52 ms | 17.14 ms |

The p99 values are estimates from 25 mark updates and 60 warm queries per run. The durable path remains above its 50 ms p99 goal.

A separate 30-round closing-marks run checked all three serving interfaces on the same local stack. It processed 7,680 L1 ticks and 720 L2 levels, reconciled 190 fills to six positions and ten rollups, and wrote an Iceberg snapshot. Across 60 samples per serving interface, p99 was 5.88 ms for PG wire risk SELECTs, 6.14 ms for Flight SQL risk SELECTs fetched through ADBC, and 5.90 ms for MCP risk count calls. Checkpointed mark-to-PG visibility measured 753.16 ms p99 across 30 updates.

On the optimistic path, two 30-round runs each processed 7,680 L1 ticks. Closing marks produced **27.14 ms visible mark-to-PG p99**. Passing every L1 tick into finance produced **220.37 ms p99**. These results measure visibility. The durable watermark reached the final visible epoch in both runs.

### Replay after a circuit change

The DBSP circuit moved from IglooDB into Catalyst. DBSP rejected checkpoints written by the old circuit, so replay is the migration path. Keep the original state files. Verify all required Kafka input history is retained, then start the new engine with the same `WEDGE_RUN` and a fresh `WEDGE_STATE` directory and `WEDGE_KAFKA_GROUP`. A larger `WEDGE_CHECKPOINT_BATCHES` value can speed historical replay. Return to the default of one after catch-up so live updates publish promptly. The native OMS rebuilds committed paper positions from its execution journal and cancels recovered working parents.

### Order submission and deployment limits

The order ticket sends an `Idempotency-Key` when submitting a reviewed order. Repeating that request with the same key returns the committed receipt. Reusing the key with different order details returns HTTP 409. Recovery reconstructs the newest 4,096 keyed receipts from retained committed Kafka execution reports. Keep the key across retries after a timeout.

Wedge is configured for a trusted, single-user developer machine. The order API, Compose listener ports, and Flight SQL are bound to loopback. The order API checks local hostnames and rejects browser-origin writes. PG wire and MCP require their respective credentials. A shared deployment needs an authenticated gateway, authorization by book, network isolation, and managed storage. The simulator remains paper-only and relies on displayed liquidity and modeled fees.

### Verify

```sh
uv run --locked python -m unittest discover -q
cargo fmt --manifest-path engine/Cargo.toml -- --check
cargo test --locked --manifest-path engine/Cargo.toml
cargo clippy --locked --manifest-path engine/Cargo.toml -- -D warnings
```


IglooDB-derived finance workload code carries the [upstream MIT notice](LICENSE-IGLOODB).
