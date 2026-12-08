use std::{env, error::Error, io, num::NonZeroUsize, path::PathBuf, sync::Arc, time::Duration};

use igloo_auth::HttpAuth;
use igloo_query::{agent::AgentSession, cache_layer::Cache, datafusion_engine::DataFusionEngine};
use igloo_server::{flight_sql::IglooFlightServer, mcp, server};
use igloo_storage::LiveTableSet;
use rdkafka::ClientConfig;
use tokio::net::TcpListener;
use tundra_core::{
    checkpoint::SlateCheckpointStore,
    kafka::{KafkaSource, TopicSchema},
    pipeline::{PipelineConfig, TundraPipeline},
    workload::WorkloadFactory,
};
use wedge_engine::{
    optimistic::{status_schema, Optimistic, STATUS},
    FinanceWorkloadConfig, Relation,
};

fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let run = env::var("WEDGE_RUN")?;
    if run.is_empty()
        || !run
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
    {
        return Err("WEDGE_RUN must contain lowercase letters, digits or underscores".into());
    }
    let checkpoint_batches: NonZeroUsize = setting("WEDGE_CHECKPOINT_BATCHES", "1").parse()?;
    let state = PathBuf::from(setting("WEDGE_STATE", ".wedge")).join(&run);
    let slate = state.join("slate");
    std::fs::create_dir_all(&slate)?;
    let url = url::Url::from_directory_path(slate.canonicalize()?)
        .map_err(|()| io::Error::other("invalid checkpoint directory"))?;

    let workload = FinanceWorkloadConfig::new("USD", state.join("dbsp"));
    let mode = setting("WEDGE_PUBLISH_MODE", "durable");
    let optimistic = match mode.as_str() {
        "optimistic" => true,
        "durable" => false,
        _ => return Err("WEDGE_PUBLISH_MODE must be durable or optimistic".into()),
    };
    let period = Duration::from_millis(setting("WEDGE_CHECKPOINT_INTERVAL_MS", "250").parse()?);
    let mut schemas = workload.output_schemas();
    if optimistic {
        schemas.insert(STATUS.to_owned(), status_schema());
    }
    let tables = LiveTableSet::try_new(schemas)?;
    let engine = DataFusionEngine::empty()?;
    engine.register_live_tables(&tables)?;
    let context = engine.ctx.clone();
    let store = SlateCheckpointStore::open(&url).await?;

    let mut kafka = ClientConfig::new();
    kafka
        .set(
            "bootstrap.servers",
            setting("WEDGE_BROKER", "127.0.0.1:9092"),
        )
        .set(
            "group.id",
            setting("WEDGE_KAFKA_GROUP", &format!("wedge-{run}")),
        )
        .set("fetch.wait.max.ms", "5");
    let mut source = KafkaSource::new(
        kafka,
        [Relation::MarketTicks, Relation::Fills, Relation::RefBooks]
            .into_iter()
            .map(|r| {
                (
                    format!("wedge-{run}-{}", r.name()),
                    TopicSchema::new(r.name(), r.schema()),
                )
            })
            .collect(),
    )?;

    let pg = TcpListener::bind(setting("WEDGE_PG", "127.0.0.1:5444")).await?;
    let flight = TcpListener::bind(setting("WEDGE_FLIGHT", "127.0.0.1:50054")).await?;
    if !flight.local_addr()?.ip().is_loopback() {
        return Err("Wedge Flight SQL requires a loopback address".into());
    }
    let security = server::PgWireSecurity::from_environment()?;
    let session = AgentSession::new(
        DataFusionEngine {
            ctx: context.clone(),
        },
        false,
    );
    let pg_engine = Arc::new(engine);
    let cache = Arc::new(Cache::new(1, Duration::from_secs(1)));
    let auth =
        HttpAuth::from_environment().map_err(|e| io::Error::other(e.envelope().to_string()))?;
    let mcp = setting("WEDGE_MCP", "127.0.0.1:8014").parse()?;
    eprintln!(
        "Wedge serving PG {}, Flight {}, MCP {mcp}",
        pg.local_addr()?,
        flight.local_addr()?
    );
    let ingest = async {
        if optimistic {
            let mut pipeline = Optimistic::open(store, &workload, tables).await?;
            pipeline.run(&mut source, period).await
        } else {
            let mut pipeline = TundraPipeline::open(
                PipelineConfig::new(checkpoint_batches),
                store,
                &workload,
                tables,
            )
            .await?;
            pipeline.run(&mut source).await.map(|_| ())
        }
    };
    tokio::select! {
        result = ingest => { result?; }
        result = server::serve_live_catalog(pg_engine, cache, pg, security) => { result?; }
        result = IglooFlightServer::new(context).serve_with_listener(flight) => { result?; }
        result = mcp::serve_http(session, mcp, auth, false, vec![]) => {
            result.map_err(|e| io::Error::other(e.envelope().to_string()))?;
        }
    }
    Ok(())
}
