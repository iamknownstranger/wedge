//! Publish the current DBSP view independently of the durable source cursor.
use std::{collections::BTreeMap, sync::Arc, time::Duration};

use arrow::{
    array::Int64Array,
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use igloo_storage::LiveTableSet;
use tokio::{task::JoinHandle, time};
use tundra_core::{
    checkpoint::{Checkpoint, SlateCheckpointStore, SourcePartition, StateSnapshotMeta},
    pipeline::PipelineError,
    source::{Source, SourceEvent},
    workload::{Workload, WorkloadFactory, WorkloadRecovery},
};

use crate::circuit::{FinanceCircuit, PORTABLE_SNAPSHOT};

pub const STATUS: &str = "wedge_publication";
const MAX_SPECULATIVE_EVENTS: u64 = 4096;
type Offsets = BTreeMap<SourcePartition, i64>;
type Durable = (u64, Offsets, (i64, i64));
type Commit = JoinHandle<Result<Durable, PipelineError>>;

pub fn status_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("visible_epoch", DataType::Int64, false),
        Field::new("durable_epoch", DataType::Int64, false),
        Field::new("event_watermark_us", DataType::Int64, false),
        Field::new("ingest_watermark_us", DataType::Int64, false),
        Field::new("durable_event_watermark_us", DataType::Int64, false),
        Field::new("durable_ingest_watermark_us", DataType::Int64, false),
    ]))
}

fn invalid(error: impl ToString) -> PipelineError {
    PipelineError::Invalid(error.to_string())
}

pub struct Optimistic {
    store: Arc<SlateCheckpointStore>,
    workload: FinanceCircuit,
    tables: LiveTableSet,
    offsets: Offsets,
    visible: u64,
    durable: u64,
    publication: u64,
    watermarks: (i64, i64),
    durable_watermarks: (i64, i64),
    views: BTreeMap<String, Vec<RecordBatch>>,
}

impl Optimistic {
    pub async fn open<F: WorkloadFactory<Workload = FinanceCircuit>>(
        store: SlateCheckpointStore,
        factory: &F,
        tables: LiveTableSet,
    ) -> Result<Self, PipelineError> {
        let checkpoint = store.load_latest().await?;
        let recovery = checkpoint.as_ref().map(|c| WorkloadRecovery {
            snapshot_id: &c.state_snapshot_meta.snapshot_id,
            state: &c.workload_state,
            epoch: c.epoch,
            step: c.state_snapshot_meta.step,
            event_watermark: c.state_snapshot_meta.event_watermark,
            ingest_watermark: c.state_snapshot_meta.ingest_watermark,
        });
        let mut workload = factory.open(recovery)?;
        let (visible, watermarks, offsets) = checkpoint.map_or_else(
            || (0, (i64::MIN, i64::MIN), Offsets::new()),
            |c| {
                (
                    c.state_snapshot_meta.step,
                    (
                        c.state_snapshot_meta.event_watermark,
                        c.state_snapshot_meta.ingest_watermark,
                    ),
                    c.source_partition_offsets,
                )
            },
        );
        let views = workload.advance(None, watermarks.0, watermarks.1)?;
        let mut state = Self {
            store: Arc::new(store),
            workload,
            tables,
            offsets,
            visible,
            durable: visible,
            publication: 0,
            watermarks,
            durable_watermarks: watermarks,
            views,
        };
        state.publish()?;
        Ok(state)
    }

    fn publish(&mut self) -> Result<(), PipelineError> {
        let status = RecordBatch::try_new(
            status_schema(),
            vec![
                Arc::new(Int64Array::from(vec![
                    i64::try_from(self.visible).map_err(invalid)?
                ])),
                Arc::new(Int64Array::from(vec![
                    i64::try_from(self.durable).map_err(invalid)?
                ])),
                Arc::new(Int64Array::from(vec![self.watermarks.0])),
                Arc::new(Int64Array::from(vec![self.watermarks.1])),
                Arc::new(Int64Array::from(vec![self.durable_watermarks.0])),
                Arc::new(Int64Array::from(vec![self.durable_watermarks.1])),
            ],
        )?;
        // RecordBatch clones share Arrow buffers. A single swap publishes views and status.
        let mut views = self.views.clone();
        views.insert(STATUS.to_owned(), vec![status]);
        self.publication = self
            .publication
            .checked_add(1)
            .ok_or_else(|| invalid("publication overflow"))?;
        self.tables
            .publish(self.publication, views)
            .map_err(invalid)
    }

    fn apply(&mut self, event: SourceEvent) -> Result<(), PipelineError> {
        let (identity, batch, watermarks) = match &event {
            SourceEvent::Batch(batch) => (
                Some((&batch.partition, batch.offset)),
                Some(batch),
                self.watermarks,
            ),
            SourceEvent::Progress {
                partition,
                offset,
                event_ts,
                ingest_ts,
            } => (Some((partition, *offset)), None, (*event_ts, *ingest_ts)),
            SourceEvent::Watermark {
                event_ts,
                ingest_ts,
            } => {
                if *event_ts <= self.watermarks.0 && *ingest_ts <= self.watermarks.1 {
                    return Ok(());
                }
                (None, None, (*event_ts, *ingest_ts))
            }
        };
        let next = if let Some((partition, offset)) = identity {
            if offset < 0 {
                return Err(invalid("negative source offset"));
            }
            if offset < *self.offsets.get(partition).unwrap_or(&0) {
                return Ok(());
            }
            Some((
                partition.clone(),
                offset
                    .checked_add(1)
                    .ok_or_else(|| invalid("offset overflow"))?,
            ))
        } else {
            None
        };
        if watermarks.0 < self.watermarks.0 || watermarks.1 < self.watermarks.1 {
            return Err(invalid("watermark regressed"));
        }
        if let Some(batch) = batch {
            self.workload
                .validate_input(&batch.relation, &batch.batch)?;
        }
        self.visible = self
            .visible
            .checked_add(1)
            .ok_or_else(|| invalid("visible epoch overflow"))?;
        self.views = self.workload.advance(batch, watermarks.0, watermarks.1)?;
        self.watermarks = watermarks;
        if let Some((partition, offset)) = next {
            self.offsets.insert(partition, offset);
        }
        self.publish()
    }

    fn checkpoint(&mut self) -> Result<Commit, PipelineError> {
        // Capture the logical DBSP input weights and temporal state in Arrow.
        // Recovery reconstructs DBSP from those weights, so no local fsync is
        // required on the publication loop.
        let state = self.workload.export_hydration_state()?;
        let checkpoint = Checkpoint {
            epoch: self.visible,
            source_partition_offsets: self.offsets.clone(),
            workload_state: state,
            state_snapshot_meta: StateSnapshotMeta {
                snapshot_id: PORTABLE_SNAPSHOT.to_owned(),
                step: self.visible,
                event_watermark: self.watermarks.0,
                ingest_watermark: self.watermarks.1,
            },
        };
        let store = Arc::clone(&self.store);
        Ok(tokio::spawn(async move {
            store.commit(&checkpoint).await?;
            Ok((
                checkpoint.epoch,
                checkpoint.source_partition_offsets,
                (
                    checkpoint.state_snapshot_meta.event_watermark,
                    checkpoint.state_snapshot_meta.ingest_watermark,
                ),
            ))
        }))
    }

    async fn finish_commit(
        &mut self,
        result: Result<Result<Durable, PipelineError>, tokio::task::JoinError>,
        source: &mut dyn Source,
    ) -> Result<(), PipelineError> {
        let (epoch, offsets, watermarks) = result.map_err(invalid)??;
        self.durable_watermarks = watermarks;
        self.durable = epoch;
        self.publish()?;
        source.acknowledge(&offsets).await
    }

    pub async fn run(
        &mut self,
        source: &mut dyn Source,
        period: Duration,
    ) -> Result<(), PipelineError> {
        if period.is_zero() {
            return Err(invalid("checkpoint period must be positive"));
        }
        source.set_watermark_floor(self.watermarks.0, self.watermarks.1);
        source.seek(&self.offsets).await?;
        let mut timer = time::interval(period);
        timer.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        timer.tick().await;
        let mut commit: Option<Commit> = None;
        loop {
            tokio::select! {
                biased;
                result = async { commit.as_mut().expect("commit in flight").await }, if commit.is_some() => {
                    commit.take();
                    self.finish_commit(result, source).await?;
                }
                _ = timer.tick() => {
                    if commit.is_none() && self.visible > self.durable {
                        commit = Some(self.checkpoint()?);
                    }
                }
                event = source.next(), if self.visible - self.durable < MAX_SPECULATIVE_EVENTS => {
                    match event? {
                        Some(event) => self.apply(event)?,
                        None => break,
                    }
                }
            }
        }
        if let Some(commit) = commit {
            self.finish_commit(commit.await, source).await?;
        }
        if self.visible > self.durable {
            let commit = self.checkpoint()?;
            self.finish_commit(commit.await, source).await?;
        } else {
            source.acknowledge(&self.offsets).await?;
        }
        Ok(())
    }
}
