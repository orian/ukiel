//! Explicit catalog-selected Kafka SQL pipelines. Progress is committed with
//! target parts; consumer group offsets and implicit offset resets are unused.
use crate::{
    IngestError,
    assignment::{Ownership, desired_assignment},
    config::IngestConfig,
    flusher::{Flusher, PIPELINE_INGEST_TRANSFORMATION_VERSION},
    schema::{input_schema, source_row},
    topic::TopicInspector,
};
use arrow::{
    array::{Array, Int64Array, RecordBatch},
    datatypes::{DataType, SchemaRef, TimeUnit},
    json::ReaderBuilder,
};
use object_store::ObjectStore;
use rdkafka::{
    config::ClientConfig,
    consumer::{Consumer, StreamConsumer},
    message::Message,
    topic_partition_list::{Offset, TopicPartitionList},
};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use ukiel_catalog::{OffsetRange, PostgresCatalog, StreamBinding};
use ukiel_core::{
    CommitResult, Endpoint, ErrorPolicy, Hypertable, IngestRange, OperationIdentity, Pipeline,
    PipelineIngestIntent, StreamTable,
};
use ukiel_pipeline::{PipelineError, PreparedPipeline, execute_pipeline, prepare_pipeline};
use ukiel_write::{FlushItem, batches_to_l0_items, validate_output_schema};

pub struct IngestWorker {
    catalog: PostgresCatalog,
    store: Arc<dyn ObjectStore>,
    config: IngestConfig,
}
impl IngestWorker {
    pub fn new(
        catalog: PostgresCatalog,
        store: Arc<dyn ObjectStore>,
        config: IngestConfig,
    ) -> Self {
        Self {
            catalog,
            store,
            config,
        }
    }

    pub async fn run(&self, shutdown: CancellationToken) -> Result<(), IngestError> {
        if self.config.pipelines.is_empty()
            || self.config.flush_interval_ms == 0
            || self.config.max_buffer_rows == 0
        {
            return Err(IngestError::Config(
                "ingest needs an explicit pipeline list and positive flush/buffer limits".into(),
            ));
        }
        let mut names = HashSet::new();
        let mut edges = HashSet::new();
        let mut selected = Vec::new();
        // Validate the whole selection before installing consumers or binding topics.
        for name in &self.config.pipelines {
            if !names.insert(name) {
                return Err(IngestError::Config(format!(
                    "duplicate selected pipeline {name}"
                )));
            }
            let pipeline = self.catalog.get_pipeline(name).await?;
            let Endpoint::Kafka(id) = pipeline.definition.source else {
                return Err(IngestError::Config(format!(
                    "pipeline {name} is not Kafka-sourced"
                )));
            };
            if !edges.insert((id, pipeline.definition.target)) {
                return Err(IngestError::Config(
                    "duplicate selected source/target pair".into(),
                ));
            }
            let source = self.catalog.get_stream_table_by_id(id).await?;
            let target = self
                .catalog
                .get_hypertable_by_id(pipeline.definition.target)
                .await?;
            ukiel_expr::validate_table_schema(&target.table_schema)?;
            let schema = input_schema(&source.definition.schema)?;
            let prepared = prepare_pipeline(
                &source.definition.name,
                &pipeline.definition.sql,
                schema.clone(),
                self.config.execution_limits(),
            )
            .await?;
            validate_output_schema(prepared.output_schema().as_ref(), &target)?;
            if let Some(name) = &pipeline.definition.event_time_column {
                let field = prepared.output_schema().field_with_name(name)?;
                if !matches!(
                    field.data_type(),
                    DataType::Int64 | DataType::Timestamp(_, _)
                ) {
                    return Err(IngestError::Config(
                        "event_time_column must be Int64 milliseconds or a timestamp".into(),
                    ));
                }
            }
            selected.push(Selected {
                pipeline,
                source,
                target,
                schema,
                prepared,
            });
        }
        let inspector = TopicInspector::new(&self.config.brokers)?;
        let mut tasks = Vec::new();
        for selected in selected {
            let (consumer, binding) =
                connect(&self.catalog, &self.config, &inspector, &selected).await?;
            tasks.push(PipelineIngest {
                catalog: self.catalog.clone(),
                flusher: Flusher::new(self.catalog.clone(), self.store.clone()),
                config: self.config.clone(),
                selected,
                consumer,
                binding,
                inspector: inspector.clone(),
            });
        }
        if shutdown.is_cancelled() {
            return Ok(());
        }
        ukiel_core::signal_ready(&self.config.ready);
        let mut set = tokio::task::JoinSet::new();
        for task in tasks {
            let token = shutdown.clone();
            set.spawn(async move { task.run(token).await });
        }
        while let Some(result) = set.join_next().await {
            result.map_err(|e| IngestError::Config(format!("pipeline task failed: {e}")))??;
        }
        Ok(())
    }
}

struct Selected {
    pipeline: Pipeline,
    source: StreamTable,
    target: Hypertable,
    schema: SchemaRef,
    prepared: PreparedPipeline,
}
struct PipelineIngest {
    catalog: PostgresCatalog,
    flusher: Flusher,
    config: IngestConfig,
    selected: Selected,
    consumer: Arc<StreamConsumer>,
    binding: StreamBinding,
    inspector: TopicInspector,
}

async fn connect(
    catalog: &PostgresCatalog,
    config: &IngestConfig,
    inspector: &TopicInspector,
    selected: &Selected,
) -> Result<(Arc<StreamConsumer>, StreamBinding), IngestError> {
    let topic = &selected.source.definition.topic;
    inspector.require_append_time(topic).await?;
    let snapshot = inspector.describe(topic).await?;
    catalog
        .bind_stream_topic(
            selected.source.id,
            snapshot.topic_id,
            config
                .topic_ids
                .get(&selected.source.definition.name)
                .copied(),
        )
        .await?;
    let stored = catalog
        .pipeline_offsets(selected.target.id, selected.source.id)
        .await?;
    if stored.keys().any(|p| !snapshot.partitions.contains(p)) {
        return Err(IngestError::Config(
            "saved partition no longer exists in the selected topic".into(),
        ));
    }
    let consumer: Arc<StreamConsumer> = Arc::new(
        ClientConfig::new()
            .set("bootstrap.servers", &config.brokers)
            .set(
                "group.id",
                format!("{}-{}", config.group_id, selected.pipeline.id),
            )
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "error")
            .set("allow.auto.create.topics", "false")
            .create()?,
    );
    let positioned = consumer.clone();
    let topic_name = topic.clone();
    let partitions = snapshot.partitions;
    let assignment = tokio::task::spawn_blocking(move || {
        let mut assignment = TopicPartitionList::new();
        for start in desired_assignment(&partitions, &Ownership::All, &stored) {
            let partition = start.partition;
            let offset = start.offset;
            let (low, high) = positioned.fetch_watermarks(
                &topic_name, partition, Duration::from_secs(10),
            )?;
            if offset < low || offset > high {
                return Err(IngestError::Config(format!(
                    "saved offset {offset} for {topic_name}/{partition} is outside [{low},{high}]; refusing reset"
                )));
            }
            assignment.add_partition_offset(&topic_name, partition, Offset::Offset(offset))?;
        }
        Ok::<_, IngestError>(assignment)
    })
    .await
    .map_err(|e| IngestError::Config(format!("positioning task failed: {e}")))??;
    consumer.assign(&assignment)?;
    Ok((
        consumer,
        StreamBinding {
            stream_table_id: selected.source.id,
            topic_id: snapshot.topic_id,
        },
    ))
}

#[derive(Default)]
struct Buffers {
    rows: Vec<Value>,
    ranges: HashMap<i32, (i64, i64)>,
    raw_bytes: usize,
    deferred: u32,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum FlushStatus {
    Done,
    Deferred,
    Stalled,
}

#[derive(Debug)]
pub(crate) enum FlushDecision {
    Flush,
    Defer,
}
pub(crate) fn flush_decision(
    max_live_l0: i64,
    deferred: u32,
    total_rows: usize,
    config: &IngestConfig,
) -> FlushDecision {
    if total_rows >= config.max_buffer_rows.saturating_mul(2) {
        return FlushDecision::Flush;
    }
    if max_live_l0 >= config.l0_stop_parts as i64 {
        return FlushDecision::Defer;
    }
    if max_live_l0 >= config.l0_slowdown_parts as i64 && deferred == 0 {
        return FlushDecision::Defer;
    }
    FlushDecision::Flush
}

struct Stalled(bool);
impl Stalled {
    fn set(&mut self, value: bool) {
        if self.0 != value {
            metrics::gauge!("ingest_stalled_pipelines").increment(if value { 1.0 } else { -1.0 });
            self.0 = value;
        }
    }
}
impl Drop for Stalled {
    fn drop(&mut self) {
        self.set(false);
    }
}

impl PipelineIngest {
    async fn run(self, shutdown: CancellationToken) -> Result<(), IngestError> {
        let mut buffers = Buffers::default();
        let mut stalled = Stalled(false);
        let mut ticker =
            tokio::time::interval(Duration::from_millis(self.config.flush_interval_ms));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    if self.flush(&mut buffers, true).await? == FlushStatus::Stalled {
                        tracing::warn!(pipeline = %self.selected.pipeline.definition.name,
                            "stopping with stalled offsets left replayable");
                    }
                    return Ok(());
                }
                _ = ticker.tick() => {
                    stalled.set(self.flush(&mut buffers, false).await? == FlushStatus::Stalled);
                }
                message = self.consumer.recv(), if !stalled.0 => {
                    let message = message?;
                    let bytes = message.payload().map_or(0, <[u8]>::len).saturating_add(64);
                    if bytes > self.config.input_bytes {
                        return Err(PipelineError::BudgetExceeded {
                            resource: "Kafka message bytes", limit: self.config.input_bytes,
                        }.into());
                    }
                    // Flush before crossing the byte cap. A stalled flush holds
                    // this one fetched message and stops receiving more. On
                    // cancellation it remains behind the durable cursor.
                    while buffers.raw_bytes.saturating_add(bytes) > self.config.input_bytes
                        && !buffers.ranges.is_empty()
                    {
                        if self.flush(&mut buffers, true).await? == FlushStatus::Done {
                            break;
                        }
                        stalled.set(true);
                        tokio::select! {
                            _ = shutdown.cancelled() => return Ok(()),
                            _ = ticker.tick() => {},
                        }
                    }
                    let range = buffers.ranges.entry(message.partition())
                        .or_insert((message.offset(), message.offset()));
                    if message.offset() < range.1 {
                        return Err(IngestError::Config("Kafka offset moved backwards".into()));
                    }
                    range.1 = message.offset();
                    match source_row(message.payload(), message.timestamp(), &self.selected.schema) {
                        Some(row) => {
                            buffers.rows.push(row);
                            buffers.raw_bytes = buffers.raw_bytes.saturating_add(bytes);
                        }
                        None => {
                            metrics::counter!("ingest_poison_messages_total",
                                "topic" => self.selected.source.definition.topic.clone()).increment(1);
                        }
                    }
                    if buffers.rows.len() >= self.config.max_buffer_rows
                        && (buffers.deferred == 0
                            || buffers.rows.len() >= self.config.max_buffer_rows.saturating_mul(2))
                    {
                        stalled.set(self.flush(&mut buffers, false).await? == FlushStatus::Stalled);
                    }
                }
            }
        }
    }

    async fn transform(
        &self,
        buffers: &Buffers,
    ) -> Result<(Vec<FlushItem>, Option<i64>), IngestError> {
        if buffers.rows.is_empty() {
            return Ok((vec![], None));
        }
        let mut decoder = ReaderBuilder::new(self.selected.schema.clone())
            .with_batch_size(buffers.rows.len())
            .build_decoder()?;
        decoder.serialize(&buffers.rows)?;
        let input = decoder.flush()?.ok_or(IngestError::EmptyFlush)?;
        let output = execute_pipeline(&self.selected.prepared, vec![input]).await?;
        let time = event_time_max(
            &output,
            self.selected
                .pipeline
                .definition
                .event_time_column
                .as_deref(),
        )?;
        let items = batches_to_l0_items(&output, &self.selected.target, self.config.output_bytes)?;
        Ok((items, time))
    }

    async fn flush(&self, buffers: &mut Buffers, force: bool) -> Result<FlushStatus, IngestError> {
        if buffers.ranges.is_empty() {
            return Ok(FlushStatus::Done);
        }
        self.inspector
            .require_append_time(&self.selected.source.definition.topic)
            .await?;
        // Revalidate generation before every publication attempt as well as
        // startup. A live consumer must not silently follow same-name recreation.
        if self
            .inspector
            .describe(&self.selected.source.definition.topic)
            .await?
            .topic_id
            != self.binding.topic_id
        {
            return Err(IngestError::Config(
                "selected Kafka topic was recreated while ingesting".into(),
            ));
        }
        let (items, time, skipped) = match self.transform(buffers).await {
            Ok((items, time)) => (items, time, false),
            Err(error) if error.is_data_error() => {
                if self.selected.pipeline.definition.error_policy == ErrorPolicy::Skip {
                    (vec![], None, true)
                } else {
                    metrics::counter!("pipeline_errors_total","role"=>"ingest","policy"=>"stall")
                        .increment(1);
                    tracing::error!(pipeline=%self.selected.pipeline.definition.name,%error,"pipeline stalled without advancing offsets");
                    return Ok(FlushStatus::Stalled);
                }
            }
            Err(error) => return Err(error),
        };
        if !force && !items.is_empty() {
            let partitions = items
                .iter()
                .map(|i| i.partition_values.clone())
                .collect::<Vec<_>>();
            let max_live = self
                .catalog
                .max_live_l0_parts(self.selected.target.id, &partitions)
                .await?;
            if matches!(
                flush_decision(max_live, buffers.deferred, buffers.rows.len(), &self.config),
                FlushDecision::Defer
            ) {
                buffers.deferred = buffers.deferred.saturating_add(1);
                metrics::counter!("ingest_backpressure_deferrals_total","hypertable"=>self.selected.target.name.clone()).increment(1);
                return Ok(FlushStatus::Deferred);
            }
        }
        if items.len() > self.config.warn_partitions_per_flush {
            tracing::warn!(pipeline=%self.selected.pipeline.definition.name,partitions=items.len(),"pipeline flush spans many target partitions");
        }
        let mut offsets = buffers
            .ranges
            .iter()
            .map(|(partition, (first, last))| OffsetRange {
                topic: self.selected.source.definition.topic.clone(),
                partition: *partition,
                first: *first,
                last: *last,
            })
            .collect::<Vec<_>>();
        offsets.sort_by_key(|r| r.partition);
        let ranges = offsets
            .iter()
            .map(|o| IngestRange {
                topic: o.topic.clone(),
                partition: o.partition,
                first: o.first,
                last: o.last,
            })
            .collect::<Vec<_>>();
        let identity = OperationIdentity::pipeline_ingest(
            self.selected.target.id,
            PipelineIngestIntent {
                pipeline_id: self.selected.pipeline.id,
                ranges: &ranges,
                transformation_version: PIPELINE_INGEST_TRANSFORMATION_VERSION,
            },
        )?;
        let result = self
            .flusher
            .flush_pipeline(
                &self.selected.target,
                items,
                &offsets,
                &identity,
                self.binding,
            )
            .await?;
        let outcome = match result {
            CommitResult::AlreadyApplied(_) => "already_applied",
            _ if skipped => "skipped",
            _ => "committed",
        };
        metrics::counter!("pipeline_batches_total","role"=>"ingest","outcome"=>outcome)
            .increment(1);
        if skipped && matches!(result, CommitResult::Committed(_)) {
            metrics::counter!("pipeline_batches_skipped_total","role"=>"ingest").increment(1);
        }
        if let Some(time) = time {
            metrics::gauge!("ingest_last_flush_event_ts_seconds","hypertable"=>self.selected.target.name.clone()).set(time as f64/1000.0);
        }
        *buffers = Buffers::default();
        Ok(FlushStatus::Done)
    }
}

fn event_time_max(
    batches: &[RecordBatch],
    column: Option<&str>,
) -> Result<Option<i64>, IngestError> {
    let Some(column) = column else {
        return Ok(None);
    };
    let mut maximum = None;
    for batch in batches {
        let input = batch.column(batch.schema().index_of(column)?);
        let millis = if matches!(input.data_type(), DataType::Timestamp(_, _)) {
            arrow::compute::cast(input, &DataType::Timestamp(TimeUnit::Millisecond, None))?
        } else {
            input.clone()
        };
        let array = arrow::compute::cast(&millis, &DataType::Int64)?;
        let array = array
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| IngestError::InvalidOutput("invalid event-time output type".into()))?;
        if let Some(value) = arrow::compute::max(array) {
            maximum = Some(maximum.map_or(value, |old: i64| old.max(value)));
        }
    }
    Ok(maximum)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn flush_decision_thresholds_and_memory_valve() {
        let config = IngestConfig {
            max_buffer_rows: 100_000,
            ..IngestConfig::default()
        };
        for (pressure, deferred, rows, flush) in [
            (0, 0, 10, true),
            (29, 5, 10, true),
            (30, 0, 10, false),
            (30, 1, 10, true),
            (199, 0, 10, false),
            (199, 1, 10, true),
            (200, 7, 10, false),
            (200, 7, 200_000, true),
        ] {
            assert_eq!(
                matches!(
                    flush_decision(pressure, deferred, rows, &config),
                    FlushDecision::Flush
                ),
                flush
            );
        }
    }
    #[test]
    fn freshness_uses_the_max_of_output_batches_and_ignores_nulls() {
        let a = RecordBatch::try_from_iter([(
            "ts",
            Arc::new(Int64Array::from(vec![Some(100), None, Some(50)])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        let b = RecordBatch::try_from_iter([(
            "ts",
            Arc::new(Int64Array::from(vec![300, 200])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        assert_eq!(event_time_max(&[a, b], Some("ts")).unwrap(), Some(300));
    }
}
