//! Writes encoded parts to the object store and commits them (with offsets)
//! to the catalog in one transaction.

use std::sync::Arc;

use metrics::{counter, histogram};
use object_store::ObjectStore;
use ukiel_catalog::{OffsetRange, PostgresCatalog, StreamBinding};
use ukiel_core::{CommitResult, Hypertable, HypertableId, IngestRange, OperationIdentity};

use crate::IngestError;
pub use ukiel_write::FlushItem;
use ukiel_write::{AddCommit, L0Writer};

/// The version of "what these Kafka records mean" (plan 43).
///
/// It is inside the operation fingerprint, so bumping it makes the *same* offset
/// range a *different* operation. Bump it whenever a code or policy change would
/// map the same Kafka values to different rows — a new event-time bound, a
/// changed poison rule, a different materialized-column definition. Not bumping
/// it after such a change means a replay could reconcile against a commit that
/// no longer represents what this code would produce.
///
/// It is not a schema version and not a build id: an ordinary release that
/// changes nothing about the mapping must not change it, or every deploy would
/// orphan every in-flight identity.
pub const INGEST_TRANSFORMATION_VERSION: u32 = 1;
pub const PIPELINE_INGEST_TRANSFORMATION_VERSION: u32 = 1;

/// The identity of "consume exactly these offsets into this hypertable".
///
/// Built from the offset ranges alone — not the rows, not the encoded Parquet,
/// not the generated paths. A retry of this flush reads the same offsets from
/// Kafka and must reconcile to the same operation even though it will produce
/// different files with different UUIDs.
pub fn ingest_identity(
    hypertable_id: HypertableId,
    offsets: &[OffsetRange],
) -> Result<OperationIdentity, IngestError> {
    let ranges: Vec<IngestRange> = offsets
        .iter()
        .map(|o| IngestRange {
            topic: o.topic.clone(),
            partition: o.partition,
            first: o.first,
            last: o.last,
        })
        .collect();
    Ok(OperationIdentity::ingest(
        hypertable_id,
        &ranges,
        INGEST_TRANSFORMATION_VERSION,
    )?)
}

pub struct Flusher {
    catalog: PostgresCatalog,
    store: Arc<dyn ObjectStore>,
}

impl Flusher {
    pub fn new(catalog: PostgresCatalog, store: Arc<dyn ObjectStore>) -> Self {
        Self { catalog, store }
    }

    /// Uploads every item, then commits all parts + offsets atomically.
    /// Every part's path is registered as upload intent BEFORE any upload, so a
    /// crash between upload and commit leaves a discoverable orphan for GC
    /// (never an untracked object). If the commit fails, uploaded objects are
    /// orphaned in the store — harmless (never referenced) and reaped by GC.
    pub async fn flush(
        &self,
        hypertable: &Hypertable,
        items: Vec<FlushItem>,
        offsets: Vec<OffsetRange>,
    ) -> Result<CommitResult, IngestError> {
        let identity = ingest_identity(hypertable.id, &offsets)?;
        self.publish(
            hypertable,
            items,
            AddCommit::Ingest {
                offsets: &offsets,
                identity: &identity,
            },
        )
        .await
    }

    pub async fn flush_pipeline(
        &self,
        hypertable: &Hypertable,
        items: Vec<FlushItem>,
        offsets: &[OffsetRange],
        identity: &OperationIdentity,
        binding: StreamBinding,
    ) -> Result<CommitResult, IngestError> {
        self.publish(
            hypertable,
            items,
            AddCommit::PipelineIngest {
                offsets,
                identity,
                binding,
            },
        )
        .await
    }

    async fn publish(
        &self,
        hypertable: &Hypertable,
        items: Vec<FlushItem>,
        commit: AddCommit<'_>,
    ) -> Result<CommitResult, IngestError> {
        // Metric inputs captured before `items` is consumed (metrics P1).
        let flush_rows: u64 = items.iter().map(|i| i.part.row_count.max(0) as u64).sum();
        let flush_bytes: u64 = items.iter().map(|i| i.part.bytes.len() as u64).sum();
        let flush_partitions = items.len();
        let started = std::time::Instant::now();

        let result = L0Writer::new(self.catalog.clone(), self.store.clone())
            .publish_add(hypertable, items, commit)
            .await
            .map_err(IngestError::from)
            .inspect_err(|e| {
                if matches!(e, IngestError::Catalog(c) if c.is_recoverable_transport()) {
                    metrics::counter!("catalog_ambiguous_mutation_total", "role" => "ingest")
                        .increment(1);
                }
            });

        match &result {
            Ok(_) => {
                histogram!("ingest_flush_duration_seconds").record(started.elapsed().as_secs_f64());
                histogram!("ingest_flush_rows").record(flush_rows as f64);
                histogram!("ingest_flush_bytes").record(flush_bytes as f64);
                histogram!("ingest_flush_partitions").record(flush_partitions as f64);
                counter!("ingest_rows_total", "hypertable" => hypertable.name.clone())
                    .increment(flush_rows);
            }
            Err(_) => {
                counter!("ingest_commit_failures_total").increment(1);
            }
        }
        result
    }
}
