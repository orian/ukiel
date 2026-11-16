use std::collections::HashMap;
use ukiel_pipeline::ExecutionLimits;

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IngestConfig {
    pub brokers: String,
    pub group_id: String,
    pub flush_interval_ms: u64,
    pub max_buffer_rows: usize,
    pub l0_slowdown_parts: usize,
    pub l0_stop_parts: usize,
    pub warn_partitions_per_flush: usize,
    /// Explicit startup selection; catalog definitions do not activate workers.
    pub pipelines: Vec<String>,
    /// Optional operator pins, keyed by stream-table name. Required to adopt
    /// legacy progress whose original topic generation is unknown.
    pub topic_ids: HashMap<String, uuid::Uuid>,
    pub input_bytes: usize,
    pub output_bytes: usize,
    pub output_rows: usize,
    pub operator_memory_bytes: usize,
    #[serde(skip)]
    pub ready: Option<ukiel_core::ReadySignal>,
}

pub mod defaults {
    pub const L0_SLOWDOWN_PARTS: usize = 30;
    pub const L0_STOP_PARTS: usize = 200;
    pub const WARN_PARTITIONS_PER_FLUSH: usize = 64;
}

impl Default for IngestConfig {
    fn default() -> Self {
        let limits = ExecutionLimits::default();
        Self {
            brokers: "127.0.0.1:9092".into(),
            group_id: "ukiel".into(),
            flush_interval_ms: 10_000,
            max_buffer_rows: 100_000,
            l0_slowdown_parts: defaults::L0_SLOWDOWN_PARTS,
            l0_stop_parts: defaults::L0_STOP_PARTS,
            warn_partitions_per_flush: defaults::WARN_PARTITIONS_PER_FLUSH,
            pipelines: vec![],
            topic_ids: HashMap::new(),
            input_bytes: limits.input_bytes,
            output_bytes: limits.output_bytes,
            output_rows: limits.output_rows,
            operator_memory_bytes: limits.operator_memory_bytes,
            ready: None,
        }
    }
}

impl IngestConfig {
    pub fn execution_limits(&self) -> ExecutionLimits {
        ExecutionLimits {
            input_bytes: self.input_bytes,
            output_bytes: self.output_bytes,
            output_rows: self.output_rows,
            operator_memory_bytes: self.operator_memory_bytes,
        }
    }
}
