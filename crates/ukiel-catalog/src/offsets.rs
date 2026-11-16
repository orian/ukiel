use std::collections::HashMap;

use ukiel_core::{HypertableId, StreamTableId};

use crate::{CatalogError, PostgresCatalog};

/// A consumed Kafka offset range, stored transactionally with the part commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetRange {
    pub topic: String,
    pub partition: i32,
    /// First consumed offset in this flush (inclusive).
    pub first: i64,
    /// Last consumed offset in this flush (inclusive).
    pub last: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct StreamBinding {
    pub stream_table_id: StreamTableId,
    pub topic_id: uuid::Uuid,
}

impl PostgresCatalog {
    /// A pipeline never consults an unmapped legacy row or Kafka group offsets.
    pub async fn pipeline_offsets(
        &self,
        hypertable_id: HypertableId,
        stream_id: StreamTableId,
    ) -> Result<HashMap<i32, i64>, CatalogError> {
        if self
            .get_stream_table_by_id(stream_id)
            .await?
            .topic_id
            .is_none()
        {
            return Err(CatalogError::InvalidPipeline(
                "stream topic identity must be bound before reading offsets".into(),
            ));
        }
        let rows: Vec<(i32, i64)> = sqlx::query_as("SELECT kafka_partition,next_offset FROM ingest_offsets WHERE hypertable_id=$1 AND stream_table_id=$2")
            .bind(hypertable_id.0).bind(stream_id.0).fetch_all(&self.pool).await?;
        Ok(rows.into_iter().collect())
    }

    /// Next offset to consume per Kafka partition. Empty when nothing stored.
    pub async fn ingest_offsets(
        &self,
        hypertable_id: HypertableId,
        topic: &str,
    ) -> Result<HashMap<i32, i64>, CatalogError> {
        let rows: Vec<(i32, i64)> = sqlx::query_as(
            "SELECT kafka_partition, next_offset FROM ingest_offsets
             WHERE hypertable_id = $1 AND topic = $2",
        )
        .bind(hypertable_id.0)
        .bind(topic)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().collect())
    }
}
