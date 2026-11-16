//! JSON stream decoding contract. Required fields come from the stream schema,
//! never from a target's packing key, event-time or partition conventions.
use crate::IngestError;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use rdkafka::message::Timestamp;
use serde_json::Value;
use std::sync::Arc;
use ukiel_core::{ColumnKind, TableColumns};

pub const APPEND_TIME_COLUMN: &str = "__ukiel_kafka_append_time_ms";

pub fn input_schema(json: &Value) -> Result<SchemaRef, IngestError> {
    let columns = TableColumns::parse(json)?;
    if columns
        .specs
        .iter()
        .any(|c| c.name.starts_with("__ukiel_") || !matches!(c.kind, ColumnKind::Stored))
    {
        return Err(IngestError::Config(
            "stream fields must be stored and cannot use __ukiel_ names".into(),
        ));
    }
    let mut fields = columns
        .physical_schema()
        .fields()
        .iter()
        .cloned()
        .collect::<Vec<_>>();
    fields.push(Arc::new(Field::new(
        APPEND_TIME_COLUMN,
        DataType::Int64,
        true,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

pub(crate) fn source_row(
    payload: Option<&[u8]>,
    timestamp: Timestamp,
    schema: &Schema,
) -> Option<Value> {
    let mut value: Value = serde_json::from_slice(payload?).ok()?;
    let row = value.as_object_mut()?;
    let append = match timestamp {
        Timestamp::LogAppendTime(ms) => Value::from(ms),
        _ => Value::Null,
    };
    row.insert(APPEND_TIME_COLUMN.into(), append);
    for field in schema.fields() {
        let valid = match row.get(field.name()) {
            None | Some(Value::Null) => field.is_nullable(),
            Some(v) => match field.data_type() {
                DataType::Int64 => v.as_i64().is_some(),
                DataType::Float64 => v.as_f64().is_some(),
                DataType::Utf8 => v.is_string(),
                DataType::Boolean => v.is_boolean(),
                _ => false,
            },
        };
        if !valid {
            return None;
        }
    }
    Some(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn metadata_is_broker_only_and_schema_defines_poison() {
        let schema =
            input_schema(&json!({"fields":[{"name":"n","type":"int64","nullable":false}]}))
                .unwrap();
        let bytes = br#"{"n":3,"__ukiel_kafka_append_time_ms":999}"#;
        assert_eq!(
            source_row(Some(bytes), Timestamp::LogAppendTime(12), &schema).unwrap()
                [APPEND_TIME_COLUMN],
            12
        );
        for timestamp in [Timestamp::NotAvailable, Timestamp::CreateTime(99)] {
            assert_eq!(
                source_row(Some(bytes), timestamp, &schema).unwrap()[APPEND_TIME_COLUMN],
                Value::Null
            );
        }
        for bytes in [br#"{"n":"bad"}"#.as_slice(), br#"{}"#, b"[]", b"garbage"] {
            assert!(source_row(Some(bytes), Timestamp::LogAppendTime(1), &schema).is_none());
        }
    }
    #[tokio::test]
    async fn sql_time_bounds_use_broker_metadata_and_handle_extreme_event_times() {
        use arrow::json::ReaderBuilder;
        use ukiel_pipeline::{ExecutionLimits, execute_pipeline, prepare_pipeline};
        let schema =
            input_schema(&json!({"fields":[{"name":"ts","type":"timestamp_ms","nullable":false}]}))
                .unwrap();
        let prepared = prepare_pipeline("events", "SELECT ts FROM events WHERE CAST(ts AS DECIMAL(38,0)) BETWEEN CAST(__ukiel_kafka_append_time_ms AS DECIMAL(38,0)) - 1000 AND CAST(__ukiel_kafka_append_time_ms AS DECIMAL(38,0)) + 100", schema.clone(), ExecutionLimits::default()).await.unwrap();
        let values = [i64::MIN, 999, 1000, 2000, 2100, 2101, i64::MAX];
        let mut rows = values
            .iter()
            .map(|ts| {
                source_row(
                    Some(json!({"ts":ts}).to_string().as_bytes()),
                    Timestamp::LogAppendTime(2000),
                    &schema,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        for timestamp in [Timestamp::CreateTime(2000), Timestamp::NotAvailable] {
            rows.push(
                source_row(
                    Some(br#"{"ts":2000,"__ukiel_kafka_append_time_ms":2000}"#),
                    timestamp,
                    &schema,
                )
                .unwrap(),
            );
        }
        let mut decoder = ReaderBuilder::new(schema).build_decoder().unwrap();
        decoder.serialize(&rows).unwrap();
        let batch = decoder.flush().unwrap().unwrap();
        // A fresh execution clock cannot affect a broker-relative predicate.
        for _ in 0..2 {
            let result = execute_pipeline(&prepared, vec![batch.clone()])
                .await
                .unwrap();
            let actual = result
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::Int64Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, [1000, 2000, 2100]);
        }
    }
}
