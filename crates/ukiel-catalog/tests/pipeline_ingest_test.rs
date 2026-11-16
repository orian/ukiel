mod common;

use serde_json::json;
use ukiel_catalog::{CatalogError, OffsetRange, PostgresCatalog, StreamBinding};
use ukiel_core::{
    CommitOp, CommitResult, Delivery, Endpoint, ErrorPolicy, HypertableId, IngestRange,
    OperationIdentity, Pipeline, PipelineDefinition, PipelineIngestIntent, StreamTable,
    StreamTableDefinition,
};

async fn source(catalog: &PostgresCatalog, name: &str) -> StreamTable {
    catalog
        .ensure_stream_table(&StreamTableDefinition {
            name: name.into(),
            topic: name.into(),
            format: "json".into(),
            schema: json!({"fields":[{"name":"tenant_id","type":"int64"}]}),
        })
        .await
        .unwrap()
}
async fn target(catalog: &PostgresCatalog, name: &str) -> HypertableId {
    catalog
        .create_hypertable(
            name,
            &json!({"fields":[{"name":"tenant_id","type":"int64"}]}),
            &json!({"columns":[]}),
            &["tenant_id".into()],
            "tenant_id",
        )
        .await
        .unwrap()
}
async fn pipeline(
    catalog: &PostgresCatalog,
    name: &str,
    source: &StreamTable,
    target: HypertableId,
) -> Pipeline {
    catalog
        .ensure_pipeline(&PipelineDefinition {
            name: name.into(),
            source: Endpoint::Kafka(source.id),
            target,
            sql: format!("SELECT tenant_id FROM {}", source.definition.name),
            delivery: Delivery::ExactlyOnce,
            error_policy: ErrorPolicy::Stall,
            event_time_column: None,
        })
        .await
        .unwrap()
}
fn ranges(topic: &str, first: i64, last: i64) -> Vec<OffsetRange> {
    vec![OffsetRange {
        topic: topic.into(),
        partition: 0,
        first,
        last,
    }]
}
fn identity(pipeline: &Pipeline, offsets: &[OffsetRange]) -> OperationIdentity {
    let ranges = offsets
        .iter()
        .map(|r| IngestRange {
            topic: r.topic.clone(),
            partition: r.partition,
            first: r.first,
            last: r.last,
        })
        .collect::<Vec<_>>();
    OperationIdentity::pipeline_ingest(
        pipeline.definition.target,
        PipelineIngestIntent {
            pipeline_id: pipeline.id,
            ranges: &ranges,
            transformation_version: 1,
        },
    )
    .unwrap()
}

#[tokio::test]
async fn physical_generation_binds_once_and_conflicting_first_binds_serialize() {
    let (_pg, catalog) = common::setup().await;
    let stream = source(&catalog, "events").await;
    let a = uuid::Uuid::new_v4();
    let b = uuid::Uuid::new_v4();
    let (a_result, b_result) = tokio::join!(
        catalog.bind_stream_topic(stream.id, a, None),
        catalog.bind_stream_topic(stream.id, b, None)
    );
    assert_eq!(
        usize::from(a_result.is_ok()) + usize::from(b_result.is_ok()),
        1
    );
    let bound = catalog.get_stream_table("events").await.unwrap();
    let id = bound.topic_id.unwrap();
    assert_eq!(
        catalog
            .bind_stream_topic(stream.id, id, None)
            .await
            .unwrap(),
        bound
    );
    assert!(
        catalog
            .bind_stream_topic(stream.id, uuid::Uuid::nil(), None)
            .await
            .is_err()
    );
    assert!(
        catalog
            .bind_stream_topic(stream.id, id, Some(uuid::Uuid::new_v4()))
            .await
            .is_err()
    );
    assert_eq!(
        catalog
            .ensure_stream_table(&stream.definition)
            .await
            .unwrap(),
        bound
    );
}

#[tokio::test]
async fn legacy_progress_is_not_adopted_until_the_operator_pins_the_generation() {
    let (_pg, catalog) = common::setup().await;
    let target = target(&catalog, "target").await;
    let offsets = ranges("events", 0, 4);
    let old_id = OperationIdentity::ingest(
        target,
        &[IngestRange {
            topic: "events".into(),
            partition: 0,
            first: 0,
            last: 4,
        }],
        1,
    )
    .unwrap();
    catalog
        .commit_with_offsets(target, CommitOp::Add { parts: vec![] }, &offsets, &old_id)
        .await
        .unwrap();
    let stream = source(&catalog, "events").await;
    let observed = uuid::Uuid::new_v4();
    assert!(catalog.pipeline_offsets(target, stream.id).await.is_err());
    assert!(
        catalog
            .bind_stream_topic(stream.id, observed, None)
            .await
            .is_err()
    );
    assert_eq!(
        catalog.get_stream_table("events").await.unwrap().topic_id,
        None
    );
    assert!(
        catalog
            .bind_stream_topic(stream.id, observed, Some(uuid::Uuid::new_v4()))
            .await
            .is_err()
    );
    catalog
        .bind_stream_topic(stream.id, observed, Some(observed))
        .await
        .unwrap();
    assert_eq!(
        catalog.pipeline_offsets(target, stream.id).await.unwrap()[&0],
        5
    );
    // A replacement topic may also have valid offset 5. Its UUID still fails.
    assert!(
        catalog
            .bind_stream_topic(stream.id, uuid::Uuid::new_v4(), None)
            .await
            .is_err()
    );
    assert_eq!(
        catalog.pipeline_offsets(target, stream.id).await.unwrap()[&0],
        5
    );
}

#[tokio::test]
async fn pipeline_replacement_resumes_the_edge_and_fanout_advances_independently() {
    let (_pg, catalog) = common::setup().await;
    let stream = source(&catalog, "events").await;
    let topic_id = uuid::Uuid::new_v4();
    catalog
        .bind_stream_topic(stream.id, topic_id, None)
        .await
        .unwrap();
    let one = target(&catalog, "one").await;
    let two = target(&catalog, "two").await;
    let v1 = pipeline(&catalog, "v1", &stream, one).await;
    let v2 = pipeline(&catalog, "v2", &stream, one).await;
    let fanout = pipeline(&catalog, "fanout", &stream, two).await;
    let binding = StreamBinding {
        stream_table_id: stream.id,
        topic_id,
    };
    let offsets = ranges("events", 0, 4);
    let id = identity(&v1, &offsets);
    let applied = catalog
        .commit_pipeline_with_offsets(one, CommitOp::Add { parts: vec![] }, &offsets, &id, binding)
        .await
        .unwrap();
    let CommitResult::Committed(commit) = applied else {
        panic!("first operation must commit");
    };
    assert_eq!(
        catalog
            .commit_pipeline_with_offsets(
                one,
                CommitOp::Add { parts: vec![] },
                &offsets,
                &id,
                binding
            )
            .await
            .unwrap(),
        CommitResult::AlreadyApplied(commit)
    );
    assert!(matches!(
        catalog
            .commit_pipeline_with_offsets(
                one,
                CommitOp::Add { parts: vec![] },
                &offsets,
                &identity(&v2, &offsets),
                binding
            )
            .await,
        Err(CatalogError::OffsetRace { .. })
    ));
    assert!(
        catalog
            .pipeline_offsets(two, stream.id)
            .await
            .unwrap()
            .is_empty()
    );
    catalog
        .commit_pipeline_with_offsets(
            two,
            CommitOp::Add { parts: vec![] },
            &offsets,
            &identity(&fanout, &offsets),
            binding,
        )
        .await
        .unwrap();
    let next = ranges("events", 5, 9);
    catalog
        .commit_pipeline_with_offsets(
            one,
            CommitOp::Add { parts: vec![] },
            &next,
            &identity(&v2, &next),
            binding,
        )
        .await
        .unwrap();
    assert_eq!(
        catalog.pipeline_offsets(one, stream.id).await.unwrap()[&0],
        10
    );
    assert_eq!(
        catalog.pipeline_offsets(two, stream.id).await.unwrap()[&0],
        5
    );
}

#[tokio::test]
async fn wrong_topic_generation_or_unmapped_progress_cannot_publish() {
    let (_pg, catalog) = common::setup().await;
    let stream = source(&catalog, "events").await;
    let target = target(&catalog, "target").await;
    let p = pipeline(&catalog, "ingest", &stream, target).await;
    let observed = uuid::Uuid::new_v4();
    catalog
        .bind_stream_topic(stream.id, observed, None)
        .await
        .unwrap();
    let binding = StreamBinding {
        stream_table_id: stream.id,
        topic_id: uuid::Uuid::new_v4(),
    };
    let offsets = ranges("events", 0, 4);
    assert!(
        catalog
            .commit_pipeline_with_offsets(
                target,
                CommitOp::Add { parts: vec![] },
                &offsets,
                &identity(&p, &offsets),
                binding
            )
            .await
            .is_err()
    );
    assert!(
        catalog
            .pipeline_offsets(target, stream.id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        catalog
            .lookup_operation(&identity(&p, &offsets))
            .await
            .unwrap(),
        ukiel_catalog::OperationLookup::Absent
    );
    let binding = StreamBinding {
        topic_id: observed,
        ..binding
    };
    let other = ranges("other", 0, 4);
    assert!(
        catalog
            .commit_pipeline_with_offsets(
                target,
                CommitOp::Add { parts: vec![] },
                &other,
                &identity(&p, &other),
                binding
            )
            .await
            .is_err()
    );
    catalog
        .commit_pipeline_with_offsets(
            target,
            CommitOp::Add { parts: vec![] },
            &offsets,
            &identity(&p, &offsets),
            binding,
        )
        .await
        .unwrap();
    let old_ranges = [IngestRange {
        topic: "events".into(),
        partition: 0,
        first: 5,
        last: 9,
    }];
    let old_id = OperationIdentity::ingest(target, &old_ranges, 1).unwrap();
    assert!(matches!(
        catalog
            .commit_with_offsets(
                target,
                CommitOp::Add { parts: vec![] },
                &ranges("events", 5, 9),
                &old_id
            )
            .await,
        Err(CatalogError::OffsetRace { .. })
    ));
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
async fn pipeline_lost_ack_and_late_different_output_resolve_by_source_identity() {
    use ukiel_catalog::{CommitFault, OperationLookup};
    use ukiel_core::PartMeta;
    let (_pg, catalog) = common::setup().await;
    let stream = source(&catalog, "events").await;
    let topic_id = uuid::Uuid::new_v4();
    catalog
        .bind_stream_topic(stream.id, topic_id, None)
        .await
        .unwrap();
    let binding = StreamBinding {
        stream_table_id: stream.id,
        topic_id,
    };
    for (index, fault) in [
        CommitFault::BeforeCommit,
        CommitFault::AfterCommitBeforeReturn,
    ]
    .into_iter()
    .enumerate()
    {
        let target = target(&catalog, &format!("target_{index}")).await;
        let p = pipeline(&catalog, &format!("pipeline_{index}"), &stream, target).await;
        let offsets = ranges("events", 0, 4);
        let id = identity(&p, &offsets);
        catalog.arm_commit_fault(fault);
        let error = catalog
            .commit_pipeline_with_offsets(
                target,
                CommitOp::Add { parts: vec![] },
                &offsets,
                &id,
                binding,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, CatalogError::AmbiguousMutation { .. }));
        let lookup = catalog.lookup_operation(&id).await.unwrap();
        if fault == CommitFault::BeforeCommit {
            assert_eq!(lookup, OperationLookup::Absent);
        } else {
            assert!(matches!(lookup, OperationLookup::Committed(_)));
        }
        catalog
            .commit_pipeline_with_offsets(
                target,
                CommitOp::Add { parts: vec![] },
                &offsets,
                &id,
                binding,
            )
            .await
            .unwrap();
        let next = ranges("events", 5, 9);
        catalog
            .commit_pipeline_with_offsets(
                target,
                CommitOp::Add { parts: vec![] },
                &next,
                &identity(&p, &next),
                binding,
            )
            .await
            .unwrap();
        let different = PartMeta {
            path: "late-different-output.parquet".into(),
            partition_values: json!({}),
            packing_key_min: 1,
            packing_key_max: 1,
            row_count: 1,
            size_bytes: 1,
            level: 0,
            column_stats: None,
        };
        assert!(matches!(
            catalog
                .commit_pipeline_with_offsets(
                    target,
                    CommitOp::Add {
                        parts: vec![different]
                    },
                    &offsets,
                    &id,
                    binding
                )
                .await
                .unwrap(),
            CommitResult::AlreadyApplied(_)
        ));
        assert!(
            catalog.live_parts(target, None).await.unwrap().is_empty(),
            "an empty first result cannot be replaced by a later non-empty attempt"
        );
        assert_eq!(
            catalog.pipeline_offsets(target, stream.id).await.unwrap()[&0],
            10
        );
    }
}
