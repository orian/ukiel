use rdkafka::{
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    config::ClientConfig,
    producer::{FutureProducer, FutureRecord},
};
use serde_json::json;
use std::time::Duration;
use testcontainers_modules::{
    kafka::apache::{KAFKA_PORT, Kafka},
    postgres::Postgres,
    testcontainers::runners::AsyncRunner,
};
use ukiel_catalog::{OffsetRange, PostgresCatalog, StreamBinding};
use ukiel_core::{
    CommitOp, Delivery, Endpoint, ErrorPolicy, IngestRange, OperationIdentity, PipelineDefinition,
    PipelineIngestIntent, StreamTableDefinition,
};
use ukiel_ingest::topic::TopicInspector;

#[tokio::test(flavor = "multi_thread")]
async fn broker_uuid_recreation_is_rejected_even_with_valid_saved_offset() {
    let pg = Postgres::default().start().await.unwrap();
    let kafka = Kafka::default().start().await.unwrap();
    let brokers = format!(
        "127.0.0.1:{}",
        kafka.get_host_port_ipv4(KAFKA_PORT).await.unwrap()
    );
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(10)));
    let inspector = TopicInspector::new(&brokers).unwrap();
    assert!(inspector.describe("absent").await.is_err());
    assert!(
        !admin
            .inner()
            .fetch_metadata(None, Duration::from_secs(10))
            .unwrap()
            .topics()
            .iter()
            .any(|t| t.name() == "absent"),
        "inspection must not auto-create a topic"
    );
    let topic = NewTopic::new("events", 1, TopicReplication::Fixed(1))
        .set("message.timestamp.type", "LogAppendTime");
    for result in admin.create_topics(&[topic], &opts).await.unwrap() {
        result.unwrap();
    }
    inspector.require_append_time("events").await.unwrap();
    let old = inspector.describe("events").await.unwrap();
    assert_eq!(old.partitions, [0]);
    assert!(!old.topic_id.is_nil());

    let catalog = PostgresCatalog::connect(&format!(
        "postgres://postgres:postgres@127.0.0.1:{}/postgres",
        pg.get_host_port_ipv4(5432).await.unwrap()
    ))
    .await
    .unwrap();
    catalog.migrate().await.unwrap();
    let schema = json!({"fields":[{"name":"tenant_id","type":"int64"}]});
    let target = catalog
        .create_hypertable(
            "target",
            &schema,
            &json!({"columns":[]}),
            &["tenant_id".into()],
            "tenant_id",
        )
        .await
        .unwrap();
    let stream = catalog
        .ensure_stream_table(&StreamTableDefinition {
            name: "input".into(),
            topic: "events".into(),
            format: "json".into(),
            schema,
        })
        .await
        .unwrap();
    let pipeline = catalog
        .ensure_pipeline(&PipelineDefinition {
            name: "ingest".into(),
            source: Endpoint::Kafka(stream.id),
            target,
            sql: "SELECT tenant_id FROM input WHERE false".into(),
            delivery: Delivery::ExactlyOnce,
            error_policy: ErrorPolicy::Stall,
            event_time_column: None,
        })
        .await
        .unwrap();
    catalog
        .bind_stream_topic(stream.id, old.topic_id, None)
        .await
        .unwrap();
    let source_ranges = [IngestRange {
        topic: "events".into(),
        partition: 0,
        first: 0,
        last: 1,
    }];
    let identity = OperationIdentity::pipeline_ingest(
        target,
        PipelineIngestIntent {
            pipeline_id: pipeline.id,
            ranges: &source_ranges,
            transformation_version: 1,
        },
    )
    .unwrap();
    catalog
        .commit_pipeline_with_offsets(
            target,
            CommitOp::Add { parts: vec![] },
            &[OffsetRange {
                topic: "events".into(),
                partition: 0,
                first: 0,
                last: 1,
            }],
            &identity,
            StreamBinding {
                stream_table_id: stream.id,
                topic_id: old.topic_id,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        catalog.pipeline_offsets(target, stream.id).await.unwrap()[&0],
        2
    );

    for result in admin.delete_topics(&["events"], &opts).await.unwrap() {
        result.unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    // Observe broker convergence; topic deletion acknowledgement is not a sleep.
    loop {
        let topic = NewTopic::new("events", 1, TopicReplication::Fixed(1))
            .set("message.timestamp.type", "LogAppendTime");
        let result = admin.create_topics(&[topic], &opts).await.unwrap();
        if result.into_iter().all(|r| r.is_ok()) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let fresh = loop {
        if let Ok(snapshot) = inspector.describe("events").await
            && snapshot.topic_id != old.topic_id
        {
            break snapshot;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("message.timeout.ms", "10000")
        .create()
        .unwrap();
    for i in 0..5 {
        let delivery = producer
            .send(
                FutureRecord::<(), _>::to("events")
                    .payload("{}")
                    .partition(0),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        assert_eq!(delivery.offset, i);
    }
    assert!(
        catalog
            .bind_stream_topic(stream.id, fresh.topic_id, None)
            .await
            .is_err(),
        "offset 2 is valid in the new log; only the UUID detects the skipped prefix"
    );
    assert_eq!(
        catalog.pipeline_offsets(target, stream.id).await.unwrap()[&0],
        2
    );
    assert_eq!(
        catalog.get_stream_table("input").await.unwrap().topic_id,
        Some(old.topic_id)
    );

    for result in admin
        .create_topics(
            &[NewTopic::new(
                "producer-time",
                1,
                TopicReplication::Fixed(1),
            )],
            &opts,
        )
        .await
        .unwrap()
    {
        result.unwrap();
    }
    assert!(
        inspector
            .require_append_time("producer-time")
            .await
            .is_err()
    );
}
