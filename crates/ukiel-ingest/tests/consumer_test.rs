use std::sync::Arc;
use std::time::Duration;

use object_store::ObjectStore;
use object_store::memory::InMemory;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::json;
use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio_util::sync::CancellationToken;
use ukiel_catalog::PostgresCatalog;
use ukiel_core::{CommitOp, HypertableId, PartMeta};
use ukiel_ingest::config::IngestConfig;
use ukiel_ingest::consumer::IngestWorker;

const TOPIC: &str = "events";
const DAY1_TS: i64 = 1_000; // 1970-01-01
const DAY2_TS: i64 = 90_000_000; // 1970-01-02

async fn define_pipeline(catalog: &PostgresCatalog, target: HypertableId) -> String {
    use ukiel_core::{Delivery, Endpoint, ErrorPolicy, PipelineDefinition, StreamTableDefinition};
    let stream = catalog
        .ensure_stream_table(&StreamTableDefinition {
            name: "raw_events".into(),
            topic: TOPIC.into(),
            format: "json".into(),
            schema: json!({"fields": [
                {"name":"tenant_id","type":"int64","nullable":false},
                {"name":"ts","type":"timestamp_ms","nullable":false},
                {"name":"payload","type":"utf8"}
            ]}),
        })
        .await
        .unwrap();
    let name = "events_ingest_v1".to_string();
    catalog.ensure_pipeline(&PipelineDefinition {
        name: name.clone(), source: Endpoint::Kafka(stream.id), target,
        sql: "SELECT tenant_id, ts, payload, to_char(to_timestamp_millis(ts), '%Y-%m-%d') AS day FROM raw_events".into(),
        delivery: Delivery::ExactlyOnce, error_policy: ErrorPolicy::Stall,
        event_time_column: Some("ts".into()),
    }).await.unwrap();
    name
}

async fn provision_topic(brokers: &str) {
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    let results = admin
        .create_topics(
            &[NewTopic::new(TOPIC, 1, TopicReplication::Fixed(1))
                .set("message.timestamp.type", "LogAppendTime")],
            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(10))),
        )
        .await
        .unwrap();
    assert!(results.into_iter().all(|r| r.is_ok()));
}

async fn produce(producer: &FutureProducer, tenant: i64, ts: i64) {
    let payload = json!({"tenant_id": tenant, "ts": ts, "payload": "x"}).to_string();
    producer
        .send(
            FutureRecord::<(), _>::to(TOPIC).payload(&payload),
            Duration::from_secs(10),
        )
        .await
        .map_err(|(e, _)| e)
        .expect("produce");
}

async fn wait_for_parts(catalog: &PostgresCatalog, ht: HypertableId, min_parts: usize) -> usize {
    for _ in 0..120 {
        let n = catalog.live_parts(ht, None).await.unwrap().len();
        if n >= min_parts {
            return n;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("timed out waiting for {min_parts} parts");
}

/// Waits on *rows*, not on part count. How many parts a flush produces is a
/// scheduling detail — a time-based tick can split one day's rows across two —
/// so waiting for a part count can be satisfied by the previous round's own
/// splits and let the assertion race the flush it is meant to observe.
async fn wait_for_rows(catalog: &PostgresCatalog, ht: HypertableId, min_rows: i64) -> i64 {
    for _ in 0..120 {
        let rows: i64 = catalog
            .live_parts(ht, None)
            .await
            .unwrap()
            .iter()
            .map(|p| p.meta.row_count)
            .sum();
        if rows >= min_rows {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("timed out waiting for {min_rows} rows");
}

#[tokio::test(flavor = "multi_thread")]
async fn consumes_flushes_and_resumes_exactly_once() {
    let pg = Postgres::default().start().await.expect("postgres");
    let pg_port = pg.get_host_port_ipv4(5432).await.unwrap();
    let kafka = Kafka::default().start().await.expect("kafka");
    let brokers = format!(
        "127.0.0.1:{}",
        kafka.get_host_port_ipv4(KAFKA_PORT).await.unwrap()
    );

    let catalog = PostgresCatalog::connect(&format!(
        "postgres://postgres:postgres@127.0.0.1:{pg_port}/postgres"
    ))
    .await
    .unwrap();
    catalog.migrate().await.unwrap();
    let ht_id = catalog
        .create_hypertable(
            "events",
            &json!({"fields": [
                {"name": "tenant_id", "type": "int64"},
                {"name": "ts", "type": "timestamp_ms"},
                {"name": "payload", "type": "utf8"}
            ]}),
            &json!({"columns": ["day"]}),
            &["tenant_id".to_string(), "ts".to_string()],
            "tenant_id",
        )
        .await
        .unwrap();

    let pipeline = define_pipeline(&catalog, ht_id).await;
    provision_topic(&brokers).await;
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("message.timeout.ms", "10000")
        .create()
        .unwrap();

    // Round 1: 6 messages over two days.
    for tenant in 1..=3 {
        produce(&producer, tenant, DAY1_TS).await;
        produce(&producer, tenant, DAY2_TS).await;
    }

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let config = IngestConfig {
        brokers: brokers.clone(),
        group_id: "ukiel-test".into(),
        flush_interval_ms: 500,
        max_buffer_rows: 10_000,
        l0_slowdown_parts: 30,
        l0_stop_parts: 200,
        warn_partitions_per_flush: 64,
        pipelines: vec![pipeline],
        ..IngestConfig::default()
    };

    let worker = IngestWorker::new(catalog.clone(), store.clone(), config.clone());
    let shutdown = CancellationToken::new();
    let handle = {
        let token = shutdown.clone();
        tokio::spawn(async move { worker.run(token).await })
    };

    // Two day-partitions -> at least 2 parts, and all six rows.
    wait_for_parts(&catalog, ht_id, 2).await;
    wait_for_rows(&catalog, ht_id, 6).await;
    shutdown.cancel();
    handle.await.unwrap().unwrap();

    let parts = catalog.live_parts(ht_id, None).await.unwrap();
    let rows_round1: i64 = parts.iter().map(|p| p.meta.row_count).sum();
    assert_eq!(rows_round1, 6);
    let offsets = catalog.ingest_offsets(ht_id, TOPIC).await.unwrap();
    assert_eq!(
        offsets.values().sum::<i64>(),
        6,
        "next_offset must equal produced count"
    );

    // Round 2: restart from catalog offsets; must not re-ingest old rows.
    for tenant in 4..=6 {
        produce(&producer, tenant, DAY1_TS).await;
    }
    let worker = IngestWorker::new(catalog.clone(), store.clone(), config);
    let shutdown = CancellationToken::new();
    let handle = {
        let token = shutdown.clone();
        tokio::spawn(async move { worker.run(token).await })
    };
    wait_for_rows(&catalog, ht_id, 9).await;
    shutdown.cancel();
    handle.await.unwrap().unwrap();

    let parts = catalog.live_parts(ht_id, None).await.unwrap();
    let total_rows: i64 = parts.iter().map(|p| p.meta.row_count).sum();
    assert_eq!(total_rows, 9, "restart must not duplicate rows");
    let offsets = catalog.ingest_offsets(ht_id, TOPIC).await.unwrap();
    assert_eq!(offsets.values().sum::<i64>(), 9);
}

#[tokio::test(flavor = "multi_thread")]
async fn backpressure_defers_flushes_until_pressure_clears() {
    let pg = Postgres::default().start().await.expect("postgres");
    let pg_port = pg.get_host_port_ipv4(5432).await.unwrap();
    let kafka = Kafka::default().start().await.expect("kafka");
    let brokers = format!(
        "127.0.0.1:{}",
        kafka.get_host_port_ipv4(KAFKA_PORT).await.unwrap()
    );

    let catalog = PostgresCatalog::connect(&format!(
        "postgres://postgres:postgres@127.0.0.1:{pg_port}/postgres"
    ))
    .await
    .unwrap();
    catalog.migrate().await.unwrap();
    let ht_id = catalog
        .create_hypertable(
            "events",
            &json!({"fields": [
                {"name": "tenant_id", "type": "int64"},
                {"name": "ts", "type": "timestamp_ms"},
                {"name": "payload", "type": "utf8"}
            ]}),
            &json!({"columns": ["day"]}),
            &["tenant_id".to_string(), "ts".to_string()],
            "tenant_id",
        )
        .await
        .unwrap();

    // Pre-seed the produced rows' partition with 3 live L0 parts, at the stop
    // threshold. (The count is what backpressure reads; no objects needed.)
    let partition = json!({ "day": "1970-01-01" }); // DAY1_TS = 1000ms
    catalog
        .commit(
            ht_id,
            CommitOp::Add {
                parts: (0..3)
                    .map(|i| PartMeta {
                        path: format!("seed-{i}.parquet"),
                        partition_values: partition.clone(),
                        packing_key_min: 1,
                        packing_key_max: 1,
                        row_count: 1,
                        size_bytes: 1,
                        level: 0,
                        column_stats: None,
                    })
                    .collect(),
            },
            None,
        )
        .await
        .unwrap();

    let pipeline = define_pipeline(&catalog, ht_id).await;
    provision_topic(&brokers).await;
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("message.timeout.ms", "10000")
        .create()
        .unwrap();
    for tenant in 1..=3 {
        produce(&producer, tenant, DAY1_TS).await;
    }

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let config = IngestConfig {
        brokers: brokers.clone(),
        group_id: "ukiel-bp-test".into(),
        flush_interval_ms: 300,
        max_buffer_rows: 10_000,
        l0_slowdown_parts: 3,
        l0_stop_parts: 3, // 3 seeds -> stop band -> defer every tick
        warn_partitions_per_flush: 64,
        pipelines: vec![pipeline],
        ..IngestConfig::default()
    };

    let worker = IngestWorker::new(catalog.clone(), store.clone(), config);
    let shutdown = CancellationToken::new();
    let handle = {
        let token = shutdown.clone();
        tokio::spawn(async move { worker.run(token).await })
    };

    // Deferred: several flush intervals pass with no new part and no offset
    // advance (exactly-once holds through backpressure).
    tokio::time::sleep(Duration::from_secs(3)).await;
    let live = catalog.live_parts(ht_id, None).await.unwrap();
    assert_eq!(
        live.len(),
        3,
        "under backpressure only the 3 seeds are live"
    );
    let offsets = catalog.ingest_offsets(ht_id, TOPIC).await.unwrap();
    assert_eq!(
        offsets.values().sum::<i64>(),
        0,
        "offsets must not advance while flushes are deferred"
    );

    // Clear pressure: tombstone the seeds. The next tick flushes the buffer.
    let seed_ids: Vec<_> = live.iter().map(|p| p.id).collect();
    catalog
        .commit(ht_id, CommitOp::Delete { parts: seed_ids }, None)
        .await
        .unwrap();

    wait_for_parts(&catalog, ht_id, 1).await;
    shutdown.cancel();
    handle.await.unwrap().unwrap();

    let parts = catalog.live_parts(ht_id, None).await.unwrap();
    let rows: i64 = parts.iter().map(|p| p.meta.row_count).sum();
    assert_eq!(rows, 3, "all deferred rows flush once pressure clears");
    let offsets = catalog.ingest_offsets(ht_id, TOPIC).await.unwrap();
    assert_eq!(offsets.values().sum::<i64>(), 3);
}

/// Plan 42: one route's catalog failure must take the WHOLE ingest worker down.
///
/// Routes share a catalog and a `group.id`. If a sibling kept polling and
/// committing while another route's role was degraded, the fleet would have a
/// half-degraded ingest that is still consuming — and the recovery contract
/// ("drop everything, reload offsets from authority, re-seek") would be a lie
/// for the half that never stopped.
#[tokio::test(flavor = "multi_thread")]
async fn invalid_selection_stops_every_pipeline_before_readiness() {
    let pg = Postgres::default().start().await.expect("postgres");
    let pg_port = pg.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{pg_port}/postgres");
    let catalog = PostgresCatalog::connect(&url).await.unwrap();
    catalog.migrate().await.unwrap();

    let schema = json!({"fields": [
        {"name": "tenant_id", "type": "int64"},
        {"name": "ts", "type": "timestamp_ms"},
        {"name": "payload", "type": "utf8"}
    ]});
    // One valid definition and one missing selection: neither may start.
    let ht_id = catalog
        .create_hypertable(
            "events",
            &schema,
            &json!({"columns": ["day"]}),
            &["tenant_id".to_string(), "ts".to_string()],
            "tenant_id",
        )
        .await
        .unwrap();

    let kafka = Kafka::default().start().await.expect("kafka");
    let brokers = format!(
        "127.0.0.1:{}",
        kafka.get_host_port_ipv4(KAFKA_PORT).await.unwrap()
    );

    let pipeline = define_pipeline(&catalog, ht_id).await;
    let ready_fired = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = ready_fired.clone();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let config = IngestConfig {
        brokers,
        group_id: "ukiel-multiroute".into(),
        flush_interval_ms: 500,
        max_buffer_rows: 10_000,
        l0_slowdown_parts: 30,
        l0_stop_parts: 200,
        warn_partitions_per_flush: 64,
        pipelines: vec![pipeline, "missing_pipeline".into()],
        ready: Some(ukiel_core::ReadySignal::new(move || {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        })),
        ..IngestConfig::default()
    };

    let worker = IngestWorker::new(catalog.clone(), store, config);
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        worker.run(CancellationToken::new()),
    )
    .await
    .expect("the worker must fail, not hang");

    assert!(
        result.is_err(),
        "a route whose hypertable cannot be read fails the whole worker"
    );
    // And the role never claimed to be ready: readiness needs EVERY route to
    // have positioned itself from the catalog, so a half-started ingest is
    // reported as what it is.
    assert_eq!(
        ready_fired.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "ingest must not report ready while a route never reconciled"
    );
}

// ---------------------------------------------------------------------------
// Plan 43: the ingest operation identity is the offsets, and nothing else.
// ---------------------------------------------------------------------------

use ukiel_catalog::{OffsetRange, OperationLookup};
use ukiel_core::{CommitResult, OperationError};
use ukiel_ingest::flusher::{INGEST_TRANSFORMATION_VERSION, ingest_identity};

fn range(topic: &str, partition: i32, first: i64, last: i64) -> OffsetRange {
    OffsetRange {
        topic: topic.into(),
        partition,
        first,
        last,
    }
}

#[test]
fn the_ingest_identity_is_stable_across_range_enumeration_order() {
    let ht = HypertableId(1);
    let a = ingest_identity(ht, &[range("events", 1, 10, 19), range("events", 0, 0, 9)]).unwrap();
    let b = ingest_identity(ht, &[range("events", 0, 0, 9), range("events", 1, 10, 19)]).unwrap();
    assert_eq!(
        a.key(),
        b.key(),
        "the order the flusher happened to collect its ranges in is not intent"
    );

    // Every field of the intent is load-bearing.
    for other in [
        ingest_identity(HypertableId(2), &[range("events", 0, 0, 9)]).unwrap(),
        ingest_identity(ht, &[range("other", 0, 0, 9)]).unwrap(),
        ingest_identity(ht, &[range("events", 1, 0, 9)]).unwrap(),
        ingest_identity(ht, &[range("events", 0, 0, 10)]).unwrap(),
    ] {
        assert_ne!(a.key(), other.key());
    }
    assert_eq!(INGEST_TRANSFORMATION_VERSION, 1);
}

#[test]
fn a_malformed_batch_fails_before_it_costs_an_upload() {
    // Overlapping ranges on one partition are a consumer bug. Hashing them would
    // hide it behind a stable-looking key; the flusher builds the identity
    // before it registers intent or uploads a byte, so the bug surfaces here.
    let err = ingest_identity(
        HypertableId(1),
        &[range("events", 0, 0, 9), range("events", 0, 9, 12)],
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            ukiel_ingest::IngestError::Operation(OperationError::OverlappingOffsetRanges { .. })
        ),
        "{err:?}"
    );
}

/// The lost-acknowledgement case, end to end at the catalog boundary: the same
/// offsets, re-flushed with *different* output objects, must reconcile to the
/// original commit rather than double-applying.
#[tokio::test]
async fn a_replayed_flush_reconciles_to_the_original_commit() {
    let pg = Postgres::default().start().await.unwrap();
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let catalog = PostgresCatalog::connect(&url).await.unwrap();
    catalog.migrate().await.unwrap();
    let ht = catalog
        .create_hypertable(
            "events",
            &json!({"fields": [
                {"name": "tenant_id", "type": "int64"},
                {"name": "ts", "type": "timestamp_ms"}
            ]}),
            &json!({"columns": ["day"]}),
            &["tenant_id".to_string()],
            "tenant_id",
        )
        .await
        .unwrap();

    let offsets = [range("events", 0, 0, 99)];
    let identity = ingest_identity(ht, &offsets).unwrap();
    assert_eq!(
        catalog.lookup_operation(&identity).await.unwrap(),
        OperationLookup::Absent
    );

    let part = |path: &str| PartMeta {
        path: path.to_string(),
        partition_values: json!({"day": "2026-07-01"}),
        packing_key_min: 1,
        packing_key_max: 1,
        row_count: 100,
        size_bytes: 100,
        level: 0,
        column_stats: None,
    };

    let CommitResult::Committed(first) = catalog
        .commit_with_offsets(
            ht,
            CommitOp::Add {
                parts: vec![part("first.parquet")],
            },
            &offsets,
            &identity,
        )
        .await
        .unwrap()
    else {
        panic!("expected a commit")
    };
    assert_eq!(
        catalog.lookup_operation(&identity).await.unwrap(),
        OperationLookup::Committed(first)
    );

    // The retry re-read the same Kafka offsets, re-encoded them, and uploaded to
    // fresh paths — as any retry must, since paths carry a UUID.
    let replay = catalog
        .commit_with_offsets(
            ht,
            CommitOp::Add {
                parts: vec![part("retry.parquet")],
            },
            &offsets,
            &ingest_identity(ht, &offsets).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay, CommitResult::AlreadyApplied(first));

    let live = catalog.live_parts(ht, None).await.unwrap();
    assert_eq!(live.len(), 1, "the replay applied nothing");
    assert_eq!(live[0].meta.path, "first.parquet");
    assert_eq!(
        catalog.ingest_offsets(ht, "events").await.unwrap().get(&0),
        Some(&100),
        "offsets advanced exactly once"
    );

    // And a *genuinely different* operation that overlaps an already-consumed
    // range is still an OffsetRace — a second ingest worker on one topic, not a
    // retry. Idempotency answers duplicate intent; it does not replace the CAS.
    let overlapping = [range("events", 0, 50, 149)];
    let err = catalog
        .commit_with_offsets(
            ht,
            CommitOp::Add {
                parts: vec![part("duplicate-worker.parquet")],
            },
            &overlapping,
            &ingest_identity(ht, &overlapping).unwrap(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, ukiel_catalog::CatalogError::OffsetRace { .. }),
        "{err:?}"
    );
    assert_eq!(catalog.live_parts(ht, None).await.unwrap().len(), 1);
}

/// One stream fans out to independent edges. Empty and skipped output must be
/// durable outcomes, while a stalled edge must leave every offset replayable.
#[tokio::test(flavor = "multi_thread")]
async fn sql_fanout_empty_skip_stall_replacement_and_budget_contract() {
    use ukiel_core::{CommitId, Endpoint, ErrorPolicy};
    let pg = Postgres::default().start().await.unwrap();
    let catalog = PostgresCatalog::connect(&format!(
        "postgres://postgres:postgres@127.0.0.1:{}/postgres",
        pg.get_host_port_ipv4(5432).await.unwrap()
    ))
    .await
    .unwrap();
    catalog.migrate().await.unwrap();
    let kafka = Kafka::default().start().await.unwrap();
    let brokers = format!(
        "127.0.0.1:{}",
        kafka.get_host_port_ipv4(KAFKA_PORT).await.unwrap()
    );
    provision_topic(&brokers).await;
    let mut targets = Vec::new();
    for name in ["normal", "filtered", "skipped", "stalled", "budget"] {
        targets.push(
            catalog
                .create_hypertable(
                    name,
                    &json!({"fields":[
                        {"name":"tenant_id","type":"int64"},
                        {"name":"ts","type":"timestamp_ms"},
                        {"name":"payload","type":"utf8"}
                    ]}),
                    &json!({"columns":["day"]}),
                    &["tenant_id".into(), "ts".into()],
                    "tenant_id",
                )
                .await
                .unwrap(),
        );
    }
    let normal = define_pipeline(&catalog, targets[0]).await;
    let definition = catalog.get_pipeline(&normal).await.unwrap().definition;
    for (name, target, sql, policy) in [
        (
            "filtered",
            targets[1],
            "SELECT tenant_id,ts,payload,'filtered' AS day FROM raw_events WHERE tenant_id<0",
            ErrorPolicy::Stall,
        ),
        (
            "skipped",
            targets[2],
            "SELECT tenant_id,CAST(payload AS BIGINT) AS ts,payload,'skip' AS day FROM raw_events",
            ErrorPolicy::Skip,
        ),
        (
            "stalled",
            targets[3],
            "SELECT tenant_id,CAST(payload AS BIGINT) AS ts,payload,'stall' AS day FROM raw_events",
            ErrorPolicy::Stall,
        ),
        (
            "budget",
            targets[4],
            "SELECT tenant_id,ts,payload,'budget' AS day FROM raw_events",
            ErrorPolicy::Skip,
        ),
        (
            "unselected_invalid",
            targets[0],
            "SELECT missing FROM no_such_source",
            ErrorPolicy::Stall,
        ),
    ] {
        catalog
            .ensure_pipeline(&ukiel_core::PipelineDefinition {
                name: name.into(),
                target,
                sql: sql.into(),
                error_policy: policy,
                ..definition.clone()
            })
            .await
            .unwrap();
    }
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    for tenant in 1..=5 {
        produce(&producer, tenant, DAY1_TS).await;
    }
    for bad in ["not-json", "{}"] {
        producer
            .send(
                FutureRecord::<(), _>::to(TOPIC).payload(bad),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let config = IngestConfig {
        brokers: brokers.clone(),
        pipelines: vec![
            normal.clone(),
            "filtered".into(),
            "skipped".into(),
            "stalled".into(),
        ],
        flush_interval_ms: 100,
        ..Default::default()
    };
    let shutdown = CancellationToken::new();
    let worker = IngestWorker::new(catalog.clone(), store.clone(), config.clone());
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    for target in &targets[..3] {
        wait_offset(&catalog, *target, 7).await;
    }
    assert_eq!(wait_for_rows(&catalog, targets[0], 5).await, 5);
    for target in &targets[1..3] {
        assert!(catalog.live_parts(*target, None).await.unwrap().is_empty());
        let changes = catalog
            .changes_since(*target, CommitId(0), 100)
            .await
            .unwrap();
        assert!(
            !changes.is_empty(),
            "empty outcomes need a durable identified ADD"
        );
        assert!(
            changes
                .iter()
                .all(|c| c.kind == "add" && c.added.is_empty())
        );
    }
    assert!(
        catalog
            .ingest_offsets(targets[3], TOPIC)
            .await
            .unwrap()
            .is_empty()
    );
    // Healthy siblings keep consuming while the stalled pipeline stops receiving.
    for tenant in 6..=8 {
        produce(&producer, tenant, DAY2_TS).await;
    }
    for target in &targets[..3] {
        wait_offset(&catalog, *target, 10).await;
    }
    assert!(
        catalog
            .ingest_offsets(targets[3], TOPIC)
            .await
            .unwrap()
            .is_empty()
    );
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // A new immutable SQL definition shares the filtered edge's saved offset.
    let replacement = ukiel_core::PipelineDefinition { name:"filtered_v2".into(), target:targets[1], sql:"SELECT tenant_id,ts,CAST(now() AS VARCHAR) AS payload,'replacement' AS day FROM raw_events".into(), ..definition.clone() };
    catalog.ensure_pipeline(&replacement).await.unwrap();
    let shutdown = CancellationToken::new();
    let worker = IngestWorker::new(
        catalog.clone(),
        store.clone(),
        IngestConfig {
            pipelines: vec![replacement.name],
            ..config.clone()
        },
    );
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    produce(&producer, 9, DAY2_TS).await;
    wait_offset(&catalog, targets[1], 11).await;
    shutdown.cancel();
    handle.await.unwrap().unwrap();
    let parts = catalog.live_parts(targets[1], None).await.unwrap();
    assert_eq!(
        parts.iter().map(|p| p.meta.row_count).sum::<i64>(),
        1,
        "replacement must not replay the filtered prefix"
    );
    assert!(
        parts
            .iter()
            .all(|p| p.meta.partition_values == json!({"day":"replacement"}))
    );

    // Resource errors cannot be converted into a configured skip.
    let result = IngestWorker::new(
        catalog.clone(),
        store.clone(),
        IngestConfig {
            pipelines: vec!["budget".into()],
            output_bytes: 1,
            ..config.clone()
        },
    )
    .run(CancellationToken::new())
    .await;
    assert!(
        matches!(
            result,
            Err(ukiel_ingest::IngestError::Pipeline(
                ukiel_pipeline::PipelineError::BudgetExceeded { .. }
            ))
        ),
        "{result:?}"
    );
    assert!(
        catalog
            .ingest_offsets(targets[4], TOPIC)
            .await
            .unwrap()
            .is_empty()
    );

    // New physical partitions start at zero; existing partitions keep their edge cursor.
    use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions};
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    assert!(
        admin
            .create_partitions(
                &[NewPartitions::new(TOPIC, 2)],
                &AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)))
            )
            .await
            .unwrap()
            .into_iter()
            .all(|r| r.is_ok())
    );
    let payload = json!({"tenant_id":10,"ts":DAY2_TS,"payload":"new-partition"}).to_string();
    // The original producer can still cache the old partition count.
    let inspector = ukiel_ingest::topic::TopicInspector::new(&brokers).unwrap();
    for _ in 0..100 {
        if inspector.describe(TOPIC).await.unwrap().partitions.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let partition_producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    partition_producer
        .send(
            FutureRecord::<(), _>::to(TOPIC)
                .partition(1)
                .payload(&payload),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    let token = CancellationToken::new();
    let worker = IngestWorker::new(
        catalog.clone(),
        store.clone(),
        IngestConfig {
            pipelines: vec![normal.clone()],
            ..config.clone()
        },
    );
    let run_token = token.clone();
    let handle = tokio::spawn(async move { worker.run(run_token).await });
    wait_offset(&catalog, targets[0], 12).await;
    token.cancel();
    handle.await.unwrap().unwrap();
    let offsets = catalog.ingest_offsets(targets[0], TOPIC).await.unwrap();
    assert_eq!(offsets[&0], 11);
    assert_eq!(offsets[&1], 1);
    assert_eq!(wait_for_rows(&catalog, targets[0], 10).await, 10);

    // An offset outside the live log is an error, never a reset to earliest/latest.
    let budget = catalog.get_pipeline("budget").await.unwrap();
    let stream = catalog.get_stream_table("raw_events").await.unwrap();
    let ranges = [ukiel_core::IngestRange {
        topic: TOPIC.into(),
        partition: 0,
        first: 0,
        last: 99,
    }];
    let identity = ukiel_core::OperationIdentity::pipeline_ingest(
        targets[4],
        ukiel_core::PipelineIngestIntent {
            pipeline_id: budget.id,
            ranges: &ranges,
            transformation_version: 1,
        },
    )
    .unwrap();
    catalog
        .commit_pipeline_with_offsets(
            targets[4],
            CommitOp::Add { parts: vec![] },
            &[ukiel_catalog::OffsetRange {
                topic: TOPIC.into(),
                partition: 0,
                first: 0,
                last: 99,
            }],
            &identity,
            ukiel_catalog::StreamBinding {
                stream_table_id: stream.id,
                topic_id: stream.topic_id.unwrap(),
            },
        )
        .await
        .unwrap();
    let result = IngestWorker::new(
        catalog.clone(),
        store.clone(),
        IngestConfig {
            pipelines: vec!["budget".into()],
            ..config.clone()
        },
    )
    .run(CancellationToken::new())
    .await;
    assert!(
        matches!(result,Err(ukiel_ingest::IngestError::Config(message)) if message.contains("refusing reset"))
    );
    assert_eq!(
        catalog.ingest_offsets(targets[4], TOPIC).await.unwrap()[&0],
        100
    );

    // Invalid whole selections fail before any consumer is positioned.
    let duplicate = ukiel_core::PipelineDefinition {
        name: "duplicate_edge".into(),
        ..definition.clone()
    };
    catalog.ensure_pipeline(&duplicate).await.unwrap();
    let wrong = ukiel_core::PipelineDefinition {
        name: "parquet".into(),
        source: Endpoint::Parquet(targets[0]),
        target: targets[4],
        sql: "SELECT * FROM normal".into(),
        ..definition
    };
    catalog.ensure_pipeline(&wrong).await.unwrap();
    for names in [
        vec![],
        vec![normal.clone(), normal.clone()],
        vec![normal.clone(), duplicate.name],
        vec!["parquet".into()],
        vec![normal, "absent".into()],
    ] {
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            IngestWorker::new(
                catalog.clone(),
                store.clone(),
                IngestConfig {
                    pipelines: names,
                    ..config.clone()
                },
            )
            .run(CancellationToken::new()),
        )
        .await
        .unwrap();
        assert!(result.is_err());
    }
}

async fn wait_offset(catalog: &PostgresCatalog, target: HypertableId, expected: i64) {
    for _ in 0..200 {
        if catalog
            .ingest_offsets(target, TOPIC)
            .await
            .unwrap()
            .values()
            .sum::<i64>()
            == expected
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("target {} never reached offset {expected}", target.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn all_poison_flush_advances_identified_progress_without_running_count_sql() {
    let pg = Postgres::default().start().await.unwrap();
    let catalog = PostgresCatalog::connect(&format!(
        "postgres://postgres:postgres@127.0.0.1:{}/postgres",
        pg.get_host_port_ipv4(5432).await.unwrap()
    ))
    .await
    .unwrap();
    catalog.migrate().await.unwrap();
    let kafka = Kafka::default().start().await.unwrap();
    let brokers = format!(
        "127.0.0.1:{}",
        kafka.get_host_port_ipv4(KAFKA_PORT).await.unwrap()
    );
    provision_topic(&brokers).await;
    let target = catalog.create_hypertable("events",&json!({"fields":[
        {"name":"tenant_id","type":"int64"},{"name":"ts","type":"timestamp_ms"},{"name":"payload","type":"utf8"}
    ]}),&json!({"columns":["day"]}),&["tenant_id".into(),"ts".into()],"tenant_id").await.unwrap();
    let base = define_pipeline(&catalog, target).await;
    let mut definition = catalog.get_pipeline(&base).await.unwrap().definition;
    definition.name = "count_poison".into();
    definition.sql="SELECT CAST(1 AS BIGINT) AS tenant_id,CAST(0 AS BIGINT) AS ts,CAST(COUNT(*) AS VARCHAR) AS payload,'poison' AS day FROM raw_events".into();
    catalog.ensure_pipeline(&definition).await.unwrap();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    for payload in ["not JSON", "{}"] {
        producer
            .send(
                FutureRecord::<(), _>::to(TOPIC).payload(payload),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }
    let worker = IngestWorker::new(
        catalog.clone(),
        Arc::new(InMemory::new()),
        IngestConfig {
            brokers,
            pipelines: vec![definition.name],
            flush_interval_ms: 100,
            ..Default::default()
        },
    );
    let token = CancellationToken::new();
    let shutdown = token.clone();
    let handle = tokio::spawn(async move { worker.run(shutdown).await });
    wait_offset(&catalog, target, 2).await;
    token.cancel();
    handle.await.unwrap().unwrap();
    assert!(
        catalog.live_parts(target, None).await.unwrap().is_empty(),
        "COUNT over an empty logical input must be bypassed for an all-poison range"
    );
    let changes = catalog
        .changes_since(target, ukiel_core::CommitId(0), 100)
        .await
        .unwrap();
    assert!(!changes.is_empty());
    assert!(
        changes
            .iter()
            .all(|c| c.kind == "add" && c.added.is_empty())
    );
}
