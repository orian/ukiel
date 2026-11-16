//! S12: Kafka -> Parquet ADD -> active-active SQL MV -> S3 Parquet -> HTTP.
//! Compaction changes file layout without retriggering source append intent.
use serde_json::json;
use std::time::Duration;
use ukiel_core::{CommitId, Delivery, Endpoint, ErrorPolicy, PipelineDefinition};
use ukiel_e2e::Stack;
use ukiel_mv::{MvConfig, MvFleet};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the docker-compose stack (make e2e)"]
async fn materialized_views_publish_once_and_preserve_results_through_compaction() {
    let stack = Stack::start().await;
    let source = stack.create_events_table().await;
    let target_name = format!("counts_{}", stack.nonce);
    let target = stack
        .catalog
        .create_hypertable(
            &target_name,
            &json!({"fields":[
                {"name":"tenant_id","type":"int64"},
                {"name":"ts","type":"timestamp_ms"},
                {"name":"n","type":"int64"},
                {"name":"inserted_at","type":"timestamp_ms","nullable":false,"default":"now()"}
            ]}),
            &json!({"columns":[]}),
            &["tenant_id".into(), "ts".into()],
            "tenant_id",
        )
        .await
        .unwrap();
    stack
        .catalog
        .create_logical_table(source.namespace, "event_counts", target)
        .await
        .unwrap();
    let pipeline=stack.catalog.ensure_pipeline(&PipelineDefinition {
        name:format!("counts_v1_{}",stack.nonce),source:Endpoint::Parquet(source.hypertable_id),target,
        sql:format!("SELECT tenant_id,MIN(ts) AS ts,COUNT(*) AS n FROM {} WHERE now() IS NOT NULL GROUP BY tenant_id",source.hypertable_name),
        delivery:Delivery::ExactlyOnce,error_policy:ErrorPolicy::Stall,event_time_column:None,
    }).await.unwrap();
    let config = MvConfig {
        pipelines: vec![pipeline.definition.name],
        ..Default::default()
    };
    let a = MvFleet::new(stack.catalog.clone(), stack.store.clone(), config.clone())
        .await
        .unwrap();
    let b = MvFleet::new(stack.catalog.clone(), stack.store.clone(), config)
        .await
        .unwrap();
    let base_name = stack
        .configure_ingest(source.hypertable_id, &source.topic, &source.ts_column)
        .await;
    let mut selected = stack
        .catalog
        .get_pipeline(&base_name)
        .await
        .unwrap()
        .definition;
    selected.name = format!("s12_filtered_{}", stack.nonce);
    selected.sql = selected
        .sql
        .replace(" WHERE ", " WHERE payload != 'filtered' AND ");
    let selected = stack.catalog.ensure_pipeline(&selected).await.unwrap();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let worker = ukiel_ingest::consumer::IngestWorker::new(
        stack.catalog.clone(),
        stack.store.clone(),
        ukiel_ingest::config::IngestConfig {
            brokers: stack.brokers.clone(),
            pipelines: vec![selected.definition.name],
            flush_interval_ms: 300,
            ..Default::default()
        },
    );
    let token = shutdown.clone();
    let ingest = tokio::spawn(async move { worker.run(token).await });
    // Separate rounds produce multiple source ADDs and target partial groups.
    for round in 0..3 {
        for _ in 0..2 {
            stack
                .produce_raw(
                    &source,
                    &json!({"tenant_id":source.namespace.0,"ts":1000,"payload":"filtered"})
                        .to_string(),
                )
                .await;
        }
        stack
            .produce_events_for(&source, source.namespace, &format!("mv-{round}"), 10)
            .await;
        assert_eq!(
            stack
                .wait_for_row_count(source.namespace, (round + 1) * 10, Duration::from_secs(30))
                .await,
            (round + 1) * 10
        );
        let (left, right) = tokio::join!(a.process_once(), b.process_once());
        left.unwrap();
        right.unwrap();
    }
    shutdown.cancel();
    ingest.await.unwrap().unwrap();
    assert_eq!(
        stack
            .ingest_offset_sum(source.hypertable_id, &source.topic)
            .await,
        36,
        "filtered input still advances offsets"
    );
    assert!(
        stack
            .catalog
            .live_parts(source.hypertable_id, None)
            .await
            .unwrap()
            .iter()
            .all(|p| p.meta.partition_values == json!({"day":"1970-01-01"}))
    );
    loop {
        let (left, right) = tokio::join!(a.process_once(), b.process_once());
        if left.unwrap() + right.unwrap() == 0 {
            break;
        }
    }
    let sql = "SELECT ts,n,inserted_at FROM event_counts ORDER BY ts,n,inserted_at";
    let before = stack.query(source.namespace, sql).await.unwrap();
    assert_eq!(
        stack
            .query(source.namespace, "SELECT SUM(n) AS n FROM event_counts")
            .await
            .unwrap()[0]["n"],
        30
    );
    for row in before.as_array().unwrap() {
        assert!(row["inserted_at"].as_i64().unwrap() > 1_700_000_000_000);
    }
    let source_adds = stack
        .catalog
        .changes_since(source.hypertable_id, CommitId(0), 1000)
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == "add")
        .count();
    let count_adds = || async {
        stack
            .catalog
            .changes_since(target, CommitId(0), 1000)
            .await
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == "add")
            .count()
    };
    assert_eq!(count_adds().await, source_adds);
    assert!(stack.run_compaction_to_quiescence().await > 0);
    while a.process_once().await.unwrap() > 0 {}
    assert_eq!(
        count_adds().await,
        source_adds,
        "source REPLACE must not produce another MV ADD"
    );
    assert_eq!(
        stack.query(source.namespace, sql).await.unwrap(),
        before,
        "compaction preserves partials and stored clock values"
    );
}

/// The fault is armed on the MV daemon's catalog only, so source ingestion
/// cannot consume it. Both sides of COMMIT must rebuild under the real role
/// supervisor and preserve one target ADD per source ADD in S3.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the compose stack and UKIEL_E2E_HA=1 (make e2e-ha)"]
async fn mv_lost_ack_rebuilds_without_another_durable_target_mutation() {
    use tokio_util::sync::CancellationToken;
    use ukiel_catalog::{CommitFault, PostgresCatalog};
    use ukiel_e2e::env_or;
    if env_or("UKIEL_E2E_HA", "0") != "1" {
        return;
    }
    for (fault, outcome) in [
        (CommitFault::BeforeCommit, "absent"),
        (CommitFault::AfterCommitBeforeReturn, "committed"),
    ] {
        let stack = Stack::start().await;
        let source = stack.create_events_table().await;
        let target = stack
            .catalog
            .create_hypertable(
                &format!("mv_fault_{}", stack.nonce),
                &json!({"fields":[
                    {"name":"tenant_id","type":"int64"},{"name":"n","type":"int64"},
                    {"name":"inserted_at","type":"timestamp_ms","nullable":false,"default":"now()"}
                ]}),
                &json!({"columns":[]}),
                &["tenant_id".into()],
                "tenant_id",
            )
            .await
            .unwrap();
        stack
            .catalog
            .create_logical_table(source.namespace, "fault_counts", target)
            .await
            .unwrap();
        let pipeline = stack
            .catalog
            .ensure_pipeline(&PipelineDefinition {
                name: format!("mv_fault_{}", stack.nonce),
                source: Endpoint::Parquet(source.hypertable_id),
                target,
                sql: format!(
                    "SELECT tenant_id,COUNT(*) AS n FROM {} GROUP BY tenant_id",
                    source.hypertable_name
                ),
                delivery: Delivery::ExactlyOnce,
                error_policy: ErrorPolicy::Stall,
                event_time_column: None,
            })
            .await
            .unwrap();
        let url = env_or(
            "UKIEL_E2E_PG",
            "postgres://postgres:postgres@127.0.0.1:5432/postgres",
        );
        let catalog = PostgresCatalog::connect(&url).await.unwrap();
        let cfg: ukield::config::UkieldConfig = toml::from_str(&format!(
            r#"
            roles=["mv","query"]
            [catalog]
            url="{url}"
            retry_base_ms=100
            retry_max_ms=500
            [object_store]
            endpoint="{endpoint}"
            bucket="{bucket}"
            access_key_id="minioadmin"
            secret_access_key="minioadmin"
            allow_http=true
            [query]
            listen="127.0.0.1:0"
            [mv]
            pipelines=["{pipeline}"]
            poll_interval_ms=50
        "#,
            endpoint = env_or("UKIEL_E2E_S3", "http://127.0.0.1:19000"),
            bucket = env_or("UKIEL_E2E_BUCKET", "ukiel"),
            pipeline = pipeline.definition.name
        ))
        .unwrap();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let injected = catalog.clone();
        let server = tokio::spawn(async move {
            ukield::run::run_with_catalog(cfg, token, Some(tx), Some(injected)).await
        });
        let addr = tokio::time::timeout(Duration::from_secs(30), rx)
            .await
            .unwrap()
            .unwrap();
        let client = reqwest::Client::new();
        for _ in 0..300 {
            if client
                .get(format!("http://{addr}/readyz"))
                .send()
                .await
                .unwrap()
                .status()
                == 200
            {
                break;
            }
            assert!(!server.is_finished());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            client
                .get(format!("http://{addr}/readyz"))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        catalog.arm_commit_fault(fault);
        let ingest = stack.spawn_ingest_with(&source, 300).await;
        stack.produce_events(&source, 10).await;
        assert_eq!(
            stack
                .wait_for_row_count(source.namespace, 10, Duration::from_secs(30))
                .await,
            10
        );
        ingest.stop().await;
        let mut total = 0;
        for _ in 0..300 {
            total = stack
                .query(source.namespace, "SELECT SUM(n) AS n FROM fault_counts")
                .await
                .unwrap()[0]["n"]
                .as_i64()
                .unwrap_or(0);
            if total == 10 {
                break;
            }
            assert!(!server.is_finished(), "MV daemon exited after {fault:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(total, 10, "{fault:?}");
        let cursor = stack.catalog.read_mv_cursor(pipeline.id).await.unwrap();
        assert!(cursor.0 > 0);
        let adds = stack
            .catalog
            .changes_since(target, CommitId(0), 100)
            .await
            .unwrap();
        let source_adds = stack
            .catalog
            .changes_since(source.hypertable_id, CommitId(0), 100)
            .await
            .unwrap();
        assert_eq!(
            adds.len(),
            source_adds.len(),
            "{fault:?}: duplicate durable target mutation"
        );
        let before = stack
            .query(
                source.namespace,
                "SELECT * FROM fault_counts ORDER BY inserted_at",
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            stack
                .query(
                    source.namespace,
                    "SELECT * FROM fault_counts ORDER BY inserted_at"
                )
                .await
                .unwrap(),
            before
        );
        let metrics = client
            .get(format!("http://{addr}/metrics"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            metrics.lines().any(
                |line| line.starts_with("catalog_mutation_reconciliation_total{")
                    && line.contains("role=\"mv\"")
                    && line.contains(&format!("outcome=\"{outcome}\""))
                    && !line.ends_with(" 0")
            ),
            "{metrics}"
        );
        assert!(!server.is_finished());
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(30), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
