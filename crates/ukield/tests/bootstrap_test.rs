use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use ukiel_catalog::PostgresCatalog;
use ukiel_core::{NamespaceId, Placement};
use ukield::bootstrap;
use ukield::config::UkieldConfig;

const CONFIG: &str = r#"
    [catalog]
    url = "unused"
    [object_store]
    [[tables]]
    name = "events"
    packing_key = "tenant_id"
    sort_key = ["tenant_id", "ts"]
    partition_columns = ["day"]
    placement = "separated"
    namespaces = [1, 2]
    [[tables.columns]]
    name = "tenant_id"
    type = "int64"
    [[tables.columns]]
    name = "ts"
    type = "timestamp_ms"
    [[tables.columns]]
    name = "payload"
    type = "utf8"
"#;

/// A single-table config with the given extra `[[tables]]` line(s) spliced in.
fn table_config(name: &str, extra: &str) -> UkieldConfig {
    let cfg = format!(
        r#"
        [catalog]
        url = "unused"
        [object_store]
        [[tables]]
        name = "{name}"
            packing_key = "tenant_id"
        sort_key = ["tenant_id", "ts"]
        partition_columns = ["day"]
        {extra}
        namespaces = [1]
        [[tables.columns]]
        name = "tenant_id"
        type = "int64"
        [[tables.columns]]
        name = "ts"
        type = "timestamp_ms"
        [[tables.columns]]
        name = "payload"
        type = "utf8"
    "#
    );
    toml::from_str(&cfg).unwrap()
}

async fn fresh_catalog() -> (
    testcontainers_modules::testcontainers::ContainerAsync<Postgres>,
    PostgresCatalog,
) {
    let pg = Postgres::default().start().await.expect("postgres");
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let catalog = PostgresCatalog::connect(&format!(
        "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
    ))
    .await
    .unwrap();
    catalog.migrate().await.unwrap();
    (pg, catalog)
}

#[tokio::test]
async fn bootstrap_sets_size_targeted_placement_from_target_file_mb() {
    let (_pg, catalog) = fresh_catalog().await;
    let cfg = table_config("events_sized", "target_file_mb = 256");

    bootstrap::apply(&catalog, &cfg.tables).await.unwrap();

    let ht = catalog.get_hypertable("events_sized").await.unwrap();
    assert_eq!(ht.placement, Placement::SizeTargeted(256 * 1024 * 1024));
}

#[tokio::test]
async fn bootstrap_rejects_placement_and_target_file_mb_together() {
    let (_pg, catalog) = fresh_catalog().await;
    let cfg = table_config(
        "events_conflict",
        "placement = \"separated\"\n        target_file_mb = 256",
    );

    let err = bootstrap::apply(&catalog, &cfg.tables).await.unwrap_err();
    assert!(err.to_string().contains("mutually exclusive"), "{err}");
}

#[tokio::test]
async fn bootstrap_is_idempotent() {
    let pg = Postgres::default().start().await.expect("postgres");
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let catalog = PostgresCatalog::connect(&format!(
        "postgres://postgres:postgres@127.0.0.1:{port}/postgres"
    ))
    .await
    .unwrap();
    catalog.migrate().await.unwrap();

    let cfg: UkieldConfig = toml::from_str(CONFIG).unwrap();

    // First boot creates everything.
    bootstrap::apply(&catalog, &cfg.tables).await.unwrap();
    let ht = catalog.get_hypertable("events").await.unwrap();
    assert_eq!(ht.packing_key, "tenant_id");
    assert_eq!(ht.placement, Placement::Separated);
    for ns in [1, 2] {
        catalog
            .get_logical_table(NamespaceId(ns), "events")
            .await
            .unwrap();
    }

    // Second boot is a no-op (same hypertable id, no duplicates, no error).
    bootstrap::apply(&catalog, &cfg.tables).await.unwrap();
    assert_eq!(catalog.get_hypertable("events").await.unwrap().id, ht.id);
    assert_eq!(catalog.list_hypertables().await.unwrap().len(), 1);
    assert_eq!(
        catalog
            .list_logical_tables(NamespaceId(1))
            .await
            .unwrap()
            .len(),
        1
    );

    // A bad expression is rejected up front.
    let mut bad: UkieldConfig = toml::from_str(CONFIG).unwrap();
    bad.tables[0].name = "bad_events".to_string();
    bad.tables[0].columns.push(ukield::config::ColumnConfig {
        name: "boom".to_string(),
        type_name: "float64".to_string(),
        nullable: None,
        default: Some("missing_column + 1".to_string()),
        materialized: None,
        alias: None,
    });
    assert!(
        bootstrap::apply(&catalog, &bad.tables).await.is_err(),
        "invalid column reference must fail"
    );
}

#[tokio::test]
async fn pipeline_bootstrap_is_immutable_and_does_not_register_a_consumer() {
    let (_pg, catalog) = fresh_catalog().await;
    let source: UkieldConfig = toml::from_str(CONFIG).unwrap();
    bootstrap::apply(&catalog, &source.tables).await.unwrap();
    let mut target = table_config("events_copy", "");
    target.tables[0].partition_columns.clear();
    bootstrap::apply(&catalog, &target.tables).await.unwrap();
    let definition = ukield::config::PipelineConfig {
        name: "copy_v1".into(),
        source: "events".into(),
        target: "events_copy".into(),
        sql: "SELECT * FROM events".into(),
        error_policy: ukiel_core::ErrorPolicy::Stall,
        source_kind: ukiel_core::EndpointKind::Parquet,
        delivery: Default::default(),
        event_time_column: None,
    };
    for _ in 0..2 {
        bootstrap::apply_pipelines(
            &catalog,
            std::slice::from_ref(&definition),
            Default::default(),
        )
        .await
        .unwrap();
    }
    let pipeline = catalog.get_pipeline("copy_v1").await.unwrap();
    assert!(matches!(
        catalog.read_mv_cursor(pipeline.id).await,
        Err(ukiel_catalog::CatalogError::Invariant(_))
    ));
    let mut changed = definition;
    changed.sql.push_str(" WHERE tenant_id>0");
    assert!(
        bootstrap::apply_pipelines(&catalog, &[changed], Default::default())
            .await
            .is_err()
    );
    assert_eq!(catalog.list_pipelines().await.unwrap().len(), 1);
}

#[tokio::test]
async fn kafka_definitions_validate_before_publication_and_stay_unbound_until_selected() {
    let (_pg, catalog) = fresh_catalog().await;
    let cfg: UkieldConfig = toml::from_str(CONFIG).unwrap();
    bootstrap::apply(&catalog, &cfg.tables).await.unwrap();
    let raw = r#"
        [catalog]
        url = "unused"
        [object_store]
        [[stream_tables]]
        name = "raw_events"
        topic = "events"
        [[stream_tables.columns]]
        name = "tenant_id"
        type = "int64"
        nullable = false
        [[stream_tables.columns]]
        name = "ts"
        type = "timestamp_ms"
        nullable = false
        [[stream_tables.columns]]
        name = "payload"
        type = "utf8"
        [[pipelines]]
        name = "ingest_v1"
        source_kind = "kafka"
        source = "raw_events"
        target = "events"
        event_time_column = "ts"
        sql = "SELECT tenant_id,ts,payload,'test' AS day FROM raw_events"
    "#;
    let mut cfg: UkieldConfig = toml::from_str(raw).unwrap();
    for _ in 0..2 {
        bootstrap::apply_stream_tables(&catalog, &cfg.stream_tables)
            .await
            .unwrap();
        bootstrap::apply_pipelines(&catalog, &cfg.pipelines, Default::default())
            .await
            .unwrap();
    }
    let stream = catalog.get_stream_table("raw_events").await.unwrap();
    assert!(
        stream.topic_id.is_none(),
        "bootstrap cannot adopt a broker generation"
    );
    cfg.pipelines[0].name = "bad_sql".into();
    cfg.pipelines[0].sql = "SELECT missing FROM raw_events".into();
    assert!(
        bootstrap::apply_pipelines(&catalog, &cfg.pipelines, Default::default())
            .await
            .is_err()
    );
    assert!(catalog.get_pipeline("bad_sql").await.is_err());
    cfg.stream_tables[0].topic = "changed".into();
    assert!(
        bootstrap::apply_stream_tables(&catalog, &cfg.stream_tables)
            .await
            .is_err()
    );
    cfg.stream_tables[0].topic = "events".into();
    cfg.stream_tables[0].columns[0].name = "__ukiel_spoof".into();
    assert!(
        bootstrap::apply_stream_tables(&catalog, &cfg.stream_tables)
            .await
            .is_err()
    );
    assert_eq!(
        catalog.get_stream_table("raw_events").await.unwrap(),
        stream
    );
}
