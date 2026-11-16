//! Idempotent table bootstrap: applies the config's [[tables]] on every boot.
//! Creates what is missing; never mutates what exists (v1 has no ALTER).

use anyhow::Context;
use ukiel_catalog::{CatalogError, PostgresCatalog};
use ukiel_core::{NamespaceId, Placement};

use crate::config::{PipelineConfig, StreamTableConfig, TableConfig};

pub async fn apply_stream_tables(
    catalog: &PostgresCatalog,
    streams: &[StreamTableConfig],
) -> anyhow::Result<()> {
    for stream in streams {
        let def = stream.definition();
        ukiel_ingest::schema::input_schema(&def.schema)?;
        let found = catalog.ensure_stream_table(&def).await?;
        if let (Some(expected), Some(bound)) = (stream.topic_id, found.topic_id)
            && expected != bound
        {
            anyhow::bail!(
                "stream {} topic_id differs from its bound generation",
                stream.name
            );
        }
    }
    Ok(())
}

/// Bootstrap definitions without acquiring a consumer cursor. Only an
/// explicitly selected worker registers a GC fence.
pub async fn apply_pipelines(
    catalog: &PostgresCatalog,
    pipelines: &[PipelineConfig],
    limits: ukiel_pipeline::ExecutionLimits,
) -> anyhow::Result<()> {
    for pipeline in pipelines {
        let target = catalog.get_hypertable(&pipeline.target).await?;
        ukiel_expr::validate_table_schema(&target.table_schema)?;
        let (source, schema) = match pipeline.source_kind {
            ukiel_core::EndpointKind::Parquet => {
                let table = catalog.get_hypertable(&pipeline.source).await?;
                ukiel_expr::validate_table_schema(&table.table_schema)?;
                let schema = std::sync::Arc::new(
                    ukiel_core::TableColumns::parse(&table.table_schema)?.query_schema(),
                );
                (ukiel_core::Endpoint::Parquet(table.id), schema)
            }
            ukiel_core::EndpointKind::Kafka => {
                let stream = catalog.get_stream_table(&pipeline.source).await?;
                (
                    ukiel_core::Endpoint::Kafka(stream.id),
                    ukiel_ingest::schema::input_schema(&stream.definition.schema)?,
                )
            }
        };
        let prepared =
            ukiel_pipeline::prepare_pipeline(&pipeline.source, &pipeline.sql, schema, limits)
                .await
                .with_context(|| format!("preparing pipeline '{}'", pipeline.name))?;
        ukiel_write::validate_output_schema(prepared.output_schema().as_ref(), &target)?;
        if let Some(column) = &pipeline.event_time_column {
            prepared.output_schema().index_of(column)?;
        }
        catalog
            .ensure_pipeline(&ukiel_core::PipelineDefinition {
                name: pipeline.name.clone(),
                source,
                target: target.id,
                sql: pipeline.sql.clone(),
                delivery: pipeline.delivery,
                error_policy: pipeline.error_policy,
                event_time_column: pipeline.event_time_column.clone(),
            })
            .await?;
    }
    Ok(())
}

pub async fn apply(catalog: &PostgresCatalog, tables: &[TableConfig]) -> anyhow::Result<()> {
    for table in tables {
        let schema = table.schema_json();
        ukiel_expr::validate_table_schema(&schema)
            .with_context(|| format!("invalid schema for table '{}'", table.name))?;

        // Sort-order invariants (plan 27), re-checked on every boot so a config
        // that predates the validation fails fast rather than silently letting
        // ingest write files the query provider's declared ordering doesn't
        // match. Pipeline SQL controls event time independently of file ordering.
        let physical = ukiel_core::TableColumns::parse(&schema)
            .with_context(|| format!("parsing schema for table '{}'", table.name))?
            .physical_schema();
        ukiel_core::validate_sort_key(&physical, &table.sort_key, &table.packing_key, None)
            .with_context(|| format!("invalid sort_key for table '{}'", table.name))?;

        let hypertable = match catalog.get_hypertable(&table.name).await {
            Ok(existing) => {
                if existing.table_schema != schema {
                    tracing::warn!(
                        table = %table.name,
                        "config schema differs from existing hypertable; \
                         not altering (v1 has no ALTER) — using the existing schema"
                    );
                }
                existing
            }
            Err(CatalogError::NotFound(_)) => {
                let id = catalog
                    .create_hypertable(
                        &table.name,
                        &schema,
                        &table.partition_spec(),
                        &table.sort_key,
                        &table.packing_key,
                    )
                    .await
                    .with_context(|| format!("creating hypertable '{}'", table.name))?;
                let placement = placement_from(table)?;
                if placement != Placement::Packed {
                    catalog.set_placement(id, placement).await?;
                }
                tracing::info!(table = %table.name, id = %id, "created hypertable");
                catalog.get_hypertable(&table.name).await?
            }
            Err(e) => return Err(e.into()),
        };

        for &ns in &table.namespaces {
            match catalog
                .get_logical_table(NamespaceId(ns), &table.name)
                .await
            {
                Ok(_) => {}
                Err(CatalogError::NotFound(_)) => {
                    catalog
                        .create_logical_table(NamespaceId(ns), &table.name, hypertable.id)
                        .await
                        .with_context(|| {
                            format!("creating logical table '{}' for namespace {ns}", table.name)
                        })?;
                    tracing::info!(table = %table.name, namespace = ns, "created logical table");
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
    Ok(())
}

/// Resolves the configured placement. `placement` (legacy strings) and
/// `target_file_mb` are mutually exclusive.
fn placement_from(table: &TableConfig) -> anyhow::Result<Placement> {
    match (table.placement.as_deref(), table.target_file_mb) {
        (Some(_), Some(_)) => anyhow::bail!(
            "table '{}': placement and target_file_mb are mutually exclusive",
            table.name
        ),
        (_, Some(mb)) => Ok(Placement::SizeTargeted(mb as i64 * 1024 * 1024)),
        (Some("separated"), None) => Ok(Placement::Separated),
        (Some("packed"), None) | (None, None) => Ok(Placement::Packed),
        (Some(other), None) => {
            anyhow::bail!("table '{}': unknown placement '{other}'", table.name)
        }
    }
}
