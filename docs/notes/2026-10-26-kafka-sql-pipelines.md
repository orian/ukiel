# Kafka SQL pipeline implementation

Plan 8's Kafka ingestion path uses catalog-selected SQL pipelines alongside the
Parquet MV worker and the first-committed-outcome contract.

## Topic identity and offset ownership

`0003_stream_topic_identity.sql` adds a nullable UUID to each stream table.
It is bound once before progress is read. A different observed UUID is an error,
even if the saved numeric offset fits within the replacement topic's log.

Fresh streams bind automatically. Legacy progress with an unknown generation
requires an explicit configured `topic_id` matching the observed broker UUID;
the operator must stop all old writers and verify that this is the generation
whose offsets are being adopted. Binding and legacy-offset adoption share one
transaction. An unbound stream cannot read pipeline offsets.

Offset progress belongs to `(stream_table_id, target, partition)`, so an immutable
SQL replacement resumes the same edge while fan-out to another target has
independent progress. Identified ADD publication checks that the ranges belong
to the bound stream generation, preserves offset CAS, and atomically commits
parts and offsets. Legacy commits cannot advance an already-mapped edge.

The new `ingest/v2` identity includes immutable pipeline ID, target, normalized
source ranges and transformation version. Outputs, generated paths, clocks and
empty/skip results are absent. Existing ingest/v1 and MV vectors are preserved.

The pinned rust-rdkafka 0.39 wrapper lacks DescribeTopics, but its linked
librdkafka 2.12.1 exposes it. A small owned adapter uses a private result queue,
bounded request/wait, checked pointers and RAII destruction. It copies the UUID
and partition IDs before destroying the response; DescribeConfigs uses the
normal Rust admin API. No new Kafka client dependency is required.
Primary API reference: [librdkafka DescribeTopics](https://docs.confluent.io/platform/current/clients/librdkafka/html/rdkafka_8h.html).

Kafka topics remain externally provisioned. Workers disable auto-creation,
require accessible `LogAppendTime` configuration, validate offset watermarks,
and never silently reset an invalid position. Timestamp metadata comes only
from actual broker append timestamps; producer timestamps become NULL.

## Worker and partition semantics

Workers resolve an explicit configured pipeline list, validate all selections,
prepare SQL against each declared JSON stream schema, and position fresh
consumers from catalog authority before readiness. Source/target pairs may not
be selected twice. Recovery repeats resolution and positioning rather than
capturing stale definitions or discovering all catalog pipelines.

Each bounded flush is one logical SQL input. The output goes through the shared
L0 writer, target defaults/materialized expressions, sorting, upload intents and
identified publication. The worker has no hardcoded day grouping or event-age
policy: SQL derives partition values and expresses time bounds.

Existing day-partitioned hypertables do not necessarily store a physical `day`
column. SQL may therefore supply a declared partition field solely for file
partition metadata. The shared writer must validate and group that field, then
omit it from physical Parquet unless it is in the target schema. Other unknown
output fields remain errors. This preserves existing table schemas and files
without introducing implicit timestamp behavior or requiring ALTER support.

Backpressure probes the derived target partitions. Slowdown, stop thresholds,
the memory valve, pending upload tracking, freshness metrics and clean shutdown
remain. SQL/data errors follow `stall`/`skip`; a stalled pipeline stops accepting
more input, retains its current range and retries without advancing progress.
Allowed skips publish an identified empty outcome with the same source identity.
Resource/config/catalog errors never become implicit skips. Normal shutdown
drains valid buffered work; a stalled range remains replayable for operational
handoff.

Validation is recorded in the Plan 8 implementation checkpoint.

## Configuration and rollout

The complete runnable configurations are [ukield.example.toml](../../ukield.example.toml)
and [the orders/MV demo](../../examples/mv-demo/ukield.toml). A definition is
bootstrapped on each start; only names in the enabled role's selection run.
`source_kind = "kafka"` names a `[[stream_tables]]` source; the default
`source_kind = "parquet"` names a hypertable for an MV. Both target a hypertable.
`delivery = "exactly_once"` is the only implemented delivery mode.

```toml
[ingest]
brokers = "127.0.0.1:9092"
pipelines = ["events_ingest_v1"]
flush_interval_ms = 2000
max_buffer_rows = 100000
input_bytes = 67108864
output_bytes = 67108864
output_rows = 1000000
operator_memory_bytes = 134217728

[[stream_tables]]
name = "raw_events"
topic = "events"
format = "json"

[[stream_tables.columns]]
name = "tenant_id"
type = "int64"
nullable = false

[[stream_tables.columns]]
name = "ts"
type = "timestamp_ms"
nullable = false

[[pipelines]]
name = "events_ingest_v1"
source_kind = "kafka"
source = "raw_events"
target = "events"
event_time_column = "ts"
error_policy = "stall"
sql = """
SELECT tenant_id, ts,
       to_char(to_timestamp_millis(ts), '%Y-%m-%d') AS day
FROM raw_events
WHERE CAST(ts AS DECIMAL(38,0)) BETWEEN
      CAST(__ukiel_kafka_append_time_ms AS DECIMAL(38,0)) - 315360000000
  AND CAST(__ukiel_kafka_append_time_ms AS DECIMAL(38,0)) + 3600000
"""
```

This example assumes an existing `events` target with `tenant_id`, `ts`, and a
`day` partition specification. Decimal comparisons prevent integer overflow
for malformed extreme event times. Missing broker time makes this predicate
NULL and filters the row. The window is business policy: change the SQL for
historical backfills or omit the predicate. `event_time_column` only supplies
the freshness metric; it does not filter, derive partitions, or impose sorting.

Provision the topic before starting the role, for example:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --topic events \
  --partitions 1 --replication-factor 1 \
  --config message.timestamp.type=LogAppendTime
```

The principal needs topic describe, describe-config, and read access. The broker
must support DescribeTopics with physical UUIDs; Kafka 3.8.1 is exercised by the
integration tests. Generation and timestamp configuration are checked at startup
and before every non-empty buffered publication attempt. New partitions are
assigned on startup/rebuild and begin at offset zero; restart the role to adopt
partitions added during an existing assignment. Invalid watermarks require an
operator decision, never an automatic reset.

To upgrade existing table-route deployments:

1. Stop every old ingest writer. Keep the existing catalog and objects.
2. Remove `topic` and `ts_column` from `[[tables]]`; remove the two event-age
   knobs from `[ingest]`. These obsolete keys now fail configuration parsing.
3. Declare the stream schema and SQL explicitly. Mark required source fields
   `nullable = false`; schema-invalid messages are counted as poison and skipped
   individually. Other SQL/data errors use the configured batch policy.
4. Add the pipeline name to `[ingest].pipelines`. Apply the additive migration
   through normal daemon startup; the shipped `0002` migration is unchanged.
5. If there are legacy offsets, verify the broker generation and add
   `topic_id = "<UUID>"` to that `[[stream_tables]]` entry. The initial refusal
   logs the observed UUID. Kafka CLI TopicId values may be base64 UUIDs; compare
   the corresponding 16 bytes. This pin is an explicit adoption assertion,
   not proof that an already recreated topic is the original generation.
6. Restart and check readiness, offsets and query results. Once bound, the
   catalog retains the UUID; the pin may remain as an additional startup check.

Do not run old binaries alongside the new writer during adoption. A wrong UUID
cannot be repaired by removing the pin: the bound generation is retained.
A recreated topic requires a deliberate new source/topic and rollout rather
than silently reusing saved progress. No offset-reset or stream-ALTER API is
introduced by this change.

For a SQL replacement, create a new immutable pipeline name for the same source
and target, stop the old selection, then select the new name and restart. It
continues from the edge's saved offsets. Do not select both names simultaneously.
Changing source schema or topic requires a new stream definition; SQL/schema
mismatches fail bootstrap. Unselected definitions neither consume Kafka nor
register an MV cursor. Fan-out targets commit independently.

A Kafka flush is one SQL input; an MV source ADD is one SQL input. Aggregates
are partial across these boundaries and must be re-aggregated when queried.
An all-poison input does not execute SQL, including `COUNT(*)`; it commits an
empty identified outcome. A SQL filter returning no rows and an allowed skip
also commit empty outcomes. A lost response is reconciled through the canonical
identity before the role rebuild reloads edge progress.

## Observability and limits

Existing flush duration, written rows, poison messages, partition pressure,
backpressure deferrals, freshness, pending uploads and role recovery remain.
Kafka lag is labeled by `hypertable`, `topic`, and `partition`, so fan-out edges
cannot overwrite each other's gauge. Additional outcomes are
`pipeline_batches_total{role="ingest",outcome="committed|already_applied|skipped"}`,
`pipeline_batches_skipped_total{role="ingest"}`,
`pipeline_errors_total{role="ingest",policy="stall"}`, and
`ingest_stalled_pipelines`. No operation key or source range is a metric label.

The byte limits bound admitted Kafka payloads and retained Arrow input/output;
the operator pool is bounded and spilling is disabled. They are not a process
RSS limit: JSON decoding, casts, sorting and Parquet encoding have temporary
allocations. A stalled pipeline keeps its bounded current input, stops receiving
more and retries on ticks; healthy siblings continue. L0 pressure normally defers
publication, with the existing two-buffer memory valve and forced shutdown drain.
Resource, catalog and configuration failures do not become policy skips.

Egress, historical MV backfill, in-place pipeline updates, aggregating/replacing
compaction, MV leases and partition ownership for ingest scale-out remain
follow-ups. Reader temporary-memory accounting (R5) and HTTP result budgets
(issue 0017) are separate hardening work.
