Ukiel is a lake. Here, a data lake. In real world it's a lake in Olsztyn, Poland.

Experimental. Not production ready. Testing ideas from my head.

# Genesis

I want an _infinitely_ horizontally scalable, distributed, S3 based, compute-storage separated system.

The experiences at the moment:
1. My 1.5 year of running PB+ scale ClickHouse at PostHog
2. My 3 years of building Oxla - a distributed, S3 based, compute-storage separated database.

ClickHouse OSS at some scale is causing lot of troubles that are not easily fixable,
the company iself is going in a direction that could be hard for us.

Why not Iceberg? It's overcomplicated and there are problems I'm not gonna solve
(e.g. S3 Iceberg table does not support planScan).
DeltaLake is IMHO more prod ready than Iceberg, but I perceive both as an interop solution.
It seems to me that the way those work is: each query engine uses the catalog to exchange the data 
but builds all the mechanics above it.
Both could be added as external sync later.

But all in all, i just want something to experiment quickly without a fuss. I don't really expect this to go production
soon, but i'd like to run it in prod to test query performance.

# The idea:

1. Using Apache DataFusion as query engine.
2. Use Parquet as on disk data format.
3. When inserting data, create files using defined table schema but optimize the Parquet files.
4. Create a custom catalog to manage files and support efficient paritioning
5. what we want to achieve is either multitenancy at file managment level or scalable table-tenancy
   (meaning having table customized per tenant)
6. Catalog must support MV -> events on new data parts
7. Replace on catalog files
8. Q: how to handle deletes? as the database would be multitenant, we could have a worker rewriting the data, that's all.
9. conflicts between: mutations and merges

# The pitch:

1. Ukiel makes multitenancy a file-management problem. Millions of logical
   tenant tables can share thousands of physical hypertables.
2. Small tenants share Parquet files. Large tenants separate into dedicated
   files as they grow. This avoids both the tiny-file explosion and the
   one-layout-fits-nobody trap.
3. The Postgres catalog is the transaction layer for the lake. A Kafka offset
   and its new Parquet parts become visible in one commit.
4. Ingest, compaction, deletion, retention, and materialized views use the same
   atomic ADD/REPLACE/DELETE primitive. Races become ordinary optimistic
   conflicts. The loser replans from fresh state.
5. Every catalog commit is also an ordered event. Background workers get a
   durable change feed without polling S3 or inventing another control plane.
6. Queries never list the object store. Range stats, exact tenant-key bitmaps,
   and row-group spans decide which bytes can matter before any file is opened.
7. Compaction is a bounded-memory streaming merge. A 500 GB tenant can become
   several time-prunable files instead of one impossible file or one impossible
   in-memory job.
8. Storage stays open: Parquet on S3, DataFusion for compute, Postgres for
   coordination. Query and worker fleets remain disposable and horizontal.
9. The performance is measured. With cached object storage, the full Ukiel
   stack is within 3% of bare DataFusion on the same files. Tenant pruning can
   make real product queries 3–4.5x faster than scanning those files directly.

## Development

Rust workspace. Design spec: `docs/superpowers/specs/2026-07-05-ukiel-design.md`,
plans: `docs/superpowers/plans/`, concept notes: `docs/notes/`
(e.g. [schema management](docs/notes/schema-management.md)).
Plans follow the house format — the `write-plan` skill
(`.claude/skills/write-plan/`) holds the process and template for writing
one from a roadmap row.

### Benchmarks

Volume-scale benchmarks run against the compose stack via the `bench` binary —
runbook, tooling, and all recorded results in
[`bench/README.md`](bench/README.md). Two families: ukiel's own per-tenant SaaS
scenarios (namespace-scoped, through the HTTP endpoint — the product's real query
shape), and the **official upstream suites** (ClickBench's 43 queries, JSONBench's
5), vendored with a per-query adaptation log.

**Dependency refresh (2026-10-26):** DataFusion **55.2.0**, Arrow/Parquet **59.3.2**.
On fixed 100M-row files, aggregate hot-query latency falls **6% through Ukiel**
and **10% on bare DataFusion**; tenant, JSON, and bounded write workloads are
broadly flat. One TopK query regresses by about 15 ms. The
[upgrade report](docs/notes/2026-10-26-datafusion-55-upgrade.md) records the
tests, timing spread, regression, and reproducible evidence.

**Official headline (2026-07-13):** on ClickBench at 100M rows, over identical
local files, ukiel's full stack — catalog planning, provider, tenant-isolation
machinery, caches — runs the 41 stack-comparable queries at **0.99× bare
DataFusion 54** (27.4 s vs 27.7 s, median per-query 0.98×, every answer
identical, ukiel ahead on 24 of 41). The plan-32 first measurement said 2.16×
and "beats it on nothing"; the gap decomposed into transport (fixed by the
plan-15 cache tier, 94% recovered), a doubly-evaluated predicate (plan 37),
and a `Utf8`-vs-`Utf8View` opt-out (plan 39) — full decomposition in
`docs/notes/2026-07-12-official-suite-gap.md`. Calibration (plan 34): on the
same parquet, **DataFusion outruns ClickHouse** (24.7 s vs 31.5 s); ClickHouse's
benchmark lead is MergeTree's storage format (~1.4×) — the named, deliberate
cost of the open-format lakehouse shape. (All reference runners are in the
repo: `bench clickbench raw|compare`, `bench clickhouse …` — check us.)

**House headline (the product's query shape):** catalog pruning makes
per-tenant queries *cheaper than bare DataFusion* on the same files —
key-filtered queries run 3–4.5× faster than raw, and the plan-16 key bitmaps
make pruning exact: the median 100M-row tenant plans **7 files instead of
108** (−93%), sparse-tenant scan scenarios drop 53–73%, and an in-range tenant
with zero rows touches zero objects. The plan-13 footer cache had already cut
per-tenant read latency ~30–40% by removing the footer-fan-out floor.

## Requirements

This repo needs Rust. I run it on the newest stable version. Beware, the dependiecies for this project are crazy (DataFusion, Parquet, etc.)
and they can easily 80-100GB of disk space in ./target directory (sic).

I develop on Apple M3 36GB ram and AMD Ryzen AI 9 HX 370, 96GB ram.

### Quickstart

```sh
make demo           # isolated Kafka/Postgres/MinIO + ukield + sample orders + sales MV
```

Then, in another terminal, query the sales rollup:

```sh
python3 examples/mv-demo/demo.py query \
  "SELECT product, SUM(orders) AS orders, SUM(revenue_cents) AS revenue_cents FROM sales GROUP BY product ORDER BY product"
```

The [runnable MV demo](examples/mv-demo/README.md) includes sample data for two
tenants, more SQL examples, additional-data loading, MinIO inspection, and reset
instructions. It requires Docker Compose, the Rust build dependencies, and
Python 3.11+. Ctrl-C stops it; restarting retains its data and MV progress.

The basic unseeded setup is also available through `make play`, configured by
`ukield.example.toml`.

Results come back **columnar JSON by default** (`{"schema": [...], "columns":
{col: [...]}, "row_count": N}` — cheaper and chart/dataframe-ready); add
`"format": "rows"` for row-oriented JSON or `"format": "arrow"` (or `Accept:
application/vnd.apache.arrow.stream`) for a lossless Arrow IPC stream — see
`docs/notes/2026-07-06-columnar-results.md`. Browse the schema over the same
endpoint: `SELECT table_name FROM information_schema.tables`.

- `crates/ukiel-core` — shared types (ids, parts, commit ops).
- `crates/ukiel-io` — shared Parquet range/suffix reads for MV and rewrite
  workers, preserving typed object-store errors for recovery.
- `crates/ukiel-catalog` — Postgres-backed catalog: transactional part commits
  (ADD / REPLACE / DELETE with optimistic concurrency), packing-key-pruned
  part listing, ordered change feed. The catalog is tenancy-agnostic:
  logical tables live in namespaces, parts cover packing-key ranges;
  multitenancy is a deployment mapping (namespace = tenant).
- `crates/ukiel-ingest` — explicitly selected catalog SQL pipelines from Kafka
  JSON streams → sorted ZSTD Parquet L0 files → catalog commits. Exactly-once: Kafka offsets are stored in the catalog in the same
  transaction as the part commit; workers resume from catalog offsets and
  never commit Kafka group offsets. Physical topic UUIDs detect recreation;
  SQL defines filters and partition values. Configuration and migration:
  [Kafka SQL pipelines](docs/notes/2026-10-26-kafka-sql-pipelines.md).
- `crates/ukiel-query` — DataFusion query serving: catalog-planned Parquet
  scans (no object-store listings; range stats + exact packing-key bitmaps +
  row-group key spans prune before any I/O), namespace isolation injected
  into the physical plan, `Utf8View` string scans (engine-default parity),
  HTTP SQL endpoint (`POST /api/query`), process-wide Parquet footer cache,
  and a bounded local-disk LRU cache with write-through prewarm, chunked
  large-object reads and cache-full bypass. [Cache limits and measurements](docs/notes/2026-10-26-cache-capacity.md).
- `crates/ukiel-compactor` — background rewrite workers on the change feed:
  fanout-driven level-ladder compaction (a run = one commit's key-disjoint
  output; runs merge a level up at a two-tier trigger — eager `l0_fanout`
  for the unpruned L0 files, lazier `fanout` for L1+), placement policies
  `packed` / `separated` / size-targeted (`target_file_mb`: small tenants
  share files, heavy tenants separate organically), cold-partition
  finalization into a single key-disjoint run, and atomic key deletion
  (metadata-only for dedicated files, rewrite for packed ones). All swaps
  are optimistic REPLACE commits; losers replan from fresh state.
  See `docs/notes/2026-07-06-lsm-hierarchy.md`.
- `crates/ukiel-expr` — SQL expression engine for column specs, including
  `now()` and random values: `default` / `materialized` (computed at write,
  preserved on rewrites, backfilled when absent from older files) / `alias`
  (computed at query time). See
  `docs/notes/2026-07-06-materialized-columns.md`.
- `crates/ukiel-pipeline` — SQL execution over a logical sequence of Arrow
  batches, with input/output and operator-memory limits. Clock/random expressions
  are supported; attempts may differ and publication identity selects the first
  committed result.
- `crates/ukiel-write` — shared target encoding, upload intents, and identified
  L0 publication used by ingest and MVs.
- `crates/ukiel-mv` — Parquet-to-Parquet SQL pipelines over source ADD commits,
  durable cursors, empty completion records, and reconciliation when a peer
  finishes an event. The opt-in `mv` daemon role selects immutable pipeline names.
  Configuration and operating semantics:
  [materialized views](docs/notes/2026-10-22-materialized-views.md).
- `crates/ukiel-gc` — object garbage collection: reaps tombstoned parts'
  objects after a grace period (fenced by worker cursors) and sweeps orphaned
  uploads via a write-ahead intent table (`pending_objects`) — no object-store
  listing on the hot path. A rare `reconcile` pass lists the bucket as
  defense-in-depth. Purged parts keep catalog rows for feed replay.
- `crates/ukiel-e2e` — end-to-end suite against the docker-compose stack
  (Kafka + Postgres + MinIO); tests are `#[ignore]`d by default. Philosophy
  and scenario catalog: `docs/superpowers/specs/2026-07-05-ukiel-testing-design.md`.
- `crates/ukield` — the all-in-one server binary: ingest + query + compactor
  + GC and an opt-in MV role (per-role deployment via `roles = [...]`), idempotent
  table/pipeline bootstrap from TOML config, graceful shutdown. Exposes `GET /metrics`
  (Prometheus) and `GET /readyz` (catalog + object-store reachability) on the
  query listener, plus a standalone `metrics_listen` port for processes
  running without the query role; a periodic collector adds consumer/feed
  lag, backlog, GC, pool, and cache-dir gauges (monitoring P2, plan 21).

Tests: `cargo test` (integration tests spin up Postgres/Kafka via
testcontainers — Docker must be running). End-to-end: `make e2e`.

Known issues: `docs/issues/` (0001: query endpoint trusts caller-supplied
namespace — do not expose to untrusted callers until auth lands).

