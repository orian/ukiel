# 0017 — Query responses may exhaust memory through unbounded result buffering

- **Severity:** Medium (provisional: large or concurrent results may exhaust a query process)
- **Status:** Open — potential availability issue; needs memory and concurrency measurements
- **Components:** `crates/ukiel-query/src/server.rs`, `crates/ukiel-query/src/results.rs`, `crates/ukiel-query/src/context.rs`
- **Found by:** source review during the Clicklake comparison, 2026-10-21; checkout `6932d8b`

## Summary

The HTTP query endpoint collects all result batches before constructing a
response. It then builds the entire JSON or Arrow IPC representation in memory.
There is no explicit result-row or result-byte budget in the reviewed request
path. A statement timeout bounds execution time, but not output size or the
additional allocation during serialization.

Evidence:

- [`run_query_inner`](../../crates/ukiel-query/src/server.rs) calls
  `datafusion::physical_plan::collect(plan, task_ctx)` under the statement
  timeout, then formats the collected batches outside that timeout.
- [`to_columns`](../../crates/ukiel-query/src/results.rs) builds JSON value
  arrays; `to_rows` serializes into a byte vector and parses that into a JSON
  value. These representations coexist with collected Arrow batches during
  response construction.
- `to_arrow_ipc` writes to `StreamWriter<Vec<u8>>`. The Arrow stream content
  type describes the encoding; the endpoint still buffers the complete output.
- [`session_for_namespace`](../../crates/ukiel-query/src/context.rs) creates
  a default `SessionContext`; this path does not configure an explicit shared
  memory budget. Engine execution limits must not be assumed to account for
  application-owned collected results and JSON allocations.

This review did not reproduce an OOM, measure peak RSS, or establish the maximum
safe response size. Small bounded product queries may be unaffected.

## Impact

A valid SELECT returning many or wide rows may consume substantially more
memory than its Arrow result alone. Several such requests can multiply that
cost and affect unrelated tenants sharing the process. A query can complete
within its timeout and still allocate a large response afterward.

This is independent of the known authentication issue
[0001](0001-query-endpoint-unauthenticated-namespace.md): trusted callers can
accidentally request oversized results too. It also does not establish that
DataFusion aggregates or the compactor materialize their entire inputs.

## Proposed resolution

Measure peak RSS and response bytes for wide/high-row-count SELECTs in all three
formats, including concurrent queries, slow clients and cancellation. Include
an aggregate returning few rows as a control. Define supported result sizes and
concurrency before choosing default limits.

Consider an explicit result-byte budget enforced while consuming batches,
bounded concurrency, and incremental serialization with backpressure where the
API permits it. A row cap alone does not bound wide values. Merely selecting
Arrow format does not stream the current implementation.

Preserve the query-lifetime invariant behind resolved
[0002](0002-gc-grace-vs-query-duration.md): a slow client must not keep object
reads alive beyond GC grace. Streaming needs a bounded read/execution lifetime,
cancellation and backpressure semantics; existing content negotiation and
schema contracts must remain clear.

## Acceptance criteria

- Oversized results fail predictably or stream within a documented bound before
  process memory is exhausted; limits account for wide values and serialization.
- Concurrent requests obey a process-level resource policy and leave capacity
  for health checks and unrelated bounded queries.
- Rows JSON, columnar JSON and Arrow IPC have explicit output-limit behavior and
  preserve existing result values, schema and error semantics.
- Slow-client and disconnect coverage verifies cancellation and bounded memory
  without extending object-read lifetime beyond the GC safety contract.
- Measurements report peak RSS, result bytes, concurrency and format; metrics
  identify resource-limit rejections.

## Notes

- A timeout, DataFusion operator spilling, or a memory pool alone does not prove
  that collected result vectors and response serialization are bounded.
- Consider this alongside quotas and admission control, without making an
  authentication implementation a prerequisite for basic resource bounds.
