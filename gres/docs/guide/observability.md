---
description: OpenTelemetry tracing and metrics for Gres connections and pools, metric names and attributes, and logging PostgreSQL server notices.
---

# Observability

Gres follows the [OpenTelemetry](https://opentelemetry.io/docs/languages/python/) [database client conventions](https://opentelemetry.io/docs/specs/semconv/db/) for spans and metrics. Server notices use Python's `logging` module.

## Enable tracing and metrics

Install the `opentelemetry` extra and pass `tracer_provider`, `meter_provider`, or both to a connection or pool. The SDK providers in this example also require `opentelemetry-sdk`:

```{.python .partial}
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.trace import TracerProvider
from gres import Pool

pool = Pool(
    tracer_provider=TracerProvider(),
    meter_provider=MeterProvider(),
)
```

Only connections and pools with providers emit telemetry. Your application manages exporters. Gres does not install global providers.

Operation spans and `db.client.operation.duration` share these attributes:

- `db.system.name` (`postgresql`), `db.namespace` (database), and `gres.operation.name` (method, e.g. `fetch_one`).
- `server.address` and `server.port` for single-host configurations only.
- `error.type` on failure (e.g. `gres.errors.UniqueViolation`) and `db.response.status_code` (SQLSTATE) for server errors.

Gres never records bound values or server error messages.

When Gres recognizes the SQL verb, it sets `db.operation.name` and names the span after `db.query.summary`. The summary includes a static target when identifiable, never a dynamic identifier. Repeated executions get a `BATCH` prefix. Gres builds query details only for recording spans, after the SDK samples them. Metrics omit these details.

By default, `db.query.text` captures up to 4,096 characters of SQL as written, with or without parameters. Gres preserves `$1` and `$name` and substitutes `?` for template interpolations. It never expands `Identifier`, `Literal`, or nested query fragments in spans. For `raw_sql()` (including SQLAlchemy statements), Gres records text only if the statement binds at least one PostgreSQL parameter.

Inline strings and comments can expose sensitive data. Set `trace_query_text=False` on `Connection` or `Pool` to omit the text but keep span summaries.

## Metrics

| Metric | Instrument | Measures |
| --- | --- | --- |
| `db.client.operation.duration` | Histogram, seconds | Public query and `COPY` operations (for streams, includes time held open by the consumer). |
| `gres.stream.first_result.duration` | Histogram, seconds | Stream entry until the first converted row or Arrow batch is delivered. |
| `gres.pool.phase.duration` | Histogram, seconds | Physical pool phase (`wait`, `create`, `reset`, or `close` via `gres.pool.phase`). `reset` includes background cleanup after explicit leases; resets queued by direct single-operation calls are not recorded. |
| `gres.cleanup.wait_timeouts` | Counter | Expired cleanup waits, by `gres.cleanup.action` (`connection`, `arrow_producer`, `pool`, `pool_startup`, `pool_connection`). |
| `gres.wire.bytes` | Counter, bytes | PostgreSQL protocol bytes on session connections, by `network.io.direction`. |
| `gres.wire.rows` | Counter | `DataRow` messages accepted on query and stream paths. |
| `gres.statement_cache.events` | Counter | Statement cache hits, misses, evictions, bypasses, and stale names, by `gres.cache.event`. |
| `gres.type_cache.lookups` | Counter | Requested PostgreSQL type and record-layout identifiers. |
| `gres.transaction.completions` | Counter | Top-level transaction finish requests, by `gres.transaction.outcome`. |
| `gres.cancel.requests` | Counter | Cancellation requests, by `gres.cancel.outcome`. |

- `db.client.operation.duration` advertises semantic-convention buckets from 1 ms to 10 s (overridable via meter views). Compare against `gres.stream.first_result.duration` to separate server latency from consumer pacing; filter `gres.pool.phase.duration` by `gres.pool.phase="wait"` to measure pool contention.
- `gres.cleanup.wait_timeouts` counts waits, not resources. One blocked Arrow producer can time out both a connection wait and a pool wait. For active cleanup, check `pool.stats.pending_cleanup`.
- `gres.wire.bytes` covers startup, catalog queries, `COPY`, and pool resets (excluding TLS overhead and cancel sockets). `gres.wire.rows` counts `DataRow` headers before conversion (excluding `COPY` and DML row counts).
- `gres.statement_cache.events` tracks [automatic preparation](queries.md#prepared-statements) and tracked transaction-pooler statements (`stale` = rejected by server). `gres.type_cache.lookups` counts identifier lookups, not round trips.
- `gres.transaction.completions` includes SQLAlchemy commits/rollbacks and excludes savepoints and raw SQL.

## Log server notices

The `gres.notice` logger maps PostgreSQL notices (including `RAISE NOTICE`, login warnings, and `IF NOT EXISTS` notices) by severity:

| Server severity | Python logging level |
| --- | --- |
| `WARNING` | `WARNING` |
| `NOTICE`, `INFO` | `INFO` |
| `LOG`, `DEBUG` | `DEBUG` |

Warnings go to stderr by default. Enable `INFO` on `gres.notice` for ordinary notices. Records include `severity`, `sqlstate`, `detail`, and `hint`. Filter sensitive server data from notice text.

Gres logs up to 32 notices per operation, then a summary with `notice_count`.
