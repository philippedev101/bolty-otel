# bolty-otel

OpenTelemetry instrumentation companion for the `bolty` Neo4j Bolt driver. Mirrors the cross-driver convention used by `hs-opentelemetry-instrumentation-postgresql-simple`: depends on `hs-opentelemetry-api` only, leaves provider construction to the host application.

## Quick start

```haskell
import OpenTelemetry.Instrumentation.Bolty
  ( newBoltyInstrumentation
  , instQueryLogger
  , instErrorLogger
  , registerPoolMetrics
  )
import qualified Database.Bolty as Bolty
import qualified Database.Bolty.Pool as Pool

main :: IO ()
main = do
  -- Provider construction is the host application's responsibility.
  tracerProvider <- yourTracerProvider
  meterProvider  <- yourMeterProvider

  inst <- newBoltyInstrumentation tracerProvider meterProvider

  let cfg = (Bolty.def :: Bolty.Config)
        { Bolty.queryLogger      = Just (instQueryLogger inst)
        , Bolty.queryErrorLogger = Just (instErrorLogger inst)
        }

  pool <- Pool.createPool cfg poolConfig
  registerPoolMetrics inst pool
  -- ... run your app
```

## What it records

Metrics (low-cardinality `db.operation` label = leading Cypher clause):

| Instrument                          | Type                | Source                  |
|-------------------------------------|---------------------|-------------------------|
| `db.client.operation.duration`      | Histogram (ms)      | `qlClientTime`          |
| `db.client.response.server_first`   | Histogram (ms)      | `qlServerFirst`         |
| `db.client.response.server_last`    | Histogram (ms)      | `qlServerLast`          |
| `db.client.response.returned_rows`  | Histogram (count)   | `qlRowCount`            |
| `db.client.operation.errors`        | Counter             | `qelError` callbacks    |
| `db.client.connection.count`        | Observable gauge    | `pcActive`              |
| `db.client.connection.acquisitions` | Observable counter  | `pcTotalAcqs`           |
| `db.client.connection.wait_time`    | Observable counter  | `pcTotalWaitNs`         |

Spans: one per query, nested under the ambient trace context. Attributes include `db.system=neo4j`, `db.operation` (leading clause), `db.statement` (redacted), `db.query.fingerprint` (stable 12-char SHA-256), and `db.neo4j.rows`. Span status is set to error on the `queryErrorLogger` path.

## Cardinality discipline

- `db.operation` is the only metric label that carries query identity; it is restricted to the Cypher leading keyword so the series count stays bounded.
- `db.statement` lives only as a span attribute and is redacted (whitespace collapsed, inline literals replaced with `?`). Parameter slots (`$paramName`) are preserved.
- `db.query.fingerprint` (sha256-derived) lets you group trace exemplars without inflating metric cardinality. The fingerprint is stable across driver versions.
- Parameter VALUES are never exported. Only parameter KEYS, and only as a span attribute.
