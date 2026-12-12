# bolty-otel

OpenTelemetry instrumentation companion for the `bolty` Neo4j Bolt driver. Mirrors the cross-driver convention used by `hs-opentelemetry-instrumentation-postgresql-simple`: depends on `hs-opentelemetry-api` only, leaving `TracerProvider` and `MeterProvider` construction to the host application.

## Quick start

```haskell
import Control.Exception (bracket)
import Data.Default (def)
import Validation (Validation(..))
import qualified Database.Bolty as Bolty
import OpenTelemetry.Instrumentation.Bolty
  ( ObservableCallbackHandle(..)
  , instErrorLogger
  , instPoolEventLogger
  , instQueryLogger
  , newBoltyInstrumentation
  , registerPoolMetrics
  )

main :: IO ()
main = do
  -- Provider construction is the host application's responsibility.
  tracerProvider <- yourTracerProvider
  meterProvider  <- yourMeterProvider

  inst <- newBoltyInstrumentation tracerProvider meterProvider

  let cfg = (def :: Bolty.Config)
        { Bolty.host             = "127.0.0.1"
        , Bolty.scheme           = Bolty.Basic "neo4j" "password"
        , Bolty.queryLogger      = Just (instQueryLogger inst)
        , Bolty.queryErrorLogger = Just (instErrorLogger inst)
        }
      poolCfg = Bolty.defaultPoolConfig
        { Bolty.poolEventLogger = Just (instPoolEventLogger inst)
        }

  vc <- case Bolty.validateConfig cfg of
    Success v -> pure v
    Failure e -> fail (show e)

  bracket (Bolty.createPool vc poolCfg) Bolty.destroyPool $ \pool ->
    bracket (registerPoolMetrics inst pool) unregisterObservableCallback $ \_ -> do
      Bolty.withConnection pool $ \conn ->
        Bolty.runBolt conn $
          Bolty.execute "RETURN 1" mempty
```

For causal clusters using `Bolty.RoutingPool`, call `registerRoutingPoolMetrics inst routingPool` in place of `registerPoolMetrics`; it returns the same composite `ObservableCallbackHandle` for clean teardown.

### Real-timing waterfall spans

The default `instQueryLogger` and `instErrorLogger` emit a `Client`-kind span at *callback time* (after the query completes), so its duration is near zero while latency is recorded in `db.client.operation.duration`. If you want real-timing waterfall spans, disable callback spans and wrap queries with `withQuerySpan`:

```haskell
import qualified Database.Bolty as Bolty
import qualified Database.Bolty.Mtl as Mtl
import OpenTelemetry.Instrumentation.Bolty
  ( BoltyInstrumentationOptions(..)
  , defaultBoltyInstrumentationOptions
  , newBoltyInstrumentationWith
  , withQuerySpan
  )

-- Construct instrumentation without callback-time spans:
inst <- newBoltyInstrumentationWith
  defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
  tracerProvider
  meterProvider

-- Works directly inside bolty's BoltM (effectful), any Eff stack with IOE,
-- Database.Bolty.Mtl.BoltMtl, ExceptT, or plain IO:
rows <- Bolty.runBolt conn $
  withQuerySpan inst cypher $
    Bolty.queryWith (Bolty.field "name" Bolty.text) cypher params

rowsMtl <- Mtl.runBoltMtl conn $
  withQuerySpan inst cypher $
    Mtl.queryWith (Bolty.field "name" Bolty.text) cypher params
```

Setting `bioEmitCallbackSpans = False` skips post-hoc span emission so each query produces one real-timing span instead of two, while keeping all four histograms and both counters active.

## What it records

All 9 instruments are registered under instrumentation scope `bolty-otel` with OTel-valid units and explicit histogram bucket advisories (`defaultLatencyBucketsMs` and `defaultRowBuckets`):

| Instrument | Type | Unit | Attributes | Source |
|---|---|---|---|---|
| `db.client.operation.duration` | Histogram | `ms` | `db.system="neo4j"`, `db.operation` (+ `db.error.type` on error) | `qlClientTime` / `qelClientTime` |
| `db.client.response.server_first` | Histogram | `ms` | `db.system="neo4j"`, `db.operation` | `qlServerFirst` |
| `db.client.response.server_last` | Histogram | `ms` | `db.system="neo4j"`, `db.operation` | `qlServerLast` |
| `db.client.response.returned_rows` | Histogram | `{row}` | `db.system="neo4j"`, `db.operation` | `qlRowCount` |
| `db.client.operation.errors` | Counter | `{error}` | `db.system="neo4j"`, `db.operation`, `db.error.type` | `queryErrorLogger` (queries, streaming, `BEGIN`/`COMMIT`/`ROLLBACK`) |
| `db.client.connection.events` | Counter | `{event}` | `db.system="neo4j"`, `event` (`connect_failed` / `validation_failed` / `lifetime_recycle` / `retries_exhausted`) | `poolEventLogger` |
| `db.client.connection.count` | Observable gauge | `{connection}` | `db.system="neo4j"`, `state="used"` | `pcActive` |
| `db.client.connection.acquisitions` | Observable counter | `{acquisition}` | `db.system="neo4j"` | `pcTotalAcqs` |
| `db.client.connection.wait_time` | Observable counter | `ns` | `db.system="neo4j"` | `pcTotalWaitNs` |

Spans are `Client`-kind, nested under the ambient thread-local trace context, and carry initial attributes at creation time (visible to head-based samplers and `SpanProcessor.onStart`): `db.system="neo4j"`, `db.operation`, redacted `db.statement`, `db.query.fingerprint`, optional sorted `db.neo4j.param_keys` (keys only, never values), optional `db.namespace` (when `QueryMeta.db` is non-empty), `db.neo4j.rows` on success callbacks, and `db.error.type` plus `Error` status on failure.

## Cardinality and redaction discipline

- `db.operation` is restricted to a finite allowlist of Cypher leading clauses and Bolt transaction lifecycle commands (`BEGIN`, `COMMIT`, `ROLLBACK`), skipping leading comments and mapping unrecognized tokens to `unknown` so malformed queries can never inflate metric cardinality.
- `db.statement` lives only as a span attribute. Line and block comments are stripped, inline string and numeric literals (including scientific notation, hex, octal, leading-dot floats, and underscore-grouped literals) are replaced with `?`, whitespace is collapsed, and `$paramName` slots and backtick-quoted identifiers are preserved.
- `db.query.fingerprint` (stable 12-character lowercase hex SHA-256 of the normalized query) groups trace exemplars without inflating metric cardinality.
- `db.error.type` classifies `Database.Bolty.Error` (using Neo4j error codes on `ResponseErrorFailure`, never messages), `Database.Bolty.DecodeError`, `PreBeginUnavailable` (unwrapped recursively), `IOException` (`IOErrorType` only), and arbitrary exceptions by Haskell `TypeRep` name (never `show` or `displayException`).
- Parameter values are never exported anywhere; only sorted parameter key names are recorded as `db.neo4j.param_keys` on spans.
