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

For causal clusters using `Bolty.RoutingPool`, call `registerRoutingPoolMetrics inst routingPool` in place of `registerPoolMetrics`; cumulative counters are monotonically accumulated so cluster node evictions or teardown before unregistration never trigger false counter-reset spikes. When registering multiple pools on the same `BoltyInstrumentation`, use `registerPoolMetricsNamed` or `registerRoutingPoolMetricsNamed` with distinct low-cardinality pool names so observable measurements carry `pool.name` and do not collide in the OTel Metrics SDK.

### Callback spans vs `withQuerySpan`

By default (`bioEmitCallbackSpans = True`), `instQueryLogger` and `instErrorLogger` emit `Client`-kind spans **backdated by bolty's measured client round-trip time** (`qlClientTime` / `qelClientTime`). This gives accurate waterfall durations automatically, preserves `db.neo4j.rows`, `db.neo4j.param_keys`, `db.namespace`, and `BEGIN`/`COMMIT`/`ROLLBACK` spans, and requires no `IOE` constraint inside pure `Bolty :> es` stacks.

Use `withQuerySpan` when you additionally need the query span attached as the **active ambient parent span** in `OpenTelemetry.Context.ThreadLocal` while downstream work runs (for example inside a `bolty-streamly` bracketed stream callback so row-processing spans nest under the query span). Pair with `bioEmitCallbackSpans = False` when bracketing every query so each query emits one span instead of two:

```haskell
import qualified Database.Bolty as Bolty
import qualified Database.Bolty.Mtl as Mtl
import OpenTelemetry.Instrumentation.Bolty
  ( BoltyInstrumentationOptions(..)
  , defaultBoltyInstrumentationOptions
  , newBoltyInstrumentationWith
  , withQuerySpan
  )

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

## What it records

All 9 instruments are registered under instrumentation scope `bolty-otel` with OTel-valid units and explicit histogram bucket advisories (`defaultLatencyBucketsMs` and `defaultRowBuckets`). Note that attribute names and units follow `bolty-otel`'s explicit client schema (`db.system`, `db.operation`, `db.statement`, `db.error.type`, millisecond latency histograms, nanosecond cumulative wait counter) rather than v1.30+ database semantic convention renames:

| Instrument | Type | Unit | Attributes | Source |
|---|---|---|---|---|
| `db.client.operation.duration` | Histogram | `ms` | `db.system="neo4j"`, `db.operation` (+ `db.error.type` on error) | `qlClientTime` / `qelClientTime` |
| `db.client.response.server_first` | Histogram | `ms` | `db.system="neo4j"`, `db.operation` | `qlServerFirst` |
| `db.client.response.server_last` | Histogram | `ms` | `db.system="neo4j"`, `db.operation` | `qlServerLast` |
| `db.client.response.returned_rows` | Histogram | `{row}` | `db.system="neo4j"`, `db.operation` | `qlRowCount` |
| `db.client.operation.errors` | Counter | `{error}` | `db.system="neo4j"`, `db.operation`, `db.error.type` | `queryErrorLogger` (queries, streaming, `BEGIN`/`COMMIT`/`ROLLBACK`) |
| `db.client.connection.events` | Counter | `{event}` | `db.system="neo4j"`, `event` (`connect_failed` / `validation_failed` / `lifetime_recycle` / `retries_exhausted`) | `poolEventLogger` |
| `db.client.connection.count` | Observable gauge | `{connection}` | `db.system="neo4j"`, `state="used"` (+ optional `pool.name`) | `pcActive` |
| `db.client.connection.acquisitions` | Observable counter | `{acquisition}` | `db.system="neo4j"` (+ optional `pool.name`) | `pcTotalAcqs` |
| `db.client.connection.wait_time` | Observable counter | `ns` | `db.system="neo4j"` (+ optional `pool.name`) | `pcTotalWaitNs` |

Spans are `Client`-kind, nested under the ambient thread-local trace context, and carry initial attributes at creation time (visible to head-based samplers and `SpanProcessor.onStart`): `db.system="neo4j"`, `db.operation`, redacted `db.statement` (capped at 4096 chars), `db.query.fingerprint` (computed over the full normalized statement), optional sorted `db.neo4j.param_keys` (capped at 64 keys / 128 chars each; keys only, never values), optional `db.namespace` (when `QueryMeta.db` is non-empty), `db.neo4j.rows` on success callbacks, and `db.error.type` plus `Error` status on failure.

## Cardinality and redaction discipline

- `db.operation` is restricted to a finite allowlist of Cypher leading clauses and Bolt transaction lifecycle commands (`BEGIN`, `COMMIT`, `ROLLBACK`), skipping leading comments, bounding leading-token inspection at 16 characters, and mapping unrecognized tokens to `unknown`.
- `db.statement` lives only as a span attribute. Line and block comments are stripped, inline string and numeric literals (including unary-signed literals after operators, delimiters, range `..`, and Cypher expression keywords, scientific notation, hex, octal, leading-dot floats, and underscore-grouped literals) become `?`, whitespace outside backtick identifiers is collapsed, and `$paramName` slots and backtick-quoted identifiers (including internal spaces) are preserved.
- `db.query.fingerprint` (stable 12-character lowercase hex SHA-256 of the full normalized query) groups trace exemplars without inflating metric cardinality.
- `db.error.type` classifies `Database.Bolty.Error` (using validated `[A-Za-z0-9._-]` Neo4j error codes on `ResponseErrorFailure`, never messages), `Database.Bolty.DecodeError`, `PreBeginUnavailable` (unwrapped recursively), `SomeAsyncException` (unwrapped to `ThreadKilled`/`UserInterrupt`/`StackOverflow`/`HeapOverflow` or custom async `TypeRep`), `IOException` (`IOErrorType` only), and arbitrary exceptions by Haskell `TypeRep` name (never `show` or `displayException`).
- Parameter values are never exported anywhere; only bounded, sorted parameter key names are recorded as `db.neo4j.param_keys` on spans.
- Synchronous exceptions from host OTel providers inside `instQueryLogger`, `instErrorLogger`, and `instPoolEventLogger` are swallowed so observability failures never abort committed database operations; asynchronous exceptions still propagate.
