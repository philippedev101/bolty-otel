# Changelog for `bolty-otel`

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to the [Haskell Package Versioning Policy](https://pvp.haskell.org/).

## 0.1.0.0

Initial release of the OpenTelemetry instrumentation companion for `bolty` (>= 0.4.0.0).

`OpenTelemetry.Instrumentation.Bolty` provides `BoltyInstrumentation` with `newBoltyInstrumentation` and `newBoltyInstrumentationWith`, registering 9 OTel-compliant instruments under scope `bolty-otel` (4 per-query histograms with explicit bucket advisories, 2 synchronous counters for query errors and pool lifecycle events, and 3 observable pool instruments).

Callbacks plug directly into bolty's logging seams: `instQueryLogger` for `queryLogger`, `instErrorLogger` for `queryErrorLogger` (covering regular queries, `bolty-streamly` streaming failures, and `BEGIN`/`COMMIT`/`ROLLBACK` errors), and `instPoolEventLogger` for `poolEventLogger`.

Pool observables can be attached to either a single-server `BoltPool` (`registerPoolMetrics`) or a cluster `RoutingPool` (`registerRoutingPoolMetrics`), both returning a composite `ObservableCallbackHandle` for clean unregistration.

`withQuerySpan` provides a `(MonadIO m, MonadMask m)` span bracket for real-timing waterfall spans across `IO`, `BoltM` (`effectful`), `Database.Bolty.Mtl.BoltMtl`, and transformer stacks such as `ExceptT`, pairing with `bioEmitCallbackSpans = False` to avoid duplicate spans.

`OpenTelemetry.Instrumentation.Bolty.Internal` exports the Cypher redactor (`normalize`), allowlist-bounded clause classifier (`leadingClause`), stable 12-character SHA-256 `fingerprint`, leak-safe exception classifier (`classifyErrorType`), and default histogram bucket boundaries (`defaultLatencyBucketsMs`, `defaultRowBuckets`).
