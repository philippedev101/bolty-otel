# Changelog for `bolty-otel`

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to the
[Haskell Package Versioning Policy](https://pvp.haskell.org/).

## 0.1.0.0 (unreleased)

- Initial release. `OpenTelemetry.Instrumentation.Bolty` exports
  `BoltyInstrumentation` with `instQueryLogger` / `instErrorLogger`
  callbacks for the bolty `queryLogger` / `queryErrorLogger` seams,
  plus `registerPoolMetrics` for the pool observable instruments.
- Per-query OTLP histograms for client time, server-first,
  server-last, returned rows, sized with sub-millisecond
  explicit-bucket boundaries via
  `OpenTelemetry.Metric.AdvisoryParameters`.
- `db.client.operation.errors` counter recorded from
  `queryErrorLogger`. Spans nested under the ambient trace context
  with redacted `db.statement` and a stable 12-char SHA-256
  `db.query.fingerprint`.
- `instPoolEventLogger` callback for the bolty 0.3
  `poolEventLogger` seam. Increments a new
  `db.client.connection.events` counter labelled by event type
  (`connect_failed` / `validation_failed` / `lifetime_recycle` /
  `retries_exhausted`) plus `db.system="neo4j"` for consistency
  with the other instruments.
- `withQuerySpan` bracketing variant for real-timing spans.
  Constructs a Client-kind span whose on-the-wire duration matches
  the query's wall-clock cost (instead of the zero-duration
  post-hoc span emitted by `instQueryLogger`). Pair with
  `BoltyInstrumentationOptions { bioEmitCallbackSpans = False }`
  via `newBoltyInstrumentationWith` to avoid double-spanning.
  Implemented as a manual `createSpan` / `try` / `endSpan` bracket
  rather than `inSpan'` — the latter's built-in error path calls
  `setStatus s (Error (displayException e))`, which would both
  overwrite the Neo4j-code-aware status from
  `classifyErrorType` and re-leak unredacted user data the
  `db.statement` redaction had just stripped.
