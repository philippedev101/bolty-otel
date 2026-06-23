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
