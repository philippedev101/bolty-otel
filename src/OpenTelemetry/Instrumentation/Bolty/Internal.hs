-- | Internal helpers for 'OpenTelemetry.Instrumentation.Bolty'. Stable
-- enough to depend on directly: bucket layouts in particular are part of
-- the package's user-visible contract because dashboards bin against
-- them.
module OpenTelemetry.Instrumentation.Bolty.Internal
  ( -- * Cypher fingerprinting / classification
    leadingClause
    -- * Histogram bucket layouts
  , defaultLatencyBucketsMs
  , defaultRowBuckets
    -- * Instrumentation scope
  , instrumentationLibraryName
  , instrumentationLibraryVersion
  ) where

import           Data.Char       (isAlpha, isSpace, toUpper)
import           Data.Text       (Text)
import qualified Data.Text       as T


-- | Pull the leading Cypher clause keyword out of a query and uppercase it.
-- Used as the @db.operation@ metric label so the per-query-text cardinality
-- collapses to ~10 distinct values across the universe of queries.
--
-- Strategy: skip leading whitespace, take the run of alphabetic characters,
-- uppercase. Two-word clauses ('DETACH DELETE', 'LOAD CSV') are folded to
-- their first word; the OpenTelemetry semantic conventions only ask for a
-- low-cardinality operation label, not a perfect classifier. Queries that
-- open with a comment or a non-keyword return 'unknown'.
--
-- >>> leadingClause "MATCH (n:User) RETURN n"
-- "MATCH"
-- >>> leadingClause "  detach delete n"
-- "DETACH"
-- >>> leadingClause ""
-- "unknown"
leadingClause :: Text -> Text
leadingClause t =
  let stripped = T.dropWhile isSpace t
      kw       = T.takeWhile isAlpha stripped
  in if T.null kw then "unknown" else T.map toUpper kw


-- | Explicit-bucket boundaries for the per-query latency histograms
-- (@db.client.operation.duration@, @server_first@, @server_last@). Sized for
-- Bolt round-trips that range from sub-millisecond (cached point reads on a
-- local server) to multi-second (cold scans). Eleven buckets — fewer would
-- under-resolve the latency tail, more would blow up exporter overhead.
--
-- All values are in milliseconds, matching 'Database.Bolty.Logging.qlClientTime'.
defaultLatencyBucketsMs :: [Double]
defaultLatencyBucketsMs =
  [0.1, 0.5, 1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000]


-- | Explicit-bucket boundaries for 'db.client.response.returned_rows'. Sized
-- for typical Neo4j result-set shapes: most queries return a small fixed
-- number of rows, a long tail returns thousands.
defaultRowBuckets :: [Double]
defaultRowBuckets =
  [0, 1, 5, 10, 50, 100, 500, 1000, 10000, 100000]


-- | Instrumentation-library name reported in OTel spans and metrics. The
-- format matches the @hs-opentelemetry-instrumentation-*@ convention.
instrumentationLibraryName :: Text
instrumentationLibraryName = "bolty-otel"

-- | Instrumentation-library version reported in OTel spans and metrics.
-- Kept in lockstep with the cabal package version.
instrumentationLibraryVersion :: Text
instrumentationLibraryVersion = "0.1.0.0"
