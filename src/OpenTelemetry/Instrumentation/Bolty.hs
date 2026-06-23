-- | OpenTelemetry instrumentation for the @bolty@ Neo4j Bolt driver.
--
-- 'BoltyInstrumentation' is built once with a 'TracerProvider' and
-- 'MeterProvider' supplied by the host application. Its callbacks plug into
-- the bolty 'Database.Bolty.Connection.Type.Config' fields
-- @queryLogger@ (success path) and @queryErrorLogger@ (error path);
-- 'registerPoolMetrics' wires the pool's observable instruments to a
-- 'Database.Bolty.Pool.BoltPool'.
--
-- Depends on @hs-opentelemetry-api@ only — the host owns provider
-- construction (SDK + OTLP exporter for production, noop for tests).
module OpenTelemetry.Instrumentation.Bolty
  ( -- * Constructing the instrumentation
    BoltyInstrumentation
  , newBoltyInstrumentation
    -- * Callbacks for the driver's logging seams
  , instQueryLogger
  , instErrorLogger
    -- * Pool observable instruments
  , registerPoolMetrics
    -- * Re-exports for convenience
  , Internal.leadingClause
  , Internal.normalize
  , Internal.fingerprint
  , Internal.defaultLatencyBucketsMs
  , Internal.defaultRowBuckets
  ) where

import           Control.Exception            (SomeException, fromException)
import           Data.Int                     (Int64)
import           Data.Kind                    (Type)
import qualified Data.Text                    as T
import           Data.Word                    (Word64)

import qualified Database.Bolty.Connection.Type as Bolty (Error(..))
import qualified Database.Bolty.Logging       as Bolty
import qualified Database.Bolty.Message.Response as Bolty
import qualified Database.Bolty.Pool          as Pool

import           OpenTelemetry.Attributes        (Attributes, addAttribute, defaultAttributeLimits,
                                                  emptyAttributes)
import qualified OpenTelemetry.Context.ThreadLocal as Ctx
import           OpenTelemetry.Metric.Core      (AdvisoryParameters(..), Counter(..),
                                                  Histogram(..),
                                                  Meter(..), MeterProvider, ObservableCounter(..),
                                                  ObservableGauge(..), ObservableResult(..),
                                                  defaultAdvisoryParameters, getMeter)
import           OpenTelemetry.Trace.Core         (InstrumentationLibrary(..),
                                                  SpanArguments(..), SpanKind(..),
                                                  SpanStatus(..), Tracer,
                                                  TracerProvider,
                                                  createSpan, defaultSpanArguments, endSpan,
                                                  getTracer, setStatus, tracerOptions)
import qualified OpenTelemetry.Trace.Core as OTel

import qualified OpenTelemetry.Instrumentation.Bolty.Internal as Internal


-- | All OTel instruments and the tracer required to instrument bolty.
-- Opaque to keep the field set free to grow without breaking users.
type BoltyInstrumentation :: Type
data BoltyInstrumentation = BoltyInstrumentation
  { biTracer            :: !Tracer
  , biMeter             :: !Meter
  , biDurationHist      :: !Histogram
  , biServerFirstHist   :: !Histogram
  , biServerLastHist    :: !Histogram
  , biRowsHist          :: !Histogram
  , biErrorsCounter     :: !(Counter Int64)
  , biConnCountGauge    :: !(ObservableGauge Int64)
  , biAcquisitionsCtr   :: !(ObservableCounter Int64)
  , biWaitTimeCtr       :: !(ObservableCounter Int64)
  }


-- | Build a 'BoltyInstrumentation' against the host's provider pair.
--
-- The host application is expected to construct both providers via
-- @hs-opentelemetry-sdk@ (typical: SDK plus OTLP exporters pointed at the
-- collector). For tests, plug in noop providers from the OTel API package.
--
-- The 8 instruments are created with their final names and units up-front;
-- swapping them out later is not supported (and not part of the OTel data
-- model anyway).
newBoltyInstrumentation
  :: TracerProvider
  -> MeterProvider
  -> IO BoltyInstrumentation
newBoltyInstrumentation tp mp = do
  let lib = InstrumentationLibrary
        { libraryName       = Internal.instrumentationLibraryName
        , libraryVersion    = Internal.instrumentationLibraryVersion
        , librarySchemaUrl  = ""
        , libraryAttributes = emptyAttributes
        }
  tracer <- getTracer tp lib tracerOptions
  meter  <- getMeter  mp lib

  let latencyAP = defaultAdvisoryParameters
        { advisoryExplicitBucketBoundaries =
            Just Internal.defaultLatencyBucketsMs
        }
      rowsAP = defaultAdvisoryParameters
        { advisoryExplicitBucketBoundaries =
            Just Internal.defaultRowBuckets
        }

  duration    <- meterCreateHistogram meter
                   "db.client.operation.duration"
                   (Just "Wall-clock client time for the full Bolt round-trip.")
                   (Just "ms") latencyAP
  serverFirst <- meterCreateHistogram meter
                   "db.client.response.server_first"
                   (Just "Server-reported time-to-first-record.")
                   (Just "ms") latencyAP
  serverLast  <- meterCreateHistogram meter
                   "db.client.response.server_last"
                   (Just "Server-reported time-to-last-record.")
                   (Just "ms") latencyAP
  rows        <- meterCreateHistogram meter
                   "db.client.response.returned_rows"
                   (Just "Number of records returned per query.")
                   (Just "{row}") rowsAP
  errors      <- meterCreateCounterInt64 meter
                   "db.client.operation.errors"
                   (Just "Count of queries that raised before completion.")
                   (Just "{error}") defaultAdvisoryParameters
  connCount   <- meterCreateObservableGaugeInt64 meter
                   "db.client.connection.count"
                   (Just "Number of bolty connections currently checked out.")
                   (Just "{connection}") defaultAdvisoryParameters []
  acqs        <- meterCreateObservableCounterInt64 meter
                   "db.client.connection.acquisitions"
                   (Just "Cumulative bolty pool acquisitions over the process lifetime.")
                   (Just "{acquisition}") defaultAdvisoryParameters []
  waitNs      <- meterCreateObservableCounterInt64 meter
                   "db.client.connection.wait_time"
                   (Just "Cumulative time spent waiting for a pool slot.")
                   (Just "ns") defaultAdvisoryParameters []

  pure BoltyInstrumentation
    { biTracer            = tracer
    , biMeter             = meter
    , biDurationHist      = duration
    , biServerFirstHist   = serverFirst
    , biServerLastHist    = serverLast
    , biRowsHist          = rows
    , biErrorsCounter     = errors
    , biConnCountGauge    = connCount
    , biAcquisitionsCtr   = acqs
    , biWaitTimeCtr       = waitNs
    }


-- | Callback for 'Database.Bolty.Connection.Type.Config'\'s @queryLogger@.
-- Records the four success-path histograms with the leading-clause label,
-- and emits a span nested under the ambient trace context carrying the
-- redacted statement and stable query fingerprint.
--
-- The span is created at callback time, so its on-the-wire start/end
-- timestamps both reflect the post-query moment. Per-query latency lives
-- in the duration histogram; the span is for in-trace context and the
-- redacted statement attribute, not waterfall timing. Hosts that need
-- proper waterfall spans should bracket the query with their own
-- 'inSpan' in app code.
instQueryLogger :: BoltyInstrumentation -> Bolty.QueryLog -> Bolty.QueryMeta -> IO ()
instQueryLogger inst Bolty.QueryLog{..} _meta = do
  let op    = Internal.leadingClause qlCypher
      attrs = opAttrsExplicit op
  histogramRecord (biDurationHist inst)    qlClientTime                     attrs
  histogramRecord (biServerFirstHist inst) (fromIntegral qlServerFirst)     attrs
  histogramRecord (biServerLastHist inst)  (fromIntegral qlServerLast)      attrs
  histogramRecord (biRowsHist inst)        (fromIntegral qlRowCount)        attrs

  ctx  <- Ctx.getContext
  span_ <- createSpan (biTracer inst) ctx op clientSpanArgs
  setQuerySpanAttributes span_ op qlCypher
  OTel.addAttribute span_ ("db.neo4j.rows" :: T.Text) (fromIntegral qlRowCount :: Int64)
  endSpan span_ Nothing


-- | Callback for 'Database.Bolty.Connection.Type.Config'\'s @queryErrorLogger@.
-- Records the duration histogram (so error and success latency stay
-- comparable per @db.operation@), increments the error counter labelled by
-- exception class, and emits an error span carrying the redacted statement.
instErrorLogger :: BoltyInstrumentation -> Bolty.QueryErrorLog -> IO ()
instErrorLogger inst Bolty.QueryErrorLog{..} = do
  let op        = Internal.leadingClause qelCypher
      baseAttrs = opAttrsExplicit op
      errorType = classifyErrorType qelError
      attrs     = addAttribute defaultAttributeLimits baseAttrs "db.error.type" errorType
  histogramRecord (biDurationHist inst) qelClientTime attrs
  counterAdd      (biErrorsCounter inst) 1 attrs

  ctx   <- Ctx.getContext
  span_ <- createSpan (biTracer inst) ctx op clientSpanArgs
  setQuerySpanAttributes span_ op qelCypher
  OTel.addAttribute span_ ("db.error.type" :: T.Text) errorType
  setStatus span_ (Error errorType)
  endSpan span_ Nothing


-- | Derive a cardinality-bounded @db.error.type@ label from the captured
-- exception:
--
-- * For 'Bolty.ResponseErrorFailure' (the most common case — a Neo4j
--   server-side error), the Neo error code (e.g.
--   @\"Neo.ClientError.Statement.SyntaxError\"@). This is a finite
--   vocabulary defined by Neo4j and ideal as a metric label.
-- * For other 'Bolty.Error' constructors, the constructor name
--   (@\"TimeOut\"@, @\"ResetFailed\"@, ...).
-- * For exceptions outside the Bolty 'Bolty.Error' hierarchy (network IO
--   etc.), the first word of @show@. Bounded to 80 chars defensively.
--
-- @displayException@ is intentionally not used: its first line tends to
-- contain interpolated user data (parse errors quote the bad literal,
-- IO errors include filenames), which would both blow up cardinality
-- and undo the @db.statement@ redaction.
classifyErrorType :: SomeException -> T.Text
classifyErrorType exc =
  case fromException exc :: Maybe Bolty.Error of
    Just (Bolty.ResponseErrorFailure code _msg) -> code
    Just other -> firstWord (show other)
    Nothing    -> firstWord (show exc)
  where
    firstWord :: String -> T.Text
    firstWord = T.pack . take 80 . takeWhile (\c -> c /= ' ' && c /= '\n')


-- | SpanArguments shared between the success and error paths. Marks the
-- span as @Client@-kind (semantic-conventions correct for a driver) and
-- leaves attribute-population to the per-call site.
clientSpanArgs :: SpanArguments
clientSpanArgs = defaultSpanArguments { kind = Client }


-- | Set the canonical @db.*@ attribute bundle on a query span: system,
-- operation, redacted statement, fingerprint, and parameter-keys snapshot.
setQuerySpanAttributes :: OTel.Span -> T.Text -> T.Text -> IO ()
setQuerySpanAttributes sp op cypher = do
  OTel.addAttribute sp ("db.system" :: T.Text)            ("neo4j" :: T.Text)
  OTel.addAttribute sp ("db.operation" :: T.Text)         op
  OTel.addAttribute sp ("db.statement" :: T.Text)         (Internal.normalize cypher)
  OTel.addAttribute sp ("db.query.fingerprint" :: T.Text) (Internal.fingerprint cypher)


-- | Wire the three pool observable instruments to a live 'Pool.BoltPool'.
-- Each instrument's callback samples 'Pool.poolCounters' at metric
-- collection time. Idempotent only insofar as the OTel API permits — every
-- call registers a fresh callback, so call this once per
-- (instrumentation, pool) pair.
registerPoolMetrics :: BoltyInstrumentation -> Pool.BoltPool -> IO ()
registerPoolMetrics inst pool = do
  _ <- observableGaugeRegisterCallback (biConnCountGauge inst) $ \result -> do
         counters <- Pool.poolCounters pool
         observe result (fromIntegral (Pool.pcActive counters)) emptyAttributes
  _ <- observableCounterRegisterCallback (biAcquisitionsCtr inst) $ \result -> do
         counters <- Pool.poolCounters pool
         observe result (fromIntegral (Pool.pcTotalAcqs counters)) emptyAttributes
  _ <- observableCounterRegisterCallback (biWaitTimeCtr inst) $ \result -> do
         counters <- Pool.poolCounters pool
         observe result (word64ToInt64 (Pool.pcTotalWaitNs counters)) emptyAttributes
  pure ()


-- | Build the canonical metric-attribute set: @db.system=neo4j@ and
-- @db.operation=<leading clause>@. Variant taking the already-computed
-- operation label so the leading-clause regex runs once per callback.
opAttrsExplicit :: T.Text -> Attributes
opAttrsExplicit op =
  addAttribute defaultAttributeLimits
    (addAttribute defaultAttributeLimits emptyAttributes "db.system" ("neo4j" :: T.Text))
    "db.operation" op


-- | Clamp wait-time conversion at the Int64 max — the pool counter is
-- Word64 nanoseconds, which would only saturate after ~292 years and is
-- not worth a runtime error.
word64ToInt64 :: Word64 -> Int64
word64ToInt64 w = if w > fromIntegral (maxBound :: Int64)
                  then maxBound
                  else fromIntegral w
