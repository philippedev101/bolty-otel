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
  , BoltyInstrumentationOptions(..)
  , defaultBoltyInstrumentationOptions
  , newBoltyInstrumentation
  , newBoltyInstrumentationWith
    -- * Callbacks for the driver's logging seams
  , instQueryLogger
  , instErrorLogger
  , instPoolEventLogger
    -- * Pool observable instruments
  , registerPoolMetrics
    -- * Span-bracketing variant for proper waterfall timing
  , withQuerySpan
    -- * Re-exports for convenience
  , Internal.leadingClause
  , Internal.normalize
  , Internal.fingerprint
  , Internal.defaultLatencyBucketsMs
  , Internal.defaultRowBuckets
  ) where

import           Control.Exception            (SomeException, bracket, throwIO, try)
import           Control.Monad                (when)
import           Data.Int                     (Int64)
import           Data.Kind                    (Type)
import qualified Data.Text                    as T
import           Data.Word                    (Word64)

import qualified Database.Bolty.Logging       as Bolty
import qualified Database.Bolty.Message.Response as Bolty
import qualified Database.Bolty.Pool          as Pool

import           OpenTelemetry.Attributes        (Attributes, addAttribute, defaultAttributeLimits,
                                                  emptyAttributes)
import qualified OpenTelemetry.Context             as OTelCtx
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
                                                  getTracer, setStatus,
                                                  tracerOptions)
import qualified OpenTelemetry.Trace.Core as OTel

import qualified OpenTelemetry.Instrumentation.Bolty.Internal as Internal


-- | All OTel instruments and the tracer required to instrument bolty.
-- Opaque to keep the field set free to grow without breaking users.
type BoltyInstrumentation :: Type
data BoltyInstrumentation = BoltyInstrumentation
  { biTracer             :: !Tracer
  , biMeter              :: !Meter
  , biDurationHist       :: !Histogram
  , biServerFirstHist    :: !Histogram
  , biServerLastHist     :: !Histogram
  , biRowsHist           :: !Histogram
  , biErrorsCounter      :: !(Counter Int64)
  , biConnEventsCounter  :: !(Counter Int64)
  , biConnCountGauge     :: !(ObservableGauge Int64)
  , biAcquisitionsCtr    :: !(ObservableCounter Int64)
  , biWaitTimeCtr        :: !(ObservableCounter Int64)
  , biEmitCallbackSpans  :: !Bool
  -- ^ When 'True', 'instQueryLogger' and 'instErrorLogger' emit a span
  -- at callback time. Set to 'False' (via
  -- 'BoltyInstrumentationOptions') when bracketing queries with
  -- 'withQuerySpan' so the trace is not double-spanned.
  }


-- | Options for 'newBoltyInstrumentationWith'. Use
-- 'defaultBoltyInstrumentationOptions' as a starting point and override
-- the fields you care about.
type BoltyInstrumentationOptions :: Type
data BoltyInstrumentationOptions = BoltyInstrumentationOptions
  { bioEmitCallbackSpans :: !Bool
  -- ^ When 'True' (default), 'instQueryLogger' and 'instErrorLogger'
  -- emit a Client-kind span at callback time. The on-the-wire span has
  -- zero duration because the callback fires post-query; latency lives
  -- in the duration histogram. Set to 'False' when you are bracketing
  -- each query with 'withQuerySpan' (which produces a real-timing
  -- span); otherwise the trace would carry two spans per query.
  }

-- | The conservative default: emit callback spans (preserves the
-- 'newBoltyInstrumentation' behaviour from 0.1.0.0).
defaultBoltyInstrumentationOptions :: BoltyInstrumentationOptions
defaultBoltyInstrumentationOptions = BoltyInstrumentationOptions
  { bioEmitCallbackSpans = True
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
newBoltyInstrumentation = newBoltyInstrumentationWith defaultBoltyInstrumentationOptions


-- | Same as 'newBoltyInstrumentation' but takes a
-- 'BoltyInstrumentationOptions'. Use when you want to disable the
-- callback-time span emission (because you are bracketing queries with
-- 'withQuerySpan' yourself).
newBoltyInstrumentationWith
  :: BoltyInstrumentationOptions
  -> TracerProvider
  -> MeterProvider
  -> IO BoltyInstrumentation
newBoltyInstrumentationWith opts tp mp = do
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
  connEvents  <- meterCreateCounterInt64 meter
                   "db.client.connection.events"
                   (Just "Discrete pool events: connect failures, validation failures, lifetime recycles, retry exhaustion.")
                   (Just "{event}") defaultAdvisoryParameters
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
    { biTracer             = tracer
    , biMeter              = meter
    , biDurationHist       = duration
    , biServerFirstHist    = serverFirst
    , biServerLastHist     = serverLast
    , biRowsHist           = rows
    , biErrorsCounter      = errors
    , biConnEventsCounter  = connEvents
    , biConnCountGauge     = connCount
    , biAcquisitionsCtr    = acqs
    , biWaitTimeCtr        = waitNs
    , biEmitCallbackSpans  = bioEmitCallbackSpans opts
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
-- @inSpan@ in app code.
instQueryLogger :: BoltyInstrumentation -> Bolty.QueryLog -> Bolty.QueryMeta -> IO ()
instQueryLogger inst Bolty.QueryLog{..} _meta = do
  let op    = Internal.leadingClause qlCypher
      attrs = opAttrsExplicit op
  histogramRecord (biDurationHist inst)    qlClientTime                     attrs
  histogramRecord (biServerFirstHist inst) (fromIntegral qlServerFirst)     attrs
  histogramRecord (biServerLastHist inst)  (fromIntegral qlServerLast)      attrs
  histogramRecord (biRowsHist inst)        (fromIntegral qlRowCount)        attrs

  when (biEmitCallbackSpans inst) $ do
    ctx <- Ctx.getContext
    bracket (createSpan (biTracer inst) ctx op clientSpanArgs) (`endSpan` Nothing) $ \span_ -> do
      setQuerySpanAttributes span_ op qlCypher
      OTel.addAttribute span_ ("db.neo4j.rows" :: T.Text) (fromIntegral qlRowCount :: Int64)


-- | Callback for 'Database.Bolty.Connection.Type.Config'\'s @queryErrorLogger@.
-- Records the duration histogram (so error and success latency stay
-- comparable per @db.operation@), increments the error counter labelled by
-- exception class, and emits an error span carrying the redacted statement.
instErrorLogger :: BoltyInstrumentation -> Bolty.QueryErrorLog -> IO ()
instErrorLogger inst Bolty.QueryErrorLog{..} = do
  let op        = Internal.leadingClause qelCypher
      baseAttrs = opAttrsExplicit op
      errorType = Internal.classifyErrorType qelError
      attrs     = addAttribute defaultAttributeLimits baseAttrs "db.error.type" errorType
  histogramRecord (biDurationHist inst) qelClientTime attrs
  counterAdd      (biErrorsCounter inst) 1 attrs

  when (biEmitCallbackSpans inst) $ do
    ctx <- Ctx.getContext
    bracket (createSpan (biTracer inst) ctx op clientSpanArgs) (`endSpan` Nothing) $ \span_ -> do
      setQuerySpanAttributes span_ op qelCypher
      OTel.addAttribute span_ ("db.error.type" :: T.Text) errorType
      setStatus span_ (Error errorType)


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


-- | Callback for 'Database.Bolty.Pool.PoolConfig'\'s @poolEventLogger@.
-- Increments @db.client.connection.events@ with an @event@ label that
-- partitions by the 'Pool.PoolEvent' variant. The label vocabulary is
-- four fixed strings, so cardinality stays bounded.
--
-- The 'Pool.PoolConnectFailed' constructor carries the underlying
-- 'SomeException'; we deliberately do *not* surface its message as an
-- attribute (same data-leak reasoning as 'Internal.classifyErrorType').
instPoolEventLogger :: BoltyInstrumentation -> Pool.PoolEvent -> IO ()
instPoolEventLogger inst ev = do
  let typ = case ev of
        Pool.PoolConnectFailed _   -> "connect_failed"      :: T.Text
        Pool.PoolValidationFailed  -> "validation_failed"
        Pool.PoolLifetimeRecycle   -> "lifetime_recycle"
        Pool.PoolRetriesExhausted  -> "retries_exhausted"
      attrs = addAttribute defaultAttributeLimits
                (addAttribute defaultAttributeLimits emptyAttributes
                   "db.system" ("neo4j" :: T.Text))
                "event" typ
  counterAdd (biConnEventsCounter inst) 1 attrs


-- | Bracket an 'IO' action with a Client-kind span whose duration matches
-- the wall-clock cost of the query.
--
-- This is the alternative to the post-hoc span emitted by
-- 'instQueryLogger': use it when you want the trace UI to show real
-- waterfall timing for Neo4j queries inside an originating HTTP request
-- span. Construct the 'BoltyInstrumentation' with
--
-- > defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
--
-- so a single query produces a single span instead of two.
--
-- The span is nested under the ambient
-- 'OpenTelemetry.Context.ThreadLocal' context. Attributes set:
-- @db.system=neo4j@, @db.operation=<leading clause>@,
-- @db.statement=<redacted>@, @db.query.fingerprint=<sha256[:12]>@. On
-- failure, @db.error.type@ is added and span status is set to 'Error'
-- before the exception propagates.
withQuerySpan
  :: BoltyInstrumentation
  -> T.Text     -- ^ cypher (used for the operation label, redacted statement, and fingerprint)
  -> IO a       -- ^ action — typically the bolty query
  -> IO a
withQuerySpan inst cypher action = do
  let op = Internal.leadingClause cypher
  ctx <- Ctx.getContext
  bracket
    (do
      sp <- createSpan (biTracer inst) ctx op clientSpanArgs
      setQuerySpanAttributes sp op cypher
      -- Push the new span onto the ambient context so child spans
      -- (e.g. a subsequent withQuerySpan, or any inSpan in user code)
      -- nest under it for the duration of the action.
      token <- Ctx.attachContext (OTelCtx.insertSpan sp ctx)
      pure (sp, token))
    (\(sp, token) -> do
      Ctx.detachContext token
      endSpan sp Nothing)
    (\(sp, _) -> do
      result <- try @SomeException action
      case result of
        Right v  -> pure v
        Left exc -> do
          -- Set the Neo4j-code-aware error attribute and status BEFORE
          -- rethrow. We use a manual bracket (not @inSpan'@) precisely
          -- because @inSpan'@ would clobber this status with a generic
          -- @Error (displayException exc)@ that both loses the Neo
          -- error-code categorization AND re-leaks user data the
          -- @db.statement@ redaction was supposed to strip.
          let errType = Internal.classifyErrorType exc
          OTel.addAttribute sp ("db.error.type" :: T.Text) errType
          setStatus sp (Error errType)
          throwIO exc)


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
