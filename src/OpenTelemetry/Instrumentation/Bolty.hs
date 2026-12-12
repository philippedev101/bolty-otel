-- | OpenTelemetry instrumentation for the @bolty@ Neo4j Bolt driver.
--
-- t'BoltyInstrumentation' is built once with a 'TracerProvider' and
-- 'MeterProvider' supplied by the host application. Its callbacks plug into
-- bolty's t'Database.Bolty.Config' fields (@queryLogger@ on the success path and
-- @queryErrorLogger@ on the error path, including streaming queries from
-- @bolty-streamly@ and transaction control failures) and t'Database.Bolty.PoolConfig'\'s
-- @poolEventLogger@. 'registerPoolMetrics' and 'registerRoutingPoolMetrics'
-- wire observable pool gauges\/counters to a t'Database.Bolty.BoltPool' or
-- t'Database.Bolty.RoutingPool'.
--
-- Depends on @hs-opentelemetry-api@ only; the host owns provider construction
-- (@hs-opentelemetry-sdk@ + OTLP exporter for production, noop or recording
-- providers for tests).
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
  , ObservableCallbackHandle(..)
  , registerPoolMetrics
  , registerRoutingPoolMetrics
    -- * Span-bracketing variant for real waterfall timing
  , withQuerySpan
    -- * Re-exports for convenience
  , Internal.leadingClause
  , Internal.normalize
  , Internal.fingerprint
  , Internal.classifyErrorType
  , Internal.defaultLatencyBucketsMs
  , Internal.defaultRowBuckets
  ) where

import           Control.Exception                (bracket, finally, mask_, onException)
import           Control.Monad                    (when)
import           Control.Monad.Catch              (ExitCase(..), MonadMask)
import qualified Control.Monad.Catch              as MC
import           Control.Monad.IO.Class           (MonadIO, liftIO)
import qualified Data.HashMap.Lazy                as H
import           Data.Int                         (Int64)
import           Data.Kind                        (Type)
import qualified Data.List                        as L
import           Data.Text                        (Text)
import qualified Data.Text                        as T
import           Data.Word                        (Word64)

import qualified Database.Bolty                   as Bolty

import           OpenTelemetry.Attributes         (Attributes, AttrsBuilder, addAttributesFromBuilder,
                                                   attr, buildAttrs, defaultAttributeLimits,
                                                   emptyAttributes, optAttr)
import qualified OpenTelemetry.Context            as OTelCtx
import qualified OpenTelemetry.Context.ThreadLocal as Ctx
import           OpenTelemetry.Metric.Core        (AdvisoryParameters(..), Counter(..),
                                                   Histogram(..), Meter(..), MeterProvider,
                                                   ObservableCallbackHandle(..),
                                                   ObservableCounter(..), ObservableGauge(..),
                                                   ObservableResult(..), defaultAdvisoryParameters,
                                                   getMeter)
import           OpenTelemetry.Trace.Core         (InstrumentationLibrary(..), SpanArguments(..),
                                                   SpanKind(..), SpanStatus(..), Tracer,
                                                   TracerProvider, createSpanWithoutCallStack,
                                                   defaultSpanArguments, endSpan, getTracer,
                                                   setStatus, tracerOptions)
import qualified OpenTelemetry.Trace.Core         as OTel

import qualified OpenTelemetry.Instrumentation.Bolty.Internal as Internal


-- | All OTel instruments and the tracer required to instrument @bolty@.
-- Opaque so the field set can evolve without breaking callers.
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
  }


-- | Options for 'newBoltyInstrumentationWith'. Start from
-- 'defaultBoltyInstrumentationOptions' and override the fields you need.
type BoltyInstrumentationOptions :: Type
data BoltyInstrumentationOptions = BoltyInstrumentationOptions
  { bioEmitCallbackSpans :: !Bool
  -- ^ When 'True' (default), 'instQueryLogger' and 'instErrorLogger' emit a
  -- @Client@-kind span at callback time. Because the callback runs after the
  -- query completes, callback spans have near-zero duration and latency lives
  -- in the duration histogram. Set to 'False' when bracketing queries with
  -- 'withQuerySpan' (which produces real-timing spans) so each query produces
  -- one span instead of two.
  }
  deriving stock (Show, Eq)


-- | Default options: emit callback spans (@bioEmitCallbackSpans = True@).
defaultBoltyInstrumentationOptions :: BoltyInstrumentationOptions
defaultBoltyInstrumentationOptions = BoltyInstrumentationOptions
  { bioEmitCallbackSpans = True
  }


-- | Build a t'BoltyInstrumentation' against the host's provider pair using
-- 'defaultBoltyInstrumentationOptions'.
--
-- The host application constructs both providers via @hs-opentelemetry-sdk@
-- (for production export) or noop\/recording providers (for tests).
--
-- All 9 instruments (4 histograms, 2 counters, 3 observable pool instruments)
-- are registered up front with their names, units, descriptions, and explicit
-- histogram bucket advisories.
newBoltyInstrumentation
  :: TracerProvider
  -> MeterProvider
  -> IO BoltyInstrumentation
newBoltyInstrumentation = newBoltyInstrumentationWith defaultBoltyInstrumentationOptions


-- | Like 'newBoltyInstrumentation', but takes explicit
-- t'BoltyInstrumentationOptions'. Use this to disable callback-time span
-- emission (@bioEmitCallbackSpans = False@) when bracketing queries with
-- 'withQuerySpan'.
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
                   (Just "ms")
                   (Just "Wall-clock client time for the full Bolt round-trip.")
                   latencyAP
  serverFirst <- meterCreateHistogram meter
                   "db.client.response.server_first"
                   (Just "ms")
                   (Just "Server-reported time-to-first-record.")
                   latencyAP
  serverLast  <- meterCreateHistogram meter
                   "db.client.response.server_last"
                   (Just "ms")
                   (Just "Server-reported time-to-last-record.")
                   latencyAP
  rows        <- meterCreateHistogram meter
                   "db.client.response.returned_rows"
                   (Just "{row}")
                   (Just "Number of records returned per query.")
                   rowsAP
  errors      <- meterCreateCounterInt64 meter
                   "db.client.operation.errors"
                   (Just "{error}")
                   (Just "Count of queries that raised before completion.")
                   defaultAdvisoryParameters
  connEvents  <- meterCreateCounterInt64 meter
                   "db.client.connection.events"
                   (Just "{event}")
                   (Just "Discrete pool events: connect failures, validation failures, lifetime recycles, retry exhaustion.")
                   defaultAdvisoryParameters
  connCount   <- meterCreateObservableGaugeInt64 meter
                   "db.client.connection.count"
                   (Just "{connection}")
                   (Just "Number of bolty connections currently checked out.")
                   defaultAdvisoryParameters
                   []
  acqs        <- meterCreateObservableCounterInt64 meter
                   "db.client.connection.acquisitions"
                   (Just "{acquisition}")
                   (Just "Cumulative bolty pool acquisitions over the process lifetime.")
                   defaultAdvisoryParameters
                   []
  waitNs      <- meterCreateObservableCounterInt64 meter
                   "db.client.connection.wait_time"
                   (Just "ns")
                   (Just "Cumulative time spent waiting for a pool slot.")
                   defaultAdvisoryParameters
                   []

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
    , biEmitCallbackSpans  = opts.bioEmitCallbackSpans
    }


-- | Callback for t'Database.Bolty.Config'\'s @queryLogger@.
--
-- Records the four success-path histograms labelled with @db.system=\"neo4j\"@
-- and @db.operation=\<leading clause\>@. When 'bioEmitCallbackSpans' is
-- 'True', also emits a @Client@-kind span nested under the ambient trace
-- context carrying @db.statement@ (redacted), @db.query.fingerprint@,
-- @db.neo4j.rows@, optional @db.neo4j.param_keys@ (sorted key names only,
-- never values), and optional @db.namespace@ (from t'Database.Bolty.QueryMeta'\'s @db@).
--
-- Because the callback runs after the query completes, callback spans have
-- near-zero duration while latency lives in @db.client.operation.duration@.
-- For real-timing waterfall spans, disable callback spans
-- (@bioEmitCallbackSpans = False@) and wrap queries with 'withQuerySpan'.
instQueryLogger :: BoltyInstrumentation -> Bolty.QueryLog -> Bolty.QueryMeta -> IO ()
instQueryLogger inst ql meta = do
  let op    = Internal.leadingClause ql.qlCypher
      attrs = opAttrsExplicit op
  histogramRecord (biDurationHist inst)    ql.qlClientTime                 attrs
  histogramRecord (biServerFirstHist inst) (fromIntegral ql.qlServerFirst) attrs
  histogramRecord (biServerLastHist inst)  (fromIntegral ql.qlServerLast)  attrs
  histogramRecord (biRowsHist inst)        (fromIntegral ql.qlRowCount)    attrs

  when (biEmitCallbackSpans inst) $ do
    ctx <- Ctx.getContext
    let spanArgs = querySpanArgs op ql.qlCypher (paramKeys ql.qlParameters) (nonEmptyText meta.db)
                     (attr "db.neo4j.rows" (fromIntegral ql.qlRowCount :: Int64))
    bracket
      (createSpanWithoutCallStack (biTracer inst) ctx op spanArgs)
      (`endSpan` Nothing)
      (\_ -> pure ())


-- | Callback for t'Database.Bolty.Config'\'s @queryErrorLogger@.
--
-- Records the duration histogram (so error and success latency remain
-- comparable per @db.operation@), increments @db.client.operation.errors@
-- labelled by @db.error.type@ (via 'OpenTelemetry.Instrumentation.Bolty.Internal.classifyErrorType'), and when
-- 'bioEmitCallbackSpans' is 'True' emits an error @Client@-kind span carrying
-- the redacted statement, fingerprint, optional sorted parameter keys (never
-- values), and @db.error.type@.
--
-- Captures regular queries, @bolty-streamly@ streaming failures, and
-- @BEGIN@\/@COMMIT@\/@ROLLBACK@ control failures emitted by @bolty@.
instErrorLogger :: BoltyInstrumentation -> Bolty.QueryErrorLog -> IO ()
instErrorLogger inst qel = do
  let op        = Internal.leadingClause qel.qelCypher
      errorType = Internal.classifyErrorType qel.qelError
      attrs     = opErrorAttrs op errorType
  histogramRecord (biDurationHist inst) qel.qelClientTime attrs
  counterAdd      (biErrorsCounter inst) 1 attrs

  when (biEmitCallbackSpans inst) $ do
    ctx <- Ctx.getContext
    let spanArgs = querySpanArgs op qel.qelCypher (paramKeys qel.qelParameters) Nothing
                     (attr "db.error.type" errorType)
    bracket
      (createSpanWithoutCallStack (biTracer inst) ctx op spanArgs)
      (`endSpan` Nothing)
      (\sp -> setStatus sp (Error errorType))


-- | Callback for t'Database.Bolty.PoolConfig'\'s @poolEventLogger@.
--
-- Increments @db.client.connection.events@ with @db.system=\"neo4j\"@ and an
-- @event@ label partitioning the four t'Database.Bolty.PoolEvent' variants
-- (@connect_failed@, @validation_failed@, @lifetime_recycle@,
-- @retries_exhausted@).
--
-- The exception carried by v'Database.Bolty.PoolConnectFailed' is deliberately not
-- exported as an attribute to avoid leaking connection strings or host-local
-- details and to keep metric cardinality fixed.
instPoolEventLogger :: BoltyInstrumentation -> Bolty.PoolEvent -> IO ()
instPoolEventLogger inst ev =
  counterAdd (biConnEventsCounter inst) 1 $ case ev of
    Bolty.PoolConnectFailed _  -> poolEventConnectFailedAttrs
    Bolty.PoolValidationFailed -> poolEventValidationFailedAttrs
    Bolty.PoolLifetimeRecycle  -> poolEventLifetimeRecycleAttrs
    Bolty.PoolRetriesExhausted -> poolEventRetriesExhaustedAttrs


-- | Bracket a monadic action with a @Client@-kind span whose duration matches
-- the wall-clock execution time of the query.
--
-- Polymorphic in @(MonadIO m, MonadMask m)@, so it composes directly over
-- plain 'IO', @bolty@\'s t'Database.Bolty.BoltM' (@Eff \'[Bolty, IOE]@), any
-- @effectful@ stack carrying @IOE@, @Database.Bolty.Mtl.BoltMtl@, @ExceptT@,
-- @MaybeT@, and @bolty-streamly@\'s bracketed streams. Uses
-- 'Control.Monad.Catch.generalBracket' so both runtime exceptions and monadic aborts (such as
-- @ExceptT@\'s @throwError@ or @effectful@\'s @Error.throwError@) cleanly
-- detach the thread-local context and end the span without leaking.
--
-- Construct t'BoltyInstrumentation' with
--
-- > defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
--
-- via 'newBoltyInstrumentationWith' so each query emits one real-timing span
-- instead of both a bracketed span and a post-hoc callback span.
--
-- The span is nested under the ambient "OpenTelemetry.Context.ThreadLocal"
-- context and attached as the active span for the duration of the action. On
-- exception, @db.error.type@ is recorded and span status is set to
-- @Error errType@ using 'OpenTelemetry.Instrumentation.Bolty.Internal.classifyErrorType' (never
-- @displayException@) before the exception propagates.
withQuerySpan
  :: (MonadIO m, MonadMask m)
  => BoltyInstrumentation
  -> Text
  -- ^ Cypher text (used for @db.operation@, redacted @db.statement@, and @db.query.fingerprint@)
  -> m a
  -- ^ Query action (e.g. a @BoltM@, @Eff@, @BoltMtl@, or @IO@ action)
  -> m a
withQuerySpan inst cypher action = do
  let op       = Internal.leadingClause cypher
      spanArgs = querySpanArgs op cypher Nothing Nothing mempty
  fst <$> MC.generalBracket
    (liftIO $ do
      ctx   <- Ctx.getContext
      sp    <- createSpanWithoutCallStack (biTracer inst) ctx op spanArgs
      token <- Ctx.attachContext (OTelCtx.insertSpan sp ctx)
                 `onException` endSpan sp Nothing
      pure (sp, token))
    (\(sp, token) exitCase -> liftIO $ do
      let recordErr :: IO ()
          recordErr = case exitCase of
            ExitCaseException exc -> do
              let errType = Internal.classifyErrorType exc
              OTel.addAttribute sp ("db.error.type" :: Text) errType
              setStatus sp (Error errType)
            ExitCaseSuccess _ -> pure ()
            ExitCaseAbort     -> pure ()
      recordErr `finally` (Ctx.detachContext token `finally` endSpan sp Nothing))
    (\_ -> action)


-- | Wire the three pool observable instruments (@db.client.connection.count@
-- with @state=\"used\"@, @db.client.connection.acquisitions@, and
-- @db.client.connection.wait_time@, all tagged with @db.system=\"neo4j\"@) to
-- a live t'Database.Bolty.BoltPool'.
--
-- Returns a composite t'ObservableCallbackHandle' whose
-- 'unregisterObservableCallback' removes all three callbacks (for example when
-- tearing down a pool). Call once per @(instrumentation, pool)@ pair.
registerPoolMetrics
  :: BoltyInstrumentation
  -> Bolty.BoltPool
  -> IO ObservableCallbackHandle
registerPoolMetrics inst pool = registerCounterSource inst (Bolty.poolCounters pool)


-- | Like 'registerPoolMetrics', but samples aggregated cluster counters from
-- a t'Database.Bolty.RoutingPool' via 'Database.Bolty.routingPoolCounters'.
registerRoutingPoolMetrics
  :: BoltyInstrumentation
  -> Bolty.RoutingPool
  -> IO ObservableCallbackHandle
registerRoutingPoolMetrics inst rp = registerCounterSource inst (Bolty.routingPoolCounters rp)


registerCounterSource
  :: BoltyInstrumentation
  -> IO Bolty.PoolCounters
  -> IO ObservableCallbackHandle
registerCounterSource inst readCounters = mask_ $ do
  hCount <- observableGaugeRegisterCallback (biConnCountGauge inst) $ \result -> do
    counters <- readCounters
    observe result (fromIntegral counters.pcActive) poolConnCountAttrs
  hAcqs <- (observableCounterRegisterCallback (biAcquisitionsCtr inst) $ \result -> do
    counters <- readCounters
    observe result (fromIntegral counters.pcTotalAcqs) poolSystemAttrs)
      `onException` unregisterObservableCallback hCount
  hWait <- (observableCounterRegisterCallback (biWaitTimeCtr inst) $ \result -> do
    counters <- readCounters
    observe result (word64ToInt64 counters.pcTotalWaitNs) poolSystemAttrs)
      `onException` (unregisterObservableCallback hAcqs `finally` unregisterObservableCallback hCount)
  pure $ ObservableCallbackHandle $
    unregisterObservableCallback hWait
      `finally` (unregisterObservableCallback hAcqs `finally` unregisterObservableCallback hCount)


-- | Build initial t'SpanArguments' for a @Client@ query span so samplers and
-- @SpanProcessor.onStart@ see the canonical @db.*@ attributes immediately.
querySpanArgs :: Text -> Text -> Maybe [Text] -> Maybe Text -> AttrsBuilder -> SpanArguments
querySpanArgs op cypher mParamKeys mDb extra = defaultSpanArguments
  { kind       = Client
  , attributes = buildAttrs $
         attr "db.system" ("neo4j" :: Text)
      <> attr "db.operation" op
      <> attr "db.statement" (Internal.normalize cypher)
      <> attr "db.query.fingerprint" (Internal.fingerprint cypher)
      <> optAttr "db.neo4j.param_keys" mParamKeys
      <> optAttr "db.namespace" mDb
      <> extra
  }


-- | Extract sorted parameter key names (never values), or 'Nothing' when empty.
paramKeys :: H.HashMap Text a -> Maybe [Text]
paramKeys m
  | H.null m  = Nothing
  | otherwise = Just (L.sort (H.keys m))


nonEmptyText :: Text -> Maybe Text
nonEmptyText t
  | T.null t  = Nothing
  | otherwise = Just t


-- | Build an 'Attributes' collection from an 'AttrsBuilder' using
-- 'defaultAttributeLimits'.
mkAttrs :: AttrsBuilder -> Attributes
mkAttrs = addAttributesFromBuilder defaultAttributeLimits emptyAttributes


opAttrsExplicit :: Text -> Attributes
opAttrsExplicit op = mkAttrs $
     attr "db.system" ("neo4j" :: Text)
  <> attr "db.operation" op


opErrorAttrs :: Text -> Text -> Attributes
opErrorAttrs op errorType = mkAttrs $
     attr "db.system" ("neo4j" :: Text)
  <> attr "db.operation" op
  <> attr "db.error.type" errorType


poolSystemAttrs :: Attributes
poolSystemAttrs = mkAttrs $ attr "db.system" ("neo4j" :: Text)


poolConnCountAttrs :: Attributes
poolConnCountAttrs = mkAttrs $
     attr "db.system" ("neo4j" :: Text)
  <> attr "state" ("used" :: Text)


poolEventAttrs :: Text -> Attributes
poolEventAttrs typ = mkAttrs $
     attr "db.system" ("neo4j" :: Text)
  <> attr "event" typ


poolEventConnectFailedAttrs :: Attributes
poolEventConnectFailedAttrs = poolEventAttrs "connect_failed"

poolEventValidationFailedAttrs :: Attributes
poolEventValidationFailedAttrs = poolEventAttrs "validation_failed"

poolEventLifetimeRecycleAttrs :: Attributes
poolEventLifetimeRecycleAttrs = poolEventAttrs "lifetime_recycle"

poolEventRetriesExhaustedAttrs :: Attributes
poolEventRetriesExhaustedAttrs = poolEventAttrs "retries_exhausted"


-- | Clamp wait-time conversion at @maxBound :: Int64@ (pool counters are
-- @Word64@ nanoseconds, saturating only after ~292 years).
word64ToInt64 :: Word64 -> Int64
word64ToInt64 w = if w > fromIntegral (maxBound :: Int64)
                  then maxBound
                  else fromIntegral w
