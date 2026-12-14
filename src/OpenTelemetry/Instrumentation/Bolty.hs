-- | OpenTelemetry instrumentation for the @bolty@ Neo4j Bolt driver.
--
-- t'BoltyInstrumentation' is built once with a 'TracerProvider' and
-- 'MeterProvider' supplied by the host application. Its callbacks plug into
-- bolty's t'Database.Bolty.Config' fields (@queryLogger@ on the success path,
-- @queryErrorLogger@ on the error path including streaming queries from
-- @bolty-streamly@ and transaction control failures, and @notificationHandler@
-- for Neo4j server notifications) and t'Database.Bolty.PoolConfig'\'s
-- @poolEventLogger@, either individually or in one step via 'instrumentConfig',
-- 'instrumentPoolConfig', and 'instrumentRoutingPoolConfig' (which compose with
-- any pre-existing user callbacks). 'registerPoolMetrics',
-- 'registerPoolMetricsNamed', 'registerRoutingPoolMetrics', and
-- 'registerRoutingPoolMetricsNamed' wire observable pool gauges\/counters to a
-- t'Database.Bolty.BoltPool' or t'Database.Bolty.RoutingPool'.
--
-- Callback spans emitted by 'instQueryLogger' and 'instErrorLogger' are
-- backdated using bolty's measured @qlClientTime@ \/ @qelClientTime@ so they
-- display accurate waterfall durations without requiring call-site wrapping or
-- @IOE@ in pure @Bolty :> es@ stacks. Use 'withQuerySpan' when you additionally
-- need the Neo4j query span attached as the active ambient parent span while
-- downstream work runs (for example inside a @bolty-streamly@ bracketed stream).
--
-- Depends on @hs-opentelemetry-api@ only; the host owns provider construction
-- (@hs-opentelemetry-sdk@ + OTLP exporter for production, noop or recording
-- providers for tests).
--
-- ==== Quick start
--
-- @
-- import Control.Exception (bracket)
-- import Data.Default (def)
-- import Validation (Validation(..))
-- import qualified Database.Bolty as Bolty
-- import OpenTelemetry.Instrumentation.Bolty
--   ( ObservableCallbackHandle(..)
--   , instrumentConfig
--   , instrumentPoolConfig
--   , newBoltyInstrumentation
--   , registerPoolMetrics
--   )
--
-- main :: IO ()
-- main = do
--   inst <- newBoltyInstrumentation tracerProvider meterProvider
--   let cfg = instrumentConfig inst $ (def :: Bolty.Config)
--         { Bolty.host   = \"127.0.0.1\"
--         , Bolty.scheme = Bolty.Basic \"neo4j\" \"password\"
--         }
--       poolCfg = instrumentPoolConfig inst Bolty.defaultPoolConfig
--   vc <- case Bolty.validateConfig cfg of
--     Success v -> pure v
--     Failure e -> fail (show e)
--   bracket (Bolty.createPool vc poolCfg) Bolty.destroyPool $ \\pool ->
--     bracket (registerPoolMetrics inst pool) unregisterObservableCallback $ \\_ ->
--       Bolty.withConnection pool $ \\conn ->
--         Bolty.runBolt conn (Bolty.execute \"RETURN 1\" mempty)
-- @
module OpenTelemetry.Instrumentation.Bolty
  ( -- * Constructing the instrumentation
    BoltyInstrumentation
  , BoltyInstrumentationOptions(..)
  , defaultBoltyInstrumentationOptions
  , newBoltyInstrumentation
  , newBoltyInstrumentationWith
    -- * Config wiring helpers
  , instrumentConfig
  , instrumentPoolConfig
  , instrumentRoutingPoolConfig
    -- * Callbacks for the driver's logging seams
  , instQueryLogger
  , instErrorLogger
  , instNotificationLogger
  , instPoolEventLogger
    -- * Pool observable instruments
  , ObservableCallbackHandle(..)
  , registerPoolMetrics
  , registerPoolMetricsNamed
  , registerRoutingPoolMetrics
  , registerRoutingPoolMetricsNamed
    -- * Active-span bracketing variant
  , withQuerySpan
    -- * Re-exports for convenience
  , Internal.leadingClause
  , Internal.normalize
  , Internal.fingerprint
  , Internal.classifyErrorType
  , Internal.classifyNotificationSeverity
  , Internal.classifyNotificationCode
  , Internal.defaultLatencyBucketsMs
  , Internal.defaultRowBuckets
  ) where

import           Control.Concurrent.MVar          (MVar, modifyMVar, newMVar)
import           Control.Exception                (SomeAsyncException, SomeException, catch,
                                                   evaluate, finally, fromException, mask_,
                                                   onException, throwIO)
import           Control.Monad                    (unless, when)
import           Control.Monad.Catch              (ExitCase(..), MonadMask)
import qualified Control.Monad.Catch              as MC
import           Control.Monad.IO.Class           (MonadIO, liftIO)
import           Data.Bits                        (toIntegralSized)
import           Data.Foldable                    (forM_, traverse_)
import qualified Data.HashMap.Strict              as HM
import qualified Data.HashSet                     as HS
import           Data.Int                         (Int64)
import           Data.IORef                       (atomicModifyIORef', atomicWriteIORef, newIORef,
                                                   readIORef)
import           Data.Kind                        (Type)
import qualified Data.List                        as L
import           Data.Maybe                       (fromMaybe, isJust)
import           Data.Text                        (Text)
import qualified Data.Text                        as T
import           Data.Word                        (Word64)

import qualified Database.Bolty                   as Bolty

import           OpenTelemetry.Attributes         (AttributeMap, Attributes, AttrsBuilder,
                                                   addAttributesFromBuilder, attr, buildAttrs,
                                                   defaultAttributeLimits, emptyAttributes, optAttr)
import           OpenTelemetry.Common             (Timestamp(..), timestampToNanoseconds)
import qualified OpenTelemetry.Context            as OTelCtx
import qualified OpenTelemetry.Context.ThreadLocal as Ctx
import           OpenTelemetry.Metric.Core        (AdvisoryParameters(..), Counter(..),
                                                   Histogram(..), Meter(..), MeterProvider,
                                                   ObservableCallbackHandle(..),
                                                   ObservableCounter(..), ObservableGauge(..),
                                                   ObservableResult(..), defaultAdvisoryParameters,
                                                   getMeter)
import           OpenTelemetry.Trace.Core         (ExceptionClassification(..),
                                                   ExceptionResponse(..),
                                                   InstrumentationLibrary(..), SpanArguments(..),
                                                   SpanKind(..), SpanStatus(..), Tracer,
                                                   TracerProvider, createSpanWithoutCallStack,
                                                   defaultSpanArguments, endSpan, getTimestamp,
                                                   getTracer, resolveException, setStatus,
                                                   tracerIsEnabled, tracerOptions)
import qualified OpenTelemetry.Trace.Core         as OTel

import qualified OpenTelemetry.Instrumentation.Bolty.Internal as Internal


-- | Maximum number of characters exported in the @db.statement@ span attribute.
-- 'OpenTelemetry.Instrumentation.Bolty.Internal.fingerprintNormalized' is still
-- computed over the full normalized statement so query fingerprints remain
-- exact regardless of statement length.
maxStatementLength :: Int
maxStatementLength = 4096


-- | Maximum number of parameter key names exported in @db.neo4j.param_keys@.
maxParamKeys :: Int
maxParamKeys = 64


-- | Maximum length of each exported parameter key name.
maxParamKeyLength :: Int
maxParamKeyLength = 128


-- | All OTel instruments and the tracer required to instrument @bolty@.
-- Opaque so the field set can evolve without breaking callers.
--
-- __Thread safety:__ t'BoltyInstrumentation' is immutable after construction
-- and safe to share concurrently across worker threads, pools, and connections.
type BoltyInstrumentation :: Type
data BoltyInstrumentation = BoltyInstrumentation
  { biTracer               :: !Tracer
  , biDurationHist         :: !Histogram
  , biServerFirstHist      :: !Histogram
  , biServerLastHist       :: !Histogram
  , biRowsHist             :: !Histogram
  , biErrorsCounter        :: !(Counter Int64)
  , biNotificationsCounter :: !(Counter Int64)
  , biConnEventsCounter    :: !(Counter Int64)
  , biConnCountGauge       :: !(ObservableGauge Int64)
  , biAcquisitionsCtr      :: !(ObservableCounter Int64)
  , biWaitTimeCtr          :: !(ObservableCounter Int64)
  , biEmitCallbackSpans    :: !Bool
  }


-- | Options for 'newBoltyInstrumentationWith'. Start from
-- 'defaultBoltyInstrumentationOptions' and override the fields you need.
type BoltyInstrumentationOptions :: Type
data BoltyInstrumentationOptions = BoltyInstrumentationOptions
  { bioEmitCallbackSpans :: !Bool
  -- ^ When 'True' (default), 'instQueryLogger' and 'instErrorLogger' emit a
  -- @Client@-kind span backdated by bolty's measured client round-trip time
  -- (@qlClientTime@ \/ @qelClientTime@) so traces show accurate waterfall
  -- durations automatically. Set to 'False' if you bracket every query with
  -- 'withQuerySpan' so each query produces one span instead of two.
  }
  deriving stock (Show, Eq)


-- | Default options: emit backdated callback spans (@bioEmitCallbackSpans = True@).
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
-- All 10 instruments (4 histograms, 3 counters, 3 observable pool instruments)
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

  duration      <- meterCreateHistogram meter
                     "db.client.operation.duration"
                     (Just "ms")
                     (Just "Wall-clock client time for the full Bolt round-trip.")
                     latencyAP
  serverFirst   <- meterCreateHistogram meter
                     "db.client.response.server_first"
                     (Just "ms")
                     (Just "Server-reported time-to-first-record.")
                     latencyAP
  serverLast    <- meterCreateHistogram meter
                     "db.client.response.server_last"
                     (Just "ms")
                     (Just "Server-reported time-to-last-record.")
                     latencyAP
  rows          <- meterCreateHistogram meter
                     "db.client.response.returned_rows"
                     (Just "{row}")
                     (Just "Number of records returned per query.")
                     rowsAP
  errors        <- meterCreateCounterInt64 meter
                     "db.client.operation.errors"
                     (Just "{error}")
                     (Just "Count of queries that raised before completion.")
                     defaultAdvisoryParameters
  notifications <- meterCreateCounterInt64 meter
                     "db.client.notifications"
                     (Just "{notification}")
                     (Just "Count of Neo4j server notifications (warnings, hints, deprecations) by severity and code.")
                     defaultAdvisoryParameters
  connEvents    <- meterCreateCounterInt64 meter
                     "db.client.connection.events"
                     (Just "{event}")
                     (Just "Discrete pool events: connect failures, validation failures, lifetime recycles, retry exhaustion.")
                     defaultAdvisoryParameters
  connCount     <- meterCreateObservableGaugeInt64 meter
                     "db.client.connection.count"
                     (Just "{connection}")
                     (Just "Number of bolty connections currently checked out.")
                     defaultAdvisoryParameters
                     []
  acqs          <- meterCreateObservableCounterInt64 meter
                     "db.client.connection.acquisitions"
                     (Just "{acquisition}")
                     (Just "Cumulative bolty pool acquisitions over the process lifetime.")
                     defaultAdvisoryParameters
                     []
  waitNs        <- meterCreateObservableCounterInt64 meter
                     "db.client.connection.wait_time"
                     (Just "ns")
                     (Just "Cumulative time spent waiting for a pool slot.")
                     defaultAdvisoryParameters
                     []

  pure BoltyInstrumentation
    { biTracer               = tracer
    , biDurationHist         = duration
    , biServerFirstHist      = serverFirst
    , biServerLastHist       = serverLast
    , biRowsHist             = rows
    , biErrorsCounter        = errors
    , biNotificationsCounter = notifications
    , biConnEventsCounter    = connEvents
    , biConnCountGauge       = connCount
    , biAcquisitionsCtr      = acqs
    , biWaitTimeCtr          = waitNs
    , biEmitCallbackSpans    = opts.bioEmitCallbackSpans
    }


-- | Wire 'instQueryLogger', 'instErrorLogger', and 'instNotificationLogger'
-- into a t'Database.Bolty.Config' before calling 'Database.Bolty.validateConfig'.
--
-- Any callbacks already configured on the t'Database.Bolty.Config' are preserved
-- and invoked after the OpenTelemetry callback (synchronous provider failures
-- are swallowed inside the OTel callbacks so user callbacks still run). Apply
-- at most once per t'Database.Bolty.Config' to avoid duplicate recording.
instrumentConfig :: BoltyInstrumentation -> Bolty.Config -> Bolty.Config
instrumentConfig inst cfg = cfg
  { Bolty.queryLogger = Just $
      compose2 (instQueryLogger inst) cfg.queryLogger
  , Bolty.queryErrorLogger = Just $
      compose1 (instErrorLogger inst) cfg.queryErrorLogger
  , Bolty.notificationHandler = Just $
      compose1 (instNotificationLogger inst) cfg.notificationHandler
  }


-- | Wire 'instPoolEventLogger' into a t'Database.Bolty.PoolConfig', preserving
-- any pre-existing @poolEventLogger@ callback (run after the OTel callback).
-- Apply at most once per t'Database.Bolty.PoolConfig' to avoid duplicate
-- recording.
instrumentPoolConfig :: BoltyInstrumentation -> Bolty.PoolConfig -> Bolty.PoolConfig
instrumentPoolConfig inst pc = pc
  { Bolty.poolEventLogger = Just $
      compose1 (instPoolEventLogger inst) pc.poolEventLogger
  }


-- | Wire 'instPoolEventLogger' into the inner t'Database.Bolty.PoolConfig' of
-- a t'Database.Bolty.RoutingPoolConfig', preserving any pre-existing
-- @poolEventLogger@ callback. Apply at most once per
-- t'Database.Bolty.RoutingPoolConfig' to avoid duplicate recording.
instrumentRoutingPoolConfig
  :: BoltyInstrumentation
  -> Bolty.RoutingPoolConfig
  -> Bolty.RoutingPoolConfig
instrumentRoutingPoolConfig inst rpc = rpc
  { Bolty.poolConfig = instrumentPoolConfig inst rpc.poolConfig
  }


compose1 :: (a -> IO ()) -> Maybe (a -> IO ()) -> a -> IO ()
compose1 f Nothing  = f
compose1 f (Just g) = \x -> f x >> g x


compose2 :: (a -> b -> IO ()) -> Maybe (a -> b -> IO ()) -> a -> b -> IO ()
compose2 f Nothing  = f
compose2 f (Just g) = \x y -> f x y >> g x y


-- | Callback for t'Database.Bolty.Config'\'s @queryLogger@.
--
-- Records the four success-path histograms labelled with @db.system=\"neo4j\"@
-- and @db.operation=\<leading clause\>@. When 'bioEmitCallbackSpans' is
-- 'True' and tracing is enabled ('tracerIsEnabled'), also emits a
-- @Client@-kind span nested under the ambient trace context, backdated by
-- @qlClientTime@ so its start\/end timestamps match the Bolt round-trip
-- duration. The span carries @db.statement@ (redacted and length-capped),
-- @db.query.fingerprint@, @db.neo4j.rows@, optional sorted
-- @db.neo4j.param_keys@ (key names only, never values), and optional
-- @db.namespace@ (from t'Database.Bolty.QueryMeta'\'s @db@).
--
-- Metric recording and span emission are guarded independently against
-- synchronous provider exceptions so observability issues can never abort an
-- already-succeeded query or suppress one signal when the other fails;
-- asynchronous exceptions still propagate.
instQueryLogger :: BoltyInstrumentation -> Bolty.QueryLog -> Bolty.QueryMeta -> IO ()
instQueryLogger inst ql meta = do
  let op    = Internal.leadingClause ql.qlCypher
      attrs = opAttrsExplicit op
  swallowSync $ do
    recordFiniteNonNeg (biDurationHist inst) ql.qlClientTime attrs
    histogramRecord (biServerFirstHist inst) (fromIntegral (max 0 ql.qlServerFirst)) attrs
    histogramRecord (biServerLastHist inst)  (fromIntegral (max 0 ql.qlServerLast))  attrs
    histogramRecord (biRowsHist inst)        (fromIntegral (max 0 ql.qlRowCount))    attrs

  when (biEmitCallbackSpans inst && tracerIsEnabled (biTracer inst)) $ swallowSync $ do
    ctx   <- Ctx.getContext
    endTs <- getTimestamp
    let startTs  = backdateTimestamp endTs ql.qlClientTime
        spanArgs = querySpanArgs op ql.qlCypher (paramKeys ql.qlParameters) (nonEmptyText meta.db)
                     (Just startTs)
                     (attr "db.neo4j.rows" (fromIntegral (max 0 ql.qlRowCount) :: Int64))
    mask_ $ do
      sp <- createSpanWithoutCallStack (biTracer inst) ctx op spanArgs
      endSpan sp (Just endTs)


-- | Callback for t'Database.Bolty.Config'\'s @queryErrorLogger@.
--
-- Records the duration histogram (so error and success latency remain
-- comparable per @db.operation@), increments @db.client.operation.errors@
-- labelled by @db.error.type@ (via 'OpenTelemetry.Instrumentation.Bolty.Internal.classifyErrorType'), and when
-- 'bioEmitCallbackSpans' is 'True' (and tracing is enabled) emits a
-- @Client@-kind span backdated by @qelClientTime@ carrying the redacted
-- statement, fingerprint, optional sorted parameter keys (never values), and
-- error metadata governed by 'resolveException' on the configured 'Tracer'
-- (including any additional attributes from a host
-- t'OpenTelemetry.Trace.Core.ExceptionHandler').
--
-- Captures regular queries, @bolty-streamly@ streaming failures, and
-- @BEGIN@\/@COMMIT@\/@ROLLBACK@ control failures emitted by @bolty@.
-- Metric recording and span emission are guarded independently against
-- synchronous provider exceptions; asynchronous exceptions still propagate.
instErrorLogger :: BoltyInstrumentation -> Bolty.QueryErrorLog -> IO ()
instErrorLogger inst qel = do
  let op        = Internal.leadingClause qel.qelCypher
      errorType = Internal.classifyErrorType qel.qelError
      attrs     = opErrorAttrs op errorType
  swallowSync $ do
    recordFiniteNonNeg (biDurationHist inst) qel.qelClientTime attrs
    counterAdd         (biErrorsCounter inst) 1 attrs

  when (biEmitCallbackSpans inst && tracerIsEnabled (biTracer inst)) $ swallowSync $ do
    ExceptionResponse !cls !extraMap <- evaluate (resolveException (biTracer inst) qel.qelError)
    when (cls /= IgnoredException) $
      traverse_ evaluate extraMap
    ctx   <- Ctx.getContext
    endTs <- getTimestamp
    let startTs    = backdateTimestamp endTs qel.qelClientTime
        extraAttrs = case cls of
          IgnoredException -> mempty
          _                -> attr "db.error.type" errorType <> attributeMapBuilder extraMap
        spanArgs   = querySpanArgs op qel.qelCypher (paramKeys qel.qelParameters) Nothing
                       (Just startTs)
                       extraAttrs
    _ <- evaluate spanArgs.attributes
    mask_ $ do
      sp <- createSpanWithoutCallStack (biTracer inst) ctx op spanArgs
      case cls of
        ErrorException ->
          setStatus sp (Error errorType) `finally` endSpan sp (Just endTs)
        _ ->
          endSpan sp (Just endTs)


-- | Callback for t'Database.Bolty.Config'\'s @notificationHandler@.
--
-- Increments @db.client.notifications@ with @db.system=\"neo4j\"@, bounded
-- @severity@ (@\"warning\"@, @\"information\"@, or @\"unknown\"@ via
-- 'OpenTelemetry.Instrumentation.Bolty.Internal.classifyNotificationSeverity'),
-- and validated @code@ (via
-- 'OpenTelemetry.Instrumentation.Bolty.Internal.classifyNotificationCode').
--
-- Free-text fields (@nTitle@, @nDescription@, @nPosition@) are deliberately
-- omitted to prevent leaking Cypher literals or inflating metric cardinality.
-- Covers both regular @bolty@ queries and @bolty-streamly@ streams. Synchronous
-- exceptions from the OTel provider are swallowed; asynchronous exceptions
-- still propagate.
instNotificationLogger :: BoltyInstrumentation -> Bolty.Notification -> IO ()
instNotificationLogger inst notif = swallowSync $ do
  let sev  = Internal.classifyNotificationSeverity notif.nSeverity
      code = Internal.classifyNotificationCode notif.nCode
  counterAdd (biNotificationsCounter inst) 1 (notificationAttrs sev code)


-- | Callback for t'Database.Bolty.PoolConfig'\'s @poolEventLogger@.
--
-- Increments @db.client.connection.events@ with @db.system=\"neo4j\"@ and an
-- @event@ label partitioning the four t'Database.Bolty.PoolEvent' variants
-- (@connect_failed@, @validation_failed@, @lifetime_recycle@,
-- @retries_exhausted@).
--
-- The exception carried by v'Database.Bolty.PoolConnectFailed' is deliberately not
-- exported as an attribute to avoid leaking connection strings or host-local
-- details and to keep metric cardinality fixed. Synchronous exceptions from
-- the OTel provider are swallowed; asynchronous exceptions still propagate.
instPoolEventLogger :: BoltyInstrumentation -> Bolty.PoolEvent -> IO ()
instPoolEventLogger inst ev = swallowSync $
  counterAdd (biConnEventsCounter inst) 1 $ case ev of
    Bolty.PoolConnectFailed _  -> poolEventConnectFailedAttrs
    Bolty.PoolValidationFailed -> poolEventValidationFailedAttrs
    Bolty.PoolLifetimeRecycle  -> poolEventLifetimeRecycleAttrs
    Bolty.PoolRetriesExhausted -> poolEventRetriesExhaustedAttrs


-- | Bracket a monadic action with an active @Client@-kind query span attached
-- to "OpenTelemetry.Context.ThreadLocal" for the duration of the action.
--
-- Note that 'instQueryLogger' and 'instErrorLogger' already backdate callback
-- spans using bolty's measured round-trip duration (preserving @db.neo4j.rows@,
-- @db.neo4j.param_keys@, @db.namespace@, and @BEGIN@\/@COMMIT@\/@ROLLBACK@
-- spans without requiring @IOE@ in pure @Bolty :> es@ stacks). Reach for
-- 'withQuerySpan' specifically when you need the query span to act as the
-- live ambient parent span while downstream code executes (for example inside
-- a @bolty-streamly@ bracketed stream callback so row-processing spans nest
-- under the query span). Pair with
--
-- > defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
--
-- via 'newBoltyInstrumentationWith' when bracketing every query to avoid
-- emitting two spans per query.
--
-- Polymorphic in @(MonadIO m, MonadMask m)@, composing directly over plain
-- 'IO', t'Database.Bolty.BoltM' (@Eff \'[Bolty, IOE]@), any @effectful@ stack
-- carrying @IOE@, @Database.Bolty.Mtl.BoltMtl@, @ExceptT@, and @MaybeT@. Uses
-- 'Control.Monad.Catch.generalBracket' so monadic aborts (such as @ExceptT@\'s
-- @throwError@) cleanly detach context and end the span without leaking.
-- (Note that @effectful@\'s @Effectful.Error.Static.throwError@ raises an
-- internal exception rather than triggering 'ExitCaseAbort'; configure a
-- 'TracerProvider' t'OpenTelemetry.Trace.Core.ExceptionHandler' if you want specific exceptions
-- ignored or recorded without 'Error' status.)
--
-- On exception, 'resolveException' on the configured 'Tracer' is consulted:
-- 'IgnoredException' leaves the span untouched, 'RecordedException' adds
-- @db.error.type@ without setting 'Error' status, and 'ErrorException'
-- (default) adds @db.error.type@ and sets span status to @Error errType@ via
-- 'OpenTelemetry.Instrumentation.Bolty.Internal.classifyErrorType' (never
-- @displayException@). Any additional attributes returned by a host
-- t'OpenTelemetry.Trace.Core.ExceptionHandler' are forwarded onto the span.
--
-- Synchronous exceptions raised by the host OTel provider during span start
-- (@Sampler@, @IdGenerator@, @SpanProcessor.onStart@, or context attachment)
-- or span release ('resolveException', attribute\/status recording, or
-- 'endSpan') are swallowed so database queries still execute and successful
-- results and real database errors are never masked; asynchronous exceptions
-- still propagate and the ambient context is always detached.
withQuerySpan
  :: (MonadIO m, MonadMask m)
  => BoltyInstrumentation
  -> Text
  -- ^ Cypher text (used for @db.operation@, redacted @db.statement@, and @db.query.fingerprint@)
  -> m a
  -- ^ Query action (e.g. a @BoltM@, @Eff@, @BoltMtl@, or @IO@ action)
  -> m a
withQuerySpan inst cypher action
  | not (tracerIsEnabled (biTracer inst)) = action
  | otherwise = do
      let op       = Internal.leadingClause cypher
          spanArgs = querySpanArgs op cypher Nothing Nothing Nothing mempty
      fst <$> MC.generalBracket
        (liftIO $ catchSync Nothing $ do
          ctx   <- Ctx.getContext
          sp    <- createSpanWithoutCallStack (biTracer inst) ctx op spanArgs
          token <- Ctx.attachContext (OTelCtx.insertSpan sp ctx)
                     `onException` swallowSync (endSpan sp Nothing)
          pure (Just (sp, token)))
        (\mSpan exitCase -> case mSpan of
          Nothing -> pure ()
          Just (sp, token) -> liftIO $ do
            let recordErr :: IO ()
                recordErr = case exitCase of
                  ExitCaseException exc ->
                    case resolveException (biTracer inst) exc of
                      ExceptionResponse IgnoredException _ -> pure ()
                      ExceptionResponse cls extraAttrs -> do
                        let errType = Internal.classifyErrorType exc
                        OTel.addAttribute sp ("db.error.type" :: Text) errType
                        when (cls == ErrorException) (setStatus sp (Error errType))
                        unless (HM.null extraAttrs) (OTel.addAttributes sp extraAttrs)
                  ExitCaseSuccess _ -> pure ()
                  ExitCaseAbort     -> pure ()
            swallowSync recordErr
              `finally` (Ctx.detachContext token `finally` swallowSync (endSpan sp Nothing)))
        (\_ -> action)


-- | Wire the three pool observable instruments (@db.client.connection.count@
-- with @state=\"used\"@, @db.client.connection.acquisitions@, and
-- @db.client.connection.wait_time@, all tagged with @db.system=\"neo4j\"@) to
-- a single live t'Database.Bolty.BoltPool'.
--
-- Returns an idempotent composite t'ObservableCallbackHandle' whose
-- 'unregisterObservableCallback' removes all three callbacks (for example when
-- tearing down a pool). Unregistration also disables callback execution in
-- process and drops references to the pool so destroyed pools can be garbage
-- collected even on SDKs whose @unregisterObservableCallback@ is a no-op (such
-- as @hs-opentelemetry-sdk 1.0.0.0@).
--
-- __Note on @hs-opentelemetry-sdk 1.0.0.0@:__ Per the OpenTelemetry Metrics
-- specification, @bolty-otel@ reports cumulative monotonic totals to
-- @ObservableCounter@ instruments. @hs-opentelemetry-sdk 1.0.0.0@ has a known
-- upstream bug where @ObservableCounter@ sums readings across scrape cycles
-- instead of replacing the cumulative total; upgrade the SDK when a fix is
-- available or adjust downstream PromQL accordingly.
--
-- If your application registers more than one pool against the same
-- t'BoltyInstrumentation', use 'registerPoolMetricsNamed' with distinct pool
-- names so asynchronous observations do not collide on identical attribute
-- sets.
registerPoolMetrics
  :: BoltyInstrumentation
  -> Bolty.BoltPool
  -> IO ObservableCallbackHandle
registerPoolMetrics inst pool = registerCounterSource inst Nothing (Bolty.poolCounters pool)


-- | Like 'registerPoolMetrics', but tags all three pool instruments with
-- @pool.name=\<name\>@ (when non-empty) so multiple pools can safely share a
-- single t'BoltyInstrumentation' without colliding in the OTel Metrics SDK.
registerPoolMetricsNamed
  :: BoltyInstrumentation
  -> Text
  -- ^ Stable low-cardinality pool name (e.g. @\"primary\"@, @\"analytics\"@)
  -> Bolty.BoltPool
  -> IO ObservableCallbackHandle
registerPoolMetricsNamed inst poolName pool =
  registerCounterSource inst (nonEmptyText poolName) (Bolty.poolCounters pool)


-- | Like 'registerPoolMetrics', but samples aggregated cluster counters from
-- a t'Database.Bolty.RoutingPool' via 'Database.Bolty.routingPoolCounters'.
--
-- Cumulative counters (@db.client.connection.acquisitions@ and
-- @db.client.connection.wait_time@) are wrapped in a monotonic accumulator so
-- cluster node eviction or pool teardown before unregistration never causes an
-- OTel @ObservableCounter@ decrease or spurious Prometheus counter-reset spike.
-- See 'registerPoolMetrics' for notes on @hs-opentelemetry-sdk 1.0.0.0@
-- callback unregistration and @ObservableCounter@ aggregation.
--
-- When registering multiple routing pools on one t'BoltyInstrumentation', use
-- 'registerRoutingPoolMetricsNamed'.
registerRoutingPoolMetrics
  :: BoltyInstrumentation
  -> Bolty.RoutingPool
  -> IO ObservableCallbackHandle
registerRoutingPoolMetrics inst rp =
  registerCounterSource inst Nothing (Bolty.routingPoolCounters rp)


-- | Like 'registerRoutingPoolMetrics', but tags all three pool instruments
-- with @pool.name=\<name\>@ (when non-empty) so multiple routing pools can
-- share one t'BoltyInstrumentation' without attribute collisions.
registerRoutingPoolMetricsNamed
  :: BoltyInstrumentation
  -> Text
  -- ^ Stable low-cardinality pool name (e.g. @\"cluster-main\"@)
  -> Bolty.RoutingPool
  -> IO ObservableCallbackHandle
registerRoutingPoolMetricsNamed inst poolName rp =
  registerCounterSource inst (nonEmptyText poolName) (Bolty.routingPoolCounters rp)


-- | Live state held behind a t'Data.IORef.IORef' for a registered pool observable source.
-- Cleared to 'Nothing' on unregistration (or partial-registration rollback) so
-- callbacks stop immediately and release their reference to the pool even on
-- SDKs whose @unregisterObservableCallback@ is a no-op.
type PoolCallbackState :: Type
data PoolCallbackState = PoolCallbackState
  { pcsReadCounters :: !(IO Bolty.PoolCounters)
  , pcsAcqsVar      :: !(MVar MonotonicState)
  , pcsWaitVar      :: !(MVar MonotonicState)
  }


-- | Strict monotonic tracker protecting cumulative OTel t'ObservableCounter's
-- from ever decreasing (e.g. when a t'Database.Bolty.RoutingPool' evicts a
-- server pool or is destroyed prior to callback unregistration). Stored behind
-- an 'MVar' so overlapping metric scrapes linearize @readCounters@ with the
-- state update, and evaluated strictly so no thunk chain can accumulate even
-- if @observe@ is lazy\/noop.
type MonotonicState :: Type
data MonotonicState
  = MonotonicInit
  | MonotonicRunning !Int64 !Int64


stepMonotonicPure :: MonotonicState -> Int64 -> (MonotonicState, Int64)
stepMonotonicPure st rawVal =
  let !cur = max 0 rawVal
  in case st of
       MonotonicInit ->
         let !st' = MonotonicRunning cur cur
         in (st', cur)
       MonotonicRunning prevRaw prevCum ->
         let !delta  = if cur >= prevRaw then cur - prevRaw else 0
             !newCum = if prevCum > maxBound - delta then maxBound else prevCum + delta
             !st'    = MonotonicRunning cur newCum
         in (st', newCum)


readMonotonic :: MVar MonotonicState -> IO Int64 -> IO Int64
readMonotonic mvar readRaw =
  modifyMVar mvar $ \st -> do
    rawVal <- readRaw
    let (!st', !val) = stepMonotonicPure st rawVal
    pure (st', val)


registerCounterSource
  :: BoltyInstrumentation
  -> Maybe Text
  -> IO Bolty.PoolCounters
  -> IO ObservableCallbackHandle
registerCounterSource inst mPoolName readCounters = mask_ $ do
  let countAttrs  = mkPoolConnCountAttrs mPoolName
      systemAttrs = mkPoolSystemAttrs mPoolName
  acqsVar  <- newMVar MonotonicInit
  waitVar  <- newMVar MonotonicInit
  stateRef <- newIORef (Just (PoolCallbackState readCounters acqsVar waitVar))

  hCount <- observableGaugeRegisterCallback (biConnCountGauge inst) $ \result -> do
    mState <- readIORef stateRef
    forM_ mState $ \st -> do
      counters <- pcsReadCounters st
      observe result (fromIntegral (max 0 counters.pcActive)) countAttrs
  hAcqs <- (observableCounterRegisterCallback (biAcquisitionsCtr inst) $ \result -> do
    mState <- readIORef stateRef
    forM_ mState $ \st -> do
      val <- readMonotonic (pcsAcqsVar st) (fromIntegral . (.pcTotalAcqs) <$> pcsReadCounters st)
      observe result val systemAttrs)
      `onException` (atomicWriteIORef stateRef Nothing >> swallowSync (unregisterObservableCallback hCount))
  hWait <- (observableCounterRegisterCallback (biWaitTimeCtr inst) $ \result -> do
    mState <- readIORef stateRef
    forM_ mState $ \st -> do
      val <- readMonotonic (pcsWaitVar st) (word64ToInt64 . (.pcTotalWaitNs) <$> pcsReadCounters st)
      observe result val systemAttrs)
      `onException`
        (atomicWriteIORef stateRef Nothing
          >> (swallowSync (unregisterObservableCallback hAcqs)
                `finally` swallowSync (unregisterObservableCallback hCount)))
  pure $ ObservableCallbackHandle $ mask_ $ do
    wasActive <- atomicModifyIORef' stateRef (\s -> (Nothing, isJust s))
    when wasActive $
      unregisterObservableCallback hWait
        `finally` (unregisterObservableCallback hAcqs `finally` unregisterObservableCallback hCount)


-- | Build initial t'SpanArguments' for a @Client@ query span so samplers and
-- @SpanProcessor.onStart@ see the canonical @db.*@ attributes immediately.
-- Normalizes the Cypher text once and reuses it for both @db.statement@
-- (capped at 4096 characters) and @db.query.fingerprint@ (computed over the
-- full normalized query).
querySpanArgs
  :: Text
  -> Text
  -> Maybe [Text]
  -> Maybe Text
  -> Maybe Timestamp
  -> AttrsBuilder
  -> SpanArguments
querySpanArgs op cypher mParamKeys mDb mStart extra =
  let norm = Internal.normalize cypher
      stmt = T.take maxStatementLength norm
      fp   = Internal.fingerprintNormalized norm
  in defaultSpanArguments
       { kind       = Client
       , startTime  = mStart
       , attributes = buildAttrs $
              attr "db.system" ("neo4j" :: Text)
           <> attr "db.operation" op
           <> attr "db.statement" stmt
           <> attr "db.query.fingerprint" fp
           <> optAttr "db.neo4j.param_keys" mParamKeys
           <> optAttr "db.namespace" mDb
           <> extra
       }


-- | Compute a backdated start t'Timestamp' from an end timestamp and a duration
-- in milliseconds. Safely clamps @NaN@, negative, infinite, or out-of-range
-- durations so unsigned underflow\/overflow cannot occur.
backdateTimestamp :: Timestamp -> Double -> Timestamp
backdateTimestamp endTs clientMs =
  let endNs = timestampToNanoseconds endTs
      durNs = msToNsClamped clientMs
  in Timestamp (if durNs >= endNs then 0 else endNs - durNs)


msToNsClamped :: Double -> Word64
msToNsClamped ms
  | isNaN ms || isInfinite ms || ms <= 0 = 0
  | otherwise =
      let nsDouble = ms * 1_000_000
      in if isNaN nsDouble || isInfinite nsDouble
           then maxBound
           else
             let nsInt :: Integer
                 nsInt = round nsDouble
             in if nsInt >= toInteger (maxBound :: Word64)
                  then maxBound
                  else fromInteger nsInt


-- | Record a non-negative finite measurement on a t'Histogram', dropping @NaN@
-- and infinite values so a malformed timing reading can never poison histogram
-- sums, and clamping finite negative values to @0@.
recordFiniteNonNeg :: Histogram -> Double -> Attributes -> IO ()
recordFiniteNonNeg hist val attrs =
  unless (isNaN val || isInfinite val) $
    histogramRecord hist (max 0 val) attrs


-- | Run an 'IO' action, returning a fallback value on synchronous exceptions
-- while letting asynchronous exceptions propagate so observability issues can
-- never disrupt database operations.
catchSync :: a -> IO a -> IO a
catchSync fallback action =
  action `catch` \(e :: SomeException) ->
    case fromException @SomeAsyncException e of
      Just _  -> throwIO e
      Nothing -> pure fallback


-- | Swallow synchronous exceptions while letting asynchronous exceptions
-- propagate so observability issues can never disrupt database operations.
swallowSync :: IO () -> IO ()
swallowSync = catchSync ()


-- | Extract bounded, sorted parameter key names (never values), or 'Nothing'
-- when empty.
paramKeys :: HM.HashMap Text a -> Maybe [Text]
paramKeys m
  | HM.null m = Nothing
  | otherwise = Just (take maxParamKeys (map (T.take maxParamKeyLength) (L.sort (HM.keys m))))


nonEmptyText :: Text -> Maybe Text
nonEmptyText t
  | T.null t  = Nothing
  | otherwise = Just t


-- | Convert a raw 'AttributeMap' (e.g. from t'ExceptionResponse') into an
-- 'AttrsBuilder'.
attributeMapBuilder :: AttributeMap -> AttrsBuilder
attributeMapBuilder = HM.foldrWithKey (\k v acc -> attr k v <> acc) mempty


-- | Build an 'Attributes' collection from an 'AttrsBuilder' using
-- 'defaultAttributeLimits'.
mkAttrs :: AttrsBuilder -> Attributes
mkAttrs = addAttributesFromBuilder defaultAttributeLimits emptyAttributes


mkOpAttrs :: Text -> Attributes
mkOpAttrs op = mkAttrs $
     attr "db.system" ("neo4j" :: Text)
  <> attr "db.operation" op


-- | Pre-allocated attribute sets for all known leading Cypher clauses plus
-- @\"unknown\"@, avoiding per-query allocation on the success hot path.
opAttrsTable :: HM.HashMap Text Attributes
opAttrsTable = HM.fromList
  [ (op, mkOpAttrs op)
  | op <- "unknown" : HS.toList Internal.knownLeadingClauses
  ]


opAttrsExplicit :: Text -> Attributes
opAttrsExplicit op = HM.lookupDefault (mkOpAttrs op) op opAttrsTable


opErrorAttrs :: Text -> Text -> Attributes
opErrorAttrs op errorType = mkAttrs $
     attr "db.system" ("neo4j" :: Text)
  <> attr "db.operation" op
  <> attr "db.error.type" errorType


notificationAttrs :: Text -> Text -> Attributes
notificationAttrs sev code = mkAttrs $
     attr "db.system" ("neo4j" :: Text)
  <> attr "severity" sev
  <> attr "code" code


poolSystemAttrs :: Attributes
poolSystemAttrs = mkAttrs $ attr "db.system" ("neo4j" :: Text)


poolConnCountAttrs :: Attributes
poolConnCountAttrs = mkAttrs $
     attr "db.system" ("neo4j" :: Text)
  <> attr "state" ("used" :: Text)


mkPoolSystemAttrs :: Maybe Text -> Attributes
mkPoolSystemAttrs Nothing = poolSystemAttrs
mkPoolSystemAttrs (Just poolName) = mkAttrs $
     attr "db.system" ("neo4j" :: Text)
  <> attr "pool.name" poolName


mkPoolConnCountAttrs :: Maybe Text -> Attributes
mkPoolConnCountAttrs Nothing = poolConnCountAttrs
mkPoolConnCountAttrs (Just poolName) = mkAttrs $
     attr "db.system" ("neo4j" :: Text)
  <> attr "state" ("used" :: Text)
  <> attr "pool.name" poolName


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
word64ToInt64 = fromMaybe maxBound . toIntegralSized
