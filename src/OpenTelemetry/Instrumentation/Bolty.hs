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
  , Internal.defaultLatencyBucketsMs
  , Internal.defaultRowBuckets
  ) where

import           Control.Exception            (displayException)
import           Data.Int                     (Int64)
import           Data.Kind                    (Type)
import qualified Data.Text                    as T
import           Data.Word                    (Word64)

import qualified Database.Bolty.Logging       as Bolty
import qualified Database.Bolty.Message.Response as Bolty
import qualified Database.Bolty.Pool          as Pool

import           OpenTelemetry.Attributes        (Attributes, addAttribute, defaultAttributeLimits,
                                                  emptyAttributes)
import           OpenTelemetry.Metric.Core      (AdvisoryParameters(..), Counter(..),
                                                  Histogram(..),
                                                  Meter(..), MeterProvider, ObservableCounter(..),
                                                  ObservableGauge(..), ObservableResult(..),
                                                  defaultAdvisoryParameters, getMeter)
import           OpenTelemetry.Trace.Core         (InstrumentationLibrary(..), Tracer,
                                                  TracerProvider,
                                                  getTracer, tracerOptions)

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
-- Records the four success-path histograms with the leading-clause label.
instQueryLogger :: BoltyInstrumentation -> Bolty.QueryLog -> Bolty.QueryMeta -> IO ()
instQueryLogger inst Bolty.QueryLog{..} _meta = do
  let attrs = opAttrs qlCypher
  histogramRecord (biDurationHist inst)    qlClientTime                     attrs
  histogramRecord (biServerFirstHist inst) (fromIntegral qlServerFirst)     attrs
  histogramRecord (biServerLastHist inst)  (fromIntegral qlServerLast)      attrs
  histogramRecord (biRowsHist inst)        (fromIntegral qlRowCount)        attrs


-- | Callback for 'Database.Bolty.Connection.Type.Config'\'s @queryErrorLogger@.
-- Records the duration histogram (so error and success latency series stay
-- comparable), increments the error counter labelled by exception class,
-- and (in a later phase) marks an error span.
instErrorLogger :: BoltyInstrumentation -> Bolty.QueryErrorLog -> IO ()
instErrorLogger inst Bolty.QueryErrorLog{..} = do
  let baseAttrs  = opAttrs qelCypher
      errorClass = T.pack (take 64 (takeWhile (/= '\n') (displayException qelError)))
      attrs      = addAttribute defaultAttributeLimits baseAttrs "db.error.type" errorClass
  histogramRecord (biDurationHist inst) qelClientTime attrs
  counterAdd      (biErrorsCounter inst) 1 attrs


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


-- | Build the canonical attribute set carried by every metric this package
-- records: @db.system=neo4j@ and @db.operation=<leading clause>@.
opAttrs :: T.Text -> Attributes
opAttrs cypher =
  addAttribute defaultAttributeLimits
    (addAttribute defaultAttributeLimits emptyAttributes "db.system" ("neo4j" :: T.Text))
    "db.operation" (Internal.leadingClause cypher)


-- | Clamp wait-time conversion at the Int64 max — the pool counter is
-- Word64 nanoseconds, which would only saturate after ~292 years and is
-- not worth a runtime error.
word64ToInt64 :: Word64 -> Int64
word64ToInt64 w = if w > fromIntegral (maxBound :: Int64)
                  then maxBound
                  else fromIntegral w
