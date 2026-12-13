-- | In-memory recording OpenTelemetry providers for unit testing @bolty-otel@
-- without pulling in @hs-opentelemetry-sdk@.
module Test.Otel.Recorder
  ( RecordedSpan(..)
  , SpanRecorder
  , newSpanRecorder
  , newSpanRecorderWith
  , drainStartedSpans
  , drainEndedSpans
  , RecordedInstrument(..)
  , RecordedHist(..)
  , RecordedCounter(..)
  , RecordedObs(..)
  , MetricRecorder
  , newMetricRecorder
  , readInstruments
  , readHistograms
  , readCounters
  , collectObservables
  , clearMeasurements
  , mkRecordedInst
  ) where

import           Data.Int                             (Int64)
import           Data.IORef                           (IORef, atomicModifyIORef', newIORef,
                                                       readIORef, writeIORef)
import           Data.Kind                            (Type)
import           Data.Text                            (Text)
import           Data.Traversable                     (for)
import           Data.Word                            (Word64)

import           OpenTelemetry.Attributes             (Attributes)
import           OpenTelemetry.Common                 (optionalTimestampToMaybe,
                                                       timestampToNanoseconds)
import           OpenTelemetry.Metric.Core            (AdvisoryParameters, Counter(..),
                                                       Histogram(..), InstrumentKind(..),
                                                       Meter(..), MeterProvider(..),
                                                       ObservableCallbackHandle(..),
                                                       ObservableCounter(..), ObservableGauge(..),
                                                       ObservableResult(..), noopMeter)
import           OpenTelemetry.Processor.Span         (FlushResult(..), ShutdownResult(..),
                                                       SpanProcessor(..))
import           OpenTelemetry.Trace.Core             (ImmutableSpan(..), InstrumentationLibrary,
                                                       SpanContext, SpanHot(..), SpanKind,
                                                       SpanStatus, TracerProvider,
                                                       TracerProviderOptions, createTracerProvider,
                                                       emptyTracerProviderOptions, getSpanContext,
                                                       tracerName)

import           OpenTelemetry.Instrumentation.Bolty  (BoltyInstrumentation,
                                                       BoltyInstrumentationOptions,
                                                       newBoltyInstrumentationWith)


-- | Snapshot of a span captured either at @onStart@ or @onEnd@.
type RecordedSpan :: Type
data RecordedSpan = RecordedSpan
  { rsScope        :: !InstrumentationLibrary
  , rsName         :: !Text
  , rsKind         :: !SpanKind
  , rsStatus       :: !SpanStatus
  , rsAttributes   :: !Attributes
  , rsContext      :: !SpanContext
  , rsParentCtx    :: !(Maybe SpanContext)
  , rsStartNs      :: !Word64
  , rsEndNs        :: !(Maybe Word64)
  }
  deriving stock (Show, Eq)


-- | In-memory recording 'TracerProvider' handle.
type SpanRecorder :: Type
data SpanRecorder = SpanRecorder
  { srStartedRef :: !(IORef [RecordedSpan])
  , srEndedRef   :: !(IORef [RecordedSpan])
  }


-- | Create a 'TracerProvider' wired to an in-memory recording 'SpanProcessor'.
newSpanRecorder :: IO (TracerProvider, SpanRecorder)
newSpanRecorder = newSpanRecorderWith emptyTracerProviderOptions


-- | Like 'newSpanRecorder', but accepts custom 'TracerProviderOptions' (for
-- example to register custom 'OpenTelemetry.Trace.Core.ExceptionHandler's).
newSpanRecorderWith :: TracerProviderOptions -> IO (TracerProvider, SpanRecorder)
newSpanRecorderWith opts = do
  startedRef <- newIORef []
  endedRef   <- newIORef []
  let snap imm = do
        hot <- readIORef (spanHot imm)
        mParent <- for (spanParent imm) getSpanContext
        let endNs = timestampToNanoseconds <$> optionalTimestampToMaybe (hotEnd hot)
        pure RecordedSpan
          { rsScope      = tracerName (spanTracer imm)
          , rsName       = hotName hot
          , rsKind       = spanKind imm
          , rsStatus     = hotStatus hot
          , rsAttributes = hotAttributes hot
          , rsContext    = spanContext imm
          , rsParentCtx  = mParent
          , rsStartNs    = timestampToNanoseconds (spanStart imm)
          , rsEndNs      = endNs
          }
      proc = SpanProcessor
        { spanProcessorOnStart = \imm _ -> do
            s <- snap imm
            atomicModifyIORef' startedRef (\xs -> (xs <> [s], ()))
        , spanProcessorOnEnd = \imm -> do
            s <- snap imm
            atomicModifyIORef' endedRef (\xs -> (xs <> [s], ()))
        , spanProcessorShutdown = pure ShutdownSuccess
        , spanProcessorForceFlush = pure FlushSuccess
        }
  tp <- createTracerProvider [proc] opts
  pure (tp, SpanRecorder startedRef endedRef)


-- | Read and clear all span snapshots captured at @onStart@ (in start order).
drainStartedSpans :: SpanRecorder -> IO [RecordedSpan]
drainStartedSpans sr = atomicModifyIORef' (srStartedRef sr) (\xs -> ([], xs))


-- | Read and clear all span snapshots captured at @onEnd@ (in end order).
drainEndedSpans :: SpanRecorder -> IO [RecordedSpan]
drainEndedSpans sr = atomicModifyIORef' (srEndedRef sr) (\xs -> ([], xs))


-- | Metadata recorded when an instrument is created on the recording 'Meter'.
type RecordedInstrument :: Type
data RecordedInstrument = RecordedInstrument
  { riScope    :: !InstrumentationLibrary
  , riKind     :: !InstrumentKind
  , riName     :: !Text
  , riUnit     :: !(Maybe Text)
  , riDesc     :: !(Maybe Text)
  , riAdvisory :: !AdvisoryParameters
  }
  deriving stock (Show, Eq)


-- | A single recorded histogram measurement.
type RecordedHist :: Type
data RecordedHist = RecordedHist
  { rhName  :: !Text
  , rhValue :: !Double
  , rhAttrs :: !Attributes
  }
  deriving stock (Show, Eq)


-- | A single recorded Int64 counter increment.
type RecordedCounter :: Type
data RecordedCounter = RecordedCounter
  { rcName  :: !Text
  , rcDelta :: !Int64
  , rcAttrs :: !Attributes
  }
  deriving stock (Show, Eq)


-- | A single observation collected from an observable gauge or counter callback.
type RecordedObs :: Type
data RecordedObs = RecordedObs
  { roKind  :: !InstrumentKind
  , roName  :: !Text
  , roValue :: !Int64
  , roAttrs :: !Attributes
  }
  deriving stock (Show, Eq)


type RegisteredCallback :: Type
data RegisteredCallback = RegisteredCallback
  { rcbId   :: !Int
  , rcbKind :: !InstrumentKind
  , rcbName :: !Text
  , rcbFn   :: !(ObservableResult Int64 -> IO ())
  }


-- | In-memory recording 'MeterProvider' handle.
type MetricRecorder :: Type
data MetricRecorder = MetricRecorder
  { mrInstsRef :: !(IORef [RecordedInstrument])
  , mrHistsRef :: !(IORef [RecordedHist])
  , mrCtrsRef  :: !(IORef [RecordedCounter])
  , mrCbsRef   :: !(IORef [RegisteredCallback])
  }


-- | Create a recording 'MeterProvider' that captures every created instrument,
-- synchronous histogram\/counter measurement, and dynamically registered
-- observable callback (with working unregister handles).
newMetricRecorder :: IO (MeterProvider, MetricRecorder)
newMetricRecorder = do
  instsRef <- newIORef []
  histsRef <- newIORef []
  ctrsRef  <- newIORef []
  cbsRef   <- newIORef []
  nextId   <- newIORef 0
  let rec = MetricRecorder instsRef histsRef ctrsRef cbsRef

      recordInst scope kind name mUnit mDesc adv =
        atomicModifyIORef' instsRef $ \xs ->
          (xs <> [RecordedInstrument scope kind name mUnit mDesc adv], ())

      addCallback kind name cb = do
        cid <- atomicModifyIORef' nextId (\n -> (n + 1, n))
        atomicModifyIORef' cbsRef (\xs -> (xs <> [RegisteredCallback cid kind name cb], ()))
        pure $ ObservableCallbackHandle $
          atomicModifyIORef' cbsRef (\xs -> (filter ((/= cid) . rcbId) xs, ()))

      mkMeter scope =
        (noopMeter scope)
          { meterCreateHistogram = \name mUnit mDesc adv -> do
              recordInst scope KindHistogram name mUnit mDesc adv
              pure Histogram
                { histogramRecord = \val attrs ->
                    atomicModifyIORef' histsRef (\xs -> (xs <> [RecordedHist name val attrs], ()))
                , histogramEnabled = pure True
                }
          , meterCreateCounterInt64 = \name mUnit mDesc adv -> do
              recordInst scope KindCounter name mUnit mDesc adv
              pure Counter
                { counterAdd = \delta attrs ->
                    atomicModifyIORef' ctrsRef (\xs -> (xs <> [RecordedCounter name delta attrs], ()))
                , counterEnabled = pure True
                }
          , meterCreateObservableGaugeInt64 = \name mUnit mDesc adv initCbs -> do
              recordInst scope KindAsyncGauge name mUnit mDesc adv
              mapM_ (addCallback KindAsyncGauge name) initCbs
              pure ObservableGauge
                { observableGaugeRegisterCallback = addCallback KindAsyncGauge name
                , observableGaugeInstrumentScope  = scope
                , observableGaugeInstrumentName   = name
                , observableGaugeEnabled          = pure True
                }
          , meterCreateObservableCounterInt64 = \name mUnit mDesc adv initCbs -> do
              recordInst scope KindAsyncCounter name mUnit mDesc adv
              mapM_ (addCallback KindAsyncCounter name) initCbs
              pure ObservableCounter
                { observableCounterRegisterCallback = addCallback KindAsyncCounter name
                , observableCounterInstrumentScope  = scope
                , observableCounterInstrumentName   = name
                , observableCounterEnabled          = pure True
                }
          }

      mp = MeterProvider
        { meterProviderGetMeter   = \scope -> pure (mkMeter scope)
        , meterProviderShutdown   = \_ -> pure ShutdownSuccess
        , meterProviderForceFlush = \_ -> pure FlushSuccess
        }
  pure (mp, rec)


readInstruments :: MetricRecorder -> IO [RecordedInstrument]
readInstruments = readIORef . mrInstsRef


readHistograms :: MetricRecorder -> IO [RecordedHist]
readHistograms = readIORef . mrHistsRef


readCounters :: MetricRecorder -> IO [RecordedCounter]
readCounters = readIORef . mrCtrsRef


clearMeasurements :: MetricRecorder -> IO ()
clearMeasurements mr = do
  writeIORef (mrHistsRef mr) []
  writeIORef (mrCtrsRef mr) []


-- | Trigger one collection cycle across all currently registered observable
-- callbacks and return the observed data points in registration order.
collectObservables :: MetricRecorder -> IO [RecordedObs]
collectObservables mr = do
  cbs <- readIORef (mrCbsRef mr)
  outRef <- newIORef []
  mapM_ (\cb -> rcbFn cb (ObservableResult $ \val attrs ->
    atomicModifyIORef' outRef (\xs -> (xs <> [RecordedObs (rcbKind cb) (rcbName cb) val attrs], ())))) cbs
  readIORef outRef


-- | Construct a 'BoltyInstrumentation' backed by fresh recording span and
-- metric providers.
mkRecordedInst
  :: BoltyInstrumentationOptions
  -> IO (BoltyInstrumentation, SpanRecorder, MetricRecorder)
mkRecordedInst opts = do
  (tp, sr) <- newSpanRecorder
  (mp, mr) <- newMetricRecorder
  inst     <- newBoltyInstrumentationWith opts tp mp
  pure (inst, sr, mr)
