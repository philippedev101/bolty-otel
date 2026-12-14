module Main (main) where

import           Control.Exception                            (AsyncException(..), ErrorCall(..),
                                                               Exception, SomeException,
                                                               fromException, throw, throwIO,
                                                               toException, try)
import           Control.Monad                                (forM_)
import           Control.Monad.Except                         (ExceptT, runExceptT, throwError)
import           Control.Monad.IO.Class                       (liftIO)
import           Data.Default                                 (def)
import           Data.Int                                     (Int64)
import           Data.IORef                                   (modifyIORef', newIORef, readIORef,
                                                               writeIORef)
import qualified Data.HashMap.Strict                          as H
import           Data.Kind                                    (Type)
import qualified Data.List                                    as L
import           Data.PackStream.Ps                           (Ps(..))
import           Data.Text                                    (Text)
import qualified Data.Text                                    as T
import qualified Data.Vector                                  as V

import           Test.Sandwich

import qualified Database.Bolty                               as Bolty

import           OpenTelemetry.Attributes                     (Attributes, getAttributeMap,
                                                               lookupAttribute, toAttribute)
import qualified OpenTelemetry.Context                        as OTelCtx
import qualified OpenTelemetry.Context.ThreadLocal            as Ctx
import           OpenTelemetry.Metric.Core                    (AdvisoryParameters(..), Counter(..),
                                                               Histogram(..), InstrumentKind(..),
                                                               Meter(..), MeterProvider(..),
                                                               noopMeter, noopMeterProvider,
                                                               validateInstrumentName,
                                                               validateInstrumentUnit)
import           OpenTelemetry.Processor.Span                 (FlushResult(..), ShutdownResult(..),
                                                               SpanProcessor(..))
import           OpenTelemetry.Trace.Core                     (ExceptionClassification(..),
                                                               ExceptionHandler,
                                                               ExceptionResponse(..),
                                                               InstrumentationLibrary(..),
                                                               SpanContext(..), SpanKind(..),
                                                               SpanStatus(..),
                                                               TracerProviderOptions(..),
                                                               createTracerProvider,
                                                               emptyTracerProviderOptions)
import           OpenTelemetry.Trace.Sampler                  (Sampler(CustomSampler))

import           OpenTelemetry.Instrumentation.Bolty          (BoltyInstrumentationOptions(..),
                                                               defaultBoltyInstrumentationOptions,
                                                               instErrorLogger,
                                                               instNotificationLogger,
                                                               instPoolEventLogger,
                                                               instQueryLogger,
                                                               instrumentConfig,
                                                               instrumentPoolConfig,
                                                               instrumentRoutingPoolConfig,
                                                               newBoltyInstrumentation,
                                                               newBoltyInstrumentationWith,
                                                               withQuerySpan)
import qualified OpenTelemetry.Instrumentation.Bolty.Internal as Internal

import           Test.Otel.IntegrationSpec                    (integrationSpec)
import           Test.Otel.InternalSpec                       (internalSpec)
import           Test.Otel.Recorder                           (RecordedCounter(..),
                                                               RecordedHist(..),
                                                               RecordedInstrument(..),
                                                               RecordedSpan(..),
                                                               drainEndedSpans, drainStartedSpans,
                                                               mkRecordedInst, newMetricRecorder,
                                                               newSpanRecorder, newSpanRecorderWith,
                                                               readCounters, readHistograms,
                                                               readInstruments)


type CustomAppError :: Type
newtype CustomAppError = CustomAppError Text
  deriving stock (Show)

instance Exception CustomAppError


type IgnoredAppError :: Type
data IgnoredAppError = IgnoredAppError
  deriving stock (Show)

instance Exception IgnoredAppError


type RecordedAppError :: Type
data RecordedAppError = RecordedAppError
  deriving stock (Show)

instance Exception RecordedAppError


main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions $ do
  internalSpec
  instrumentRegistrationSpec
  callbacksSpec
  withQuerySpanSpec
  integrationSpec


-- ---------------------------------------------------------------------------
-- 1. Instrument registration & OTel spec validation
-- ---------------------------------------------------------------------------

instrumentRegistrationSpec :: TopSpec
instrumentRegistrationSpec = describe "instrument registration" $ do
  it "registers all 10 instruments with valid OTel names, units (<= 63 chars), descriptions, scope, and bucket advisories" $ liftIO $ do
    (tp, _sr) <- newSpanRecorder
    (mp, mr)  <- newMetricRecorder
    _ <- newBoltyInstrumentation tp mp

    insts <- readInstruments mr
    length insts `shouldBe` 10

    forM_ insts $ \ri -> do
      validateInstrumentName (riName ri) `shouldBe` Nothing
      maybe Nothing validateInstrumentUnit (riUnit ri) `shouldBe` Nothing
      maybe False (not . T.null) (riDesc ri) `shouldBe` True
      libraryName (riScope ri) `shouldBe` Internal.instrumentationLibraryName
      libraryVersion (riScope ri) `shouldBe` Internal.instrumentationLibraryVersion
      libraryName (riScope ri) `shouldBe` "bolty-otel"
      T.null (libraryVersion (riScope ri)) `shouldBe` False

    let summary = map (\ri -> (riKind ri, riName ri, riUnit ri)) insts
    summary `shouldBe`
      [ (KindHistogram,    "db.client.operation.duration",      Just "ms")
      , (KindHistogram,    "db.client.response.server_first",   Just "ms")
      , (KindHistogram,    "db.client.response.server_last",    Just "ms")
      , (KindHistogram,    "db.client.response.returned_rows",  Just "{row}")
      , (KindCounter,      "db.client.operation.errors",        Just "{error}")
      , (KindCounter,      "db.client.notifications",           Just "{notification}")
      , (KindCounter,      "db.client.connection.events",       Just "{event}")
      , (KindAsyncGauge,   "db.client.connection.count",        Just "{connection}")
      , (KindAsyncCounter, "db.client.connection.acquisitions", Just "{acquisition}")
      , (KindAsyncCounter, "db.client.connection.wait_time",    Just "ns")
      ]

    let histBounds =
          [ (riName ri, advisoryExplicitBucketBoundaries (riAdvisory ri))
          | ri <- insts
          , riKind ri == KindHistogram
          ]
    histBounds `shouldBe`
      [ ("db.client.operation.duration",     Just Internal.defaultLatencyBucketsMs)
      , ("db.client.response.server_first",  Just Internal.defaultLatencyBucketsMs)
      , ("db.client.response.server_last",   Just Internal.defaultLatencyBucketsMs)
      , ("db.client.response.returned_rows", Just Internal.defaultRowBuckets)
      ]


-- ---------------------------------------------------------------------------
-- 6. Callbacks (instQueryLogger, instErrorLogger, instPoolEventLogger)
-- ---------------------------------------------------------------------------

callbacksSpec :: TopSpec
callbacksSpec = describe "callbacks (recording providers)" $ do
  it "instQueryLogger records all 4 histograms and a backdated Client span with exact duration, initial attributes, sorted param keys (no values), db.namespace, no code.* attrs, and ambient parenting" $ liftIO $ do
    (inst, sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions
    let cypher = "MATCH (u:User {email: 'alice@example.com'}) WHERE u.id = $zeta AND u.org = $alpha RETURN u"
        ql = Bolty.QueryLog
          { Bolty.qlCypher      = cypher
          , Bolty.qlParameters  = H.fromList
              [ ("zeta",  PsString "secret-zeta-value")
              , ("alpha", PsString "secret-alpha-value")
              ]
          , Bolty.qlRowCount    = 7
          , Bolty.qlServerFirst = 3
          , Bolty.qlServerLast  = 11
          , Bolty.qlClientTime  = 18.25
          }
        meta = dummyMetaWithDb "analytics"

    withQuerySpan inst "RETURN 1" $
      instQueryLogger inst ql meta

    hists <- readHistograms mr
    map (\h -> (rhName h, rhValue h)) hists `shouldBe`
      [ ("db.client.operation.duration",     18.25)
      , ("db.client.response.server_first",  3.0)
      , ("db.client.response.server_last",   11.0)
      , ("db.client.response.returned_rows", 7.0)
      ]
    forM_ hists $ \h -> do
      lookupAttribute (rhAttrs h) "db.system" `shouldBe` Just (toAttribute ("neo4j" :: Text))
      lookupAttribute (rhAttrs h) "db.operation" `shouldBe` Just (toAttribute ("MATCH" :: Text))

    started <- drainStartedSpans sr
    ended   <- drainEndedSpans sr
    length started `shouldBe` 2
    length ended   `shouldBe` 2

    case (started, ended) of
      ([outerStart, innerStart], [innerEnd, outerEnd]) -> do
        lookupAttribute (rsAttributes innerStart) "db.system" `shouldBe` Just (toAttribute ("neo4j" :: Text))
        lookupAttribute (rsAttributes innerStart) "db.operation" `shouldBe` Just (toAttribute ("MATCH" :: Text))
        lookupAttribute (rsAttributes innerStart) "db.statement" `shouldBe` Just (toAttribute (Internal.normalize cypher))
        lookupAttribute (rsAttributes innerStart) "db.query.fingerprint" `shouldBe` Just (toAttribute (Internal.fingerprint cypher))
        lookupAttribute (rsAttributes innerStart) "db.neo4j.rows" `shouldBe` Just (toAttribute (7 :: Int64))
        lookupAttribute (rsAttributes innerStart) "db.neo4j.param_keys" `shouldBe` Just (toAttribute (["alpha", "zeta"] :: [Text]))
        lookupAttribute (rsAttributes innerStart) "db.namespace" `shouldBe` Just (toAttribute ("analytics" :: Text))

        rsName innerEnd `shouldBe` "MATCH"
        rsKind innerEnd `shouldBe` Client
        rsStatus innerEnd `shouldBe` Unset
        rsParentCtx innerEnd `shouldBe` Just (rsContext outerStart)
        traceId (rsContext innerEnd) `shouldBe` traceId (rsContext outerEnd)
        -- Backdated span duration matches qlClientTime (18.25 ms == 18_250_000 ns)
        rsEndNs innerEnd `shouldBe` Just (rsStartNs innerEnd + 18250000)

        expectNoCodeAttributes (rsAttributes innerEnd)
        let renderedAttrs = T.pack (show (getAttributeMap (rsAttributes innerEnd)))
        T.isInfixOf "secret-zeta-value" renderedAttrs `shouldBe` False
        T.isInfixOf "secret-alpha-value" renderedAttrs `shouldBe` False
        T.isInfixOf "alice@example.com" renderedAttrs `shouldBe` False
      _ -> expectationFailure "Expected exactly 2 spans"

  it "caps oversized db.statement at 4096 chars (preserving exact full fingerprint), caps param_keys, clamps extreme durations, and never poisons histograms with NaN/Inf/negatives" $ liftIO $ do
    (inst, sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions
    let bigCypher = "MATCH (n) WHERE n.x = '" <> T.replicate 50 "'a' AND n.y = " <> T.replicate 6000 "a"
        bigParams = H.fromList
          [ (T.pack ("k" <> show i) <> T.replicate 140 "z", PsInteger 1)
          | i <- [1 .. 80 :: Int]
          ]
        qlBig = Bolty.QueryLog bigCypher bigParams (-3) (-2) (-1) (0 / 0) -- NaN duration + negative server timings
    instQueryLogger inst qlBig (dummyMetaWithDb "")
    instQueryLogger inst (Bolty.QueryLog "RETURN 1" H.empty 0 0 0 (-5.0)) (dummyMetaWithDb "")
    instQueryLogger inst (Bolty.QueryLog "RETURN 1" H.empty 0 0 0 (1 / 0)) (dummyMetaWithDb "")
    instQueryLogger inst (Bolty.QueryLog "RETURN 1" H.empty 0 0 0 1e20) (dummyMetaWithDb "")
    instErrorLogger inst (Bolty.QueryErrorLog "RETURN 1" H.empty (0 / 0) (toException (Bolty.TimeOut "x")))
    instErrorLogger inst (Bolty.QueryErrorLog "RETURN 1" H.empty (-2.0) (toException (Bolty.TimeOut "x")))

    hists <- readHistograms mr
    all (\h -> not (isNaN (rhValue h)) && not (isInfinite (rhValue h)) && rhValue h >= 0) hists `shouldBe` True
    -- NaN and +Inf durations were dropped; negative durations clamped to 0.0
    let durVals = [rhValue h | h <- hists, rhName h == "db.client.operation.duration"]
    durVals `shouldBe` [0.0, 1e20, 0.0]

    ended <- drainEndedSpans sr
    case ended of
      [sBig, sNeg, sInf, sHuge, _, _] -> do
        lookupAttribute (rsAttributes sBig) "db.namespace" `shouldBe` Nothing
        lookupAttribute (rsAttributes sBig) "db.neo4j.rows" `shouldBe` Just (toAttribute (0 :: Int64))
        lookupAttribute (rsAttributes sBig) "db.query.fingerprint"
          `shouldBe` Just (toAttribute (Internal.fingerprint bigCypher))
        lookupAttribute (rsAttributes sBig) "db.statement"
          `shouldBe` Just (toAttribute (T.take 4096 (Internal.normalize bigCypher)))
        -- Param keys capped at 64 entries, each <= 128 chars
        let expectedKeys = take 64 (map (T.take 128) (L.sort (H.keys bigParams)))
        lookupAttribute (rsAttributes sBig) "db.neo4j.param_keys"
          `shouldBe` Just (toAttribute expectedKeys)
        rsEndNs sBig  `shouldBe` Just (rsStartNs sBig)
        rsEndNs sNeg  `shouldBe` Just (rsStartNs sNeg)
        rsEndNs sInf  `shouldBe` Just (rsStartNs sInf)
        rsStartNs sHuge `shouldBe` 0
      _ -> expectationFailure "Expected 6 spans"

  it "instErrorLogger records duration + error counter and emits a backdated Error Client span without leaking error messages or param values" $ liftIO $ do
    (inst, sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions
    let qel = Bolty.QueryErrorLog
          { Bolty.qelCypher     = "BEGIN"
          , Bolty.qelParameters = H.fromList [("token", PsString "super-secret")]
          , Bolty.qelClientTime = 4.5
          , Bolty.qelError      = toException
              (Bolty.ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" "secret deadlock detail")
          }
    instErrorLogger inst qel

    hists <- readHistograms mr
    ctrs  <- readCounters mr
    map (\h -> (rhName h, rhValue h)) hists `shouldBe` [("db.client.operation.duration", 4.5)]
    map (\c -> (rcName c, rcDelta c)) ctrs `shouldBe` [("db.client.operation.errors", 1)]
    case ctrs of
      [c] -> do
        lookupAttribute (rcAttrs c) "db.system" `shouldBe` Just (toAttribute ("neo4j" :: Text))
        lookupAttribute (rcAttrs c) "db.operation" `shouldBe` Just (toAttribute ("BEGIN" :: Text))
        lookupAttribute (rcAttrs c) "db.error.type" `shouldBe` Just (toAttribute ("Neo.TransientError.Transaction.DeadlockDetected" :: Text))
      _ -> expectationFailure "Expected 1 error counter increment"

    started <- drainStartedSpans sr
    ended   <- drainEndedSpans sr
    case (started, ended) of
      ([s0], [s1]) -> do
        lookupAttribute (rsAttributes s0) "db.error.type"
          `shouldBe` Just (toAttribute ("Neo.TransientError.Transaction.DeadlockDetected" :: Text))
        rsName s1 `shouldBe` "BEGIN"
        rsKind s1 `shouldBe` Client
        rsStatus s1 `shouldBe` Error "Neo.TransientError.Transaction.DeadlockDetected"
        rsEndNs s1 `shouldBe` Just (rsStartNs s1 + 4500000)
        lookupAttribute (rsAttributes s1) "db.neo4j.param_keys" `shouldBe` Just (toAttribute (["token"] :: [Text]))
        expectNoCodeAttributes (rsAttributes s1)
        let rendered = T.pack (show (getAttributeMap (rsAttributes s1)))
        T.isInfixOf "super-secret" rendered `shouldBe` False
        T.isInfixOf "secret deadlock detail" rendered `shouldBe` False
      _ -> expectationFailure "Expected 1 error span"

  it "bioEmitCallbackSpans = False suppresses callback spans while still recording all metrics" $ liftIO $ do
    (inst, sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    instQueryLogger inst (Bolty.QueryLog "MATCH (n) RETURN n" H.empty 2 1 2 5.0) dummyMeta
    instErrorLogger inst (Bolty.QueryErrorLog "CREATE (n)" H.empty 1.5 (toException (Bolty.TimeOut "read")))

    readHistograms mr >>= (\hs -> length hs `shouldBe` 5)
    readCounters mr   >>= (\cs -> length cs `shouldBe` 1)
    drainStartedSpans sr >>= (`shouldBe` [])
    drainEndedSpans sr   >>= (`shouldBe` [])

  it "instNotificationLogger increments db.client.notifications with bounded severity/code and never leaks title or description" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions
    let nWarn = Bolty.Notification
          { Bolty.nCode        = "Neo.ClientNotification.Statement.CartesianProduct"
          , Bolty.nTitle       = "secret title"
          , Bolty.nDescription = "secret description with alice@example.com"
          , Bolty.nSeverity    = Bolty.SevWarning
          , Bolty.nCategory    = "PERFORMANCE"
          , Bolty.nPosition    = Just (Bolty.Position 0 1 1)
          }
        nBad = nWarn
          { Bolty.nCode     = "bad code with spaces"
          , Bolty.nSeverity = Bolty.SevUnknown "secret-severity"
          }
    instNotificationLogger inst nWarn
    instNotificationLogger inst nBad

    ctrs <- readCounters mr
    map (\c -> (rcName c, rcDelta c)) ctrs `shouldBe`
      [ ("db.client.notifications", 1)
      , ("db.client.notifications", 1)
      ]
    case ctrs of
      [c1, c2] -> do
        lookupAttribute (rcAttrs c1) "db.system" `shouldBe` Just (toAttribute ("neo4j" :: Text))
        lookupAttribute (rcAttrs c1) "severity"  `shouldBe` Just (toAttribute ("warning" :: Text))
        lookupAttribute (rcAttrs c1) "code"      `shouldBe` Just (toAttribute ("Neo.ClientNotification.Statement.CartesianProduct" :: Text))
        lookupAttribute (rcAttrs c2) "severity"  `shouldBe` Just (toAttribute ("unknown" :: Text))
        lookupAttribute (rcAttrs c2) "code"      `shouldBe` Just (toAttribute ("unknown" :: Text))
      _ -> expectationFailure "Expected 2 notification counter increments"
    let rendered = T.pack (show (map (getAttributeMap . rcAttrs) ctrs))
    T.isInfixOf "secret" rendered `shouldBe` False
    T.isInfixOf "alice" rendered  `shouldBe` False

  it "instrumentConfig, instrumentPoolConfig, and instrumentRoutingPoolConfig wire all hooks and compose with pre-existing callbacks" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    seenRef <- newIORef ([] :: [Text])
    let baseCfg = (def :: Bolty.Config)
          { Bolty.queryLogger         = Just (\_ _ -> modifyIORef' seenRef ("user-q" :))
          , Bolty.queryErrorLogger    = Just (\_ -> modifyIORef' seenRef ("user-err" :))
          , Bolty.notificationHandler = Just (\_ -> modifyIORef' seenRef ("user-notif" :))
          }
        basePool = Bolty.defaultPoolConfig
          { Bolty.poolEventLogger = Just (\_ -> modifyIORef' seenRef ("user-pool" :))
          }
        baseRouting = Bolty.defaultRoutingPoolConfig
          { Bolty.poolConfig = basePool
          }
        cfg  = instrumentConfig inst baseCfg
        pc   = instrumentPoolConfig inst basePool
        rpc  = instrumentRoutingPoolConfig inst baseRouting
        notif = Bolty.Notification "01N52" "t" "d" Bolty.SevInformation "HINT" Nothing

    maybe (expectationFailure "missing queryLogger") (\f -> f (Bolty.QueryLog "RETURN 1" H.empty 1 0 0 1.0) dummyMeta) cfg.queryLogger
    maybe (expectationFailure "missing queryErrorLogger") (\f -> f (Bolty.QueryErrorLog "RETURN 1" H.empty 1.0 (toException (Bolty.TimeOut "x")))) cfg.queryErrorLogger
    maybe (expectationFailure "missing notificationHandler") (\f -> f notif) cfg.notificationHandler
    maybe (expectationFailure "missing poolEventLogger") (\f -> f Bolty.PoolValidationFailed) pc.poolEventLogger
    maybe (expectationFailure "missing routing poolEventLogger") (\f -> f Bolty.PoolLifetimeRecycle) rpc.poolConfig.poolEventLogger

    readIORef seenRef >>= (`shouldBe` ["user-pool", "user-pool", "user-notif", "user-err", "user-q"])
    readHistograms mr >>= (\hs -> length hs `shouldBe` 5)
    ctrs <- readCounters mr
    map rcName ctrs `shouldBe`
      [ "db.client.operation.errors"
      , "db.client.notifications"
      , "db.client.connection.events"
      , "db.client.connection.events"
      ]

    -- instrumentRoutingPoolConfig also works starting from poolEventLogger = Nothing
    let rpcFresh = instrumentRoutingPoolConfig inst Bolty.defaultRoutingPoolConfig
    maybe (expectationFailure "missing fresh routing poolEventLogger") (\f -> f Bolty.PoolRetriesExhausted) rpcFresh.poolConfig.poolEventLogger
    readCounters mr >>= (\cs -> length cs `shouldBe` 5)

    -- Pre-existing user callbacks still run even when the OTel MeterProvider throws synchronously
    (tpBreak, _srBreak) <- newSpanRecorder
    instBroken <- newBoltyInstrumentation tpBreak (mkThrowingMeterProvider (toException (userError "broken provider")))
    writeIORef seenRef []
    let cfgBroken = instrumentConfig instBroken baseCfg
    maybe (expectationFailure "missing queryLogger") (\f -> f (Bolty.QueryLog "RETURN 1" H.empty 1 0 0 1.0) dummyMeta) cfgBroken.queryLogger
    maybe (expectationFailure "missing notificationHandler") (\f -> f notif) cfgBroken.notificationHandler
    readIORef seenRef >>= (`shouldBe` ["user-notif", "user-q"])

  it "instPoolEventLogger increments db.client.connection.events with exact event labels and never leaks exception text" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions
    instPoolEventLogger inst (Bolty.PoolConnectFailed (toException (userError "bolt://user:secret@host")))
    instPoolEventLogger inst Bolty.PoolValidationFailed
    instPoolEventLogger inst Bolty.PoolLifetimeRecycle
    instPoolEventLogger inst Bolty.PoolRetriesExhausted

    ctrs <- readCounters mr
    length ctrs `shouldBe` 4
    map rcName ctrs `shouldBe` replicate 4 "db.client.connection.events"
    map rcDelta ctrs `shouldBe` [1, 1, 1, 1]
    map (\c -> lookupAttribute (rcAttrs c) "db.system") ctrs
      `shouldBe` replicate 4 (Just (toAttribute ("neo4j" :: Text)))
    map (\c -> lookupAttribute (rcAttrs c) "event") ctrs
      `shouldBe` map (Just . toAttribute @Text)
        ["connect_failed", "validation_failed", "lifetime_recycle", "retries_exhausted"]
    let rendered = T.pack (show (map (getAttributeMap . rcAttrs) ctrs))
    T.isInfixOf "secret" rendered `shouldBe` False

  it "callbacks isolate metric failures from span emission, skip span prep when tracing is disabled, and propagate async exceptions" $ liftIO $ do
    (tp, sr) <- newSpanRecorder
    instSync <- newBoltyInstrumentation tp (mkThrowingMeterProvider (toException (userError "broken exporter")))
    instQueryLogger instSync (Bolty.QueryLog "RETURN 1" H.empty 1 0 0 1.0) dummyMeta
    instErrorLogger instSync (Bolty.QueryErrorLog "RETURN 1" H.empty 1.0 (toException (Bolty.TimeOut "x")))
    instNotificationLogger instSync (Bolty.Notification "01N52" "t" "d" Bolty.SevWarning "" Nothing)
    instPoolEventLogger instSync Bolty.PoolValidationFailed
    -- Even though MeterProvider threw synchronously, spans were still recorded!
    ended <- drainEndedSpans sr
    length ended `shouldBe` 2

    -- Disabled tracer (0 processors -> tracerIsEnabled == False) still records metrics cleanly
    tpDisabled <- createTracerProvider [] emptyTracerProviderOptions
    (mpRec, mrRec) <- newMetricRecorder
    instMetricsOnly <- newBoltyInstrumentation tpDisabled mpRec
    instQueryLogger instMetricsOnly (Bolty.QueryLog "RETURN 1" H.empty 1 0 0 2.0) dummyMeta
    instErrorLogger instMetricsOnly (Bolty.QueryErrorLog "CREATE (n)" H.empty 1.5 (toException (Bolty.TimeOut "x")))
    readHistograms mrRec >>= (\hs -> length hs `shouldBe` 5)
    readCounters mrRec   >>= (\cs -> length cs `shouldBe` 1)

    instAsync <- newBoltyInstrumentation tp (mkThrowingMeterProvider (toException ThreadKilled))
    rQ <- try @AsyncException $
      instQueryLogger instAsync (Bolty.QueryLog "RETURN 1" H.empty 1 0 0 1.0) dummyMeta
    rQ `shouldBe` Left ThreadKilled
    rE <- try @AsyncException $
      instErrorLogger instAsync (Bolty.QueryErrorLog "RETURN 1" H.empty 1.0 (toException (Bolty.TimeOut "x")))
    rE `shouldBe` Left ThreadKilled
    rN <- try @AsyncException $
      instNotificationLogger instAsync (Bolty.Notification "01N52" "t" "d" Bolty.SevWarning "" Nothing)
    rN `shouldBe` Left ThreadKilled
    rP <- try @AsyncException $
      instPoolEventLogger instAsync Bolty.PoolValidationFailed
    rP `shouldBe` Left ThreadKilled

  it "instErrorLogger swallows synchronous/lazy ExceptionHandler errors without leaking started spans (still recording metrics) and propagates async" $ liftIO $ do
    let optsSync = emptyTracerProviderOptions
          { tracerProviderOptionsExceptionHandlers = [\ _ -> error "broken exception handler"]
          }
        optsLazyCls = emptyTracerProviderOptions
          { tracerProviderOptionsExceptionHandlers = [\ _ -> Just (ExceptionResponse (error "lazy cls") H.empty)]
          }
        optsLazyAttr = emptyTracerProviderOptions
          { tracerProviderOptionsExceptionHandlers = [\ _ -> Just (ExceptionResponse ErrorException (H.singleton "k" (error "lazy attr")))]
          }
        optsAsync = emptyTracerProviderOptions
          { tracerProviderOptionsExceptionHandlers = [\ _ -> throw ThreadKilled]
          }
    forM_ [optsSync, optsLazyCls, optsLazyAttr] $ \opts -> do
      (tpSync, srSync) <- newSpanRecorderWith opts
      (mpSync, mrSync) <- newMetricRecorder
      instSync <- newBoltyInstrumentation tpSync mpSync
      instErrorLogger instSync (Bolty.QueryErrorLog "CREATE (n)" H.empty 2.5 (toException (Bolty.TimeOut "x")))
      readHistograms mrSync >>= (\hs -> length hs `shouldBe` 1)
      readCounters mrSync   >>= (\cs -> length cs `shouldBe` 1)
      drainStartedSpans srSync >>= (`shouldBe` [])
      drainEndedSpans srSync   >>= (`shouldBe` [])

    (tpAsync, srAsync) <- newSpanRecorderWith optsAsync
    instAsync <- newBoltyInstrumentation tpAsync noopMeterProvider
    rAsync <- try @AsyncException $
      instErrorLogger instAsync (Bolty.QueryErrorLog "CREATE (n)" H.empty 1.0 (toException (Bolty.TimeOut "x")))
    rAsync `shouldBe` Left ThreadKilled
    drainStartedSpans srAsync >>= (`shouldBe` [])
    drainEndedSpans srAsync   >>= (`shouldBe` [])

  it "instErrorLogger honors TracerProvider ExceptionHandler and forwards exceptionAdditionalAttributes" $ liftIO $ do
    let opts = emptyTracerProviderOptions { tracerProviderOptionsExceptionHandlers = [testExceptionHandler] }
    (tp, sr) <- newSpanRecorderWith opts
    (mp, _mr) <- newMetricRecorder
    inst <- newBoltyInstrumentation tp mp

    instErrorLogger inst (Bolty.QueryErrorLog "MATCH (n) RETURN n" H.empty 2.0 (toException IgnoredAppError))
    instErrorLogger inst (Bolty.QueryErrorLog "CREATE (n)"         H.empty 3.0 (toException RecordedAppError))
    instErrorLogger inst (Bolty.QueryErrorLog "MERGE (n)"          H.empty 4.0 (toException (CustomAppError "secret")))

    ended <- drainEndedSpans sr
    case ended of
      [sIgn, sRec, sErr] -> do
        rsStatus sIgn `shouldBe` Unset
        lookupAttribute (rsAttributes sIgn) "db.error.type" `shouldBe` Nothing
        rsStatus sRec `shouldBe` Unset
        lookupAttribute (rsAttributes sRec) "db.error.type" `shouldBe` Just (toAttribute ("RecordedAppError" :: Text))
        lookupAttribute (rsAttributes sRec) "app.kind" `shouldBe` Just (toAttribute ("recorded" :: Text))
        rsStatus sErr `shouldBe` Error "CustomAppError"
        lookupAttribute (rsAttributes sErr) "db.error.type" `shouldBe` Just (toAttribute ("CustomAppError" :: Text))
        lookupAttribute (rsAttributes sErr) "app.retryable" `shouldBe` Just (toAttribute True)
      _ -> expectationFailure "Expected 3 spans"


-- ---------------------------------------------------------------------------
-- 7. withQuerySpan (active spans, exceptions, handlers, aborts, polymorphism)
-- ---------------------------------------------------------------------------

withQuerySpanSpec :: TopSpec
withQuerySpanSpec = describe "withQuerySpan" $ do
  it "records a Client span on success, runs action once, and restores ambient context" $ liftIO $ do
    (inst, sr, _mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    expectNoAmbientSpan "before" =<< Ctx.getContext
    ref <- newIORef (0 :: Int)
    sawSpan <- newIORef False
    res <- withQuerySpan inst "MATCH (n {k: 'secret'}) RETURN n" $ do
      modifyIORef' ref (+ 1)
      ctx <- Ctx.getContext
      case OTelCtx.lookupSpan ctx of
        Just _  -> writeIORef sawSpan True
        Nothing -> pure ()
      pure (42 :: Int)
    res `shouldBe` 42
    readIORef ref >>= (`shouldBe` 1)
    readIORef sawSpan >>= (`shouldBe` True)
    expectNoAmbientSpan "after" =<< Ctx.getContext

    started <- drainStartedSpans sr
    ended   <- drainEndedSpans sr
    case (started, ended) of
      ([s0], [s1]) -> do
        lookupAttribute (rsAttributes s0) "db.statement" `shouldBe` Just (toAttribute ("MATCH (n {k: ?}) RETURN n" :: Text))
        rsName s1 `shouldBe` "MATCH"
        rsKind s1 `shouldBe` Client
        rsStatus s1 `shouldBe` Unset
        expectNoCodeAttributes (rsAttributes s1)
      _ -> expectationFailure "Expected 1 span"

  it "sets Error status via classifyErrorType (never displayException), rethrows, and detaches context" $ liftIO $ do
    (inst, sr, _mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    expectNoAmbientSpan "before" =<< Ctx.getContext
    caught <- try @SomeException $
      withQuerySpan inst "CREATE (n)" (throwIO (ErrorCall "leaked-email@example.com"))
    case caught of
      Left _  -> pure ()
      Right _ -> expectationFailure "Expected withQuerySpan to rethrow"
    expectNoAmbientSpan "after exception" =<< Ctx.getContext

    ended <- drainEndedSpans sr
    case ended of
      [sp] -> do
        rsStatus sp `shouldBe` Error "ErrorCall"
        lookupAttribute (rsAttributes sp) "db.error.type" `shouldBe` Just (toAttribute ("ErrorCall" :: Text))
        let rendered = T.pack (show (getAttributeMap (rsAttributes sp)))
        T.isInfixOf "leaked-email" rendered `shouldBe` False
      _ -> expectationFailure "Expected 1 error span"

  it "honors TracerProvider ExceptionHandler (IgnoredException, RecordedException, and exceptionAdditionalAttributes)" $ liftIO $ do
    let opts = emptyTracerProviderOptions { tracerProviderOptionsExceptionHandlers = [testExceptionHandler] }
    (tp, sr) <- newSpanRecorderWith opts
    (mp, _mr) <- newMetricRecorder
    inst <- newBoltyInstrumentationWith
      defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
      tp mp

    _ <- try @IgnoredAppError  (withQuerySpan inst "MATCH (n) RETURN n" (throwIO IgnoredAppError))
    _ <- try @RecordedAppError (withQuerySpan inst "CREATE (n)"         (throwIO RecordedAppError))
    _ <- try @CustomAppError   (withQuerySpan inst "MERGE (n)"          (throwIO (CustomAppError "secret")))

    ended <- drainEndedSpans sr
    case ended of
      [sIgn, sRec, sErr] -> do
        rsStatus sIgn `shouldBe` Unset
        lookupAttribute (rsAttributes sIgn) "db.error.type" `shouldBe` Nothing
        rsStatus sRec `shouldBe` Unset
        lookupAttribute (rsAttributes sRec) "db.error.type"
          `shouldBe` Just (toAttribute ("RecordedAppError" :: Text))
        lookupAttribute (rsAttributes sRec) "app.kind"
          `shouldBe` Just (toAttribute ("recorded" :: Text))
        rsStatus sErr `shouldBe` Error "CustomAppError"
        lookupAttribute (rsAttributes sErr) "app.retryable"
          `shouldBe` Just (toAttribute True)
      _ -> expectationFailure "Expected 3 spans"

  it "properly nests parent-child spans and restores outer context on inner exit" $ liftIO $ do
    (inst, sr, _mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    withQuerySpan inst "BEGIN" $ do
      outerCtx <- Ctx.getContext
      withQuerySpan inst "MATCH (n) RETURN n" $
        pure ()
      afterInnerCtx <- Ctx.getContext
      case (OTelCtx.lookupSpan outerCtx, OTelCtx.lookupSpan afterInnerCtx) of
        (Just _, Just _) -> pure ()
        _                -> expectationFailure "Outer span should remain active after inner exits"
    expectNoAmbientSpan "after nested" =<< Ctx.getContext

    ended <- drainEndedSpans sr
    case ended of
      [child, parent] -> do
        rsName parent `shouldBe` "BEGIN"
        rsName child `shouldBe` "MATCH"
        rsParentCtx child `shouldBe` Just (rsContext parent)
        traceId (rsContext child) `shouldBe` traceId (rsContext parent)
      _ -> expectationFailure "Expected [child, parent] ended spans"

  it "cleans up context and ends span on monadic abort (ExceptT throwError)" $ liftIO $ do
    (inst, sr, _mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    expectNoAmbientSpan "before ExceptT" =<< Ctx.getContext
    r <- runExceptT $
      withQuerySpan inst "MERGE (n)" (throwError "domain-abort" :: ExceptT Text IO ())
    r `shouldBe` Left "domain-abort"
    expectNoAmbientSpan "after ExceptT abort" =<< Ctx.getContext
    ended <- drainEndedSpans sr
    length ended `shouldBe` 1

  it "does not abort queries, lose results, or mask Bolt errors when Sampler, SpanProcessor.onEnd, or ExceptionHandler throws synchronously (still propagates async)" $ liftIO $ do
    let badEndProc exc = SpanProcessor
          { spanProcessorOnStart    = \_ _ -> pure ()
          , spanProcessorOnEnd      = \_ -> throwIO exc
          , spanProcessorShutdown   = pure ShutdownSuccess
          , spanProcessorForceFlush = pure FlushSuccess
          }
        optsBadSampler exc = emptyTracerProviderOptions
          { tracerProviderOptionsSampler = CustomSampler "boom" (\_ _ _ _ _ -> throwIO exc)
          }
        optsSyncHandler = emptyTracerProviderOptions
          { tracerProviderOptionsExceptionHandlers = [\ _ -> error "broken exception handler"]
          }
        optsAsyncHandler = emptyTracerProviderOptions
          { tracerProviderOptionsExceptionHandlers = [\ _ -> throw ThreadKilled]
          }
    -- Throwing Sampler during acquire still executes action cleanly and preserves Bolt errors
    (tpBadStart, _srBadStart) <- newSpanRecorderWith (optsBadSampler (toException (userError "sampler boom")))
    instBadStart <- newBoltyInstrumentationWith
      defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
      tpBadStart noopMeterProvider
    resStart <- withQuerySpan instBadStart "RETURN 1" (pure (123 :: Int))
    resStart `shouldBe` 123
    expectNoAmbientSpan "after throwing sampler success" =<< Ctx.getContext

    caughtStart <- try @Bolty.Error @() $
      withQuerySpan instBadStart "RETURN 1" (throwIO (Bolty.TimeOut "real-timeout"))
    caughtStart `shouldBe` Left (Bolty.TimeOut "real-timeout")
    expectNoAmbientSpan "after throwing sampler error" =<< Ctx.getContext

    -- Async exception inside Sampler during acquire still propagates
    (tpAsyncStart, _srAsyncStart) <- newSpanRecorderWith (optsBadSampler (toException ThreadKilled))
    instAsyncStart <- newBoltyInstrumentationWith
      defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
      tpAsyncStart noopMeterProvider
    rAsyncStart <- try @AsyncException @() $
      withQuerySpan instAsyncStart "RETURN 1" (pure ())
    rAsyncStart `shouldBe` Left ThreadKilled
    expectNoAmbientSpan "after async sampler" =<< Ctx.getContext

    tpSync <- createTracerProvider [badEndProc (toException (userError "exporter dead"))] optsSyncHandler
    instSync <- newBoltyInstrumentationWith
      defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
      tpSync noopMeterProvider

    -- Normal return value is preserved and ambient context detached even if onEnd throws
    res <- withQuerySpan instSync "RETURN 1" (pure (99 :: Int))
    res `shouldBe` 99
    expectNoAmbientSpan "after throwing onEnd success" =<< Ctx.getContext

    -- Real Bolty.Error is NOT masked even when BOTH ExceptionHandler and onEnd throw synchronously
    caught <- try @Bolty.Error @() $
      withQuerySpan instSync "MATCH (n) RETURN n" (throwIO (Bolty.TimeOut "real-timeout"))
    case caught of
      Left (Bolty.TimeOut "real-timeout") -> pure ()
      other -> expectationFailure ("Expected real Bolty.TimeOut, got: " <> show other)
    expectNoAmbientSpan "after throwing handler/onEnd failure" =<< Ctx.getContext

    -- Async exception inside recordErr (ExceptionHandler) still propagates and detaches context
    (tpAsync, _sr) <- newSpanRecorderWith optsAsyncHandler
    instAsync <- newBoltyInstrumentationWith
      defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
      tpAsync noopMeterProvider
    rAsync <- try @AsyncException @() $
      withQuerySpan instAsync "RETURN 1" (throwIO (Bolty.TimeOut "trigger-handler"))
    rAsync `shouldBe` Left ThreadKilled
    expectNoAmbientSpan "after async handler" =<< Ctx.getContext

  it "fast-path skips span creation and ambient context mutation when tracing is disabled" $ liftIO $ do
    tpDisabled <- createTracerProvider [] emptyTracerProviderOptions
    instDisabled <- newBoltyInstrumentation tpDisabled noopMeterProvider
    expectNoAmbientSpan "before disabled" =<< Ctx.getContext
    sawSpan <- newIORef False
    res <- withQuerySpan instDisabled "MATCH (n) RETURN n" $ do
      ctx <- Ctx.getContext
      case OTelCtx.lookupSpan ctx of
        Just _  -> writeIORef sawSpan True
        Nothing -> pure ()
      pure (7 :: Int)
    res `shouldBe` 7
    readIORef sawSpan >>= (`shouldBe` False)
    expectNoAmbientSpan "after disabled" =<< Ctx.getContext


-- ---------------------------------------------------------------------------
-- Helpers
-- ---------------------------------------------------------------------------

mkThrowingMeterProvider :: SomeException -> MeterProvider
mkThrowingMeterProvider exc = noopMeterProvider
  { meterProviderGetMeter = \scope -> pure (noopMeter scope)
      { meterCreateHistogram = \_ _ _ _ ->
          pure Histogram { histogramRecord = \_ _ -> throwIO exc, histogramEnabled = pure True }
      , meterCreateCounterInt64 = \_ _ _ _ ->
          pure Counter { counterAdd = \_ _ -> throwIO exc, counterEnabled = pure True }
      }
  }


testExceptionHandler :: ExceptionHandler
testExceptionHandler exc
  | Just IgnoredAppError  <- fromException exc = Just (ExceptionResponse IgnoredException H.empty)
  | Just RecordedAppError <- fromException exc =
      Just (ExceptionResponse RecordedException (H.singleton "app.kind" (toAttribute ("recorded" :: Text))))
  | Just (CustomAppError _) <- fromException exc =
      Just (ExceptionResponse ErrorException (H.singleton "app.retryable" (toAttribute True)))
  | otherwise = Nothing


expectNoCodeAttributes :: Attributes -> IO ()
expectNoCodeAttributes attrs = do
  let keys = H.keys (getAttributeMap attrs)
      codeKeys = filter ("code." `T.isPrefixOf`) keys
  L.sort codeKeys `shouldBe` []


dummyMetaWithDb :: Text -> Bolty.QueryMeta
dummyMetaWithDb dbName =
  Bolty.QueryMeta Nothing 0 "r" Nothing Nothing Nothing Nothing Nothing V.empty Nothing Nothing dbName


dummyMeta :: Bolty.QueryMeta
dummyMeta = dummyMetaWithDb "neo4j"


expectNoAmbientSpan :: String -> OTelCtx.Context -> IO ()
expectNoAmbientSpan label ctx =
  case OTelCtx.lookupSpan ctx of
    Nothing -> pure ()
    Just _  -> expectationFailure ("Expected no span on the ambient context " <> label)
