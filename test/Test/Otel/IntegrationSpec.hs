module Test.Otel.IntegrationSpec
  ( integrationSpec
  ) where

import           Control.Exception                            (SomeException, bracket, try)
import           Control.Monad.IO.Class                       (liftIO)
import           Data.Int                                     (Int64)
import           Data.IORef                                   (newIORef, readIORef, writeIORef)
import qualified Data.HashMap.Lazy                            as H
import           Data.Text                                    (Text)
import qualified Data.Text                                    as T
import qualified Data.Vector                                  as V

import           Test.Sandwich

import           Data.PackStream.Ps                           (Ps(..))
import qualified Database.Bolty                               as Bolty
import qualified Database.Bolty.Mtl                           as Mtl

import           OpenTelemetry.Attributes                     (lookupAttribute, toAttribute)
import           OpenTelemetry.Metric.Core                    (InstrumentKind(..),
                                                               ObservableCallbackHandle(..))
import           OpenTelemetry.Trace.Core                     (SpanStatus(..))

import           OpenTelemetry.Instrumentation.Bolty          (BoltyInstrumentation,
                                                               BoltyInstrumentationOptions(..),
                                                               defaultBoltyInstrumentationOptions,
                                                               instErrorLogger,
                                                               instPoolEventLogger,
                                                               instQueryLogger,
                                                               newBoltyInstrumentationWith,
                                                               registerPoolMetrics,
                                                               registerPoolMetricsNamed,
                                                               registerRoutingPoolMetricsNamed,
                                                               withQuerySpan)

import           Test.Otel.MockBolt                           (mkFailure, mkLoopbackConfig,
                                                               mkRecord, mkRouteSuccess,
                                                               mkSuccess, withMockBolt)
import           Test.Otel.Recorder                           (MetricRecorder, RecordedCounter(..),
                                                               RecordedObs(..), RecordedSpan(..),
                                                               SpanRecorder, clearMeasurements,
                                                               collectObservables, drainEndedSpans,
                                                               newMetricRecorder, newSpanRecorder,
                                                               readCounters, readHistograms)


integrationSpec :: TopSpec
integrationSpec = describe "end-to-end BoltPool, RoutingPool, BoltM, and BoltMtl" $ do
  it "wires BoltPool observables, instQueryLogger, instErrorLogger, and withQuerySpan across BoltM and BoltMtl" $ liftIO $ do
    (inst, sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    let handler (0x01, _) = pure [mkSuccess H.empty]
        handler (0x6A, _) = pure [mkSuccess H.empty]
        handler (0x0F, _) = pure [mkSuccess H.empty]
        handler (0x10, fs) = case fs V.!? 0 of
          Just (PsString q) | "FAIL" `T.isPrefixOf` q ->
            pure [mkFailure "Neo.ClientError.Statement.SyntaxError" "bad syntax secret"]
          _ ->
            pure [mkSuccess (H.fromList [("fields", PsList (V.singleton (PsString "x"))), ("t_first", PsInteger 2)])]
        handler (0x3F, _) = pure
          [ mkRecord [PsInteger 99]
          , mkSuccess (H.fromList [("t_last", PsInteger 5), ("type", PsString "r"), ("db", PsString "neo4j")])
          ]
        handler _ = pure [mkSuccess H.empty]

    withMockBolt handler $ \port -> do
      vc <- mkLoopbackConfig port $ \c -> c
        { Bolty.queryLogger      = Just (instQueryLogger inst)
        , Bolty.queryErrorLogger = Just (instErrorLogger inst)
        }
      let pc = Bolty.defaultPoolConfig
            { Bolty.validationStrategy = Bolty.NeverPing
            , Bolty.poolEventLogger    = Just (instPoolEventLogger inst)
            }
      bracket (Bolty.createPool vc pc) Bolty.destroyPool $ \pool -> do
        handle <- registerPoolMetrics inst pool

        Bolty.withConnection pool $ \conn -> do
          obsInUse <- collectObservables mr
          assertPoolObservables obsInUse Nothing 1 1

          res <- Bolty.runBolt conn $
            withQuerySpan inst "RETURN 99 AS x" $
              Bolty.queryWith (Bolty.field "x" Bolty.int64) "RETURN 99 AS x" H.empty
          res `shouldBe` Right (V.singleton (99 :: Int64))

        Bolty.withConnection pool $ \conn -> do
          res <- Mtl.runBoltMtl conn $
            withQuerySpan inst "MATCH (n) RETURN n.x AS x" $
              Mtl.queryWith (Bolty.field "x" Bolty.int64) "MATCH (n) RETURN n.x AS x" H.empty
          res `shouldBe` Right (V.singleton (99 :: Int64))

        Bolty.withConnection pool $ \conn -> do
          errRes <- try @SomeException $
            Bolty.runBolt conn $
              withQuerySpan inst "FAIL SYNTAX" $
                Bolty.execute "FAIL SYNTAX" H.empty
          case errRes of
            Left _  -> pure ()
            Right _ -> expectationFailure "Expected Bolt FAILURE"

        obsIdle <- collectObservables mr
        assertPoolObservables obsIdle Nothing 0 3

        -- Unregister is idempotent (second call is a safe no-op)
        unregisterObservableCallback handle
        unregisterObservableCallback handle
        collectObservables mr >>= (`shouldBe` [])

    hists <- readHistograms mr
    length hists `shouldBe` 9
    ctrs <- readCounters mr
    map (\c -> (rcName c, rcDelta c)) ctrs `shouldBe` [("db.client.operation.errors", 1)]
    case ctrs of
      [c] -> lookupAttribute (rcAttrs c) "db.error.type"
        `shouldBe` Just (toAttribute ("Neo.ClientError.Statement.SyntaxError" :: Text))
      _ -> expectationFailure "Expected 1 error counter"

    ended <- drainEndedSpans sr
    map rsName ended `shouldBe` ["RETURN", "MATCH", "unknown"]
    map rsStatus ended `shouldBe` [Unset, Unset, Error "Neo.ClientError.Statement.SyntaxError"]

  it "registerPoolMetricsNamed isolates multiple pools on the same BoltyInstrumentation with pool.name" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    let handler _ = pure [mkSuccess H.empty]
    withMockBolt handler $ \port -> do
      vc <- mkLoopbackConfig port id
      let pc = Bolty.defaultPoolConfig { Bolty.validationStrategy = Bolty.NeverPing }
      bracket (Bolty.createPool vc pc) Bolty.destroyPool $ \poolA ->
        bracket (Bolty.createPool vc pc) Bolty.destroyPool $ \poolB ->
          bracket (registerPoolMetricsNamed inst "primary" poolA) unregisterObservableCallback $ \_ ->
            bracket (registerPoolMetricsNamed inst "analytics" poolB) unregisterObservableCallback $ \_ -> do
              Bolty.withConnection poolA $ \_ -> do
                obs <- collectObservables mr
                length obs `shouldBe` 6
                let primaryObs   = filter (\o -> lookupAttribute (roAttrs o) "pool.name" == Just (toAttribute ("primary" :: Text))) obs
                    analyticsObs = filter (\o -> lookupAttribute (roAttrs o) "pool.name" == Just (toAttribute ("analytics" :: Text))) obs
                assertPoolObservables primaryObs   (Just "primary")   1 1
                assertPoolObservables analyticsObs (Just "analytics") 0 0

  it "registerRoutingPoolMetricsNamed preserves monotonic counters across destroyRoutingPool before unregister" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    portRef <- newIORef (0 :: Int)
    let handler (0x01, _) = pure [mkSuccess H.empty]
        handler (0x6A, _) = pure [mkSuccess H.empty]
        handler (0x0F, _) = pure [mkSuccess H.empty]
        handler (0x66, _) = do
          p <- readIORef portRef
          let addr = "127.0.0.1:" <> T.pack (show p)
          pure [mkRouteSuccess 300 "neo4j" addr]
        handler _ = pure [mkSuccess H.empty]

    withMockBolt handler $ \port -> do
      writeIORef portRef (fromIntegral port)
      vc <- mkLoopbackConfig port id
      let rpc = Bolty.defaultRoutingPoolConfig
            { Bolty.poolConfig = Bolty.defaultPoolConfig
                { Bolty.validationStrategy = Bolty.NeverPing
                }
            }
      rp <- Bolty.createRoutingPool vc rpc
      handle <- registerRoutingPoolMetricsNamed inst "cluster-main" rp
      clearMeasurements mr

      Bolty.withRoutingConnection rp Bolty.ReadAccess $ \_ -> do
        obsInUse <- collectObservables mr
        assertPoolObservables obsInUse (Just "cluster-main") 1 1

      obsIdle <- collectObservables mr
      assertPoolObservables obsIdle (Just "cluster-main") 0 1
      let waitBeforeDestroy = case obsIdle of
            [_, _, oWait] -> roValue oWait
            _             -> -1

      -- Destroy RoutingPool BEFORE unregistering callbacks: routingPoolCounters now returns (0,0,0).
      -- Gauge drops to 0, but monotonic ObservableCounters MUST stay >= their prior cumulative value!
      Bolty.destroyRoutingPool rp
      obsAfterDestroy <- collectObservables mr
      assertPoolObservables obsAfterDestroy (Just "cluster-main") 0 1
      case obsAfterDestroy of
        [_, _, oWaitAfter] -> (roValue oWaitAfter >= waitBeforeDestroy) `shouldBe` True
        _                  -> expectationFailure "Expected 3 pool observable readings after destroy"

      unregisterObservableCallback handle
      collectObservables mr >>= (`shouldBe` [])

  it "records real wire PoolValidationFailed and PoolRetriesExhausted events via BoltPool" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    let handler (0x0F, _) = pure [mkFailure "Neo.TransientError.General.Unavailable" "ping fail"]
        handler _         = pure [mkSuccess H.empty]
    withMockBolt handler $ \port -> do
      vc <- mkLoopbackConfig port id
      let pc = Bolty.defaultPoolConfig
            { Bolty.validationStrategy = Bolty.AlwaysPing
            , Bolty.maxPingRetries     = 1
            , Bolty.poolEventLogger    = Just (instPoolEventLogger inst)
            }
      bracket (Bolty.createPool vc pc) Bolty.destroyPool $ \pool -> do
        r <- try @SomeException (Bolty.withConnection pool (\_ -> pure ()))
        case r of
          Left _  -> pure ()
          Right _ -> expectationFailure "Expected checkout to fail after ping retries exhausted"
    ctrs <- readCounters mr
    map rcName ctrs `shouldBe` replicate 3 "db.client.connection.events"
    map (\c -> lookupAttribute (rcAttrs c) "event") ctrs
      `shouldBe` map (Just . toAttribute @Text)
        ["validation_failed", "validation_failed", "retries_exhausted"]


mkRecordedInst
  :: BoltyInstrumentationOptions
  -> IO (BoltyInstrumentation, SpanRecorder, MetricRecorder)
mkRecordedInst opts = do
  (tp, sr) <- newSpanRecorder
  (mp, mr) <- newMetricRecorder
  inst     <- newBoltyInstrumentationWith opts tp mp
  pure (inst, sr, mr)


assertPoolObservables :: [RecordedObs] -> Maybe Text -> Int64 -> Int64 -> IO ()
assertPoolObservables obs mPoolName expectedActive expectedAcqs = do
  length obs `shouldBe` 3
  case obs of
    [oCount, oAcqs, oWait] -> do
      (roKind oCount, roName oCount, roValue oCount)
        `shouldBe` (KindAsyncGauge, "db.client.connection.count", expectedActive)
      lookupAttribute (roAttrs oCount) "db.system" `shouldBe` Just (toAttribute ("neo4j" :: Text))
      lookupAttribute (roAttrs oCount) "state" `shouldBe` Just (toAttribute ("used" :: Text))
      lookupAttribute (roAttrs oCount) "pool.name" `shouldBe` fmap toAttribute mPoolName

      (roKind oAcqs, roName oAcqs, roValue oAcqs)
        `shouldBe` (KindAsyncCounter, "db.client.connection.acquisitions", expectedAcqs)
      lookupAttribute (roAttrs oAcqs) "db.system" `shouldBe` Just (toAttribute ("neo4j" :: Text))
      lookupAttribute (roAttrs oAcqs) "pool.name" `shouldBe` fmap toAttribute mPoolName

      (roKind oWait, roName oWait) `shouldBe` (KindAsyncCounter, "db.client.connection.wait_time")
      (roValue oWait >= 0) `shouldBe` True
      lookupAttribute (roAttrs oWait) "db.system" `shouldBe` Just (toAttribute ("neo4j" :: Text))
      lookupAttribute (roAttrs oWait) "pool.name" `shouldBe` fmap toAttribute mPoolName
    _ -> expectationFailure "Expected 3 pool observable readings"
