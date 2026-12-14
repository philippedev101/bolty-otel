module Test.Otel.IntegrationSpec
  ( integrationSpec
  ) where

import           Control.Concurrent                           (forkIO, newEmptyMVar, putMVar,
                                                               takeMVar)
import           Control.Exception                            (SomeException, bracket, finally,
                                                               throwIO, try)
import           Control.Monad                                (forM, forM_, replicateM)
import           Control.Monad.IO.Class                       (liftIO)
import           Data.Int                                     (Int64)
import           Data.IORef                                   (newIORef, readIORef, writeIORef)
import qualified Data.HashMap.Strict                          as H
import           Data.Text                                    (Text)
import qualified Data.Text                                    as T
import qualified Data.Vector                                  as V
import           Data.Word                                    (Word16)
import qualified Network.Socket                               as NS

import           Test.Sandwich

import           Data.PackStream.Ps                           (Ps(..))
import qualified Database.Bolty                               as Bolty
import qualified Database.Bolty.Mtl                           as Mtl

import           OpenTelemetry.Attributes                     (lookupAttribute, toAttribute)
import           OpenTelemetry.Metric.Core                    (InstrumentKind(..), Meter(..),
                                                               MeterProvider(..),
                                                               ObservableCallbackHandle(..),
                                                               ObservableCounter(..),
                                                               ObservableGauge(..))
import           OpenTelemetry.Trace.Core                     (SpanStatus(..))

import           OpenTelemetry.Instrumentation.Bolty          (BoltyInstrumentationOptions(..),
                                                               defaultBoltyInstrumentationOptions,
                                                               instPoolEventLogger,
                                                               instrumentConfig,
                                                               instrumentPoolConfig,
                                                               newBoltyInstrumentation,
                                                               registerPoolMetrics,
                                                               registerPoolMetricsNamed,
                                                               registerRoutingPoolMetrics,
                                                               registerRoutingPoolMetricsNamed,
                                                               withQuerySpan)

import           Test.Otel.MockBolt                           (mkFailure, mkLoopbackConfig,
                                                               mkRecord, mkRouteSuccess,
                                                               mkSuccess, withMockBolt)
import           Test.Otel.Recorder                           (RecordedCounter(..),
                                                               RecordedObs(..), RecordedSpan(..),
                                                               clearMeasurements,
                                                               collectObservables, drainEndedSpans,
                                                               mkRecordedInst, newMetricRecorder,
                                                               newSpanRecorder, readCounters,
                                                               readHistograms)


integrationSpec :: TopSpec
integrationSpec = describe "end-to-end BoltPool, RoutingPool, BoltM, and BoltMtl" $ do
  it "wires BoltPool observables, instrumentConfig (query/error/notification), instrumentPoolConfig, and withQuerySpan across BoltM and BoltMtl" $ liftIO $ do
    (inst, sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    let mockNotif = PsDictionary $ H.fromList
          [ ("code",        PsString "Neo.ClientNotification.Statement.CartesianProduct")
          , ("title",       PsString "Cartesian product secret")
          , ("description", PsString "secret query detail")
          , ("severity",    PsString "WARNING")
          , ("category",    PsString "PERFORMANCE")
          ]
        handler (0x01, _) = pure [mkSuccess H.empty]
        handler (0x6A, _) = pure [mkSuccess H.empty]
        handler (0x0F, _) = pure [mkSuccess H.empty]
        handler (0x10, fs) = case fs V.!? 0 of
          Just (PsString q) | "FAIL" `T.isPrefixOf` q ->
            pure [mkFailure "Neo.ClientError.Statement.SyntaxError" "bad syntax secret"]
          _ ->
            pure [mkSuccess (H.fromList [("fields", PsList (V.singleton (PsString "x"))), ("t_first", PsInteger 2)])]
        handler (0x3F, _) = pure
          [ mkRecord [PsInteger 99]
          , mkSuccess (H.fromList
              [ ("t_last",        PsInteger 5)
              , ("type",          PsString "r")
              , ("db",            PsString "neo4j")
              , ("notifications", PsList (V.singleton mockNotif))
              ])
          ]
        handler _ = pure [mkSuccess H.empty]

    withMockBolt handler $ \port -> do
      vc <- mkLoopbackConfig port (instrumentConfig inst)
      let pc = instrumentPoolConfig inst Bolty.defaultPoolConfig
            { Bolty.validationStrategy = Bolty.NeverPing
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
    map (\c -> (rcName c, rcDelta c)) ctrs `shouldBe`
      [ ("db.client.notifications",    1)
      , ("db.client.notifications",    1)
      , ("db.client.operation.errors", 1)
      ]
    case ctrs of
      [n1, _n2, errCtr] -> do
        lookupAttribute (rcAttrs n1) "severity" `shouldBe` Just (toAttribute ("warning" :: Text))
        lookupAttribute (rcAttrs n1) "code"
          `shouldBe` Just (toAttribute ("Neo.ClientNotification.Statement.CartesianProduct" :: Text))
        lookupAttribute (rcAttrs errCtr) "db.error.type"
          `shouldBe` Just (toAttribute ("Neo.ClientError.Statement.SyntaxError" :: Text))
      _ -> expectationFailure "Expected 2 notification counters + 1 error counter"

    ended <- drainEndedSpans sr
    map rsName ended `shouldBe` ["RETURN", "MATCH", "unknown"]
    map rsStatus ended `shouldBe` [Unset, Unset, Error "Neo.ClientError.Statement.SyntaxError"]

  it "registerPoolMetricsNamed isolates multiple pools on the same BoltyInstrumentation with pool.name and omits empty names" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    let handler _ = pure [mkSuccess H.empty]
    withMockBolt handler $ \port -> do
      vc <- mkLoopbackConfig port id
      let pc = Bolty.defaultPoolConfig { Bolty.validationStrategy = Bolty.NeverPing }
      bracket (Bolty.createPool vc pc) Bolty.destroyPool $ \poolA ->
        bracket (Bolty.createPool vc pc) Bolty.destroyPool $ \poolB -> do
          bracket (registerPoolMetricsNamed inst "primary" poolA) unregisterObservableCallback $ \_ ->
            bracket (registerPoolMetricsNamed inst "analytics" poolB) unregisterObservableCallback $ \_ -> do
              Bolty.withConnection poolA $ \_ -> do
                obs <- collectObservables mr
                length obs `shouldBe` 6
                let primaryObs   = filter (\o -> lookupAttribute (roAttrs o) "pool.name" == Just (toAttribute ("primary" :: Text))) obs
                    analyticsObs = filter (\o -> lookupAttribute (roAttrs o) "pool.name" == Just (toAttribute ("analytics" :: Text))) obs
                assertPoolObservables primaryObs   (Just "primary")   1 1
                assertPoolObservables analyticsObs (Just "analytics") 0 0
          -- Empty pool name omits pool.name rather than emitting pool.name=""
          bracket (registerPoolMetricsNamed inst "" poolB) unregisterObservableCallback $ \_ -> do
            obsEmpty <- collectObservables mr
            assertPoolObservables obsEmpty Nothing 0 0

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

  it "records real wire PoolConnectFailed event against a refusing loopback port" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    withRefusingPort $ \port -> do
      vc <- mkLoopbackConfig port id
      let pc = Bolty.defaultPoolConfig
            { Bolty.validationStrategy = Bolty.NeverPing
            , Bolty.poolEventLogger    = Just (instPoolEventLogger inst)
            }
      bracket (Bolty.createPool vc pc) Bolty.destroyPool $ \pool -> do
        r <- try @SomeException (Bolty.withConnection pool (\_ -> pure ()))
        case r of
          Left _  -> pure ()
          Right _ -> expectationFailure "Expected connection refused"
    ctrs <- readCounters mr
    -- Both createPool's initial server-hint probe and withConnection's checkout
    -- hit ECONNREFUSED and fire PoolConnectFailed.
    map rcName ctrs `shouldBe` replicate 2 "db.client.connection.events"
    map (\c -> lookupAttribute (rcAttrs c) "db.system") ctrs
      `shouldBe` replicate 2 (Just (toAttribute ("neo4j" :: Text)))
    map (\c -> lookupAttribute (rcAttrs c) "event") ctrs
      `shouldBe` replicate 2 (Just (toAttribute ("connect_failed" :: Text)))

  it "registerRoutingPoolMetrics (unnamed) recovers monotonically after cluster node eviction drops raw counters" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    targetPortRef <- newIORef (0 :: Int)
    let mkHandler (0x01, _) = pure [mkSuccess H.empty]
        mkHandler (0x6A, _) = pure [mkSuccess H.empty]
        mkHandler (0x0F, _) = pure [mkSuccess H.empty]
        mkHandler (0x66, _) = do
          p <- readIORef targetPortRef
          pure [mkRouteSuccess 300 "neo4j" ("127.0.0.1:" <> T.pack (show p))]
        mkHandler _ = pure [mkSuccess H.empty]

    withMockBolt mkHandler $ \portA ->
      withMockBolt mkHandler $ \portB -> do
        writeIORef targetPortRef (fromIntegral portA)
        vc <- mkLoopbackConfig portA id
        let rpc = Bolty.defaultRoutingPoolConfig
              { Bolty.poolConfig = Bolty.defaultPoolConfig { Bolty.validationStrategy = Bolty.NeverPing }
              }
        bracket (Bolty.createRoutingPool vc rpc) Bolty.destroyRoutingPool $ \rp ->
          bracket (registerRoutingPoolMetrics inst rp) unregisterObservableCallback $ \_ -> do
            Bolty.withRoutingConnection rp Bolty.ReadAccess (\_ -> pure ())
            Bolty.withRoutingConnection rp Bolty.ReadAccess (\_ -> pure ())
            obs1 <- collectObservables mr
            assertPoolObservables obs1 Nothing 0 2

            -- Evict portA by routing exclusively to portB; raw counters drop 2 -> 1.
            writeIORef targetPortRef (fromIntegral portB)
            Bolty.invalidateRoutingTable rp
            Bolty.withRoutingConnection rp Bolty.ReadAccess (\_ -> pure ())
            rawAfterEvict <- Bolty.routingPoolCounters rp
            rawAfterEvict.pcTotalAcqs `shouldBe` 1

            obsAfterEvict <- collectObservables mr
            assertPoolObservables obsAfterEvict Nothing 0 2

            -- Next checkout on portB increments raw 1 -> 2; monotonic advances immediately 2 -> 3.
            Bolty.withRoutingConnection rp Bolty.ReadAccess (\_ -> pure ())
            rawAfterRecover <- Bolty.routingPoolCounters rp
            rawAfterRecover.pcTotalAcqs `shouldBe` 2

            obsAfterRecover <- collectObservables mr
            assertPoolObservables obsAfterRecover Nothing 0 3

  it "linearizes concurrent observable scrapes against concurrent BoltPool checkouts without double-counting" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    let handler _ = pure [mkSuccess H.empty]
    withMockBolt handler $ \port -> do
      vc <- mkLoopbackConfig port id
      let pc = Bolty.defaultPoolConfig
            { Bolty.validationStrategy = Bolty.NeverPing
            , Bolty.maxConnections     = 4
            }
      bracket (Bolty.createPool vc pc) Bolty.destroyPool $ \pool ->
        bracket (registerPoolMetrics inst pool) unregisterObservableCallback $ \_ -> do
          workerDones <- forM [1 .. 4 :: Int] $ \_ -> do
            done <- newEmptyMVar @()
            _ <- forkIO $
              forM_ [1 .. 10 :: Int] (\_ -> Bolty.withConnection pool (\_ -> pure ()))
                `finally` putMVar done ()
            pure done
          scraperDones <- forM [1 .. 8 :: Int] $ \_ -> do
            done <- newEmptyMVar @[Int64]
            _ <- forkIO $ do
              vals <- replicateM 15 $ do
                obs <- collectObservables mr
                case obs of
                  [_, oAcqs, _] -> pure (roValue oAcqs)
                  _             -> pure (-1)
              putMVar done vals
            pure done
          mapM_ takeMVar workerDones
          scrapedLists <- mapM takeMVar scraperDones
          forM_ (concat scrapedLists) $ \v -> do
            (v >= 0 && v <= 40) `shouldBe` True
          finalObs <- collectObservables mr
          assertPoolObservables finalObs Nothing 0 40

  it "rolls back earlier observable callbacks when registration fails mid-way" $ liftIO $ do
    let failOn :: Text -> MeterProvider -> MeterProvider
        failOn targetName baseMp = baseMp
          { meterProviderGetMeter = \scope -> do
              m <- meterProviderGetMeter baseMp scope
              pure m
                { meterCreateObservableCounterInt64 = \name mUnit mDesc adv initCbs -> do
                    ctr <- meterCreateObservableCounterInt64 m name mUnit mDesc adv initCbs
                    if name == targetName
                      then pure ctr
                        { observableCounterRegisterCallback = \_ ->
                            throwIO (userError ("reg fail: " <> T.unpack name))
                        }
                      else pure ctr
                }
          }
    withRefusingPort $ \port -> do
      vc <- mkLoopbackConfig port id
      let pc = Bolty.defaultPoolConfig { Bolty.validationStrategy = Bolty.NeverPing }
      bracket (Bolty.createPool vc pc) Bolty.destroyPool $ \pool -> do
        forM_ ["db.client.connection.acquisitions", "db.client.connection.wait_time"] $ \failingName -> do
          (tp, _sr) <- newSpanRecorder
          (mp, mr)  <- newMetricRecorder
          inst <- newBoltyInstrumentation tp (failOn failingName mp)
          r <- try @SomeException (registerPoolMetrics inst pool)
          case r of
            Left _  -> pure ()
            Right _ -> expectationFailure ("Expected registerPoolMetrics to throw on " <> T.unpack failingName)
          -- Every previously registered callback must have been unregistered on rollback
          collectObservables mr >>= (`shouldBe` [])

  it "silences pool observable callbacks after unregister and rollback even when the SDK's unregisterObservableCallback is a no-op" $ liftIO $ do
    let noopUnregisterMp :: Maybe Text -> MeterProvider -> MeterProvider
        noopUnregisterMp mFailName baseMp = baseMp
          { meterProviderGetMeter = \scope -> do
              m <- meterProviderGetMeter baseMp scope
              pure m
                { meterCreateObservableGaugeInt64 = \name mUnit mDesc adv initCbs -> do
                    g <- meterCreateObservableGaugeInt64 m name mUnit mDesc adv initCbs
                    pure g
                      { observableGaugeRegisterCallback = \cb -> do
                          _ <- observableGaugeRegisterCallback g cb
                          pure (ObservableCallbackHandle (pure ()))
                      }
                , meterCreateObservableCounterInt64 = \name mUnit mDesc adv initCbs -> do
                    ctr <- meterCreateObservableCounterInt64 m name mUnit mDesc adv initCbs
                    pure ctr
                      { observableCounterRegisterCallback = \cb ->
                          if Just name == mFailName
                            then throwIO (userError ("reg fail: " <> T.unpack name))
                            else do
                              _ <- observableCounterRegisterCallback ctr cb
                              pure (ObservableCallbackHandle (pure ()))
                      }
                }
          }
    withRefusingPort $ \port -> do
      vc <- mkLoopbackConfig port id
      let pc = Bolty.defaultPoolConfig { Bolty.validationStrategy = Bolty.NeverPing }
      bracket (Bolty.createPool vc pc) Bolty.destroyPool $ \pool -> do
        -- Normal unregister when underlying SDK handle is a no-op
        (tp, _sr) <- newSpanRecorder
        (mp, mr)  <- newMetricRecorder
        inst <- newBoltyInstrumentation tp (noopUnregisterMp Nothing mp)
        handle <- registerPoolMetrics inst pool
        obsBefore <- collectObservables mr
        length obsBefore `shouldBe` 3
        unregisterObservableCallback handle
        -- Even though the underlying recorder still invokes all 3 callbacks,
        -- stateRef == Nothing prevents any observation from being emitted!
        collectObservables mr >>= (`shouldBe` [])

        -- Partial-registration rollback when underlying SDK handle is a no-op
        (mpFail, mrFail) <- newMetricRecorder
        instFail <- newBoltyInstrumentation tp (noopUnregisterMp (Just "db.client.connection.wait_time") mpFail)
        r <- try @SomeException (registerPoolMetrics instFail pool)
        case r of
          Left _  -> pure ()
          Right _ -> expectationFailure "Expected partial registration to throw"
        collectObservables mrFail >>= (`shouldBe` [])

        -- Rollback preserves original registration exception even if rollback unregister throws synchronously
        let throwingRollbackMp baseMp = baseMp
              { meterProviderGetMeter = \scope -> do
                  m <- meterProviderGetMeter baseMp scope
                  pure m
                    { meterCreateObservableGaugeInt64 = \name mUnit mDesc adv initCbs -> do
                        g <- meterCreateObservableGaugeInt64 m name mUnit mDesc adv initCbs
                        pure g
                          { observableGaugeRegisterCallback = \cb -> do
                              _ <- observableGaugeRegisterCallback g cb
                              pure (ObservableCallbackHandle (throwIO (userError "rollback unreg boom")))
                          }
                    , meterCreateObservableCounterInt64 = \name mUnit mDesc adv initCbs -> do
                        ctr <- meterCreateObservableCounterInt64 m name mUnit mDesc adv initCbs
                        pure ctr
                          { observableCounterRegisterCallback = \cb ->
                              if name == "db.client.connection.wait_time"
                                then throwIO (userError "original-reg-fail")
                                else do
                                  _ <- observableCounterRegisterCallback ctr cb
                                  pure (ObservableCallbackHandle (throwIO (userError "rollback unreg boom")))
                          }
                    }
              }
        (mpRb, mrRb) <- newMetricRecorder
        instRb <- newBoltyInstrumentation tp (throwingRollbackMp mpRb)
        rRb <- try @SomeException (registerPoolMetrics instRb pool)
        case rRb of
          Left e  -> T.isInfixOf "original-reg-fail" (T.pack (show e)) `shouldBe` True
          Right _ -> expectationFailure "Expected original registration exception"
        collectObservables mrRb >>= (`shouldBe` [])


-- | Bind an ephemeral loopback TCP socket without calling 'NS.listen' so the
-- port stays reserved and immediately refuses incoming connections.
withRefusingPort :: (Word16 -> IO a) -> IO a
withRefusingPort action =
  bracket
    (do sock <- NS.socket NS.AF_INET NS.Stream NS.defaultProtocol
        NS.bind sock (NS.SockAddrInet 0 (NS.tupleToHostAddress (127, 0, 0, 1)))
        port <- fromIntegral <$> NS.socketPort sock
        pure (sock, port))
    (\(sock, _) -> NS.close sock)
    (\(_, port) -> action port)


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
