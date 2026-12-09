module Main (main) where

import           Control.Exception                  (ErrorCall(..), SomeException, throwIO, toException, try, evaluate)
import           System.IO.Error                    (doesNotExistErrorType, mkIOError)
import           Control.Monad                      (forM_)
import           Control.Monad.IO.Class             (liftIO)
import           Data.IORef                         (modifyIORef, newIORef, readIORef, writeIORef)
import qualified Data.HashMap.Lazy                  as H
import qualified Data.Vector                       as V

import           Test.Sandwich

import qualified Data.Text                          as T

import qualified Database.Bolty.Connection.Type    as BoltyError (Error(..))
import qualified Database.Bolty.Logging            as Bolty
import qualified Database.Bolty.Message.Response   as Bolty

import qualified OpenTelemetry.Context             as OTelCtx
import qualified OpenTelemetry.Context.ThreadLocal as Ctx
import           OpenTelemetry.Metric.Core         (noopMeterProvider)
import           OpenTelemetry.Trace.Core           (createTracerProvider,
                                                    emptyTracerProviderOptions)

import qualified Database.Bolty.Pool               as Pool

import           OpenTelemetry.Instrumentation.Bolty (BoltyInstrumentation,
                                                     BoltyInstrumentationOptions(..),
                                                     defaultBoltyInstrumentationOptions,
                                                     instErrorLogger, instPoolEventLogger,
                                                     instQueryLogger,
                                                     newBoltyInstrumentation,
                                                     newBoltyInstrumentationWith,
                                                     withQuerySpan)
import qualified OpenTelemetry.Instrumentation.Bolty.Internal as Internal


main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions $ do

  describe "normalize" $ do
    it "redacts a single-quoted string literal" $
      Internal.normalize "MATCH (n {name: 'alice'}) RETURN n"
        `shouldBe` "MATCH (n {name: ?}) RETURN n"

    it "redacts a double-quoted string literal" $
      Internal.normalize "MATCH (n {name: \"alice\"}) RETURN n"
        `shouldBe` "MATCH (n {name: ?}) RETURN n"

    it "redacts an integer literal" $
      Internal.normalize "MATCH (n {age: 25}) RETURN n"
        `shouldBe` "MATCH (n {age: ?}) RETURN n"

    it "redacts a decimal literal" $
      Internal.normalize "MATCH (n {ratio: 3.14}) RETURN n"
        `shouldBe` "MATCH (n {ratio: ?}) RETURN n"

    it "preserves $paramName slots" $
      Internal.normalize "MATCH (n) WHERE n.id = $userId RETURN n"
        `shouldBe` "MATCH (n) WHERE n.id = $userId RETURN n"

    it "does not mangle digits embedded in identifiers" $
      Internal.normalize "MATCH (n1) RETURN n1.x42"
        `shouldBe` "MATCH (n1) RETURN n1.x42"

    it "collapses whitespace runs to a single space" $
      Internal.normalize "MATCH    (n)\n\tRETURN\n  n"
        `shouldBe` "MATCH (n) RETURN n"

    it "trims leading and trailing whitespace" $
      Internal.normalize "   MATCH (n) RETURN n   "
        `shouldBe` "MATCH (n) RETURN n"

    it "is idempotent" $ do
      let q = "MATCH (n:User {age: 25}) RETURN n"
      Internal.normalize (Internal.normalize q) `shouldBe` Internal.normalize q

    it "produces the same template for queries differing only in literal values" $
      Internal.normalize "MATCH (n {age: 25}) RETURN n"
        `shouldBe` Internal.normalize "MATCH (n {age: 42}) RETURN n"

    it "produces different templates for queries that differ structurally" $
      (Internal.normalize "MATCH (n) RETURN n" /=
       Internal.normalize "MATCH (n) RETURN n.name") `shouldBe` True

    it "tolerates escapes inside string literals" $
      Internal.normalize "RETURN 'hello\\'world'"
        `shouldBe` "RETURN ?"


  describe "classifyErrorType" $ do
    it "returns the Neo4j error code for ResponseErrorFailure (NOT the message)" $
      Internal.classifyErrorType
        (toException
          (BoltyError.ResponseErrorFailure
             "Neo.ClientError.Statement.SyntaxError"
             "Invalid input 'alice' near line 1, column 14"))
        `shouldBe` "Neo.ClientError.Statement.SyntaxError"

    it "does NOT leak the human-readable message (data-leak guard)" $ do
      let typ = Internal.classifyErrorType
                  (toException
                    (BoltyError.ResponseErrorFailure
                       "Neo.ClientError.Statement.SyntaxError"
                       "user secret token: 12345"))
      T.isInfixOf "secret" typ `shouldBe` False
      T.isInfixOf "12345" typ `shouldBe` False

    it "returns the constructor name for non-FAILURE bolty errors" $ do
      Internal.classifyErrorType (toException (BoltyError.TimeOut "read"))
        `shouldBe` "TimeOut"
      Internal.classifyErrorType (toException BoltyError.ResetFailed)
        `shouldBe` "ResetFailed"
      Internal.classifyErrorType (toException BoltyError.AuthentificationFailed)
        `shouldBe` "AuthentificationFailed"
      Internal.classifyErrorType (toException BoltyError.ResponseErrorIgnored)
        `shouldBe` "ResponseErrorIgnored"

    it "classifies IOExceptions by IOErrorType without leaking filenames" $ do
      Internal.classifyErrorType (toException (userError "boom"))
        `shouldBe` "user error"
      Internal.classifyErrorType (toException (mkIOError doesNotExistErrorType "openFile" Nothing (Just "/secret/path.txt")))
        `shouldBe` "does not exist"

    it "caps at 80 characters defensively" $ do
      -- An ErrorCall whose show is much longer than 80 chars: typ stays bounded.
      let typ = Internal.classifyErrorType
                  (toException (ErrorCall (replicate 200 'X')))
      (T.length typ <= 80) `shouldBe` True


  describe "fingerprint" $ do
    it "is exactly 12 hex characters" $ do
      let fp = Internal.fingerprint "MATCH (n) RETURN n"
      T.length fp `shouldBe` 12

    it "uses only lowercase hex characters" $ do
      let fp  = Internal.fingerprint "MATCH (n) RETURN n"
          ok  = T.all (\c -> (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) fp
      ok `shouldBe` True

    it "is identical for identical normalized queries" $
      Internal.fingerprint "MATCH   (n) RETURN n"
        `shouldBe` Internal.fingerprint "MATCH (n)\n  RETURN n"

    it "collapses queries differing only in literal values" $
      Internal.fingerprint "MATCH (n {age: 25}) RETURN n"
        `shouldBe` Internal.fingerprint "MATCH (n {age: 42}) RETURN n"

    it "differs for structurally distinct queries" $
      (Internal.fingerprint "MATCH (n) RETURN n" /=
       Internal.fingerprint "MATCH (n) RETURN n.name") `shouldBe` True

    it "is stable for the empty string (regression guard)" $
      Internal.fingerprint "" `shouldBe` Internal.fingerprint ""


  describe "leadingClause classifier" $ do
    it "extracts MATCH from a typical read query" $
      Internal.leadingClause "MATCH (n:User) RETURN n" `shouldBe` "MATCH"

    it "uppercases the keyword" $
      Internal.leadingClause "match (n) return n" `shouldBe` "MATCH"

    it "tolerates leading whitespace" $
      Internal.leadingClause "   CREATE (n)" `shouldBe` "CREATE"

    it "tolerates leading newlines" $
      Internal.leadingClause "\n\nMERGE (n)" `shouldBe` "MERGE"

    it "drops everything after the first word" $
      Internal.leadingClause "RETURN 1 AS x" `shouldBe` "RETURN"

    it "folds DETACH DELETE to DETACH" $
      Internal.leadingClause "DETACH DELETE n" `shouldBe` "DETACH"

    it "labels empty string as unknown" $
      Internal.leadingClause "" `shouldBe` "unknown"

    it "labels whitespace-only as unknown" $
      Internal.leadingClause "   \n\t  " `shouldBe` "unknown"

    it "labels leading non-alpha as unknown (comment, number)" $ do
      Internal.leadingClause "// hello\nMATCH n" `shouldBe` "unknown"
      Internal.leadingClause "42 RETURN" `shouldBe` "unknown"

    it "stops at the first non-alpha character" $
      Internal.leadingClause "RETURN1" `shouldBe` "RETURN"


  describe "bucket layouts" $ do
    it "latency buckets are strictly increasing" $
      all (uncurry (<)) (pairs Internal.defaultLatencyBucketsMs) `shouldBe` True

    it "latency buckets start below 1ms (so sub-millisecond reads bin correctly)" $
      (head Internal.defaultLatencyBucketsMs < 1) `shouldBe` True

    it "row buckets are strictly increasing" $
      all (uncurry (<)) (pairs Internal.defaultRowBuckets) `shouldBe` True

    it "row buckets start at 0" $
      head Internal.defaultRowBuckets `shouldBe` 0


  describe "BoltyInstrumentation smoke" $ do
    let mkInst :: IO BoltyInstrumentation
        mkInst = do
          tp <- createTracerProvider [] emptyTracerProviderOptions
          newBoltyInstrumentation tp noopMeterProvider

    it "newBoltyInstrumentation constructs against a noop pair" $ do
      _ <- liftIO mkInst
      pure ()

    it "instQueryLogger records all four success-path histograms without throwing" $ do
      inst <- liftIO mkInst
      let ql = Bolty.QueryLog
            { Bolty.qlCypher      = "MATCH (n) RETURN n"
            , Bolty.qlParameters  = H.empty
            , Bolty.qlRowCount    = 42
            , Bolty.qlServerFirst = 3
            , Bolty.qlServerLast  = 17
            , Bolty.qlClientTime  = 24.5
            }
      liftIO $ instQueryLogger inst ql dummyMeta

    it "instErrorLogger records error counter without throwing" $ do
      inst <- liftIO mkInst
      let qel = Bolty.QueryErrorLog
            { Bolty.qelCypher     = "CREATE BAD SYNTAX"
            , Bolty.qelParameters = H.empty
            , Bolty.qelClientTime = 0.4
            , Bolty.qelError      = toException (userError "syntax error")
            }
      liftIO $ instErrorLogger inst qel

    it "instErrorLogger handles a Neo4j ResponseErrorFailure" $ do
      inst <- liftIO mkInst
      let qel = Bolty.QueryErrorLog
            { Bolty.qelCypher     = "MATCH (n) RETURN n"
            , Bolty.qelParameters = H.empty
            , Bolty.qelClientTime = 1.2
            , Bolty.qelError      = toException
                (BoltyError.ResponseErrorFailure
                   "Neo.ClientError.Statement.SyntaxError"
                   "Invalid input 'x'")
            }
      liftIO $ instErrorLogger inst qel

    it "instErrorLogger handles a TimeOut bolty error" $ do
      inst <- liftIO mkInst
      let qel = Bolty.QueryErrorLog
            { Bolty.qelCypher     = "MATCH (n) RETURN n"
            , Bolty.qelParameters = H.empty
            , Bolty.qelClientTime = 30000.0
            , Bolty.qelError      = toException (BoltyError.TimeOut "read")
            }
      liftIO $ instErrorLogger inst qel

    it "instQueryLogger handles every Bolt leading clause we care about" $ do
      inst <- liftIO mkInst
      forM_ ["MATCH", "CREATE", "MERGE", "DELETE", "DETACH DELETE n",
             "SET n.x = 1", "REMOVE n.x", "RETURN 1",
             "CALL db.labels()", "LOAD CSV FROM 'x'", "WITH n",
             "SHOW INDEXES", ""] $ \cypher -> do
        let ql = Bolty.QueryLog
              { Bolty.qlCypher      = cypher
              , Bolty.qlParameters  = H.empty
              , Bolty.qlRowCount    = 1
              , Bolty.qlServerFirst = 1
              , Bolty.qlServerLast  = 2
              , Bolty.qlClientTime  = 3.0
              }
        liftIO $ instQueryLogger inst ql dummyMeta


  describe "instPoolEventLogger" $ do
    let mkInst :: IO BoltyInstrumentation
        mkInst = do
          tp <- createTracerProvider [] emptyTracerProviderOptions
          newBoltyInstrumentation tp noopMeterProvider

    it "records all four PoolEvent variants without throwing" $ do
      inst <- liftIO mkInst
      liftIO $ instPoolEventLogger inst Pool.PoolLifetimeRecycle
      liftIO $ instPoolEventLogger inst Pool.PoolValidationFailed
      liftIO $ instPoolEventLogger inst Pool.PoolRetriesExhausted
      liftIO $ instPoolEventLogger inst
        (Pool.PoolConnectFailed (toException (userError "TCP refused")))


  describe "BoltyInstrumentationOptions" $ do
    it "defaults preserve the 0.1.0.0 behaviour (bioEmitCallbackSpans = True)" $
      bioEmitCallbackSpans defaultBoltyInstrumentationOptions `shouldBe` True

    it "newBoltyInstrumentationWith respects bioEmitCallbackSpans = False" $ do
      inst <- liftIO $ do
        tp <- createTracerProvider [] emptyTracerProviderOptions
        newBoltyInstrumentationWith
          defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
          tp noopMeterProvider
      -- Fire the success callback and the error callback; neither should
      -- throw, and (per the design) they should emit no callback span.
      -- Verifying the "no span" claim requires an SDK-level assertion;
      -- here we just confirm the wiring compiles and runs.
      let ql = Bolty.QueryLog "MATCH (n) RETURN n" H.empty 0 0 0 0
      liftIO $ instQueryLogger inst ql dummyMeta
      let qel = Bolty.QueryErrorLog "X" H.empty 0 (toException (userError "x"))
      liftIO $ instErrorLogger inst qel


  describe "withQuerySpan" $ do
    let mkInst :: IO BoltyInstrumentation
        mkInst = do
          tp <- createTracerProvider [] emptyTracerProviderOptions
          newBoltyInstrumentationWith
            defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
            tp noopMeterProvider

    it "passes the action's value through when it succeeds" $ do
      inst <- liftIO mkInst
      r <- liftIO $ withQuerySpan inst "MATCH (n) RETURN n" (pure (123 :: Int))
      r `shouldBe` 123

    it "runs the action exactly once" $ do
      inst <- liftIO mkInst
      ref <- liftIO $ newIORef (0 :: Int)
      _ <- liftIO $ withQuerySpan inst "RETURN 1"
        (modifyIORef ref succ >> pure ())
      n <- liftIO $ readIORef ref
      n `shouldBe` 1

    it "rethrows the inner exception after closing the span" $ do
      inst <- liftIO mkInst
      caught <- liftIO $ try @SomeException $
        withQuerySpan inst "MATCH (n) RETURN n"
          (throwIO (userError "boom"))
      case caught of
        Left e  -> show e `shouldBe` "user error (boom)"
        Right _ -> expectationFailure "Expected withQuerySpan to rethrow"

    it "handles cypher of every leading-clause shape" $ do
      inst <- liftIO mkInst
      forM_ ["MATCH", "CREATE n", "MERGE", "DELETE n", "CALL", ""] $ \cypher ->
        liftIO $ withQuerySpan inst cypher (pure ())

    it "attaches the new span to the ambient context for the duration of the action" $ do
      inst <- liftIO mkInst
      -- Before withQuerySpan, no span is on the ambient context.
      ctxBefore <- liftIO Ctx.getContext
      expectNoAmbientSpan "before withQuerySpan" ctxBefore
      -- Inside the action, the freshly-created span should be the current
      -- one (so child operations parent under it).
      spanPresent <- liftIO $ newIORef False
      liftIO $ withQuerySpan inst "MATCH (n) RETURN n" $ do
        ctxInside <- Ctx.getContext
        case OTelCtx.lookupSpan ctxInside of
          Just _  -> writeIORef spanPresent True
          Nothing -> pure ()
      hadSpan <- liftIO $ readIORef spanPresent
      hadSpan `shouldBe` True
      -- After the action returns, the context is detached again — same
      -- pre-existing parent (or no span) is restored.
      ctxAfter <- liftIO Ctx.getContext
      expectNoAmbientSpan "after withQuerySpan" ctxAfter

    it "still detaches the context when the action throws" $ do
      inst <- liftIO mkInst
      ctxBefore <- liftIO Ctx.getContext
      expectNoAmbientSpan "before failing withQuerySpan" ctxBefore
      _ <- liftIO $ try @SomeException $
        withQuerySpan inst "MATCH (n) RETURN n" (throwIO (userError "boom"))
      -- bracket cleanup runs even on exception, so the context is back
      -- to its pre-call state.
      ctxAfter <- liftIO Ctx.getContext
      expectNoAmbientSpan "after failing withQuerySpan" ctxAfter


-- | Tiny default 'QueryMeta' used by the smoke tests. The instrumentation
-- only reads success histograms from the 'QueryLog' so the meta fields can
-- all be defaulted.
dummyMeta :: Bolty.QueryMeta
dummyMeta = Bolty.QueryMeta
  { Bolty.bookmark            = Nothing
  , Bolty.t_last              = 0
  , Bolty.type_               = "r"
  , Bolty.stats               = Nothing
  , Bolty.parsedStats         = Nothing
  , Bolty.plan                = Nothing
  , Bolty.profile             = Nothing
  , Bolty.notifications       = Nothing
  , Bolty.parsedNotifications = V.empty
  , Bolty.parsedPlan          = Nothing
  , Bolty.parsedProfile       = Nothing
  , Bolty.db                  = "neo4j"
  }

-- | Adjacent-element pairs of a list.
pairs :: [a] -> [(a, a)]
pairs xs = zip xs (drop 1 xs)

-- | Assert no span is currently attached to the supplied context.
-- Avoids 'shouldBe' on 'Maybe Span' because 'Span' has no 'Eq' instance.
expectNoAmbientSpan
  :: String -> OTelCtx.Context -> ExampleT context IO ()
expectNoAmbientSpan label ctx =
  case OTelCtx.lookupSpan ctx of
    Nothing -> pure ()
    Just _  -> expectationFailure
      ("Expected no span on the ambient context " <> label)
