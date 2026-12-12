module Main (main) where

import           Control.Exception                            (ErrorCall(..), Exception,
                                                               SomeException, bracket, throwIO,
                                                               toException, try)
import           Control.Monad                                (forM_)
import           Control.Monad.Except                         (ExceptT, runExceptT, throwError)
import           Control.Monad.IO.Class                       (liftIO)
import           Data.Int                                     (Int64)
import           Data.IORef                                   (modifyIORef', newIORef, readIORef,
                                                               writeIORef)
import qualified Data.HashMap.Lazy                            as H
import           Data.Kind                                    (Type)
import qualified Data.List                                    as L
import           Data.Text                                    (Text)
import qualified Data.Text                                    as T
import qualified Data.Vector                                  as V
import           System.IO.Error                              (doesNotExistErrorType, mkIOError)

import           Test.Sandwich

import           Data.PackStream.Ps                           (Ps(..))
import qualified Database.Bolty                               as Bolty
import qualified Database.Bolty.Connection.Type               as BoltyCT
import qualified Database.Bolty.Mtl                           as Mtl
import           Database.Bolty.Pool                          (PreBeginUnavailable(..))

import           OpenTelemetry.Attributes                     (Attributes, getAttributeMap,
                                                               lookupAttribute, toAttribute)
import qualified OpenTelemetry.Context                        as OTelCtx
import qualified OpenTelemetry.Context.ThreadLocal            as Ctx
import           OpenTelemetry.Metric.Core                    (AdvisoryParameters(..),
                                                               InstrumentKind(..),
                                                               ObservableCallbackHandle(..),
                                                               validateInstrumentName,
                                                               validateInstrumentUnit)
import           OpenTelemetry.Trace.Core                     (InstrumentationLibrary(..),
                                                               SpanContext(..), SpanKind(..),
                                                               SpanStatus(..))

import           OpenTelemetry.Instrumentation.Bolty          (BoltyInstrumentation,
                                                               BoltyInstrumentationOptions(..),
                                                               defaultBoltyInstrumentationOptions,
                                                               instErrorLogger,
                                                               instPoolEventLogger,
                                                               instQueryLogger,
                                                               newBoltyInstrumentation,
                                                               newBoltyInstrumentationWith,
                                                               registerPoolMetrics,
                                                               registerRoutingPoolMetrics,
                                                               withQuerySpan)
import qualified OpenTelemetry.Instrumentation.Bolty.Internal as Internal

import           Test.Otel.MockBolt                           (mkFailure, mkLoopbackConfig,
                                                               mkRecord, mkRouteSuccess,
                                                               mkSuccess, withMockBolt)
import           Test.Otel.Recorder                           (MetricRecorder, RecordedCounter(..),
                                                               RecordedHist(..),
                                                               RecordedInstrument(..),
                                                               RecordedObs(..), RecordedSpan(..),
                                                               SpanRecorder, clearMeasurements,
                                                               collectObservables, drainEndedSpans,
                                                               drainStartedSpans,
                                                               newMetricRecorder, newSpanRecorder,
                                                               readCounters, readHistograms,
                                                               readInstruments)


type CustomAppError :: Type
newtype CustomAppError = CustomAppError Text
  deriving stock (Show)

instance Exception CustomAppError


main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions $ do
  normalizeSpec
  leadingClauseSpec
  classifyErrorTypeSpec
  fingerprintAndBucketsSpec
  instrumentRegistrationSpec
  callbacksSpec
  withQuerySpanSpec
  endToEndPoolAndRoutingSpec


-- ---------------------------------------------------------------------------
-- 1. normalize
-- ---------------------------------------------------------------------------

normalizeSpec :: TopSpec
normalizeSpec = describe "normalize" $ do
  it "redacts single-quoted and double-quoted string literals with escapes" $ do
    Internal.normalize "MATCH (n {name: 'alice'}) RETURN n"
      `shouldBe` "MATCH (n {name: ?}) RETURN n"
    Internal.normalize "MATCH (n {name: \"alice\"}) RETURN n"
      `shouldBe` "MATCH (n {name: ?}) RETURN n"
    Internal.normalize "RETURN 'hello\\'world', \"a\\\\b\\\"c\""
      `shouldBe` "RETURN ?, ?"

  it "redacts integers, decimals, scientific notation, leading-dot floats, hex, octal, and underscores" $ do
    Internal.normalize "MATCH (n {age: 25, ratio: 3.14}) RETURN n"
      `shouldBe` "MATCH (n {age: ?, ratio: ?}) RETURN n"
    Internal.normalize "RETURN 1.5e-3, 2E+10, 1e6, .5, 0xDEADBEEF, 0Xff, 0o755, 1_000_000, 0xFF_FF"
      `shouldBe` "RETURN ?, ?, ?, ?, ?, ?, ?, ?, ?"

  it "preserves binary arithmetic operators without eating + or -" $ do
    Internal.normalize "RETURN 1+x, 10-5, 1-n.y, a+1"
      `shouldBe` "RETURN ?+x, ?-?, ?-n.y, a+?"

  it "preserves Cypher path range operators (*1..5, *..5, *1..)" $ do
    Internal.normalize "MATCH (a)-[*1..5]->(b) RETURN a"
      `shouldBe` "MATCH (a)-[*?..?]->(b) RETURN a"
    Internal.normalize "MATCH (a)-[*..5]->(b) RETURN a"
      `shouldBe` "MATCH (a)-[*..?]->(b) RETURN a"
    Internal.normalize "MATCH (a)-[*1..]->(b) RETURN a"
      `shouldBe` "MATCH (a)-[*?..]->(b) RETURN a"

  it "strips // line comments and /* ... */ block comments without leaking comment text or breaking quoting" $ do
    Internal.normalize "// don't leak secret\nMATCH (n) RETURN n"
      `shouldBe` "MATCH (n) RETURN n"
    Internal.normalize "MATCH (n) // trailing secret"
      `shouldBe` "MATCH (n)"
    Internal.normalize "MATCH /* secret 'quoted' 123 */ (n) RETURN n"
      `shouldBe` "MATCH (n) RETURN n"
    Internal.normalize "MATCH (n) /* unclosed secret"
      `shouldBe` "MATCH (n)"

  it "preserves backtick-quoted identifiers (including doubled backticks), $params, and digits in identifiers" $ do
    Internal.normalize "MATCH (n:`My 'label' 123`) WHERE n.`a``b` = $userId RETURN n1.x42, a0x10"
      `shouldBe` "MATCH (n:`My 'label' 123`) WHERE n.`a``b` = $userId RETURN n1.x42, a0x10"

  it "collapses whitespace runs, trims edges, is idempotent, and distinguishes structure" $ do
    Internal.normalize "   MATCH    (n)\n\tRETURN\n  n   "
      `shouldBe` "MATCH (n) RETURN n"
    let q = "MATCH /* c */ (n:User {age: 25, code: 'secret'}) RETURN n"
    Internal.normalize (Internal.normalize q) `shouldBe` Internal.normalize q
    Internal.normalize "MATCH (n {age: 25}) RETURN n"
      `shouldBe` Internal.normalize "MATCH (n {age: 42}) RETURN n"
    (Internal.normalize "MATCH (n) RETURN n" /= Internal.normalize "MATCH (n) RETURN n.name")
      `shouldBe` True


-- ---------------------------------------------------------------------------
-- 2. leadingClause
-- ---------------------------------------------------------------------------

leadingClauseSpec :: TopSpec
leadingClauseSpec = describe "leadingClause" $ do
  it "extracts and uppercases known Cypher clauses and Bolt transaction commands" $ do
    Internal.leadingClause "MATCH (n:User) RETURN n" `shouldBe` "MATCH"
    Internal.leadingClause "match (n) return n" `shouldBe` "MATCH"
    Internal.leadingClause "   CREATE (n)" `shouldBe` "CREATE"
    Internal.leadingClause "\n\nMERGE (n)" `shouldBe` "MERGE"
    Internal.leadingClause "DETACH DELETE n" `shouldBe` "DETACH"
    Internal.leadingClause "OPTIONAL MATCH (n) RETURN n" `shouldBe` "OPTIONAL"
    Internal.leadingClause "EXPLAIN MATCH (n) RETURN n" `shouldBe` "EXPLAIN"
    Internal.leadingClause "PROFILE MATCH (n) RETURN n" `shouldBe` "PROFILE"
    Internal.leadingClause "BEGIN" `shouldBe` "BEGIN"
    Internal.leadingClause "COMMIT" `shouldBe` "COMMIT"
    Internal.leadingClause "ROLLBACK" `shouldBe` "ROLLBACK"

  it "skips leading line and block comments before extracting the clause" $ do
    Internal.leadingClause "// hello\nMATCH (n) RETURN n" `shouldBe` "MATCH"
    Internal.leadingClause "/* block */ // line\n  CREATE (n)" `shouldBe` "CREATE"
    Internal.leadingClause "/* unclosed comment" `shouldBe` "unknown"

  it "maps empty, numeric, and non-allowlisted leading tokens to unknown (cardinality guard)" $ do
    Internal.leadingClause "" `shouldBe` "unknown"
    Internal.leadingClause "   \n\t  " `shouldBe` "unknown"
    Internal.leadingClause "42 RETURN" `shouldBe` "unknown"
    Internal.leadingClause "RETURN1" `shouldBe` "unknown"
    Internal.leadingClause "SECRET_USER_INPUT" `shouldBe` "unknown"
    Internal.leadingClause "MATCHING (n)" `shouldBe` "unknown"


-- ---------------------------------------------------------------------------
-- 3. classifyErrorType
-- ---------------------------------------------------------------------------

classifyErrorTypeSpec :: TopSpec
classifyErrorTypeSpec = describe "classifyErrorType" $ do
  it "classifies all 11 Bolty.Error constructors without leaking payloads" $ do
    Internal.classifyErrorType (toException (Bolty.TimeOut "secret-host")) `shouldBe` "TimeOut"
    Internal.classifyErrorType (toException Bolty.AuthentificationFailed) `shouldBe` "AuthentificationFailed"
    Internal.classifyErrorType (toException (Bolty.UnsupportedServerVersion 4)) `shouldBe` "UnsupportedServerVersion"
    Internal.classifyErrorType (toException Bolty.ResetFailed) `shouldBe` "ResetFailed"
    Internal.classifyErrorType (toException (Bolty.CannotReadResponse "raw bytes")) `shouldBe` "CannotReadResponse"
    Internal.classifyErrorType (toException Bolty.ResponseErrorRecords) `shouldBe` "ResponseErrorRecords"
    Internal.classifyErrorType (toException (Bolty.WrongMessageFormat "secret")) `shouldBe` "WrongMessageFormat"
    Internal.classifyErrorType (toException Bolty.ResponseErrorIgnored) `shouldBe` "ResponseErrorIgnored"
    Internal.classifyErrorType
      (toException (Bolty.ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" "secret token 12345"))
      `shouldBe` "Neo.ClientError.Statement.SyntaxError"
    Internal.classifyErrorType
      (toException (Bolty.ResponseErrorFailure "" "secret message"))
      `shouldBe` "ResponseErrorFailure"
    Internal.classifyErrorType (toException (Bolty.InvalidState BoltyCT.Ready "detail")) `shouldBe` "InvalidState"
    Internal.classifyErrorType (toException (Bolty.RoutingTableError "secret router")) `shouldBe` "RoutingTableError"

  it "classifies all 4 Bolty.DecodeError constructors" $ do
    Internal.classifyErrorType (toException (Bolty.TypeMismatch "Int" "Text")) `shouldBe` "DecodeError.TypeMismatch"
    Internal.classifyErrorType (toException (Bolty.MissingField "secret_col")) `shouldBe` "DecodeError.MissingField"
    Internal.classifyErrorType (toException (Bolty.IndexOutOfBounds 5 2)) `shouldBe` "DecodeError.IndexOutOfBounds"
    Internal.classifyErrorType (toException Bolty.EmptyResultSet) `shouldBe` "DecodeError.EmptyResultSet"

  it "recursively unwraps PreBeginUnavailable" $ do
    Internal.classifyErrorType (toException (PreBeginUnavailable (toException (Bolty.TimeOut "read"))))
      `shouldBe` "TimeOut"
    Internal.classifyErrorType
      (toException (PreBeginUnavailable (toException (mkIOError doesNotExistErrorType "connect" Nothing (Just "/secret")))))
      `shouldBe` "does not exist"

  it "classifies IOExceptions by IOErrorType without leaking paths" $ do
    Internal.classifyErrorType (toException (userError "secret")) `shouldBe` "user error"
    Internal.classifyErrorType
      (toException (mkIOError doesNotExistErrorType "openFile" Nothing (Just "/secret/path.txt")))
      `shouldBe` "does not exist"

  it "classifies arbitrary exceptions by TypeRep without leaking payload text" $ do
    let ecTyp = Internal.classifyErrorType (toException (ErrorCall "alice@example.com secret token"))
    ecTyp `shouldBe` "ErrorCall"
    T.isInfixOf "alice" ecTyp `shouldBe` False
    T.isInfixOf "secret" ecTyp `shouldBe` False

    let customTyp = Internal.classifyErrorType (toException (CustomAppError "super-secret-password"))
    customTyp `shouldBe` "CustomAppError"
    T.isInfixOf "super-secret" customTyp `shouldBe` False

  it "caps overlong Neo4j codes at 80 characters" $ do
    let longCode = T.replicate 120 "A"
        typ = Internal.classifyErrorType (toException (Bolty.ResponseErrorFailure longCode "msg"))
    T.length typ `shouldBe` 80


-- ---------------------------------------------------------------------------
-- 4. fingerprint & buckets
-- ---------------------------------------------------------------------------

fingerprintAndBucketsSpec :: TopSpec
fingerprintAndBucketsSpec = describe "fingerprint and bucket layouts" $ do
  it "produces a 12-char lowercase hex SHA-256 fingerprint invariant to literals, whitespace, and comments" $ do
    let fp = Internal.fingerprint "MATCH (n {age: 25}) RETURN n"
    T.length fp `shouldBe` 12
    T.all (\c -> (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) fp `shouldBe` True
    Internal.fingerprint "/* comment */ MATCH   (n {age: 99})\n  RETURN n" `shouldBe` fp
    (Internal.fingerprint "MATCH (n) RETURN n" /= Internal.fingerprint "MATCH (n) RETURN n.name")
      `shouldBe` True
    Internal.fingerprint "" `shouldBe` Internal.fingerprint ""

  it "latency buckets have 12 strictly increasing boundaries starting below 1ms" $ do
    length Internal.defaultLatencyBucketsMs `shouldBe` 12
    all (uncurry (<)) (pairs Internal.defaultLatencyBucketsMs) `shouldBe` True
    case Internal.defaultLatencyBucketsMs of
      (b0 : _) -> (b0 < 1) `shouldBe` True
      []       -> expectationFailure "defaultLatencyBucketsMs must be non-empty"

  it "row buckets are strictly increasing starting at 0" $ do
    all (uncurry (<)) (pairs Internal.defaultRowBuckets) `shouldBe` True
    case Internal.defaultRowBuckets of
      (b0 : _) -> b0 `shouldBe` 0
      []       -> expectationFailure "defaultRowBuckets must be non-empty"


-- ---------------------------------------------------------------------------
-- 5. Instrument registration & OTel spec validation
-- ---------------------------------------------------------------------------

instrumentRegistrationSpec :: TopSpec
instrumentRegistrationSpec = describe "instrument registration" $ do
  it "registers all 9 instruments with valid OTel names, units (<= 63 chars), descriptions, scope, and bucket advisories" $ liftIO $ do
    (tp, _sr) <- newSpanRecorder
    (mp, mr)  <- newMetricRecorder
    _ <- newBoltyInstrumentation tp mp

    insts <- readInstruments mr
    length insts `shouldBe` 9

    -- Every instrument name and unit must pass hs-opentelemetry-api's SDK validators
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
  it "instQueryLogger records all 4 histograms and a Client span with initial attributes, sorted param keys (no values), db.namespace, no code.* attrs, and ambient parenting" $ liftIO $ do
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

    -- Run inside an outer span to verify ambient parent propagation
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
    -- First started is outer RETURN, second is inner MATCH callback span;
    -- First ended is inner MATCH, second ended is outer RETURN.
    length started `shouldBe` 2
    length ended   `shouldBe` 2

    case (started, ended) of
      ([outerStart, innerStart], [innerEnd, outerEnd]) -> do
        -- Initial attributes MUST already be visible at onStart (for samplers)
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

        -- Must NOT contain library-internal code.* attributes
        expectNoCodeAttributes (rsAttributes innerEnd)

        -- Parameter values and inline literals must NEVER appear in any attribute
        let renderedAttrs = T.pack (show (getAttributeMap (rsAttributes innerEnd)))
        T.isInfixOf "secret-zeta-value" renderedAttrs `shouldBe` False
        T.isInfixOf "secret-alpha-value" renderedAttrs `shouldBe` False
        T.isInfixOf "alice@example.com" renderedAttrs `shouldBe` False
      _ -> expectationFailure "Expected exactly 2 spans"

  it "instQueryLogger omits db.namespace when meta.db is empty and omits db.neo4j.param_keys when params are empty" $ liftIO $ do
    (inst, sr, _mr) <- mkRecordedInst defaultBoltyInstrumentationOptions
    let ql = Bolty.QueryLog "RETURN 1" H.empty 1 0 0 1.0
    instQueryLogger inst ql (dummyMetaWithDb "")
    ended <- drainEndedSpans sr
    case ended of
      [sp] -> do
        lookupAttribute (rsAttributes sp) "db.namespace" `shouldBe` Nothing
        lookupAttribute (rsAttributes sp) "db.neo4j.param_keys" `shouldBe` Nothing
      _ -> expectationFailure "Expected 1 span"

  it "instErrorLogger records duration + error counter and emits an Error Client span without leaking error messages or param values" $ liftIO $ do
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


-- ---------------------------------------------------------------------------
-- 7. withQuerySpan (real spans, exceptions, aborts, polymorphism)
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


-- ---------------------------------------------------------------------------
-- 8. End-to-end BoltPool, RoutingPool, BoltM, and BoltMtl integration
-- ---------------------------------------------------------------------------

endToEndPoolAndRoutingSpec :: TopSpec
endToEndPoolAndRoutingSpec = describe "end-to-end BoltPool, RoutingPool, BoltM, and BoltMtl" $ do
  it "wires BoltPool observables (registerPoolMetrics), instQueryLogger, instErrorLogger, and withQuerySpan across BoltM and BoltMtl" $ liftIO $ do
    (inst, sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    let handler (0x01, _) = pure [mkSuccess H.empty] -- HELLO
        handler (0x6A, _) = pure [mkSuccess H.empty] -- LOGON
        handler (0x0F, _) = pure [mkSuccess H.empty] -- RESET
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

        -- 1. BoltM (effectful) + withQuerySpan + live pool observables mid-checkout
        Bolty.withConnection pool $ \conn -> do
          obsInUse <- collectObservables mr
          assertPoolObservables obsInUse 1 1

          res <- Bolty.runBolt conn $
            withQuerySpan inst "RETURN 99 AS x" $
              Bolty.queryWith (Bolty.field "x" Bolty.int64) "RETURN 99 AS x" H.empty
          res `shouldBe` Right (V.singleton (99 :: Int64))

        -- 2. BoltMtl (mtl) + withQuerySpan
        Bolty.withConnection pool $ \conn -> do
          res <- Mtl.runBoltMtl conn $
            withQuerySpan inst "MATCH (n) RETURN n.x AS x" $
              Mtl.queryWith (Bolty.field "x" Bolty.int64) "MATCH (n) RETURN n.x AS x" H.empty
          res `shouldBe` Right (V.singleton (99 :: Int64))

        -- 3. Wire error path fires instErrorLogger
        Bolty.withConnection pool $ \conn -> do
          errRes <- try @SomeException $
            Bolty.runBolt conn $
              withQuerySpan inst "FAIL SYNTAX" $
                Bolty.execute "FAIL SYNTAX" H.empty
          case errRes of
            Left _  -> pure ()
            Right _ -> expectationFailure "Expected Bolt FAILURE"

        -- 4. After checkouts return, active connections drop to 0 and acquisitions == 3
        obsIdle <- collectObservables mr
        assertPoolObservables obsIdle 0 3

        -- 5. Unregistering removes all three callbacks
        unregisterObservableCallback handle
        collectObservables mr >>= (`shouldBe` [])

    -- Verify 2 success queries (4 hists each) + 1 error query (1 duration hist + 1 error ctr)
    hists <- readHistograms mr
    length hists `shouldBe` 9
    ctrs <- readCounters mr
    map (\c -> (rcName c, rcDelta c)) ctrs `shouldBe` [("db.client.operation.errors", 1)]
    case ctrs of
      [c] -> lookupAttribute (rcAttrs c) "db.error.type"
        `shouldBe` Just (toAttribute ("Neo.ClientError.Statement.SyntaxError" :: Text))
      _ -> expectationFailure "Expected 1 error counter"

    -- Verify 3 real-timing spans from withQuerySpan (RETURN, MATCH, unknown/FAIL)
    ended <- drainEndedSpans sr
    map rsName ended `shouldBe` ["RETURN", "MATCH", "unknown"]
    map rsStatus ended `shouldBe` [Unset, Unset, Error "Neo.ClientError.Statement.SyntaxError"]

  it "wires RoutingPool observables via registerRoutingPoolMetrics and unregisters cleanly" $ liftIO $ do
    (inst, _sr, mr) <- mkRecordedInst defaultBoltyInstrumentationOptions { bioEmitCallbackSpans = False }
    portRef <- newIORef (0 :: Int)
    let handler (0x01, _) = pure [mkSuccess H.empty] -- HELLO
        handler (0x6A, _) = pure [mkSuccess H.empty] -- LOGON
        handler (0x0F, _) = pure [mkSuccess H.empty] -- RESET
        handler (0x66, _) = do                        -- ROUTE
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
      bracket (Bolty.createRoutingPool vc rpc) Bolty.destroyRoutingPool $ \rp -> do
        handle <- registerRoutingPoolMetrics inst rp
        clearMeasurements mr

        Bolty.withRoutingConnection rp Bolty.ReadAccess $ \_ -> do
          obsInUse <- collectObservables mr
          assertPoolObservables obsInUse 1 1

        obsIdle <- collectObservables mr
        assertPoolObservables obsIdle 0 1

        unregisterObservableCallback handle
        collectObservables mr >>= (`shouldBe` [])


-- ---------------------------------------------------------------------------
-- Helpers
-- ---------------------------------------------------------------------------

mkRecordedInst
  :: BoltyInstrumentationOptions
  -> IO (BoltyInstrumentation, SpanRecorder, MetricRecorder)
mkRecordedInst opts = do
  (tp, sr) <- newSpanRecorder
  (mp, mr) <- newMetricRecorder
  inst     <- newBoltyInstrumentationWith opts tp mp
  pure (inst, sr, mr)


assertPoolObservables :: [RecordedObs] -> Int64 -> Int64 -> IO ()
assertPoolObservables obs expectedActive expectedAcqs = do
  length obs `shouldBe` 3
  case obs of
    [oCount, oAcqs, oWait] -> do
      (roKind oCount, roName oCount, roValue oCount)
        `shouldBe` (KindAsyncGauge, "db.client.connection.count", expectedActive)
      lookupAttribute (roAttrs oCount) "db.system" `shouldBe` Just (toAttribute ("neo4j" :: Text))
      lookupAttribute (roAttrs oCount) "state" `shouldBe` Just (toAttribute ("used" :: Text))

      (roKind oAcqs, roName oAcqs, roValue oAcqs)
        `shouldBe` (KindAsyncCounter, "db.client.connection.acquisitions", expectedAcqs)
      lookupAttribute (roAttrs oAcqs) "db.system" `shouldBe` Just (toAttribute ("neo4j" :: Text))

      (roKind oWait, roName oWait) `shouldBe` (KindAsyncCounter, "db.client.connection.wait_time")
      (roValue oWait >= 0) `shouldBe` True
      lookupAttribute (roAttrs oWait) "db.system" `shouldBe` Just (toAttribute ("neo4j" :: Text))
    _ -> expectationFailure "Expected 3 pool observable readings"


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


pairs :: [a] -> [(a, a)]
pairs xs = zip xs (drop 1 xs)


expectNoAmbientSpan :: String -> OTelCtx.Context -> IO ()
expectNoAmbientSpan label ctx =
  case OTelCtx.lookupSpan ctx of
    Nothing -> pure ()
    Just _  -> expectationFailure ("Expected no span on the ambient context " <> label)
