module Main (main) where

import           Control.Exception                            (AsyncException(..), ErrorCall(..),
                                                               Exception, SomeAsyncException(..),
                                                               SomeException, fromException, throw,
                                                               throwIO, toException, try)
import           Control.Monad                                (forM_)
import           Control.Monad.Except                         (ExceptT, runExceptT, throwError)
import           Control.Monad.IO.Class                       (liftIO)
import           Data.Char                                    (isHexDigit, isUpper)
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
import           Database.Bolty.Pool                          (PreBeginUnavailable(..))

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

import           OpenTelemetry.Instrumentation.Bolty          (BoltyInstrumentationOptions(..),
                                                               defaultBoltyInstrumentationOptions,
                                                               instErrorLogger,
                                                               instPoolEventLogger,
                                                               instQueryLogger,
                                                               newBoltyInstrumentation,
                                                               newBoltyInstrumentationWith,
                                                               withQuerySpan)
import qualified OpenTelemetry.Instrumentation.Bolty.Internal as Internal

import           Test.Otel.IntegrationSpec                    (integrationSpec)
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


type CustomAsyncCancel :: Type
newtype CustomAsyncCancel = CustomAsyncCancel Text
  deriving stock (Show)

instance Exception CustomAsyncCancel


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
  normalizeSpec
  leadingClauseSpec
  classifyErrorTypeSpec
  fingerprintAndBucketsSpec
  instrumentRegistrationSpec
  callbacksSpec
  withQuerySpanSpec
  integrationSpec


-- ---------------------------------------------------------------------------
-- 1. normalize
-- ---------------------------------------------------------------------------

normalizeSpec :: TopSpec
normalizeSpec = describe "normalize" $ do
  it "redacts single-quoted and double-quoted string literals with escapes, multiline, unclosed quotes, and regex =~" $ do
    Internal.normalize "MATCH (n {name: 'alice'}) RETURN n"
      `shouldBe` "MATCH (n {name: ?}) RETURN n"
    Internal.normalize "MATCH (n {name: \"alice\"}) RETURN n"
      `shouldBe` "MATCH (n {name: ?}) RETURN n"
    Internal.normalize "RETURN 'hello\\'world', \"a\\\\b\\\"c\""
      `shouldBe` "RETURN ?, ?"
    Internal.normalize "RETURN 'line1\nsecret line2'"
      `shouldBe` "RETURN ?"
    Internal.normalize "MATCH (n) WHERE n.email =~ '.*@secret.com' RETURN n"
      `shouldBe` "MATCH (n) WHERE n.email =~ ? RETURN n"
    Internal.normalize "MATCH (n) WHERE n.x = 'unclosed secret"
      `shouldBe` "MATCH (n) WHERE n.x = ?"
    Internal.normalize "MATCH (n) WHERE n.x = \"unclosed secret"
      `shouldBe` "MATCH (n) WHERE n.x = ?"

  it "redacts integers, decimals, scientific notation, leading-dot floats, hex, octal, and underscores" $ do
    Internal.normalize "MATCH (n {age: 25, ratio: 3.14}) RETURN n"
      `shouldBe` "MATCH (n {age: ?, ratio: ?}) RETURN n"
    Internal.normalize "RETURN 1.5e-3, 2E+10, 1e6, .5, 0xDEADBEEF, 0Xff, 0o755, 1_000_000, 0xFF_FF"
      `shouldBe` "RETURN ?, ?, ?, ?, ?, ?, ?, ?, ?"

  it "redacts unary-signed numeric literals after operators, delimiters, keywords, and .. slices" $ do
    Internal.normalize "MATCH (n {lat: -37.8, lng: +144.9}) RETURN n"
      `shouldBe` "MATCH (n {lat: ?, lng: ?}) RETURN n"
    Internal.normalize "MATCH (n) WHERE n.x = -5 AND n.y < -.5 RETURN [-1, -0xFF, -0o77, -1.5e-3]"
      `shouldBe` "MATCH (n) WHERE n.x = ? AND n.y < ? RETURN [?, ?, ?, ?]"
    Internal.normalize "RETURN -5"
      `shouldBe` "RETURN ?"
    Internal.normalize "WITH -1 AS x MATCH (n) WHERE n.a AND -2 < n.b RETURN CASE WHEN n.a THEN -1 ELSE -2 END, list[..-1], list[1..-1]"
      `shouldBe` "WITH ? AS x MATCH (n) WHERE n.a AND ? < n.b RETURN CASE WHEN n.a THEN ? ELSE ? END, list[..?], list[?..?]"
    Internal.fingerprint "MATCH (n {lat: -37.8}) RETURN n"
      `shouldBe` Internal.fingerprint "MATCH (n {lat: 37.8}) RETURN n"
    Internal.fingerprint "RETURN -5"
      `shouldBe` Internal.fingerprint "RETURN 5"

  it "preserves binary arithmetic operators without eating + or - (including keyword-named properties) and stays idempotent" $ do
    Internal.normalize "RETURN 1+x, 10-5, 10 - 5, 10 - -5, (x)-5, a-5, 1-n.y, a+1, n.in -1, n.case -2, n.return - 3"
      `shouldBe` "RETURN ?+x, ?-?, ? - ?, ? - ?, (x)-?, a-?, ?-n.y, a+?, n.in -?, n.case -?, n.return - ?"
    let expr = "RETURN 1+x, 10-5, 10 - -5, (x)-5, a-5, n.in -1"
    Internal.normalize (Internal.normalize expr) `shouldBe` Internal.normalize expr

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
    Internal.normalize "/* only comment */"
      `shouldBe` ""

  it "preserves backtick-quoted identifiers (including doubled backticks, internal spaces, and unclosed backticks), $params, and identifier digits" $ do
    Internal.normalize "MATCH (n:`My   'label' 123`) WHERE n.`a``b` = $userId RETURN n1.x42, a0x10"
      `shouldBe` "MATCH (n:`My   'label' 123`) WHERE n.`a``b` = $userId RETURN n1.x42, a0x10"
    Internal.normalize "MATCH (n:`unclosed"
      `shouldBe` "MATCH (n:`unclosed"

  it "collapses whitespace runs, trims edges, is idempotent, and distinguishes structure" $ do
    Internal.normalize "   MATCH    (n)\n\tRETURN\n  n   "
      `shouldBe` "MATCH (n) RETURN n"
    let q = "MATCH /* c */ (n:User {age: -25, code: 'secret'}) RETURN n"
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

  it "maps empty, numeric, giant, and non-allowlisted leading tokens to unknown (cardinality guard)" $ do
    Internal.leadingClause "" `shouldBe` "unknown"
    Internal.leadingClause "   \n\t  " `shouldBe` "unknown"
    Internal.leadingClause "42 RETURN" `shouldBe` "unknown"
    Internal.leadingClause "RETURN1" `shouldBe` "unknown"
    Internal.leadingClause "SECRET_USER_INPUT" `shouldBe` "unknown"
    Internal.leadingClause "MATCHING (n)" `shouldBe` "unknown"
    Internal.leadingClause (T.replicate 100000 "A") `shouldBe` "unknown"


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

  it "rejects malformed ResponseErrorFailure codes containing spaces or arbitrary user text" $ do
    Internal.classifyErrorType (toException (Bolty.ResponseErrorFailure "   " "msg"))
      `shouldBe` "ResponseErrorFailure"
    Internal.classifyErrorType (toException (Bolty.ResponseErrorFailure "Custom error for alice@example.com" "msg"))
      `shouldBe` "ResponseErrorFailure"

  it "classifies all 4 Bolty.DecodeError constructors" $ do
    Internal.classifyErrorType (toException (Bolty.TypeMismatch "Int" "Text")) `shouldBe` "DecodeError.TypeMismatch"
    Internal.classifyErrorType (toException (Bolty.MissingField "secret_col")) `shouldBe` "DecodeError.MissingField"
    Internal.classifyErrorType (toException (Bolty.IndexOutOfBounds 5 2)) `shouldBe` "DecodeError.IndexOutOfBounds"
    Internal.classifyErrorType (toException Bolty.EmptyResultSet) `shouldBe` "DecodeError.EmptyResultSet"

  it "unwraps PreBeginUnavailable and SomeAsyncException cleanly" $ do
    Internal.classifyErrorType (toException (PreBeginUnavailable (toException (Bolty.TimeOut "read"))))
      `shouldBe` "TimeOut"
    Internal.classifyErrorType
      (toException (PreBeginUnavailable (toException (mkIOError doesNotExistErrorType "connect" Nothing (Just "/secret")))))
      `shouldBe` "does not exist"
    Internal.classifyErrorType (toException ThreadKilled) `shouldBe` "ThreadKilled"
    Internal.classifyErrorType (toException UserInterrupt) `shouldBe` "UserInterrupt"
    Internal.classifyErrorType (toException StackOverflow) `shouldBe` "StackOverflow"
    Internal.classifyErrorType (toException HeapOverflow) `shouldBe` "HeapOverflow"
    let customAsync = Internal.classifyErrorType
          (toException (SomeAsyncException (CustomAsyncCancel "secret-user")))
    customAsync `shouldBe` "CustomAsyncCancel"
    T.isInfixOf "secret" customAsync `shouldBe` False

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
    let q  = "MATCH (n:User {age: 25}) RETURN n"
        fp = Internal.fingerprint q
    T.length fp `shouldBe` 12
    T.all (\c -> isHexDigit c && not (isUpper c)) fp `shouldBe` True
    fp `shouldBe` "0596555679e2"
    Internal.fingerprintNormalized (Internal.normalize q) `shouldBe` fp
    Internal.fingerprint "/* comment */ MATCH   (n:User {age: -99})\n  RETURN n" `shouldBe` fp
    (Internal.fingerprint "MATCH (n) RETURN n" /= Internal.fingerprint "MATCH (n) RETURN n.name")
      `shouldBe` True
    Internal.fingerprint "" `shouldBe` "e3b0c44298fc"
    Internal.fingerprintNormalized "" `shouldBe` "e3b0c44298fc"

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

  it "caps oversized db.statement at 4096 chars (preserving exact full fingerprint), caps param_keys, and clamps extreme durations" $ liftIO $ do
    (inst, sr, _mr) <- mkRecordedInst defaultBoltyInstrumentationOptions
    let bigCypher = "MATCH (n) WHERE n.x = '" <> T.replicate 50 "'a' AND n.y = " <> T.replicate 6000 "a"
        bigParams = H.fromList
          [ (T.pack ("k" <> show i) <> T.replicate 140 "z", PsInteger 1)
          | i <- [1 .. 80 :: Int]
          ]
        qlBig = Bolty.QueryLog bigCypher bigParams 1 0 0 (0 / 0) -- NaN duration
    instQueryLogger inst qlBig (dummyMetaWithDb "")
    instQueryLogger inst (Bolty.QueryLog "RETURN 1" H.empty 0 0 0 (-5.0)) (dummyMetaWithDb "")
    instQueryLogger inst (Bolty.QueryLog "RETURN 1" H.empty 0 0 0 (1 / 0)) (dummyMetaWithDb "")
    instQueryLogger inst (Bolty.QueryLog "RETURN 1" H.empty 0 0 0 1e20) (dummyMetaWithDb "")

    ended <- drainEndedSpans sr
    case ended of
      [sBig, sNeg, sInf, sHuge] -> do
        lookupAttribute (rsAttributes sBig) "db.namespace" `shouldBe` Nothing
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
      _ -> expectationFailure "Expected 4 spans"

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
    let throwingMp :: SomeException -> MeterProvider
        throwingMp exc = noopMeterProvider
          { meterProviderGetMeter = \scope -> pure (noopMeter scope)
              { meterCreateHistogram = \_ _ _ _ ->
                  pure Histogram { histogramRecord = \_ _ -> throwIO exc, histogramEnabled = pure True }
              , meterCreateCounterInt64 = \_ _ _ _ ->
                  pure Counter { counterAdd = \_ _ -> throwIO exc, counterEnabled = pure True }
              }
          }
    instSync <- newBoltyInstrumentation tp (throwingMp (toException (userError "broken exporter")))
    instQueryLogger instSync (Bolty.QueryLog "RETURN 1" H.empty 1 0 0 1.0) dummyMeta
    instErrorLogger instSync (Bolty.QueryErrorLog "RETURN 1" H.empty 1.0 (toException (Bolty.TimeOut "x")))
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

    instAsync <- newBoltyInstrumentation tp (throwingMp (toException ThreadKilled))
    rQ <- try @AsyncException $
      instQueryLogger instAsync (Bolty.QueryLog "RETURN 1" H.empty 1 0 0 1.0) dummyMeta
    rQ `shouldBe` Left ThreadKilled
    rE <- try @AsyncException $
      instErrorLogger instAsync (Bolty.QueryErrorLog "RETURN 1" H.empty 1.0 (toException (Bolty.TimeOut "x")))
    rE `shouldBe` Left ThreadKilled
    rP <- try @AsyncException $
      instPoolEventLogger instAsync Bolty.PoolValidationFailed
    rP `shouldBe` Left ThreadKilled

  it "instErrorLogger swallows synchronous ExceptionHandler errors (still recording metrics) and propagates async" $ liftIO $ do
    let optsSync = emptyTracerProviderOptions
          { tracerProviderOptionsExceptionHandlers = [\ _ -> error "broken exception handler"]
          }
        optsAsync = emptyTracerProviderOptions
          { tracerProviderOptionsExceptionHandlers = [\ _ -> throw ThreadKilled]
          }
    (tpSync, _srSync) <- newSpanRecorderWith optsSync
    (mpSync, mrSync)  <- newMetricRecorder
    instSync <- newBoltyInstrumentation tpSync mpSync
    instErrorLogger instSync (Bolty.QueryErrorLog "CREATE (n)" H.empty 2.5 (toException (Bolty.TimeOut "x")))
    readHistograms mrSync >>= (\hs -> length hs `shouldBe` 1)
    readCounters mrSync   >>= (\cs -> length cs `shouldBe` 1)

    (tpAsync, _srAsync) <- newSpanRecorderWith optsAsync
    instAsync <- newBoltyInstrumentation tpAsync noopMeterProvider
    rAsync <- try @AsyncException $
      instErrorLogger instAsync (Bolty.QueryErrorLog "CREATE (n)" H.empty 1.0 (toException (Bolty.TimeOut "x")))
    rAsync `shouldBe` Left ThreadKilled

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

  it "does not lose results or mask Bolt errors when SpanProcessor.onEnd or ExceptionHandler throws synchronously (still propagates async)" $ liftIO $ do
    let badProc exc = SpanProcessor
          { spanProcessorOnStart    = \_ _ -> pure ()
          , spanProcessorOnEnd      = \_ -> throwIO exc
          , spanProcessorShutdown   = pure ShutdownSuccess
          , spanProcessorForceFlush = pure FlushSuccess
          }
        optsSyncHandler = emptyTracerProviderOptions
          { tracerProviderOptionsExceptionHandlers = [\ _ -> error "broken exception handler"]
          }
        optsAsyncHandler = emptyTracerProviderOptions
          { tracerProviderOptionsExceptionHandlers = [\ _ -> throw ThreadKilled]
          }
    tpSync <- createTracerProvider [badProc (toException (userError "exporter dead"))] optsSyncHandler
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


-- ---------------------------------------------------------------------------
-- Helpers
-- ---------------------------------------------------------------------------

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


pairs :: [a] -> [(a, a)]
pairs xs = zip xs (drop 1 xs)


expectNoAmbientSpan :: String -> OTelCtx.Context -> IO ()
expectNoAmbientSpan label ctx =
  case OTelCtx.lookupSpan ctx of
    Nothing -> pure ()
    Just _  -> expectationFailure ("Expected no span on the ambient context " <> label)
