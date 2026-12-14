module Test.Otel.InternalSpec
  ( internalSpec
  ) where

import           Control.Exception                            (AsyncException(..), ErrorCall(..),
                                                               Exception, SomeAsyncException(..),
                                                               toException)
import           Control.Monad                                (forM_)
import           Data.Char                                    (isHexDigit, isUpper)
import           Data.Kind                                    (Type)
import qualified Data.PackStream                              as PS
import           Data.Text                                    (Text)
import qualified Data.Text                                    as T
import           System.IO.Error                              (doesNotExistErrorType, mkIOError)

import           Test.Sandwich

import qualified Database.Bolty                               as Bolty
import           Database.Bolty.Pool                          (PreBeginUnavailable(..))

import qualified OpenTelemetry.Instrumentation.Bolty.Internal as Internal


type CustomAppError :: Type
newtype CustomAppError = CustomAppError Text
  deriving stock (Show)

instance Exception CustomAppError


type CustomAsyncCancel :: Type
newtype CustomAsyncCancel = CustomAsyncCancel Text
  deriving stock (Show)

instance Exception CustomAsyncCancel


internalSpec :: TopSpec
internalSpec = do
  normalizeSpec
  leadingClauseSpec
  classifyErrorTypeSpec
  fingerprintAndBucketsSpec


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

  it "preserves backtick-quoted identifiers (including doubled backticks, internal spaces, and unclosed backticks), $params, and identifier digits, while redacting digits after a closing backtick" $ do
    Internal.normalize "MATCH (n:`My   'label' 123`) WHERE n.`a``b` = $userId RETURN n1.x42, a0x10"
      `shouldBe` "MATCH (n:`My   'label' 123`) WHERE n.`a``b` = $userId RETURN n1.x42, a0x10"
    Internal.normalize "MATCH (n:`unclosed"
      `shouldBe` "MATCH (n:`unclosed"
    Internal.normalize "RETURN `col`12345"
      `shouldBe` "RETURN `col`?"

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
    Internal.leadingClause "INSERT (n:User)" `shouldBe` "INSERT"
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
-- 3. classifyErrorType and notifications
-- ---------------------------------------------------------------------------

classifyErrorTypeSpec :: TopSpec
classifyErrorTypeSpec = describe "classifyErrorType and notifications" $ do
  it "classifies all 11 Bolty.Error constructors without leaking payloads" $ do
    Internal.classifyErrorType (toException (Bolty.TimeOut "secret-host")) `shouldBe` "TimeOut"
    Internal.classifyErrorType (toException Bolty.AuthentificationFailed) `shouldBe` "AuthentificationFailed"
    Internal.classifyErrorType (toException (Bolty.UnsupportedServerVersion 4)) `shouldBe` "UnsupportedServerVersion"
    Internal.classifyErrorType (toException Bolty.ResetFailed) `shouldBe` "ResetFailed"
    Internal.classifyErrorType (toException (Bolty.CannotReadResponse PS.UnexpectedEOF))
      `shouldBe` "CannotReadResponse.UnexpectedEOF"
    Internal.classifyErrorType (toException Bolty.ResponseErrorRecords) `shouldBe` "ResponseErrorRecords"
    Internal.classifyErrorType (toException (Bolty.WrongMessageFormat "secret")) `shouldBe` "WrongMessageFormat"
    Internal.classifyErrorType (toException Bolty.ResponseErrorIgnored) `shouldBe` "ResponseErrorIgnored"
    Internal.classifyErrorType
      (toException (Bolty.ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" "secret token 12345"))
      `shouldBe` "Neo.ClientError.Statement.SyntaxError"
    Internal.classifyErrorType
      (toException (Bolty.ResponseErrorFailure "" "secret message"))
      `shouldBe` "ResponseErrorFailure"
    Internal.classifyErrorType (toException (Bolty.InvalidState Bolty.Ready "detail")) `shouldBe` "InvalidState"
    Internal.classifyErrorType (toException (Bolty.RoutingTableError "secret router")) `shouldBe` "RoutingTableError"

  it "classifies all 13 PackStreamError constructors both inside CannotReadResponse and standalone without leaking payloads" $ do
    let cases =
          [ (PS.UnexpectedEOF,                            "UnexpectedEOF")
          , (PS.TrailingBytes 7,                          "TrailingBytes")
          , (PS.ReservedTag 0xC1,                         "ReservedTag")
          , (PS.InvalidUtf8,                              "InvalidUtf8")
          , (PS.DepthLimitExceeded 128,                   "DepthLimitExceeded")
          , (PS.LengthExceedsInput 999 4,                 "LengthExceedsInput")
          , (PS.TypeMismatch "Int" "secret-val",          "TypeMismatch")
          , (PS.IntOutOfRange 999999 "Int8",              "IntOutOfRange")
          , (PS.MissingKey "secret_key",                  "MissingKey")
          , (PS.StructureTooLarge 16,                     "StructureTooLarge")
          , (PS.StructureArityMismatch 0x70 1 2,          "StructureArityMismatch")
          , (PS.SizeLimitExceeded "secret-kind" 5000000,  "SizeLimitExceeded")
          , (PS.DecodeFailure "secret-reason",            "DecodeFailure")
          ]
    forM_ cases $ \(psErr, name) -> do
      let wrapped = Internal.classifyErrorType (toException (Bolty.CannotReadResponse psErr))
          direct  = Internal.classifyErrorType (toException psErr)
      wrapped `shouldBe` ("CannotReadResponse." <> name)
      direct  `shouldBe` ("PackStreamError." <> name)
      T.isInfixOf "secret" wrapped `shouldBe` False
      T.isInfixOf "secret" direct  `shouldBe` False

  it "rejects malformed and oversized ResponseErrorFailure codes" $ do
    Internal.classifyErrorType (toException (Bolty.ResponseErrorFailure "   " "msg"))
      `shouldBe` "ResponseErrorFailure"
    Internal.classifyErrorType (toException (Bolty.ResponseErrorFailure "Custom error for alice@example.com" "msg"))
      `shouldBe` "ResponseErrorFailure"
    Internal.classifyErrorType (toException (Bolty.ResponseErrorFailure (T.replicate 1000 "A") "msg"))
      `shouldBe` "ResponseErrorFailure"

  it "classifies all 5 Bolty.DecodeError constructors without leaking payloads" $ do
    Internal.classifyErrorType (toException (Bolty.TypeMismatch "Int" "Text")) `shouldBe` "DecodeError.TypeMismatch"
    Internal.classifyErrorType (toException (Bolty.MissingField "secret_col")) `shouldBe` "DecodeError.MissingField"
    Internal.classifyErrorType (toException (Bolty.IndexOutOfBounds 5 2)) `shouldBe` "DecodeError.IndexOutOfBounds"
    Internal.classifyErrorType (toException Bolty.EmptyResultSet) `shouldBe` "DecodeError.EmptyResultSet"
    let df = Internal.classifyErrorType (toException (Bolty.DecodeFailure "secret-domain-val"))
    df `shouldBe` "DecodeError.DecodeFailure"
    T.isInfixOf "secret" df `shouldBe` False

  it "classifies notification severities and codes safely without leaking raw text" $ do
    Internal.classifyNotificationSeverity Bolty.SevWarning `shouldBe` "warning"
    Internal.classifyNotificationSeverity Bolty.SevInformation `shouldBe` "information"
    Internal.classifyNotificationSeverity (Bolty.SevUnknown "secret-sev") `shouldBe` "unknown"
    Internal.classifyNotificationCode "Neo.ClientNotification.Statement.CartesianProduct"
      `shouldBe` "Neo.ClientNotification.Statement.CartesianProduct"
    Internal.classifyNotificationCode "01N52" `shouldBe` "01N52"
    Internal.classifyNotificationCode "" `shouldBe` "unknown"
    Internal.classifyNotificationCode "bad code with spaces" `shouldBe` "unknown"
    T.length (Internal.classifyNotificationCode (T.replicate 120 "N")) `shouldBe` 80
    Internal.classifyNotificationCode (T.replicate 1000 "N") `shouldBe` "unknown"

  it "unwraps PreBeginUnavailable and nested SomeAsyncException cleanly" $ do
    Internal.classifyErrorType (toException (PreBeginUnavailable (toException (Bolty.TimeOut "read"))))
      `shouldBe` "TimeOut"
    Internal.classifyErrorType
      (toException (PreBeginUnavailable (toException (mkIOError doesNotExistErrorType "connect" Nothing (Just "/secret")))))
      `shouldBe` "does not exist"
    Internal.classifyErrorType (toException ThreadKilled) `shouldBe` "ThreadKilled"
    Internal.classifyErrorType (toException UserInterrupt) `shouldBe` "UserInterrupt"
    Internal.classifyErrorType (toException StackOverflow) `shouldBe` "StackOverflow"
    Internal.classifyErrorType (toException HeapOverflow) `shouldBe` "HeapOverflow"
    Internal.classifyErrorType (toException (SomeAsyncException (SomeAsyncException ThreadKilled)))
      `shouldBe` "ThreadKilled"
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

  it "caps moderately overlong Neo4j codes at 80 characters" $ do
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


pairs :: [a] -> [(a, a)]
pairs xs = zip xs (drop 1 xs)
