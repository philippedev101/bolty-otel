-- | Internal helpers for "OpenTelemetry.Instrumentation.Bolty".
--
-- Exported so callers and dashboards can rely on the exact bucket boundaries,
-- query normalization, fingerprinting, and error classification rules.
module OpenTelemetry.Instrumentation.Bolty.Internal
  ( -- * Cypher fingerprinting / classification
    leadingClause
  , knownLeadingClauses
  , normalize
  , fingerprint
  , fingerprintNormalized
    -- * Exception and notification classification
  , classifyErrorType
  , classifyNotificationSeverity
  , classifyNotificationCode
    -- * Histogram bucket layouts
  , defaultLatencyBucketsMs
  , defaultRowBuckets
    -- * Instrumentation scope
  , instrumentationLibraryName
  , instrumentationLibraryVersion
  ) where

import           Control.Applicative      ((<|>))
import           Control.Exception        (AsyncException(..), IOException, SomeAsyncException(..),
                                           SomeException(..), fromException)
import qualified Crypto.Hash.SHA256       as SHA256
import qualified Data.ByteString.Base16   as B16
import           Data.Char                (isAlpha, isAlphaNum, isAscii, isDigit, isHexDigit,
                                           isOctDigit, isSpace, toUpper)
import qualified Data.HashSet             as HS
import           Data.Kind                (Type)
import qualified Data.PackStream          as PS
import           Data.Text                (Text)
import qualified Data.Text                as T
import qualified Data.Text.Encoding       as TE
import qualified Data.Text.Lazy           as TL
import qualified Data.Text.Lazy.Builder   as TLB
import           Data.Typeable            (Typeable, cast, typeOf)
import           Data.Version             (showVersion)
import           System.IO.Error          (ioeGetErrorType)

import qualified Database.Bolty           as Bolty
import           Database.Bolty.Pool      (PreBeginUnavailable(..))
import qualified Paths_bolty_otel


-- | Pull the leading Cypher or Bolt transaction-control keyword out of a
-- query and uppercase it. Used as the @db.operation@ metric label so metric
-- cardinality stays strictly bounded.
--
-- Strategy: skip leading whitespace and Cypher comments (@\/\/ ...@ and
-- @\/* ... *\/@), inspect the first identifier token (bounded at 16 characters
-- so malformed multi-megabyte inputs return @\"unknown\"@ in O(1)), uppercase
-- it, and match it against 'knownLeadingClauses' (Cypher clauses plus Bolt
-- transaction commands @BEGIN@, @COMMIT@, @ROLLBACK@). Two-word clauses
-- (@DETACH DELETE@, @OPTIONAL MATCH@, @LOAD CSV@) fold to their first keyword.
-- Unrecognized leading tokens, typos, empty inputs, and non-keywords return
-- @\"unknown\"@ so malformed queries can never inflate metric cardinality.
--
-- >>> leadingClause "MATCH (n:User) RETURN n"
-- "MATCH"
-- >>> leadingClause "  detach delete n"
-- "DETACH"
-- >>> leadingClause "// leading comment\nMATCH (n) RETURN n"
-- "MATCH"
-- >>> leadingClause ""
-- "unknown"
leadingClause :: Text -> Text
leadingClause t =
  let stripped = stripLeadingTrivia t
      kw       = T.takeWhile isIdentRest (T.take 17 stripped)
  in if T.length kw > 16
       then "unknown"
       else case T.uncons kw of
              Just (c, _) | isAlpha c ->
                let upper = T.map toUpper kw
                in if HS.member upper knownLeadingClauses then upper else "unknown"
              _ -> "unknown"


-- | Skip leading whitespace and Cypher single-line (@\/\/@) or block
-- (@\/* ... *\/@) comments.
stripLeadingTrivia :: Text -> Text
stripLeadingTrivia s =
  let s1 = T.dropWhile isSpace s
  in case T.stripPrefix "//" s1 of
       Just rest -> stripLeadingTrivia (dropLineComment rest)
       Nothing   -> case T.stripPrefix "/*" s1 of
         Just rest -> maybe T.empty stripLeadingTrivia (dropBlockComment rest)
         Nothing   -> s1


-- | Drop the body of a single-line @\/\/@ comment up to (not including) the
-- line terminator.
dropLineComment :: Text -> Text
dropLineComment = T.dropWhile (\ch -> ch /= '\n' && ch /= '\r')


-- | Drop the body and closing @*\/@ delimiter of a block comment. Returns
-- 'Nothing' if the comment is unclosed before end-of-input.
dropBlockComment :: Text -> Maybe Text
dropBlockComment s = case T.breakOn "*/" s of
  (_, afterComment)
    | T.null afterComment -> Nothing
    | otherwise           -> Just (T.drop 2 afterComment)


-- | Finite allowlist of valid Cypher leading clauses and Bolt transaction
-- lifecycle commands. Keeps @db.operation@ metric cardinality bounded even
-- when malformed or arbitrary strings reach 'OpenTelemetry.Instrumentation.Bolty.instErrorLogger'.
knownLeadingClauses :: HS.HashSet Text
knownLeadingClauses = HS.fromList
  [ "ALTER"
  , "BEGIN"
  , "CALL"
  , "COMMIT"
  , "CREATE"
  , "CYPHER"
  , "DEALLOCATE"
  , "DELETE"
  , "DENY"
  , "DETACH"
  , "DISABLE"
  , "DROP"
  , "DRYRUN"
  , "ENABLE"
  , "EXPLAIN"
  , "FILTER"
  , "FINISH"
  , "FOREACH"
  , "GRANT"
  , "INSERT"
  , "LET"
  , "LOAD"
  , "MATCH"
  , "MERGE"
  , "NEXT"
  , "OPTIONAL"
  , "PROFILE"
  , "REALLOCATE"
  , "REMOVE"
  , "RENAME"
  , "RETURN"
  , "REVOKE"
  , "ROLLBACK"
  , "SET"
  , "SHOW"
  , "START"
  , "STOP"
  , "TERMINATE"
  , "UNION"
  , "UNWIND"
  , "USE"
  , "WITH"
  ]


-- | Explicit-bucket boundaries for the per-query latency histograms
-- (@db.client.operation.duration@, @db.client.response.server_first@,
-- @db.client.response.server_last@). Sized for Bolt round-trips ranging from
-- sub-millisecond cached point reads to multi-second scans. Twelve boundaries
-- (thirteen buckets) balance tail resolution against exporter overhead.
--
-- All values are in milliseconds, matching 'Database.Bolty.qlClientTime'.
defaultLatencyBucketsMs :: [Double]
defaultLatencyBucketsMs =
  [0.1, 0.5, 1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000]


-- | Explicit-bucket boundaries for @db.client.response.returned_rows@. Sized
-- for typical Neo4j result-set shapes: most queries return a small fixed
-- number of rows, while a long tail returns thousands.
defaultRowBuckets :: [Double]
defaultRowBuckets =
  [0, 1, 5, 10, 50, 100, 500, 1000, 10000, 100000]


-- | Instrumentation-library name reported in OTel spans and metrics.
instrumentationLibraryName :: Text
instrumentationLibraryName = "bolty-otel"


-- | Instrumentation-library version reported in OTel spans and metrics.
-- Derived from the package's @.cabal@ version via @Paths_bolty_otel@.
instrumentationLibraryVersion :: Text
instrumentationLibraryVersion = T.pack (showVersion Paths_bolty_otel.version)


-- | Lexical context of the previous emitted token in 'normalize'.
type PrevTok :: Type
data PrevTok
  = PrevOp
  | PrevKeyword
  | PrevDot
  | PrevRange
  | PrevVal
  | PrevSpace
  deriving stock (Eq)


-- | Redact a Cypher query so it can be safely exported as a span attribute.
--
-- * Single-line (@\/\/ ...@) and block (@\/* ... *\/@) comments are stripped so
--   comment text cannot leak user data or disturb quoting.
-- * Single-quoted and double-quoted string literals (escape-aware) and numeric
--   literals (decimal, float, scientific notation, hex @0x...@, octal @0o...@,
--   underscore-grouped, and unary-signed literals after operators, delimiters,
--   range @..@, or Cypher expression keywords such as @{lat: -37.8}@,
--   @WHERE x = -5@, @RETURN -1@, @list[..-1]@) become @?@.
-- * @$paramName@ parameter slots, backtick-quoted identifiers (including
--   doubled-backtick escapes and internal spaces), and digits embedded in
--   identifiers (@n1@, @x42@) are preserved verbatim.
-- * Binary operators (@1+x@, @10-5@, @(x)-1@) and path range operators
--   (@*1..5@, @*..5@) remain structurally intact.
-- * Runs of whitespace outside backtick identifiers are collapsed to single
--   spaces and leading\/trailing whitespace is trimmed.
--
-- Two semantically equivalent queries (modulo whitespace, comments, and literal
-- values) produce identical 'normalize' output, making it the canonical input
-- to 'fingerprint'. Case is preserved because Cypher labels, relationship
-- types, and property names are case-sensitive.
--
-- >>> normalize "MATCH (n:User {age: 25}) RETURN n.name"
-- "MATCH (n:User {age: ?}) RETURN n.name"
-- >>> normalize "MATCH (n) WHERE n.id = $id RETURN n"
-- "MATCH (n) WHERE n.id = $id RETURN n"
-- >>> normalize "MATCH   (n)\n  RETURN\tn"
-- "MATCH (n) RETURN n"
normalize :: Text -> Text
normalize = go PrevOp False False mempty
  where
    emit :: Bool -> Bool -> TLB.Builder -> TLB.Builder -> TLB.Builder
    emit needSp hadOut acc b =
      acc <> (if needSp && hadOut then TLB.singleton ' ' else mempty) <> b

    afterSpace :: PrevTok -> PrevTok
    afterSpace PrevOp      = PrevOp
    afterSpace PrevKeyword = PrevOp
    afterSpace PrevRange   = PrevOp
    afterSpace _           = PrevSpace

    go :: PrevTok -> Bool -> Bool -> TLB.Builder -> Text -> Text
    go !prev !needSp !hadOut !acc s = case T.uncons s of
      Nothing -> TL.toStrict (TLB.toLazyText acc)
      Just (c, rest)
        | isSpace c ->
            go (afterSpace prev) True hadOut acc (T.dropWhile isSpace rest)
        | c == '/' && "/" `T.isPrefixOf` rest ->
            go (afterSpace prev) True hadOut acc (dropLineComment (T.drop 1 rest))
        | c == '/' && "*" `T.isPrefixOf` rest ->
            case dropBlockComment (T.drop 1 rest) of
              Nothing    -> TL.toStrict (TLB.toLazyText acc)
              Just rest' -> go (afterSpace prev) True hadOut acc rest'
        | c == '\'' || c == '"' ->
            go PrevVal False True (emit needSp hadOut acc (TLB.singleton '?')) (skipQuoted c rest)
        | c == '`' ->
            let (chunk, rest') = takeBacktick s
            in go PrevVal False True (emit needSp hadOut acc (TLB.fromText chunk)) rest'
        | c == '$' ->
            let (ident, rest') = T.span isIdentRest rest
            in go PrevVal False True (emit needSp hadOut acc (TLB.singleton '$' <> TLB.fromText ident)) rest'
        | (c == '-' || c == '+') && (prev == PrevOp || prev == PrevRange)
        , Just rest' <- consumeNumber rest ->
            go PrevVal False True (emit needSp hadOut acc (TLB.singleton '?')) rest'
        | c == '.' && (prev == PrevOp || prev == PrevSpace)
        , Just rest' <- consumeLeadingDotFloat s ->
            go PrevVal False True (emit needSp hadOut acc (TLB.singleton '?')) rest'
        | isDigit c
        , Just rest' <- consumeUnsignedNumber s ->
            go PrevVal False True (emit needSp hadOut acc (TLB.singleton '?')) rest'
        | isAlpha c || c == '_' ->
            let (ident, rest') = T.span isIdentRest s
                nextPrev = if prev /= PrevDot && isExprKeyword ident then PrevKeyword else PrevVal
            in go nextPrev False True (emit needSp hadOut acc (TLB.fromText ident)) rest'
        | c == '.' ->
            let nextPrev = case prev of
                  PrevDot -> PrevRange
                  _       -> PrevDot
            in go nextPrev False True (emit needSp hadOut acc (TLB.singleton '.')) rest
        | c == ')' || c == ']' || c == '}' || c == '?' ->
            go PrevVal False True (emit needSp hadOut acc (TLB.singleton c)) rest
        | isOperatorOrOpenDelim c ->
            go PrevOp False True (emit needSp hadOut acc (TLB.singleton c)) rest
        | otherwise ->
            go PrevVal False True (emit needSp hadOut acc (TLB.singleton c)) rest


isExprKeyword :: Text -> Bool
isExprKeyword t =
  T.length t <= 6 && HS.member (T.map toUpper t) exprKeywords


exprKeywords :: HS.HashSet Text
exprKeywords = HS.fromList
  [ "AND"
  , "CASE"
  , "ELSE"
  , "IN"
  , "NOT"
  , "OR"
  , "RETURN"
  , "THEN"
  , "WHEN"
  , "WHERE"
  , "WITH"
  , "XOR"
  , "YIELD"
  ]


isOperatorOrOpenDelim :: Char -> Bool
isOperatorOrOpenDelim c =
  c == ':' || c == ',' || c == '(' || c == '[' || c == '{'
    || c == '=' || c == '<' || c == '>' || c == '+' || c == '-'
    || c == '*' || c == '/' || c == '%' || c == '^' || c == ';'
    || c == '!' || c == '~' || c == '|' || c == '&'


skipQuoted :: Char -> Text -> Text
skipQuoted end = go
  where
    go s =
      let (_, rest) = T.break (\c -> c == end || c == '\\') s
      in case T.uncons rest of
           Nothing -> T.empty
           Just (c, after)
             | c == '\\' -> go (T.drop 1 after)
             | otherwise -> after


takeBacktick :: Text -> (Text, Text)
takeBacktick s = case T.uncons s of
  Just ('`', rest) ->
    let (b, remaining) = go (TLB.singleton '`') rest
    in (TL.toStrict (TLB.toLazyText b), remaining)
  _ -> (T.empty, s)
  where
    go !acc cur = case T.breakOn "`" cur of
      (chunk, rest) -> case T.uncons rest of
        Nothing -> (acc <> TLB.fromText chunk, T.empty)
        Just (_, afterOne) -> case T.uncons afterOne of
          Just ('`', afterTwo) -> go (acc <> TLB.fromText chunk <> TLB.fromText "``") afterTwo
          _                    -> (acc <> TLB.fromText chunk <> TLB.singleton '`', afterOne)


skipDigitsWithSep :: (Char -> Bool) -> Text -> Text
skipDigitsWithSep p = go
  where
    go s =
      let after = T.dropWhile p s
      in case T.uncons after of
           Just ('_', rest) -> case T.uncons rest of
             Just (d, rest') | p d -> go rest'
             _                     -> after
           _ -> after


skipDecimalRest :: Text -> Text
skipDecimalRest rest =
  let afterInt  = skipDigitsWithSep isDigit rest
      afterFrac = case T.uncons afterInt of
        Just ('.', r1) -> case T.uncons r1 of
          Just (d, r2) | isDigit d -> skipDigitsWithSep isDigit r2
          _                        -> afterInt
        _ -> afterInt
  in skipExponent afterFrac


skipExponent :: Text -> Text
skipExponent s = case T.uncons s of
  Just (e, r1) | e == 'e' || e == 'E' -> case T.uncons r1 of
    Just (sgn, r2) | sgn == '+' || sgn == '-' -> case T.uncons r2 of
      Just (d, r3) | isDigit d -> skipDigitsWithSep isDigit r3
      _                        -> s
    Just (d, r2) | isDigit d -> skipDigitsWithSep isDigit r2
    _                        -> s
  _ -> s


consumeLeadingDotFloat :: Text -> Maybe Text
consumeLeadingDotFloat s = case T.uncons s of
  Just ('.', r1) -> case T.uncons r1 of
    Just (d, r2) | isDigit d -> Just (skipExponent (skipDigitsWithSep isDigit r2))
    _                        -> Nothing
  _ -> Nothing


consumeUnsignedNumber :: Text -> Maybe Text
consumeUnsignedNumber s = case T.uncons s of
  Just ('0', r1) -> case T.uncons r1 of
    Just (x, r2) | x == 'x' || x == 'X' -> case T.uncons r2 of
      Just (d, r3) | isHexDigit d -> Just (skipDigitsWithSep isHexDigit r3)
      _                           -> Just (skipDecimalRest r1)
    Just (o, r2) | o == 'o' || o == 'O' -> case T.uncons r2 of
      Just (d, r3) | isOctDigit d -> Just (skipDigitsWithSep isOctDigit r3)
      _                           -> Just (skipDecimalRest r1)
    _ -> Just (skipDecimalRest r1)
  Just (c, r1) | isDigit c -> Just (skipDecimalRest r1)
  _ -> Nothing


consumeNumber :: Text -> Maybe Text
consumeNumber s = consumeLeadingDotFloat s <|> consumeUnsignedNumber s


isIdentRest :: Char -> Bool
isIdentRest c = isAlphaNum c || c == '_'


-- | Derive a cardinality-bounded, data-leak-safe @db.error.type@ label from a
-- captured exception:
--
-- * t'PreBeginUnavailable': unwrapped recursively so the underlying transport
--   or timeout error is classified directly.
-- * t'SomeAsyncException': unwrapped so 'AsyncException' constructors
--   (@\"ThreadKilled\"@, @\"UserInterrupt\"@, @\"StackOverflow\"@,
--   @\"HeapOverflow\"@) and custom async exception types (e.g.
--   @\"AsyncCancelled\"@) are distinguished rather than collapsed into
--   @\"SomeAsyncException\"@.
-- * v'Database.Bolty.ResponseErrorFailure': the Neo4j error code (e.g.
--   @\"Neo.ClientError.Statement.SyntaxError\"@) when it consists solely of
--   ASCII identifier\/dot characters (@[A-Za-z0-9._-]@); otherwise falls back
--   to @\"ResponseErrorFailure\"@ so malformed codes or messages can never
--   inflate metric cardinality.
-- * v'Database.Bolty.CannotReadResponse': @\"CannotReadResponse.\<Constructor\>\"@
--   distinguishing each t'Data.PackStream.PackStreamError' wire failure mode
--   (e.g. @\"CannotReadResponse.UnexpectedEOF\"@,
--   @\"CannotReadResponse.DepthLimitExceeded\"@) without leaking payloads.
-- * All other t'Database.Bolty.Error' constructors: their exact constructor name
--   (@\"TimeOut\"@, @\"ResetFailed\"@, ...).
-- * t'Database.Bolty.DecodeError' constructors (e.g. thrown by @bolty-streamly@):
--   @\"DecodeError.\<Constructor\>\"@.
-- * Standalone t'Data.PackStream.PackStreamError' exceptions:
--   @\"PackStreamError.\<Constructor\>\"@.
-- * 'IOException': the finite t'System.IO.Error.IOErrorType' name (never file
--   paths or error text).
-- * Any other exception: its Haskell type name via 'typeOf' (never @show@ or
--   @displayException@, which can interpolate user data such as in
--   'Control.Exception.ErrorCall').
--
-- Defensively capped at 80 characters.
classifyErrorType :: SomeException -> Text
classifyErrorType exc
  | Just (PreBeginUnavailable inner) <- fromException exc =
      classifyErrorType inner
  | Just (SomeAsyncException inner) <- fromException exc =
      classifyAsyncException inner
  | Just boltErr <- fromException @Bolty.Error exc =
      classifyBoltyError boltErr
  | Just decodeErr <- fromException @Bolty.DecodeError exc =
      classifyDecodeError decodeErr
  | Just psErr <- fromException @PS.PackStreamError exc =
      "PackStreamError." <> packStreamErrorName psErr
  | Just ioe <- fromException @IOException exc =
      T.pack (take 80 (show (ioeGetErrorType ioe)))
  | otherwise = case exc of
      SomeException inner -> T.pack (take 80 (show (typeOf inner)))


classifyAsyncException :: Typeable e => e -> Text
classifyAsyncException inner
  | Just (SomeAsyncException nested) <- cast inner = classifyAsyncException nested
  | Just StackOverflow               <- cast inner = "StackOverflow"
  | Just HeapOverflow                <- cast inner = "HeapOverflow"
  | Just ThreadKilled                <- cast inner = "ThreadKilled"
  | Just UserInterrupt               <- cast inner = "UserInterrupt"
  | otherwise                                      = T.pack (take 80 (show (typeOf inner)))


classifyBoltyError :: Bolty.Error -> Text
classifyBoltyError = \case
  Bolty.TimeOut _                  -> "TimeOut"
  Bolty.AuthentificationFailed     -> "AuthentificationFailed"
  Bolty.UnsupportedServerVersion _ -> "UnsupportedServerVersion"
  Bolty.ResetFailed                -> "ResetFailed"
  Bolty.CannotReadResponse psErr   -> "CannotReadResponse." <> packStreamErrorName psErr
  Bolty.ResponseErrorRecords       -> "ResponseErrorRecords"
  Bolty.WrongMessageFormat _       -> "WrongMessageFormat"
  Bolty.ResponseErrorIgnored       -> "ResponseErrorIgnored"
  Bolty.ResponseErrorFailure code _
    | isValidCode code             -> T.take 80 code
    | otherwise                    -> "ResponseErrorFailure"
  Bolty.InvalidState _ _           -> "InvalidState"
  Bolty.RoutingTableError _        -> "RoutingTableError"


isValidCode :: Text -> Bool
isValidCode code =
  not (T.null code)
    && T.compareLength code 256 /= GT
    && T.all isValidCodeChar code


isValidCodeChar :: Char -> Bool
isValidCodeChar c =
  isAscii c && (isAlphaNum c || c == '.' || c == '_' || c == '-')


classifyDecodeError :: Bolty.DecodeError -> Text
classifyDecodeError = \case
  Bolty.TypeMismatch _ _     -> "DecodeError.TypeMismatch"
  Bolty.MissingField _       -> "DecodeError.MissingField"
  Bolty.IndexOutOfBounds _ _ -> "DecodeError.IndexOutOfBounds"
  Bolty.EmptyResultSet       -> "DecodeError.EmptyResultSet"
  Bolty.DecodeFailure _      -> "DecodeError.DecodeFailure"


packStreamErrorName :: PS.PackStreamError -> Text
packStreamErrorName = \case
  PS.UnexpectedEOF                -> "UnexpectedEOF"
  PS.TrailingBytes _              -> "TrailingBytes"
  PS.ReservedTag _                -> "ReservedTag"
  PS.InvalidUtf8                  -> "InvalidUtf8"
  PS.DepthLimitExceeded _         -> "DepthLimitExceeded"
  PS.LengthExceedsInput _ _       -> "LengthExceedsInput"
  PS.TypeMismatch _ _             -> "TypeMismatch"
  PS.IntOutOfRange _ _            -> "IntOutOfRange"
  PS.MissingKey _                 -> "MissingKey"
  PS.StructureTooLarge _          -> "StructureTooLarge"
  PS.StructureArityMismatch _ _ _ -> "StructureArityMismatch"
  PS.SizeLimitExceeded _ _        -> "SizeLimitExceeded"
  PS.DecodeFailure _              -> "DecodeFailure"


-- | Map a t'Database.Bolty.Severity' to a fixed, low-cardinality lowercase
-- metric label (@\"warning\"@, @\"information\"@, or @\"unknown\"@). The raw
-- text inside v'Database.Bolty.SevUnknown' is never exported.
classifyNotificationSeverity :: Bolty.Severity -> Text
classifyNotificationSeverity = \case
  Bolty.SevWarning     -> "warning"
  Bolty.SevInformation -> "information"
  Bolty.SevUnknown _   -> "unknown"


-- | Validate and cap a Neo4j notification code (e.g.
-- @\"Neo.ClientNotification.Statement.CartesianProduct\"@ or a GQL status
-- code) for safe use as a metric attribute. Codes consisting solely of ASCII
-- @[A-Za-z0-9._-]@ characters are kept (capped at 80 characters); empty or
-- malformed codes fall back to @\"unknown\"@.
classifyNotificationCode :: Text -> Text
classifyNotificationCode code
  | isValidCode code = T.take 80 code
  | otherwise        = "unknown"


-- | Stable 12-character SHA-256 fingerprint of the normalized query. Used
-- as a span attribute (@db.query.fingerprint@) so trace exemplars cluster
-- without inflating metric cardinality. Twelve hex characters (48 bits) avoid
-- practical collisions while staying compact in trace UIs.
--
-- The fingerprint is part of the package's stability promise: a logical query
-- produces the same fingerprint across driver versions. Any change to
-- 'normalize' that alters fingerprints for existing queries is a major version
-- bump.
fingerprint :: Text -> Text
fingerprint = fingerprintNormalized . normalize


-- | Compute the 12-character SHA-256 fingerprint directly from a query string
-- that has already been normalized (via 'normalize'), avoiding a second
-- normalization pass.
fingerprintNormalized :: Text -> Text
fingerprintNormalized = T.take 12 . TE.decodeLatin1 . B16.encode . SHA256.hash . TE.encodeUtf8
