-- | Internal helpers for "OpenTelemetry.Instrumentation.Bolty".
--
-- Exported so callers and dashboards can rely on the exact bucket boundaries,
-- query normalization, fingerprinting, and error classification rules.
module OpenTelemetry.Instrumentation.Bolty.Internal
  ( -- * Cypher fingerprinting / classification
    leadingClause
  , normalize
  , fingerprint
    -- * Exception classification
  , classifyErrorType
    -- * Histogram bucket layouts
  , defaultLatencyBucketsMs
  , defaultRowBuckets
    -- * Instrumentation scope
  , instrumentationLibraryName
  , instrumentationLibraryVersion
  ) where

import           Control.Exception        (IOException, SomeException(..), fromException)
import qualified Crypto.Hash.SHA256       as SHA256
import qualified Data.ByteString.Base16   as B16
import           Data.Char                (isAlpha, isAlphaNum, isDigit, isHexDigit, isOctDigit,
                                           isSpace, toUpper)
import qualified Data.HashSet             as HS
import           Data.Kind                (Type)
import           Data.Text                (Text)
import qualified Data.Text                as T
import qualified Data.Text.Encoding       as TE
import           Data.Typeable            (typeOf)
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
-- @\/* ... *\/@), extract the first identifier token, uppercase it, and match
-- it against the finite set of Cypher clauses and Bolt transaction commands
-- (@BEGIN@, @COMMIT@, @ROLLBACK@). Two-word clauses (@DETACH DELETE@,
-- @OPTIONAL MATCH@, @LOAD CSV@) fold to their first keyword. Unrecognized
-- leading tokens, typos, empty inputs, and non-keywords return @\"unknown\"@
-- so malformed queries can never inflate metric cardinality.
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
      kw       = T.takeWhile isIdentRest stripped
  in case T.uncons kw of
       Just (c, _) | isAlpha c ->
         let upper = T.map toUpper kw
         in if HS.member upper knownLeadingClauses then upper else "unknown"
       _ -> "unknown"


-- | Skip leading whitespace and Cypher single-line (@\/\/@) or block
-- (@\/* ... *\/@) comments.
stripLeadingTrivia :: Text -> Text
stripLeadingTrivia s =
  let s1 = T.dropWhile isSpace s
  in if "//" `T.isPrefixOf` s1
       then stripLeadingTrivia (T.dropWhile (\c -> c /= '\n' && c /= '\r') (T.drop 2 s1))
       else if "/*" `T.isPrefixOf` s1
         then case T.breakOn "*/" (T.drop 2 s1) of
                (_, rest)
                  | T.null rest -> T.empty
                  | otherwise   -> stripLeadingTrivia (T.drop 2 rest)
         else s1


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


-- | Lexical context of the previous emitted character in 'normalize'.
type PrevTok :: Type
data PrevTok
  = PrevOther
  | PrevIdent
  | PrevDot
  deriving stock (Eq)


-- | Redact a Cypher query so it can be safely exported as a span attribute.
--
-- * Single-line (@\/\/ ...@) and block (@\/* ... *\/@) comments are stripped so
--   comment text cannot leak user data or disturb quoting.
-- * Single-quoted and double-quoted string literals (escape-aware) and numeric
--   literals (decimal, float, scientific notation, hex @0x...@, octal @0o...@,
--   underscore-grouped) become @?@.
-- * @$paramName@ parameter slots, backtick-quoted identifiers (including
--   doubled-backtick escapes), and digits embedded in identifiers (@n1@, @x42@)
--   are preserved verbatim.
-- * Binary operators (@1+x@, @10-5@) and path range operators (@*1..5@, @*..5@)
--   remain structurally intact.
-- * Whitespace runs are collapsed to single spaces and leading\/trailing
--   whitespace is trimmed.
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
normalize = collapseWhitespace . T.pack . scan PrevOther . T.unpack
  where
    scan :: PrevTok -> String -> String
    scan _ [] = []
    scan _ ('/' : '/' : rest) = ' ' : scan PrevOther (dropLineComment rest)
    scan _ ('/' : '*' : rest) = ' ' : scan PrevOther (dropBlockComment rest)
    scan _ ('\'' : rest) = '?' : scan PrevOther (skipQuoted '\'' rest)
    scan _ ('"'  : rest) = '?' : scan PrevOther (skipQuoted '"'  rest)
    scan _ ('`'  : rest) = '`' : copyBacktick rest
    scan _ ('$'  : rest) =
      let (ident, rest') = span isIdentRest rest
      in '$' : ident ++ scan PrevIdent rest'
    scan prev ('0' : x : d : rest)
      | prev /= PrevIdent && (x == 'x' || x == 'X') && isHexDigit d =
          '?' : scan PrevOther (skipDigitsWithSep isHexDigit rest)
    scan prev ('0' : o : d : rest)
      | prev /= PrevIdent && (o == 'o' || o == 'O') && isOctDigit d =
          '?' : scan PrevOther (skipDigitsWithSep isOctDigit rest)
    scan PrevOther ('.' : d : rest)
      | isDigit d =
          '?' : scan PrevOther (skipExponent (skipDigitsWithSep isDigit rest))
    scan prev (c : rest)
      | isDigit c && prev /= PrevIdent =
          '?' : scan PrevOther (skipDecimalRest rest)
      | c == '.' = '.' : scan PrevDot rest
      | isAlpha c || c == '_' = c : scan PrevIdent rest
      | isDigit c = c : scan PrevIdent rest
      | otherwise = c : scan PrevOther rest

    dropLineComment :: String -> String
    dropLineComment []             = []
    dropLineComment ('\n' : rest)  = rest
    dropLineComment ('\r' : rest)  = rest
    dropLineComment (_ : rest)     = dropLineComment rest

    dropBlockComment :: String -> String
    dropBlockComment []                  = []
    dropBlockComment ('*' : '/' : rest)  = rest
    dropBlockComment (_ : rest)          = dropBlockComment rest

    skipQuoted :: Char -> String -> String
    skipQuoted _   []                = []
    skipQuoted end ('\\' : _ : rest) = skipQuoted end rest
    skipQuoted end (c : rest)
      | c == end  = rest
      | otherwise = skipQuoted end rest

    copyBacktick :: String -> String
    copyBacktick []                = []
    copyBacktick ('`' : '`' : rs)  = '`' : '`' : copyBacktick rs
    copyBacktick ('`' : rs)        = '`' : scan PrevIdent rs
    copyBacktick (c : rs)          = c : copyBacktick rs

    skipDigitsWithSep :: (Char -> Bool) -> String -> String
    skipDigitsWithSep p (c : rest)
      | p c = skipDigitsWithSep p rest
    skipDigitsWithSep p ('_' : c : rest)
      | p c = skipDigitsWithSep p rest
    skipDigitsWithSep _ rest = rest

    skipDecimalRest :: String -> String
    skipDecimalRest rest =
      let afterInt  = skipDigitsWithSep isDigit rest
          afterFrac = case afterInt of
            ('.' : d : rs) | isDigit d -> skipDigitsWithSep isDigit rs
            rs                         -> rs
      in skipExponent afterFrac

    skipExponent :: String -> String
    skipExponent (e : s : d : rs)
      | (e == 'e' || e == 'E') && (s == '+' || s == '-') && isDigit d =
          skipDigitsWithSep isDigit rs
    skipExponent (e : d : rs)
      | (e == 'e' || e == 'E') && isDigit d =
          skipDigitsWithSep isDigit rs
    skipExponent rs = rs

    collapseWhitespace :: Text -> Text
    collapseWhitespace = T.unwords . T.words


isIdentRest :: Char -> Bool
isIdentRest c = isAlphaNum c || c == '_'


-- | Derive a cardinality-bounded, data-leak-safe @db.error.type@ label from a
-- captured exception:
--
-- * t'PreBeginUnavailable': unwrapped recursively so the underlying transport
--   or timeout error is classified directly.
-- * v'Database.Bolty.ResponseErrorFailure': the Neo4j error code (e.g.
--   @\"Neo.ClientError.Statement.SyntaxError\"@), never the message text.
-- * All other t'Database.Bolty.Error' constructors: their exact constructor name
--   (@\"TimeOut\"@, @\"ResetFailed\"@, ...).
-- * t'Database.Bolty.DecodeError' constructors (e.g. thrown by @bolty-streamly@):
--   @\"DecodeError.\<Constructor\>\"@.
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
  | Just boltErr <- fromException @Bolty.Error exc =
      classifyBoltyError boltErr
  | Just decodeErr <- fromException @Bolty.DecodeError exc =
      classifyDecodeError decodeErr
  | Just ioe <- fromException @IOException exc =
      T.pack (take 80 (show (ioeGetErrorType ioe)))
  | otherwise = case exc of
      SomeException inner -> T.pack (take 80 (show (typeOf inner)))


classifyBoltyError :: Bolty.Error -> Text
classifyBoltyError = \case
  Bolty.TimeOut _                  -> "TimeOut"
  Bolty.AuthentificationFailed     -> "AuthentificationFailed"
  Bolty.UnsupportedServerVersion _ -> "UnsupportedServerVersion"
  Bolty.ResetFailed                -> "ResetFailed"
  Bolty.CannotReadResponse _       -> "CannotReadResponse"
  Bolty.ResponseErrorRecords       -> "ResponseErrorRecords"
  Bolty.WrongMessageFormat _       -> "WrongMessageFormat"
  Bolty.ResponseErrorIgnored       -> "ResponseErrorIgnored"
  Bolty.ResponseErrorFailure code _
    | T.null code                  -> "ResponseErrorFailure"
    | otherwise                    -> T.take 80 code
  Bolty.InvalidState _ _           -> "InvalidState"
  Bolty.RoutingTableError _        -> "RoutingTableError"


classifyDecodeError :: Bolty.DecodeError -> Text
classifyDecodeError = \case
  Bolty.TypeMismatch _ _     -> "DecodeError.TypeMismatch"
  Bolty.MissingField _       -> "DecodeError.MissingField"
  Bolty.IndexOutOfBounds _ _ -> "DecodeError.IndexOutOfBounds"
  Bolty.EmptyResultSet       -> "DecodeError.EmptyResultSet"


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
fingerprint = T.take 12 . TE.decodeLatin1 . B16.encode . SHA256.hash . TE.encodeUtf8 . normalize
