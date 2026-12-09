-- | Internal helpers for 'OpenTelemetry.Instrumentation.Bolty'. Stable
-- enough to depend on directly: bucket layouts in particular are part of
-- the package's user-visible contract because dashboards bin against
-- them.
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

import           Control.Exception        (IOException, SomeException, fromException)
import qualified Crypto.Hash.SHA256       as SHA256
import qualified Data.ByteString.Base16   as B16
import           Data.Char                (isAlpha, isAlphaNum, isDigit, isSpace, toUpper)
import           Data.Text                (Text)
import qualified Data.Text                as T
import qualified Data.Text.Encoding       as TE
import           System.IO.Error          (ioeGetErrorType)

import qualified Database.Bolty.Connection.Type as Bolty (Error(..))


-- | Pull the leading Cypher clause keyword out of a query and uppercase it.
-- Used as the @db.operation@ metric label so the per-query-text cardinality
-- collapses to ~10 distinct values across the universe of queries.
--
-- Strategy: skip leading whitespace, take the run of alphabetic characters,
-- uppercase. Two-word clauses ('DETACH DELETE', 'LOAD CSV') are folded to
-- their first word; the OpenTelemetry semantic conventions only ask for a
-- low-cardinality operation label, not a perfect classifier. Queries that
-- open with a comment or a non-keyword return @unknown@.
--
-- >>> leadingClause "MATCH (n:User) RETURN n"
-- "MATCH"
-- >>> leadingClause "  detach delete n"
-- "DETACH"
-- >>> leadingClause ""
-- "unknown"
leadingClause :: Text -> Text
leadingClause t =
  let stripped = T.dropWhile isSpace t
      kw       = T.takeWhile isAlpha stripped
  in if T.null kw then "unknown" else T.map toUpper kw


-- | Explicit-bucket boundaries for the per-query latency histograms
-- (@db.client.operation.duration@, @server_first@, @server_last@). Sized for
-- Bolt round-trips that range from sub-millisecond (cached point reads on a
-- local server) to multi-second (cold scans). Eleven buckets — fewer would
-- under-resolve the latency tail, more would blow up exporter overhead.
--
-- All values are in milliseconds, matching 'Database.Bolty.Logging.qlClientTime'.
defaultLatencyBucketsMs :: [Double]
defaultLatencyBucketsMs =
  [0.1, 0.5, 1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000]


-- | Explicit-bucket boundaries for 'db.client.response.returned_rows'. Sized
-- for typical Neo4j result-set shapes: most queries return a small fixed
-- number of rows, a long tail returns thousands.
defaultRowBuckets :: [Double]
defaultRowBuckets =
  [0, 1, 5, 10, 50, 100, 500, 1000, 10000, 100000]


-- | Instrumentation-library name reported in OTel spans and metrics. The
-- format matches the @hs-opentelemetry-instrumentation-*@ convention.
instrumentationLibraryName :: Text
instrumentationLibraryName = "bolty-otel"

-- | Instrumentation-library version reported in OTel spans and metrics.
-- Kept in lockstep with the cabal package version.
instrumentationLibraryVersion :: Text
instrumentationLibraryVersion = "0.1.0.0"


-- | Redact a Cypher query so it can be safely exported as a span attribute.
-- Inline literals (quoted strings, numbers) become @?@; whitespace runs are
-- collapsed; @$paramName@ slots are preserved verbatim because they are not
-- user data.
--
-- Two semantically equivalent queries (modulo whitespace and literal
-- values) produce identical 'normalize' output, so 'normalize' is the
-- canonical form for 'fingerprint'. Case is preserved — Cypher identifiers
-- are case-sensitive, and a callsite that writes @MATCH@ vs @match@ is
-- considered a different logical query.
--
-- >>> normalize "MATCH (n:User {age: 25}) RETURN n.name"
-- "MATCH (n:User {age: ?}) RETURN n.name"
-- >>> normalize "MATCH (n) WHERE n.id = $id RETURN n"
-- "MATCH (n) WHERE n.id = $id RETURN n"
-- >>> normalize "MATCH   (n)\n  RETURN\tn"
-- "MATCH (n) RETURN n"
normalize :: Text -> Text
normalize = collapseWhitespace . T.pack . scan False . T.unpack
  where
    -- The Bool tracks whether the previous character was part of an
    -- identifier — so that digits embedded in identifiers (@n1@, @x42@)
    -- are not mistaken for numeric literals at a word boundary.
    scan :: Bool -> String -> String
    scan _ []             = []
    scan _ ('\'' : rest)  = '?' : skipQuoted '\'' rest
    scan _ ('"'  : rest)  = '?' : skipQuoted '"'  rest
    scan _ ('$'  : rest)  =
      let (ident, rest') = span isIdentRest rest
      in '$' : ident ++ scan True rest'
    scan prevIdent (c : rest)
      | isDigit c && not prevIdent =
          -- Number literal at a word boundary: redact and skip the rest.
          '?' : scan False (dropWhile isNumeralRest rest)
      | isAlpha c || c == '_' = c : scan True rest
      | isDigit c             = c : scan True rest
      | otherwise             = c : scan False rest

    skipQuoted :: Char -> String -> String
    skipQuoted _   []                  = []
    skipQuoted end ('\\' : _ : rest)   = skipQuoted end rest   -- escape: drop both chars
    skipQuoted end (c : rest)
      | c == end  = scan False rest
      | otherwise = skipQuoted end rest

    isIdentRest c = isAlphaNum c || c == '_'

    isNumeralRest c = isDigit c || c `elem` (".eE+-" :: String)

    collapseWhitespace = T.unwords . T.words


-- | Derive a cardinality-bounded @db.error.type@ label from a captured
-- exception. Splits into three cases:
--
-- * 'Bolty.ResponseErrorFailure': the Neo4j error code (e.g.
--   @\"Neo.ClientError.Statement.SyntaxError\"@). Neo's code vocabulary is
--   finite, so this is an ideal low-cardinality label.
-- * Other 'Bolty.Error' constructors: the constructor name (@\"TimeOut\"@,
--   @\"ResetFailed\"@, ...).
-- * Anything else (network IO, parse errors raised outside Bolty's
--   'Bolty.Error' hierarchy): the first whitespace-delimited token of
--   @show@. Defensively capped at 80 characters.
--
-- @displayException@ is intentionally avoided: its first line tends to
-- carry interpolated user data (parse errors quote the bad literal, IO
-- errors include filenames), which would simultaneously blow up the
-- label cardinality and re-leak data that the @db.statement@ redaction
-- had just stripped.
classifyErrorType :: SomeException -> Text
classifyErrorType exc =
  case fromException exc :: Maybe Bolty.Error of
    Just (Bolty.ResponseErrorFailure code _msg) -> code
    Just other -> firstToken (show other)
    Nothing    -> case fromException exc :: Maybe IOException of
      Just ioe -> T.pack (take 80 (show (ioeGetErrorType ioe)))
      Nothing  -> firstToken (show exc)
  where
    firstToken :: String -> Text
    firstToken = T.pack . take 80 . takeWhile (\c -> c /= ' ' && c /= '\n')


-- | Stable 12-character SHA-256 fingerprint of the normalized query. Used
-- as a span attribute (@db.query.fingerprint@) so trace exemplars cluster
-- without inflating metric cardinality. Twelve hex characters = 48 bits,
-- enough to avoid collisions across the queries one app produces in
-- practice, while staying tag-displayable in trace UIs.
--
-- The fingerprint is part of the package's stability promise: a logical
-- query (same shape, same identifier names) produces the same fingerprint
-- across driver versions. Any change to 'normalize' that breaks this
-- promise is a major version bump.
fingerprint :: Text -> Text
fingerprint = T.take 12 . TE.decodeLatin1 . B16.encode . SHA256.hash . TE.encodeUtf8 . normalize
