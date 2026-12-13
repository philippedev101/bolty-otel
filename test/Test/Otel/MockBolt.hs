-- | Minimal loopback Bolt 5.4 mock server for end-to-end instrumentation tests
-- against real 'Database.Bolty.BoltPool', 'Database.Bolty.RoutingPool',
-- 'Database.Bolty.BoltM', and 'Database.Bolty.Mtl.BoltMtl'.
module Test.Otel.MockBolt
  ( MockMsg(..)
  , withMockBolt
  , mkSuccess
  , mkRecord
  , mkFailure
  , mkRouteSuccess
  , mkLoopbackConfig
  ) where

import           Control.Concurrent         (forkIOWithUnmask, killThread, newEmptyMVar, putMVar,
                                             takeMVar)
import           Control.Exception          (SomeException, bracket, finally, mask_, try)
import           Control.Monad              (void)
import           Data.Bits                  (shiftR, (.&.))
import qualified Data.ByteString            as BS
import           Data.Default               (def)
import qualified Data.HashMap.Lazy          as H
import           Data.IORef                 (atomicModifyIORef', newIORef, readIORef)
import           Data.Int                   (Int64)
import           Data.Kind                  (Type)
import           Data.Text                  (Text)
import qualified Data.Vector                as V
import           Data.Word                  (Word16, Word8)
import qualified Network.Socket             as NS
import qualified Network.Socket.ByteString  as NSB
import qualified Validation                 as Val

import           Data.PackStream            (pack, unpack')
import           Data.PackStream.Ps         (Ps(..))
import qualified Database.Bolty             as Bolty


-- | Wire-level Bolt response message sent by the mock server.
type MockMsg :: Type
newtype MockMsg = MockMsg Ps


mkSuccess :: H.HashMap Text Ps -> MockMsg
mkSuccess fields = MockMsg (PsStructure 0x70 (V.singleton (PsDictionary fields)))


mkRecord :: [Ps] -> MockMsg
mkRecord vals = MockMsg (PsStructure 0x71 (V.singleton (PsList (V.fromList vals))))


mkFailure :: Text -> Text -> MockMsg
mkFailure code msg =
  MockMsg $ PsStructure 0x7F $ V.singleton $ PsDictionary $ H.fromList
    [ ("code", PsString code)
    , ("message", PsString msg)
    ]


-- | Build a Bolt @ROUTE@ SUCCESS response directing ROUTE\/READ\/WRITE to the
-- given @host:port@ address.
mkRouteSuccess :: Int64 -> Text -> Text -> MockMsg
mkRouteSuccess ttlSecs dbName addr =
  mkSuccess $ H.singleton "rt" $ PsDictionary $ H.fromList
    [ ("ttl", PsInteger (fromIntegral ttlSecs))
    , ("db", PsString dbName)
    , ("servers", PsList $ V.fromList
        [ roleEntry "ROUTE"
        , roleEntry "READ"
        , roleEntry "WRITE"
        ])
    ]
  where
    roleEntry role = PsDictionary $ H.fromList
      [ ("role", PsString role)
      , ("addresses", PsList (V.singleton (PsString addr)))
      ]


-- | Start a loopback Bolt 5.4 server on an ephemeral port. The handler receives
-- each client message @(tag, fields)@ and returns the list of 'MockMsg' replies
-- to send back; @GOODBYE@ (@0x02@) closes the client connection cleanly.
withMockBolt
  :: ((Word8, V.Vector Ps) -> IO [MockMsg])
  -> (Word16 -> IO a)
  -> IO a
withMockBolt handler action = do
  clientsRef <- newIORef []
  let acquire = do
        sock <- NS.socket NS.AF_INET NS.Stream NS.defaultProtocol
        NS.setSocketOption sock NS.ReuseAddr 1
        NS.bind sock (NS.SockAddrInet 0 (NS.tupleToHostAddress (127, 0, 0, 1)))
        NS.listen sock 16
        port <- fromIntegral <$> NS.socketPort sock
        acceptDone <- newEmptyMVar @()
        acceptTid <- forkIOWithUnmask $ \unmask ->
          unmask (acceptLoop sock clientsRef)
            `finally` putMVar acceptDone ()
        pure (sock, port, acceptTid, acceptDone)
      release (sock, _, acceptTid, acceptDone) = do
        void $ try @SomeException (NS.close sock)
        killThread acceptTid
        () <- takeMVar acceptDone
        clients <- readIORef clientsRef
        mapM_ (\(tid, done) -> killThread tid >> void (takeMVar done)) clients
  bracket acquire release $ \(_, port, _, _) -> action port
  where
    acceptLoop listenSock clientsRef = do
      keepGoing <- mask_ $ do
        r <- try @SomeException (NS.accept listenSock)
        case r of
          Left _ -> pure False
          Right (clientSock, _) -> do
            doneVar <- newEmptyMVar
            tid <- forkIOWithUnmask $ \unmask ->
              unmask (serveClient clientSock)
                `finally` (void (try @SomeException (NS.close clientSock)) `finally` putMVar doneVar ())
            atomicModifyIORef' clientsRef (\cs -> ((tid, doneVar) : cs, ()))
            pure True
      if keepGoing then acceptLoop listenSock clientsRef else pure ()

    serveClient sock = do
      mHs <- recvExact sock 20
      case mHs of
        Nothing -> pure ()
        Just _  -> do
          NSB.sendAll sock (BS.pack [0x00, 0x00, 0x04, 0x05])
          msgLoop sock

    msgLoop sock = do
      mMsg <- recvBoltMsg sock
      case mMsg of
        Nothing       -> pure ()
        Just (0x02, _) -> pure () -- GOODBYE
        Just msg -> do
          replies <- handler msg
          mapM_ (sendBoltMsg sock) replies
          msgLoop sock


recvExact :: NS.Socket -> Int -> IO (Maybe BS.ByteString)
recvExact sock total = go total []
  where
    go 0 acc = pure (Just (BS.concat (reverse acc)))
    go remBytes acc = do
      bs <- NSB.recv sock remBytes
      if BS.null bs
        then pure Nothing
        else go (remBytes - BS.length bs) (bs : acc)


recvBoltMsg :: NS.Socket -> IO (Maybe (Word8, V.Vector Ps))
recvBoltMsg sock = go []
  where
    go acc = do
      mHdr <- recvExact sock 2
      case mHdr of
        Nothing -> pure Nothing
        Just hdr ->
          let sz = fromIntegral (BS.index hdr 0) * 256 + fromIntegral (BS.index hdr 1)
          in if sz == 0
               then
                 let payload = BS.concat (reverse acc)
                 in if BS.null payload
                      then go []
                      else case unpack' payload of
                        Right (PsStructure tag fs) -> pure (Just (tag, fs))
                        _                          -> pure Nothing
               else do
                 mBody <- recvExact sock sz
                 case mBody of
                   Nothing   -> pure Nothing
                   Just body -> go (body : acc)


sendBoltMsg :: NS.Socket -> MockMsg -> IO ()
sendBoltMsg sock (MockMsg ps) =
  let payload = BS.toStrict (pack ps)
      len     = BS.length payload
      hi      = fromIntegral ((len `shiftR` 8) .&. 0xFF) :: Word8
      lo      = fromIntegral (len .&. 0xFF) :: Word8
  in NSB.sendAll sock (BS.pack [hi, lo] <> payload <> BS.pack [0x00, 0x00])


-- | Build a validated loopback 'Bolty.ValidatedConfig' with TLS disabled.
mkLoopbackConfig
  :: Word16
  -> (Bolty.Config -> Bolty.Config)
  -> IO Bolty.ValidatedConfig
mkLoopbackConfig port tweak = do
  let baseCfg = (def :: Bolty.Config)
        { Bolty.host    = "127.0.0.1"
        , Bolty.port    = port
        , Bolty.use_tls = False
        , Bolty.timeout = 3000
        }
      cfg = tweak baseCfg
  case Bolty.validateConfig cfg of
    Val.Success vc -> pure vc
    Val.Failure e  -> fail ("mkLoopbackConfig failed: " <> show e)
