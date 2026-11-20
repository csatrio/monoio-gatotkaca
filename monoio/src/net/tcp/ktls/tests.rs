//! kTLS on both ends: the server through `into_ktls`, the client a rustls handshake whose secrets
//! go into its own socket's kTLS, so the client can send and receive arbitrary record types.

use std::{
    future::Future,
    io::{self, IoSlice},
    mem::MaybeUninit,
    net::SocketAddr,
    os::fd::AsRawFd,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use rustls::{
    crypto::{
        ring::{cipher_suite as cs, default_provider},
        CryptoProvider,
    },
    pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName},
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, SupportedCipherSuite,
};

use super::{
    sys::{self, CryptoInfo},
    Direction, KtlsStream, KtlsVersion, RecordType,
};
use crate::{net::TcpListener, IoUringDriver, RuntimeBuilder};

const ROOT_CA: &[u8] = include_bytes!("../../../../tests/certs/rootCA.crt");
const SERVER_CERT: &[u8] = include_bytes!("../../../../tests/certs/server.crt");
const SERVER_KEY: &[u8] = include_bytes!("../../../../tests/certs/server.key");
const DOMAIN: &str = "monoio.rs";
const IO_TIMEOUT: Duration = Duration::from_secs(10);

const TLS13: SupportedCipherSuite = cs::TLS13_AES_128_GCM_SHA256;
const TLS12: SupportedCipherSuite = cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256;
const BOTH: [SupportedCipherSuite; 2] = [TLS13, TLS12];

fn provider(suite: SupportedCipherSuite) -> Arc<CryptoProvider> {
    Arc::new(CryptoProvider {
        cipher_suites: vec![suite],
        ..default_provider()
    })
}

fn server_config(suite: SupportedCipherSuite) -> Arc<ServerConfig> {
    let chain = CertificateDer::pem_slice_iter(SERVER_CERT)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(SERVER_KEY).unwrap();
    let mut cfg = ServerConfig::builder_with_provider(provider(suite))
        .with_protocol_versions(&[suite.version()])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
    cfg.enable_secret_extraction = true;
    cfg.require_ems = true;
    cfg.max_early_data_size = 0;
    // No TLS 1.3 tickets: nothing follows the handshake that the client's kernel would see.
    cfg.send_tls13_tickets = 0;
    Arc::new(cfg)
}

fn client_config(suite: SupportedCipherSuite) -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(ROOT_CA).unwrap())
        .unwrap();
    let mut cfg = ClientConfig::builder_with_provider(provider(suite))
        .with_protocol_versions(&[suite.version()])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    cfg.enable_secret_extraction = true;
    Arc::new(cfg)
}

/// The client end, kTLS in both directions on a blocking socket.
struct KClient {
    sock: std::net::TcpStream,
    version: KtlsVersion,
}

impl KClient {
    fn connect(addr: SocketAddr, suite: SupportedCipherSuite) -> Self {
        let mut sock = std::net::TcpStream::connect(addr).unwrap();
        sock.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
        sock.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
        let mut conn =
            ClientConnection::new(client_config(suite), ServerName::try_from(DOMAIN).unwrap())
                .unwrap();
        while conn.is_handshaking() {
            conn.complete_io(&mut sock).unwrap();
        }
        while conn.wants_write() {
            conn.write_tls(&mut sock).unwrap();
        }
        let version = KtlsVersion::from_rustls(conn.protocol_version().unwrap()).unwrap();
        // Buffered rustls has only this one; fine without tickets and key updates.
        #[allow(deprecated)]
        let secrets = conn.dangerous_extract_secrets().unwrap();
        let fd = sock.as_raw_fd();
        sys::set_ulp_tls(fd).unwrap();
        let (seq, ref keys) = secrets.tx;
        sys::set_crypto(
            fd,
            Direction::Tx,
            &CryptoInfo::new(version, keys, seq).unwrap(),
        )
        .unwrap();
        let (seq, ref keys) = secrets.rx;
        sys::set_crypto(
            fd,
            Direction::Rx,
            &CryptoInfo::new(version, keys, seq).unwrap(),
        )
        .unwrap();
        let c = Self { sock, version };
        // The server's "!" says its kernel has the keys: from here on no record can be eaten
        // by its userspace handshake.
        assert_eq!(c.recv(), (RecordType::APPLICATION_DATA, b"!".to_vec()));
        // And ours says the server may go on (and close) without racing our setup.
        c.send_data(b"ok");
        c
    }

    fn send(&self, ty: RecordType, data: &[u8]) {
        let n = sys::send_record(self.sock.as_raw_fd(), ty, &[IoSlice::new(data)]).unwrap();
        assert_eq!(n, data.len());
    }

    fn send_data(&self, data: &[u8]) {
        self.send(RecordType::APPLICATION_DATA, data);
    }

    fn try_recv(&self) -> io::Result<(RecordType, Vec<u8>)> {
        let fd = self.sock.as_raw_fd();
        let mut buf = [MaybeUninit::<u8>::uninit(); 256];
        let deadline = Instant::now() + IO_TIMEOUT;
        loop {
            match sys::recv_record(fd, &mut buf) {
                Ok((n, ty)) => {
                    // SAFETY: `recv_record` initialized the first `n` bytes.
                    let data = unsafe { std::slice::from_raw_parts(buf.as_ptr().cast::<u8>(), n) };
                    return Ok((ty, data.to_vec()));
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "client recv timed out");
                    let mut pfd = libc::pollfd {
                        fd,
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    // SAFETY: one valid pollfd for the duration of the call.
                    unsafe { libc::poll(&mut pfd, 1, 100) };
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn recv(&self) -> (RecordType, Vec<u8>) {
        self.try_recv().unwrap()
    }

    /// Wait until the server closes the connection.
    fn wait_closed(&self) {
        while let Ok((_, data)) = self.try_recv() {
            if data.is_empty() {
                break;
            }
        }
    }
}

/// Connect a kTLS client to a kTLS server over `suite`; run `client` on a thread and `server`
/// on the runtime.
fn with_pair<C, S, F>(suite: SupportedCipherSuite, client: C, server: S)
where
    C: FnOnce(KClient) + Send + 'static,
    S: FnOnce(KtlsStream) -> F,
    F: Future<Output = ()>,
{
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = thread::spawn(move || client(KClient::connect(addr, suite)));
        let (tcp, _) = listener.accept().await.unwrap();
        let mut s = tcp.into_ktls(server_config(suite)).await.unwrap();
        s.write_all(b"!").await.unwrap();
        let mut ok = [0u8; 2];
        let mut got = 0;
        while got < 2 {
            let n = s.read(&mut ok[got..]).await.unwrap();
            assert!(n > 0, "client closed during setup");
            got += n;
        }
        assert_eq!(&ok, b"ok");
        server(s).await;
        let deadline = Instant::now() + Duration::from_secs(20);
        while !handle.is_finished() {
            assert!(Instant::now() < deadline, "client thread hung");
            crate::time::sleep(Duration::from_millis(2)).await;
        }
        if let Err(p) = handle.join() {
            std::panic::resume_unwind(p);
        }
    });
}

async fn read_err(s: &mut KtlsStream) -> io::Error {
    let mut buf = [0u8; 64];
    match s.read(&mut buf).await {
        Ok(n) => panic!("read returned {:?}", &buf[..n]),
        Err(e) => e,
    }
}

#[test]
fn warning_alert_is_skipped() {
    for suite in BOTH {
        with_pair(
            suite,
            |c| {
                c.send(RecordType::ALERT, &[1, 90]);
                c.send_data(b"abc");
                c.wait_closed();
            },
            |mut s| async move {
                let mut buf = [0u8; 64];
                let n = s.read(&mut buf).await.unwrap();
                assert_eq!(&buf[..n], b"abc");
            },
        );
    }
}

#[test]
fn fatal_alert_aborts() {
    for suite in BOTH {
        with_pair(
            suite,
            |c| {
                c.send(RecordType::ALERT, &[2, 40]);
                c.wait_closed();
            },
            |mut s| async move {
                let e = read_err(&mut s).await;
                assert_eq!(e.kind(), io::ErrorKind::ConnectionAborted, "{e}");
            },
        );
    }
}

/// TLS 1.3 treats every alert but close_notify and user_canceled as fatal, whatever its level
/// (RFC 8446 §6); TLS 1.2 skips warning alerts. A failed read stays failed.
#[test]
fn warning_alert_fatal_in_tls13_only_and_sticky() {
    with_pair(
        TLS13,
        |c| {
            c.send(RecordType::ALERT, &[1, 40]);
            c.send_data(b"late");
            c.wait_closed();
        },
        |mut s| async move {
            let e = read_err(&mut s).await;
            assert_eq!(e.kind(), io::ErrorKind::ConnectionAborted, "{e}");
            // The data behind the alert is not served: the error sticks.
            let e = read_err(&mut s).await;
            assert_eq!(e.kind(), io::ErrorKind::ConnectionAborted, "{e}");
        },
    );
    with_pair(
        TLS12,
        |c| {
            c.send(RecordType::ALERT, &[1, 100]);
            c.send_data(b"abc");
            c.wait_closed();
        },
        |mut s| async move {
            let mut buf = [0u8; 64];
            let n = s.read(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"abc");
        },
    );
}

#[test]
fn tls12_renegotiation_refused_with_alert() {
    for msg in [[1u8, 0, 0, 0], [0, 0, 0, 0]] {
        with_pair(
            TLS12,
            move |c| {
                assert_eq!(c.version, KtlsVersion::Tls12);
                c.send(RecordType::HANDSHAKE, &msg);
                assert_eq!(c.recv(), (RecordType::ALERT, vec![2, 10]));
                c.wait_closed();
            },
            |mut s| async move {
                let e = read_err(&mut s).await;
                assert_eq!(e.kind(), io::ErrorKind::ConnectionAborted, "{e}");
            },
        );
    }
}

#[test]
fn tls13_unexpected_post_handshake_message() {
    with_pair(
        TLS13,
        |c| {
            assert_eq!(c.version, KtlsVersion::Tls13);
            // NewSessionTicket sent to a server.
            c.send(RecordType::HANDSHAKE, &[4, 0, 0, 0]);
            c.wait_closed();
        },
        |mut s| async move {
            let e = read_err(&mut s).await;
            assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
        },
    );
}

#[test]
fn change_cipher_spec_is_invalid() {
    for suite in BOTH {
        with_pair(
            suite,
            |c| {
                c.send(RecordType::CHANGE_CIPHER_SPEC, &[1]);
                c.wait_closed();
            },
            |mut s| async move {
                let e = read_err(&mut s).await;
                assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
            },
        );
    }
}

#[test]
fn control_record_through_one_byte_buffer() {
    for suite in BOTH {
        with_pair(
            suite,
            |c| {
                c.send(RecordType::ALERT, &[1, 90]);
                c.send_data(b"xyz");
                c.wait_closed();
            },
            |mut s| async move {
                for want in *b"xyz" {
                    let mut b = [0u8; 1];
                    assert_eq!(s.read(&mut b).await.unwrap(), 1);
                    assert_eq!(b[0], want);
                }
            },
        );
    }
}

#[test]
fn close_notify_after_data() {
    for suite in BOTH {
        with_pair(
            suite,
            |c| {
                c.send_data(b"data");
                c.send(RecordType::ALERT, &[1, 0]);
                c.wait_closed();
            },
            |mut s| async move {
                // Let both records arrive before the first read.
                crate::time::sleep(Duration::from_millis(50)).await;
                let mut buf = [0u8; 64];
                let n = s.read(&mut buf).await.unwrap();
                assert_eq!(&buf[..n], b"data");
                assert_eq!(s.read(&mut buf).await.unwrap(), 0);
                assert!(s.is_read_closed());
                assert_eq!(s.read(&mut buf).await.unwrap(), 0);
            },
        );
    }
}

#[test]
fn server_sends_alert_record() {
    for suite in BOTH {
        with_pair(
            suite,
            |c| {
                assert_eq!(c.recv(), (RecordType::ALERT, vec![1, 90]));
                c.wait_closed();
            },
            |mut s| async move {
                let n = s.send_record(RecordType::ALERT, &[1, 90]).await.unwrap();
                assert_eq!(n, 2);
            },
        );
    }
}

/// The TCP stream ends after data without close_notify: `UnexpectedEof` (a possible truncation,
/// as with rustls/tokio-rustls), on every read; never a clean `Ok(0)`.
#[test]
fn eof_without_close_notify_is_unexpected() {
    for suite in BOTH {
        with_pair(
            suite,
            |c| {
                c.send_data(b"data");
                c.sock.shutdown(std::net::Shutdown::Write).unwrap();
                c.wait_closed();
            },
            |mut s| async move {
                crate::time::sleep(Duration::from_millis(50)).await;
                let mut buf = [0u8; 64];
                let n = s.read(&mut buf).await.unwrap();
                assert_eq!(&buf[..n], b"data");
                for _ in 0..2 {
                    let e = read_err(&mut s).await;
                    assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof, "{e}");
                }
                assert!(!s.is_read_closed());
            },
        );
    }
}

/// close_notify, then the TCP FIN: a clean end of stream (`Ok(0)`), also on later reads.
#[test]
fn close_notify_then_fin_is_clean_eof() {
    for suite in BOTH {
        with_pair(
            suite,
            |c| {
                c.send_data(b"data");
                c.send(RecordType::ALERT, &[1, 0]);
                c.sock.shutdown(std::net::Shutdown::Write).unwrap();
                c.wait_closed();
            },
            |mut s| async move {
                crate::time::sleep(Duration::from_millis(50)).await;
                let mut buf = [0u8; 64];
                let n = s.read(&mut buf).await.unwrap();
                assert_eq!(&buf[..n], b"data");
                assert_eq!(s.read(&mut buf).await.unwrap(), 0);
                assert!(s.is_read_closed());
                assert_eq!(s.read(&mut buf).await.unwrap(), 0);
            },
        );
    }
}

/// The drain ledger (`drain.rs`, issue #1390) balances exactly once TCP has every record: TCP's
/// byte count since the key went in equals plaintext + records × overhead, for each version and
/// cipher, across large writes, many-slice vectored writes, control records and a TLS 1.3
/// KeyUpdate. (An overcount would make `shutdown` and the close wait for nothing; an undercount
/// would let them run while the kernel still holds records.)
#[test]
fn tx_ledger_balances_exactly() {
    const BIG: usize = 100_000;
    const SLICES: usize = 40;
    const SLICE: usize = 37;
    const READ: usize = BIG + SLICES * SLICE + 3;
    for suite in [
        cs::TLS13_AES_128_GCM_SHA256,
        cs::TLS13_AES_256_GCM_SHA384,
        cs::TLS13_CHACHA20_POLY1305_SHA256,
        cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
        cs::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        cs::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
    ] {
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        with_pair(
            suite,
            move |c| {
                let mut got = 0;
                while got < READ {
                    let (ty, data) = c.recv();
                    assert_eq!(ty, RecordType::APPLICATION_DATA, "{suite:?}");
                    assert!(!data.is_empty(), "{suite:?}: EOF after {got}");
                    got += data.len();
                }
                assert_eq!(got, READ, "{suite:?}");
                // Read no further (a KeyUpdate would need the next key); keep the socket open
                // until the server has checked.
                done_rx.recv_timeout(IO_TIMEOUT).unwrap();
            },
            |mut s| async move {
                s.write_all(&vec![7u8; BIG]).await.unwrap();
                let piece = [9u8; SLICE];
                let slices = [IoSlice::new(&piece); SLICES];
                // 1480 bytes into a send buffer the client keeps draining: one call takes all.
                let n = s.write_vectored(&slices).await.unwrap();
                assert_eq!(n, SLICES * SLICE, "{suite:?}");
                assert_eq!(
                    s.send_record(RecordType::APPLICATION_DATA, b"rec")
                        .await
                        .unwrap(),
                    3
                );
                if s.version() == KtlsVersion::Tls13 {
                    s.request_key_update(false).unwrap();
                    s.flush().await.unwrap();
                    assert_eq!(s.tx_key_updates(), 1);
                    s.write_all(b"after the KeyUpdate").await.unwrap();
                }
                let deadline = Instant::now() + IO_TIMEOUT;
                let (tcp, wire) = loop {
                    let (tcp, wire) = s.tx_balance();
                    if tcp >= wire || Instant::now() > deadline {
                        break (tcp, wire);
                    }
                    crate::time::sleep(Duration::from_millis(5)).await;
                };
                assert_eq!(tcp, wire, "{suite:?}: TCP bytes vs record bytes");
                done_tx.send(()).unwrap();
            },
        );
    }
}
