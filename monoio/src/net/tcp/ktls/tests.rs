//! kTLS on both ends: the server through `into_ktls`, the client a rustls handshake whose secrets
//! go into its own socket's kTLS, so the client can send and receive arbitrary record types.

use std::{
    future::Future,
    io::{self, IoSlice},
    mem::MaybeUninit,
    net::SocketAddr,
    os::fd::AsRawFd,
    sync::{mpsc, Arc},
    thread,
    time::{Duration, Instant},
};

use rustls::{
    crypto::{
        aws_lc_rs::{cipher_suite as cs, default_provider},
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

// ---- the drop linger (`drain::linger_close`): its bounds and runtime shutdown ----

/// What the peer of a lingering socket sees.
#[derive(Debug, PartialEq)]
enum PeerSees {
    Open,
    Fin,
    Reset,
}

fn peer_sees(peer: &mut std::net::TcpStream) -> PeerSees {
    use std::io::Read;
    let mut b = [0u8; 1];
    match peer.read(&mut b) {
        Ok(0) => PeerSees::Fin,
        Ok(n) => panic!("unexpected {n} bytes"),
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => PeerSees::Open,
        Err(e) if e.kind() == io::ErrorKind::ConnectionReset => PeerSees::Reset,
        Err(e) => panic!("peer read: {e}"),
    }
}

/// A plain TCP pair: the engine end and a non-blocking std peer.
async fn tcp_pair() -> (crate::net::TcpStream, std::net::TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    peer.set_nonblocking(true).unwrap();
    let (io, _) = listener.accept().await.unwrap();
    (io, peer)
}

/// Lets the runtime run (and submit the close) until the peer sees something other than
/// `Open`, for at most 3 s of real time; returns what it saw last. Never parks the runtime, so
/// a paused clock does not auto-advance.
async fn settle(peer: &mut std::net::TcpStream) -> PeerSees {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        crate::task::yield_now().await;
        let seen = peer_sees(peer);
        if seen != PeerSees::Open || Instant::now() > deadline {
            return seen;
        }
        thread::sleep(Duration::from_millis(1));
    }
}

/// The peer stays `Open` through a few rounds of the runtime.
async fn still_open(peer: &mut std::net::TcpStream) {
    for _ in 0..20 {
        crate::task::yield_now().await;
        thread::sleep(Duration::from_millis(1));
        assert_eq!(peer_sees(peer), PeerSees::Open);
    }
}

fn set_linger(fd: i32, secs: Option<i32>) {
    let l = libc::linger {
        l_onoff: secs.is_some() as i32,
        l_linger: secs.unwrap_or(0),
    };
    // SAFETY: `l` is a live `linger` on the stack and the length is its size; read-only.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            &l as *const libc::linger as *const libc::c_void,
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "{}", io::Error::last_os_error());
}

#[cfg(feature = "test-util")]
fn paused_runtime() -> crate::Runtime<crate::time::TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .start_paused(true)
        .build()
        .unwrap()
}

/// `SO_LINGER` off: a dropped stream whose records never reach TCP keeps its socket for
/// `DROP_LINGER` (30 s, virtual clock) and not longer.
#[cfg(feature = "test-util")]
#[test]
fn drop_linger_is_bounded_by_30s() {
    use super::drain::{linger_close, DrainTarget, DROP_LINGER};
    assert_eq!(DROP_LINGER, Duration::from_secs(30));
    paused_runtime().block_on(async {
        let (io, mut peer) = tcp_pair().await;
        assert!(linger_close(io, DrainTarget::never()), "must linger");
        still_open(&mut peer).await;
        crate::time::advance(DROP_LINGER - Duration::from_secs(1)).await;
        still_open(&mut peer).await;
        crate::time::advance(Duration::from_secs(2)).await;
        assert_eq!(settle(&mut peer).await, PeerSees::Fin);
    });
}

/// `SO_LINGER` on with N seconds bounds the wait by N seconds instead.
#[cfg(feature = "test-util")]
#[test]
fn drop_linger_follows_so_linger_seconds() {
    use super::drain::{linger_close, DrainTarget};
    paused_runtime().block_on(async {
        let (io, mut peer) = tcp_pair().await;
        set_linger(io.as_raw_fd(), Some(3));
        assert!(linger_close(io, DrainTarget::never()), "must linger");
        crate::time::advance(Duration::from_secs(2)).await;
        still_open(&mut peer).await;
        crate::time::advance(Duration::from_secs(2)).await;
        assert_eq!(settle(&mut peer).await, PeerSees::Fin);
    });
}

/// `SO_LINGER` 0 asks for an abortive close: no linger, the socket is reset at once.
#[test]
fn drop_with_so_linger_zero_closes_at_once() {
    use super::drain::{linger_close, DrainTarget};
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async {
        let (io, mut peer) = tcp_pair().await;
        set_linger(io.as_raw_fd(), Some(0));
        assert!(!linger_close(io, DrainTarget::never()), "must not linger");
        assert_eq!(settle(&mut peer).await, PeerSees::Reset);
    });
}

/// A lingering socket does not hold up runtime shutdown: dropping the runtime drops the drain
/// task with the other tasks, which closes the socket (E-DROP / ZC-CLOSE-DELAY).
#[test]
fn runtime_drop_closes_a_lingering_socket() {
    use super::drain::{linger_close, DrainTarget};
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    let mut peer = rt.block_on(async {
        let (io, mut peer) = tcp_pair().await;
        assert!(linger_close(io, DrainTarget::never()), "must linger");
        still_open(&mut peer).await;
        peer
    });
    // The drain task is still pending (30 s bound, real clock).
    assert_eq!(peer_sees(&mut peer), PeerSees::Open);
    let start = Instant::now();
    drop(rt);
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "runtime drop took {:?}",
        start.elapsed()
    );
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match peer_sees(&mut peer) {
            PeerSees::Open => {
                assert!(
                    Instant::now() < deadline,
                    "socket not closed by runtime drop"
                );
                thread::sleep(Duration::from_millis(1));
            }
            seen => {
                assert_eq!(seen, PeerSees::Fin);
                break;
            }
        }
    }
}

/// A `KtlsStream` with records held, as its drop sees it: dropping it hands the socket to
/// `linger_close` (with a target never reached) and records what that returned.
struct Held {
    io: Option<crate::net::TcpStream>,
    lingered: Arc<std::sync::Mutex<Option<bool>>>,
}

impl Held {
    fn new(io: crate::net::TcpStream) -> (Self, Arc<std::sync::Mutex<Option<bool>>>) {
        let lingered = Arc::new(std::sync::Mutex::new(None));
        let held = Self {
            io: Some(io),
            lingered: lingered.clone(),
        };
        (held, lingered)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        use super::drain::{linger_close, DrainTarget};
        let io = self.io.take().unwrap();
        *self.lingered.lock().unwrap() = Some(linger_close(io, DrainTarget::never()));
    }
}

/// Polls the peer until it sees the socket closed, for at most 1 s; it must be a FIN.
fn closed_within_1s(peer: &mut std::net::TcpStream) {
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match peer_sees(peer) {
            PeerSees::Open => {
                assert!(
                    Instant::now() < deadline,
                    "socket not closed by runtime drop"
                );
                thread::sleep(Duration::from_millis(1));
            }
            seen => {
                assert_eq!(seen, PeerSees::Fin);
                return;
            }
        }
    }
}

/// A stream with records held, dropped while the runtime shuts its tasks down (its task is
/// dropped by the runtime's drop), closes at once: no drain task is spawned then.
#[test]
fn runtime_drop_closes_a_stream_dropped_in_shutdown() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    let (mut peer, lingered) = rt.block_on(async {
        let (io, peer) = tcp_pair().await;
        let (held, lingered) = Held::new(io);
        drop(crate::spawn(async move {
            let _held = held;
            std::future::pending::<()>().await;
        }));
        // The task runs once and parks.
        crate::task::yield_now().await;
        (peer, lingered)
    });
    assert_eq!(peer_sees(&mut peer), PeerSees::Open);
    assert_eq!(
        *lingered.lock().unwrap(),
        None,
        "dropped before the runtime"
    );
    let start = Instant::now();
    drop(rt);
    let took = start.elapsed();
    assert!(took < Duration::from_secs(1), "runtime drop took {took:?}");
    assert_eq!(
        *lingered.lock().unwrap(),
        Some(false),
        "must close at once during shutdown"
    );
    closed_within_1s(&mut peer);
}

/// The same under the shim's multi-thread runtime: a worker aborts its tasks while its ring
/// still runs, so the drop may linger in a local task, which goes with the worker's runtime.
#[cfg(feature = "sync")]
#[test]
fn compat_runtime_drop_closes_a_stream_dropped_in_shutdown() {
    use crate::multi_thread::compat;
    let rt = compat::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (mut peer, lingered) = rt.block_on(async {
        // Accepted on `block_on`'s ring (an accept is not `Send`), then moved to a worker.
        let (io, peer) = tcp_pair().await;
        let (held, lingered) = Held::new(io);
        let (tx, rx) = std::sync::mpsc::channel();
        drop(compat::spawn(async move {
            let _held = held;
            tx.send(()).unwrap();
            std::future::pending::<()>().await;
        }));
        // Not a blocking wait: the spawn reaches the worker with this ring's next submission.
        let deadline = Instant::now() + IO_TIMEOUT;
        while rx.try_recv().is_err() {
            assert!(Instant::now() < deadline, "the task never ran");
            crate::time::sleep(Duration::from_millis(1)).await;
        }
        (peer, lingered)
    });
    // The task holds the stream and is parked on its worker.
    assert_eq!(peer_sees(&mut peer), PeerSees::Open);
    assert_eq!(
        *lingered.lock().unwrap(),
        None,
        "dropped before the runtime"
    );
    let start = Instant::now();
    drop(rt);
    let took = start.elapsed();
    let lingered = *lingered.lock().unwrap();
    println!("compat runtime drop took {took:?}, linger_close returned {lingered:?}");
    assert!(took < Duration::from_secs(1), "runtime drop took {took:?}");
    // Observed: `Some(true)` (the abort runs with the worker's ring up, the drain task lingers
    // until the worker's runtime drops), the drop ~1-2 ms. Only the close is guaranteed.
    assert!(lingered.is_some(), "the task's drop never ran");
    closed_within_1s(&mut peer);
}

// A stream moved to another thread's runtime and dropped there (review comment 526): the drain
// task runs on that runtime (B), while the readiness poll and the fixed slot stay on the ring the
// stream was used on (A). B's drop of `io` closes the fd on B and posts their release to A.

type Pair = (crate::net::TcpStream, std::net::TcpStream);

/// Runtime A on a thread of its own: a stream whose IO went through A's ring (a fixed slot, a
/// send, a readiness poll left armed by a timed-out `readable`), sent to `to`. A keeps driving
/// its ring until `done` says so or is dropped, then the thread drops the runtime.
fn spawn_runtime_a(to: mpsc::Sender<Pair>, done: mpsc::Receiver<()>) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut rt = RuntimeBuilder::<IoUringDriver>::new()
            .enable_timer()
            .with_fixed_files(8)
            .build()
            .unwrap();
        rt.block_on(async move {
            use std::io::Read;

            use crate::io::AsyncWriteRentExt;
            let (mut io, mut peer) = tcp_pair().await;
            io.register_fixed().unwrap();
            assert!(io.is_fixed());
            let (res, _) = io.write_all(b"abc").await;
            res.unwrap();
            let mut got = [0u8; 3];
            let mut n = 0;
            let deadline = Instant::now() + IO_TIMEOUT;
            while n < 3 {
                match peer.read(&mut got[n..]) {
                    Ok(m) => n += m,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "peer got {n} bytes");
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(e) => panic!("peer read: {e}"),
                }
            }
            assert_eq!(&got, b"abc");
            // The peer sends nothing: the wait times out, its poll stays armed on A's ring.
            let wait = crate::time::timeout(Duration::from_millis(5), io.readable());
            assert!(wait.await.is_err(), "nothing to read");
            to.send((io, peer)).unwrap();
            while let Err(mpsc::TryRecvError::Empty) = done.try_recv() {
                crate::time::sleep(Duration::from_millis(1)).await;
            }
        });
    })
}

/// `SO_LINGER` 1 s on a stream moved from runtime A to runtime B (virtual clock): the drain task
/// on B keeps the socket open for 1 s, then closes it on B; the poll and slot on A, still
/// running, are released there and the peer sees FIN.
#[cfg(feature = "test-util")]
#[test]
fn linger_of_a_stream_moved_to_another_runtime_closes_there() {
    use super::drain::{linger_close, DrainTarget};
    let (to_b, from_a) = mpsc::channel();
    let (done_a, done) = mpsc::channel();
    let a = spawn_runtime_a(to_b, done);
    let b = thread::spawn(move || {
        paused_runtime().block_on(async move {
            let (io, mut peer) = from_a.recv().unwrap();
            // The slot belongs to A's ring: here the fd is used.
            assert!(!io.is_fixed());
            set_linger(io.as_raw_fd(), Some(1));
            assert!(linger_close(io, DrainTarget::never()), "must linger");
            still_open(&mut peer).await;
            crate::time::advance(Duration::from_millis(500)).await;
            still_open(&mut peer).await;
            crate::time::advance(Duration::from_secs(1)).await;
            assert_eq!(settle(&mut peer).await, PeerSees::Fin);
        });
        drop(done_a);
    });
    b.join().unwrap();
    a.join().unwrap();
}

/// Default linger (30 s) on a stream moved from runtime A to runtime B; B is dropped meanwhile.
/// `a_first`: A's runtime is dropped (its thread ends) before B, while the stream lingers on B.
/// Neither drop panics or waits, and the peer sees FIN within 1 s of B's drop.
fn runtime_drop_with_the_stream_on_another_runtime(a_first: bool) {
    use super::drain::{linger_close, DrainTarget};
    let (to_b, from_a) = mpsc::channel();
    let (done_a, done) = mpsc::channel();
    let a = spawn_runtime_a(to_b, done);
    let b = thread::spawn(move || {
        let mut rt = RuntimeBuilder::<IoUringDriver>::new()
            .enable_timer()
            .build()
            .unwrap();
        let mut peer = rt.block_on(async move {
            let (io, mut peer) = from_a.recv().unwrap();
            assert!(linger_close(io, DrainTarget::never()), "must linger");
            still_open(&mut peer).await;
            peer
        });
        if a_first {
            drop(done_a);
            a.join().unwrap();
            // A's ring is gone with its poll and slot; the task on B still holds the fd.
            assert_eq!(peer_sees(&mut peer), PeerSees::Open);
            let start = Instant::now();
            drop(rt);
            assert!(
                start.elapsed() < Duration::from_secs(1),
                "{:?}",
                start.elapsed()
            );
            closed_within_1s(&mut peer);
        } else {
            assert_eq!(peer_sees(&mut peer), PeerSees::Open);
            let start = Instant::now();
            drop(rt);
            assert!(
                start.elapsed() < Duration::from_secs(1),
                "{:?}",
                start.elapsed()
            );
            // A, still running, releases its poll and slot.
            closed_within_1s(&mut peer);
            drop(done_a);
            a.join().unwrap();
        }
    });
    b.join().unwrap();
}

#[test]
fn runtime_drop_closes_a_stream_lingering_on_another_runtime() {
    runtime_drop_with_the_stream_on_another_runtime(false);
}

#[test]
fn runtime_drop_closes_a_stream_lingering_after_its_first_runtime_is_gone() {
    runtime_drop_with_the_stream_on_another_runtime(true);
}

// ---- the drain target and a pending socket error (`DrainTarget::reached`, POLLERR) ----

/// How the client makes the server's kernel fail the receive side.
#[derive(Clone, Copy, Debug, PartialEq)]
enum BadRecord {
    /// A well-formed application-data record whose payload is garbage: it fails authentication
    /// when the server's kernel decrypts it, i.e. in the server's `recv`.
    BadMac,
    /// A record header whose length exceeds the maximum: the kernel's record parser rejects it
    /// as soon as the header arrives, without any `recv`.
    Oversized,
}

impl BadRecord {
    fn bytes(self) -> Vec<u8> {
        match self {
            // Longer than any cipher's overhead, so the parser takes it as a record.
            Self::BadMac => [&[0x17, 0x03, 0x03, 0x00, 0x40][..], &[0xa5; 0x40]].concat(),
            // The header plus the TLS 1.2 explicit nonce: the parser looks at a record only
            // once it has the header and the nonce (`prot->prepend_size`).
            Self::Oversized => [&[0x17, 0x03, 0x03, 0xff, 0xff][..], &[0xa5; 8]].concat(),
        }
    }
}

/// A plain rustls client (no kTLS): handshake, read the server's "!" (its kernel has the keys
/// from then on), write `bad` straight onto the TCP socket, report `sent`, then keep the socket
/// open until `done`.
fn bad_record_client(
    addr: SocketAddr,
    suite: SupportedCipherSuite,
    bad: Vec<u8>,
    sent: mpsc::Sender<()>,
    done: mpsc::Receiver<()>,
) {
    use std::io::{Read, Write};
    let mut sock = std::net::TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    let mut conn =
        ClientConnection::new(client_config(suite), ServerName::try_from(DOMAIN).unwrap()).unwrap();
    while conn.is_handshaking() {
        conn.complete_io(&mut sock).unwrap();
    }
    while conn.wants_write() {
        conn.write_tls(&mut sock).unwrap();
    }
    let mut bang = [0u8; 1];
    loop {
        match conn.reader().read(&mut bang) {
            Ok(1) => break,
            Ok(n) => panic!("read {n} bytes"),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("read: {e}"),
        }
        assert!(conn.read_tls(&mut sock).unwrap() > 0, "server closed early");
        conn.process_new_packets().unwrap();
    }
    assert_eq!(&bang, b"!");
    sock.write_all(&bad).unwrap();
    sent.send(()).unwrap();
    let _ = done.recv_timeout(IO_TIMEOUT);
}

/// `DrainTarget::reached` once the socket has an error pending (`sk_err`, POLLERR) while TCP is
/// still ESTABLISHED: the kernel's later pushes of held records would fail, so a lingering
/// close must not wait for them. The target is one TCP never reaches while open, so only the
/// POLLERR branch of `sys::tcp_tx_at_most` can make it true.
///
/// Two ways to get `sk_err` set, checked where each leaves it pending:
/// - `BadMac`: the failed decryption in `recv` sets `sk_err` (`tls_err_abort`) and returns the
///   error directly, so `sk_err` stays set after the read (before it: no error, not reached);
/// - `Oversized`: the record parser sets `sk_err` when the header arrives, before any read (a
///   read then returns it through `sock_error`, which clears it).
#[test]
fn drain_target_reached_on_pending_socket_error() {
    use super::drain::DrainTarget;
    for suite in BOTH {
        for bad in [BadRecord::BadMac, BadRecord::Oversized] {
            let what = format!("{suite:?}, {bad:?}");
            let (sent_tx, sent_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel::<()>();
            let mut rt = RuntimeBuilder::<IoUringDriver>::new()
                .enable_timer()
                .build()
                .unwrap();
            rt.block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = listener.local_addr().unwrap();
                let client = thread::spawn(move || {
                    bad_record_client(addr, suite, bad.bytes(), sent_tx, done_rx)
                });
                let (tcp, _) = listener.accept().await.unwrap();
                let mut s = tcp.into_ktls(server_config(suite)).await.unwrap();
                let fd = s.as_raw_fd();
                // Control: an open, healthy connection does not reach the target.
                assert!(!DrainTarget::never().reached(fd), "{what}: before");
                s.write_all(b"!").await.unwrap();
                sent_rx.recv_timeout(IO_TIMEOUT).unwrap();
                // Let the record arrive (loopback: well within this).
                crate::time::sleep(Duration::from_millis(50)).await;
                let pending = |when: &str| {
                    let tcp = sys::tcp_tx(fd).unwrap();
                    assert!(tcp.open, "{what}: {when}: TCP left ESTABLISHED: {tcp:?}");
                    assert!(
                        DrainTarget::never().reached(fd),
                        "{what}: {when}: no POLLERR"
                    );
                };
                match bad {
                    BadRecord::BadMac => {
                        // Not decrypted yet: no error.
                        assert!(!DrainTarget::never().reached(fd), "{what}: before the read");
                        let err = read_err(&mut s).await;
                        assert!(err.to_string().contains("bad MAC"), "{what}: {err}");
                        pending("after the read");
                    }
                    BadRecord::Oversized => {
                        pending("before any read");
                        let err = read_err(&mut s).await;
                        assert!(err.to_string().contains("too large"), "{what}: {err}");
                    }
                }
                drop(done_tx);
                while !client.is_finished() {
                    crate::time::sleep(Duration::from_millis(2)).await;
                }
                if let Err(p) = client.join() {
                    std::panic::resume_unwind(p);
                }
            });
        }
    }
}

// ---- the drop linger's cap (#1392) and its discarding of inbound data (#1393) ----

/// Restores this thread's linger cap when a test ends (also on a panic).
struct LingerMax;

impl LingerMax {
    fn set(max: usize) -> Self {
        super::drain::set_linger_max(max);
        Self
    }
}

impl Drop for LingerMax {
    fn drop(&mut self) {
        super::drain::reset_linger_max();
    }
}

/// Both linger budgets of this thread are back to 0: every slot taken was given back, to the
/// budget it was counted in (review #946 comment 528). Call it once nothing can linger any more
/// (after the runtime's drop).
fn assert_no_linger_slots() {
    use super::drain::{lingering_held, lingering_shut};
    assert_eq!(
        (lingering_held(), lingering_shut()),
        (0, 0),
        "linger slots not given back (records held, after SHUT_WR)"
    );
}

/// A runtime keeps at most its cap of sockets lingering: the next dropped stream closes at once
/// (FIN), the lingering ones stay open; once they end, their slots are free again.
#[cfg(feature = "test-util")]
#[test]
fn drop_linger_is_capped_per_runtime() {
    use super::drain::{linger_close, lingering, DrainTarget, DROP_LINGER, DROP_LINGER_MAX};
    assert_eq!(DROP_LINGER_MAX, 256);
    let _max = LingerMax::set(2);
    paused_runtime().block_on(async {
        let (a, mut peer_a) = tcp_pair().await;
        let (b, mut peer_b) = tcp_pair().await;
        let (c, mut peer_c) = tcp_pair().await;
        assert!(linger_close(a, DrainTarget::never()), "first must linger");
        assert!(linger_close(b, DrainTarget::never()), "second must linger");
        assert_eq!(lingering(), 2);
        assert!(
            !linger_close(c, DrainTarget::never()),
            "third is over the cap"
        );
        assert_eq!(lingering(), 2);
        assert_eq!(settle(&mut peer_c).await, PeerSees::Fin);
        still_open(&mut peer_a).await;
        still_open(&mut peer_b).await;
        // Both lingers end by their bound and give their slots back.
        crate::time::advance(DROP_LINGER + Duration::from_secs(1)).await;
        assert_eq!(settle(&mut peer_a).await, PeerSees::Fin);
        assert_eq!(settle(&mut peer_b).await, PeerSees::Fin);
        assert_eq!(lingering(), 0);
        let (d, mut peer_d) = tcp_pair().await;
        assert!(
            linger_close(d, DrainTarget::never()),
            "a freed slot is used again"
        );
        assert_eq!(lingering(), 1);
        still_open(&mut peer_d).await;
    });
}

/// The runtime's drop releases the slots of the linger tasks it drops.
#[test]
fn runtime_drop_releases_linger_slots() {
    use super::drain::{linger_close, lingering, DrainTarget};
    let _max = LingerMax::set(1);
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    let mut peer = rt.block_on(async {
        let (io, peer) = tcp_pair().await;
        assert!(linger_close(io, DrainTarget::never()), "must linger");
        assert_eq!(lingering(), 1);
        peer
    });
    drop(rt);
    assert_eq!(lingering(), 0);
    closed_within_1s(&mut peer);
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async {
        let (io, _peer) = tcp_pair().await;
        assert!(
            linger_close(io, DrainTarget::never()),
            "the slot is free again"
        );
    });
}

/// Under the shim's multi-thread runtime the cap is per worker: a worker at its cap closes the
/// next dropped stream at once.
#[cfg(feature = "sync")]
#[test]
fn compat_worker_caps_its_lingering_sockets() {
    use crate::multi_thread::compat;
    let rt = compat::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        // Accepted on `block_on`'s ring (an accept is not `Send`), then moved to the worker.
        let (a, mut peer_a) = tcp_pair().await;
        let (b, mut peer_b) = tcp_pair().await;
        let (tx, rx) = std::sync::mpsc::channel();
        drop(compat::spawn(async move {
            use super::drain::{linger_close, lingering, set_linger_max, DrainTarget};
            // On the worker's thread: its runtime's cap.
            set_linger_max(1);
            let first = linger_close(a, DrainTarget::never());
            let second = linger_close(b, DrainTarget::never());
            tx.send((first, second, lingering())).unwrap();
        }));
        let deadline = Instant::now() + IO_TIMEOUT;
        let got = loop {
            if let Ok(got) = rx.try_recv() {
                break got;
            }
            assert!(Instant::now() < deadline, "the task never ran");
            crate::time::sleep(Duration::from_millis(1)).await;
        };
        assert_eq!(
            got,
            (true, false, 1),
            "(first lingers, second closes, lingering)"
        );
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match peer_sees(&mut peer_b) {
                PeerSees::Open => {
                    assert!(Instant::now() < deadline, "over the cap: not closed");
                    crate::time::sleep(Duration::from_millis(1)).await;
                }
                seen => {
                    assert_eq!(seen, PeerSees::Fin);
                    break;
                }
            }
        }
        assert_eq!(peer_sees(&mut peer_a), PeerSees::Open);
    });
}

/// Writes all of `data` from the non-blocking peer, letting the runtime run while it can't.
async fn peer_write_all(peer: &mut std::net::TcpStream, mut data: &[u8]) {
    use std::io::Write;
    let deadline = Instant::now() + Duration::from_secs(3);
    while !data.is_empty() {
        match peer.write(data) {
            Ok(n) => data = &data[n..],
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "peer write stuck");
                crate::task::yield_now().await;
                thread::sleep(Duration::from_millis(1));
            }
            Err(e) => panic!("peer write: {e}"),
        }
    }
}

/// Data the peer sends during the linger is read and discarded, so the close at its end sends
/// FIN; unread, it would make the close send RST (and drop TCP's send queue).
#[cfg(feature = "test-util")]
#[test]
fn drop_linger_discards_inbound_data_then_fin() {
    use super::drain::{linger_close, DrainTarget, DROP_LINGER};
    paused_runtime().block_on(async {
        let (io, mut peer) = tcp_pair().await;
        assert!(linger_close(io, DrainTarget::never()), "must linger");
        // Some while the task waits for readiness, more than its scratch buffer in one go.
        peer_write_all(&mut peer, b"GET / HTTP/1.1\r\n\r\n").await;
        still_open(&mut peer).await;
        peer_write_all(&mut peer, &[7u8; 100 << 10]).await;
        still_open(&mut peer).await;
        // Right before the bound: what the readiness has not delivered yet goes in the last pass.
        peer_write_all(&mut peer, b"last").await;
        crate::time::advance(DROP_LINGER + Duration::from_secs(1)).await;
        assert_eq!(settle(&mut peer).await, PeerSees::Fin);
    });
}

/// The peer's FIN during the linger ends the discarding (end of stream), not the linger: the
/// socket stays open until the bound, then closes with FIN.
#[cfg(feature = "test-util")]
#[test]
fn drop_linger_keeps_lingering_after_peer_fin() {
    use std::io::Write;

    use super::drain::{linger_close, DrainTarget, DROP_LINGER};
    paused_runtime().block_on(async {
        let (io, mut peer) = tcp_pair().await;
        assert!(linger_close(io, DrainTarget::never()), "must linger");
        peer.write_all(b"bye").unwrap();
        peer.shutdown(std::net::Shutdown::Write).unwrap();
        still_open(&mut peer).await;
        crate::time::advance(DROP_LINGER - Duration::from_secs(1)).await;
        still_open(&mut peer).await;
        crate::time::advance(Duration::from_secs(2)).await;
        assert_eq!(settle(&mut peer).await, PeerSees::Fin);
    });
}

/// A peer reset during the linger ends it at once (nothing can be delivered any more) and gives
/// the slot back, without the clock moving.
#[cfg(feature = "test-util")]
#[test]
fn drop_linger_ends_on_peer_reset() {
    use super::drain::{linger_close, lingering, DrainTarget};
    paused_runtime().block_on(async {
        let (io, peer) = tcp_pair().await;
        assert!(linger_close(io, DrainTarget::never()), "must linger");
        assert_eq!(lingering(), 1);
        set_linger(peer.as_raw_fd(), Some(0));
        drop(peer);
        let deadline = Instant::now() + Duration::from_secs(3);
        while lingering() != 0 {
            assert!(
                Instant::now() < deadline,
                "the linger did not end on the reset"
            );
            crate::task::yield_now().await;
            thread::sleep(Duration::from_millis(1));
        }
    });
}

/// A second fd of `s`'s socket, as an engine `TcpStream` (kTLS stays on the socket): lets a test
/// linger the kTLS socket with a target of its choice after `s` is dropped.
fn dup_socket(s: &KtlsStream) -> crate::net::TcpStream {
    use std::os::fd::FromRawFd;
    // SAFETY: `dup` of an fd `s` owns; no memory is passed.
    let fd = unsafe { libc::dup(s.as_raw_fd()) };
    assert!(fd >= 0, "{}", io::Error::last_os_error());
    // SAFETY: `fd` is a fresh duplicate, owned by nothing else; the std stream takes it over.
    let std = unsafe { std::net::TcpStream::from_raw_fd(fd) };
    std.set_nonblocking(true).unwrap();
    crate::net::TcpStream::from_std(std).unwrap()
}

/// A plain rustls client (no kTLS) on TLS 1.3: handshake, read the server's "!", then encrypt
/// with its own transmit key, in this order, an empty application-data record, a warning
/// close_notify and "pipelined", and write them straight onto the socket (the kernel sends no
/// empty record). Reports `sent`, then returns how the server's close ended the stream.
fn empty_record_client(addr: SocketAddr, sent: mpsc::Sender<()>) -> io::Result<usize> {
    use std::io::{Read, Write};

    use rustls::{
        crypto::cipher::{OutboundChunks, OutboundPlainMessage},
        ConnectionTrafficSecrets, ContentType, ProtocolVersion,
    };
    let mut sock = std::net::TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    let mut conn =
        ClientConnection::new(client_config(TLS13), ServerName::try_from(DOMAIN).unwrap()).unwrap();
    while conn.is_handshaking() {
        conn.complete_io(&mut sock).unwrap();
    }
    while conn.wants_write() {
        conn.write_tls(&mut sock).unwrap();
    }
    let mut bang = [0u8; 1];
    loop {
        match conn.reader().read(&mut bang) {
            Ok(1) => break,
            Ok(n) => panic!("read {n} bytes"),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("read: {e}"),
        }
        assert!(conn.read_tls(&mut sock).unwrap() > 0, "server closed early");
        conn.process_new_packets().unwrap();
    }
    assert_eq!(&bang, b"!");
    let (seq, secrets) = conn.dangerous_extract_secrets().unwrap().tx;
    let ConnectionTrafficSecrets::Aes128Gcm { key, iv } = secrets else {
        panic!("not AES-128-GCM");
    };
    let mut enc = TLS13.tls13().unwrap().aead_alg.encrypter(key, iv);
    let records: [(ContentType, &[u8]); 3] = [
        (ContentType::ApplicationData, b""),
        (ContentType::Alert, &[1, 0]),
        (ContentType::ApplicationData, b"pipelined"),
    ];
    let mut wire = Vec::new();
    for (i, (typ, payload)) in records.into_iter().enumerate() {
        let msg = OutboundPlainMessage {
            typ,
            version: ProtocolVersion::TLSv1_2,
            payload: OutboundChunks::Single(payload),
        };
        wire.extend(enc.encrypt(msg, seq + i as u64).unwrap().encode());
    }
    sock.write_all(&wire).unwrap();
    sent.send(()).unwrap();
    sock.read(&mut [0u8; 64])
}

/// An empty application-data record makes the kernel's `recvmsg` return 0 once, like the end
/// of stream (`KtlsStream::poll_read` asks again too): the linger's discarding goes on past it,
/// through the close_notify and data behind it, so the close sends FIN, not RST.
#[test]
fn drop_linger_discards_past_an_empty_record() {
    use super::drain::{linger_close, lingering_held, DrainTarget};
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (sent_tx, sent_rx) = mpsc::channel();
        let client = thread::spawn(move || empty_record_client(addr, sent_tx));
        let (tcp, _) = listener.accept().await.unwrap();
        let mut s = tcp.into_ktls(server_config(TLS13)).await.unwrap();
        s.write_all(b"!").await.unwrap();
        sent_rx.recv_timeout(IO_TIMEOUT).unwrap();
        // Let the records arrive (loopback: well within this) before the linger reads.
        crate::time::sleep(Duration::from_millis(20)).await;
        let io = dup_socket(&s);
        // `s`'s own drop must leave the socket alone: with nothing held it would discard the
        // records itself, shut the write side and linger after `SHUT_WR`; the client then reads
        // that FIN and closes, and when its FIN beats the close below, that close reads the end of
        // stream and closes at once (review #946 comment 527). `SO_LINGER` 0 makes that drop
        // close only its fd (the dup keeps the socket: no RST, nothing read, no shutdown).
        set_linger(io.as_raw_fd(), Some(0));
        drop(s);
        set_linger(io.as_raw_fd(), Some(1));
        assert!(linger_close(io, DrainTarget::never()), "must linger");
        assert_eq!(lingering_held(), 1, "not lingering with records held");
        let deadline = Instant::now() + Duration::from_secs(5);
        while !client.is_finished() {
            assert!(Instant::now() < deadline, "client hung");
            crate::time::sleep(Duration::from_millis(2)).await;
        }
        match client.join().unwrap() {
            Ok(0) => {}
            other => panic!("expected FIN, got {other:?}"),
        }
    });
    drop(rt);
    assert_no_linger_slots();
}

// ---- closing with peer data in flight (#1394) ----
//
// `close` on a TCP socket with unread receive data sends RST and drops TCP's send queue, and data
// arriving at an already-closed socket (orphaned, FIN_WAIT1) makes the kernel answer RST and drop
// it too. Each test leaves a tail of X unacknowledged in the server's TCP send queue (the client
// has a small receive buffer and doesn't read yet), lets the peer's data meet the close, then has
// the client read everything: a reset or a short X is the bug.

/// The payload X: larger than what the client's receive buffer and window take while it doesn't
/// read, small enough for the server's send buffer (so `write_all` completes).
const CLOSE_RST_X: usize = 128 << 10;
/// The client's `SO_RCVBUF` request (set right after connect, before the handshake).
const CLOSE_RST_RCVBUF: libc::c_int = 4 << 10;
/// The server's `SO_SNDBUF` request (the kernel doubles it, capped by `wmem_max`; at least
/// 416 KiB with the default `wmem_max`).
const CLOSE_RST_SNDBUF: libc::c_int = 1 << 20;

fn close_rst_payload() -> Vec<u8> {
    (0..CLOSE_RST_X).map(|i| (i % 251) as u8).collect()
}

fn set_sock_int(fd: i32, opt: libc::c_int, val: libc::c_int) {
    // SAFETY: `val` is a live `c_int` on the stack and the length is its size; read-only.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            opt,
            &val as *const libc::c_int as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "{}", io::Error::last_os_error());
}

/// Bytes in the server's TCP send queue not yet acknowledged by the client (`TIOCOUTQ`).
fn unacked(s: &KtlsStream) -> usize {
    let mut n: libc::c_int = 0;
    // SAFETY: `TIOCOUTQ` writes one `c_int` through the pointer, which points at `n` on the stack
    // for the duration of the call; `s` owns the fd.
    let rc = unsafe { libc::ioctl(s.as_raw_fd(), libc::TIOCOUTQ, &mut n as *mut libc::c_int) };
    assert_eq!(rc, 0, "{}", io::Error::last_os_error());
    n as usize
}

/// The precondition of every test here: part of X sits unacknowledged in the server's send
/// queue right before the drop, so a reset loses it. Without it the test proves nothing.
fn assert_tail_unacked(s: &KtlsStream) {
    let n = unacked(s);
    assert!(
        n > 16 << 10,
        "precondition: only {n} bytes unacknowledged before the drop"
    );
}

/// One end's signals to the other (client thread / server runtime).
struct CloseRstSignal {
    tx: mpsc::Sender<()>,
    rx: mpsc::Receiver<()>,
}

impl CloseRstSignal {
    fn pair() -> (Self, Self) {
        let (a_tx, a_rx) = mpsc::channel();
        let (b_tx, b_rx) = mpsc::channel();
        (Self { tx: a_tx, rx: b_rx }, Self { tx: b_tx, rx: a_rx })
    }

    fn send(&self) {
        // The other end may have given up (it panicked): its own failure is the report.
        let _ = self.tx.send(());
    }

    /// Client side: blocks the thread.
    fn wait(&self) {
        self.rx
            .recv_timeout(IO_TIMEOUT)
            .expect("no signal from the server");
    }

    /// Server side: lets the runtime run meanwhile.
    async fn wait_rt(&self) {
        let deadline = Instant::now() + IO_TIMEOUT;
        while self.rx.try_recv().is_err() {
            assert!(Instant::now() < deadline, "no signal from the client");
            crate::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// How the client's read of the server's data ended.
struct CloseRstEnding {
    data: Vec<u8>,
    close_notify: bool,
    /// `Ok`: TCP end of stream; else the error (a reset).
    end: io::Result<()>,
    /// The client's first failed write.
    write_err: Option<io::Error>,
}

/// A plain buffered rustls client (no kTLS) on a blocking socket with a small receive buffer.
struct CloseRstClient {
    sock: std::net::TcpStream,
    conn: ClientConnection,
    /// The first failed write (a reset): reported with the verdict, which a reset fails anyway.
    write_err: Option<io::Error>,
}

impl CloseRstClient {
    fn connect(addr: SocketAddr, suite: SupportedCipherSuite) -> Self {
        use std::io::Read;
        let mut sock = std::net::TcpStream::connect(addr).unwrap();
        set_sock_int(sock.as_raw_fd(), libc::SO_RCVBUF, CLOSE_RST_RCVBUF);
        sock.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
        sock.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
        let mut conn =
            ClientConnection::new(client_config(suite), ServerName::try_from(DOMAIN).unwrap())
                .unwrap();
        while conn.is_handshaking() {
            conn.complete_io(&mut sock).unwrap();
        }
        let mut c = Self {
            sock,
            conn,
            write_err: None,
        };
        c.flush();
        assert!(c.write_err.is_none(), "handshake write failed");
        let mut bang = [0u8; 1];
        loop {
            match c.conn.reader().read(&mut bang) {
                Ok(1) => break,
                Ok(n) => panic!("read {n} bytes"),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => panic!("read: {e}"),
            }
            assert!(
                c.conn.read_tls(&mut c.sock).unwrap() > 0,
                "server closed early"
            );
            c.conn.process_new_packets().unwrap();
        }
        assert_eq!(&bang, b"!");
        c
    }

    fn flush(&mut self) {
        while self.write_err.is_none() && self.conn.wants_write() {
            if let Err(e) = self.conn.write_tls(&mut self.sock) {
                self.write_err = Some(e);
            }
        }
    }

    /// One application-data record (`data` is at most one record).
    fn send(&mut self, data: &[u8]) {
        use std::io::Write;
        self.conn.writer().write_all(data).unwrap();
        self.flush();
    }

    /// close_notify, without shutting the socket's write side.
    fn close_notify(&mut self) {
        self.conn.send_close_notify();
        self.flush();
    }

    /// Reads everything the server sends until the TCP end of stream (or an error), then closes
    /// the socket (its FIN ends the server's linger).
    fn finish(mut self) -> CloseRstEnding {
        use std::io::Read;
        let mut data = Vec::new();
        let mut close_notify = false;
        let mut buf = vec![0u8; 16 << 10];
        let end = 'read: loop {
            loop {
                match self.conn.reader().read(&mut buf) {
                    Ok(0) => {
                        close_notify = true;
                        break;
                    }
                    Ok(n) => data.extend_from_slice(&buf[..n]),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    // TCP end of stream without close_notify: seen by `read_tls` below already.
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(e) => break 'read Err(e),
                }
            }
            if close_notify {
                // rustls reads nothing after close_notify: the socket itself must end.
                break match self.sock.read(&mut buf) {
                    Ok(0) => Ok(()),
                    Ok(n) => Err(io::Error::other(format!("{n} bytes after close_notify"))),
                    Err(e) => Err(e),
                };
            }
            match self.conn.read_tls(&mut self.sock) {
                Ok(0) => break Ok(()),
                Ok(_) => {
                    if let Err(e) = self.conn.process_new_packets() {
                        break Err(io::Error::other(e));
                    }
                }
                Err(e) => break Err(e),
            }
        };
        let _ = self.sock.shutdown(std::net::Shutdown::Both);
        CloseRstEnding {
            data,
            close_notify,
            end,
            write_err: self.write_err,
        }
    }
}

/// The client's verdict: all of X, then (with `close_notify`) the server's close_notify, then the
/// TCP end of stream.
fn check_close_rst(ending: CloseRstEnding, close_notify: bool) {
    let x = close_rst_payload();
    let CloseRstEnding {
        data,
        close_notify: got_close_notify,
        end,
        write_err,
    } = ending;
    assert!(
        end.is_ok() && data.len() >= x.len(),
        "RST: tail of X lost: got {} of {} bytes, close_notify {got_close_notify}, end {end:?}, \
         client write {write_err:?}",
        data.len(),
        x.len(),
    );
    assert!(write_err.is_none(), "client write failed: {write_err:?}");
    assert!(data == x, "X corrupted ({} bytes)", data.len());
    if close_notify {
        assert!(got_close_notify, "no close_notify before the end of stream");
    }
}

/// A runtime with a real clock; the client (`CloseRstClient`, small receive buffer) on a
/// thread, the server (large send buffer, kTLS, "!" sent) on the runtime. After both ends are
/// done, the server's linger (if any) must end within a few seconds of the client's close.
fn close_rst_pair<C, S, F>(suite: SupportedCipherSuite, client: C, server: S)
where
    C: FnOnce(CloseRstClient, CloseRstSignal) + Send + 'static,
    S: FnOnce(KtlsStream, CloseRstSignal) -> F,
    F: Future<Output = ()>,
{
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (to_client, to_server) = CloseRstSignal::pair();
        let handle = thread::spawn(move || client(CloseRstClient::connect(addr, suite), to_server));
        let (tcp, _) = listener.accept().await.unwrap();
        set_sock_int(tcp.as_raw_fd(), libc::SO_SNDBUF, CLOSE_RST_SNDBUF);
        let mut s = tcp.into_ktls(server_config(suite)).await.unwrap();
        s.write_all(b"!").await.unwrap();
        server(s, to_client).await;
        let deadline = Instant::now() + Duration::from_secs(20);
        while !handle.is_finished() {
            assert!(Instant::now() < deadline, "client thread hung");
            crate::time::sleep(Duration::from_millis(2)).await;
        }
        if let Err(p) = handle.join() {
            std::panic::resume_unwind(p);
        }
        let deadline = Instant::now() + Duration::from_secs(3);
        while super::drain::lingering() != 0 {
            assert!(
                Instant::now() < deadline,
                "the linger did not end after the client closed"
            );
            crate::time::sleep(Duration::from_millis(2)).await;
        }
    });
}

/// Server: X, `shutdown`, drop (the close goes out), then signal the client.
async fn close_rst_shutdown_then_drop(mut s: KtlsStream, sig: CloseRstSignal) {
    s.write_all(&close_rst_payload()).await.unwrap();
    s.shutdown().await.unwrap();
    assert_tail_unacked(&s);
    drop(s);
    crate::time::sleep(Duration::from_millis(20)).await;
    sig.send();
}

/// The server shut down (close_notify, FIN) and dropped its stream while part of X is still
/// unacknowledged; then the client sends a pipelined request and its close_notify (no FIN). The
/// dropped stream must keep reading (discarding) until the client's FIN, so the client's data
/// does not meet a closed socket (RST, tail of X lost).
#[test]
fn close_rst_after_shutdown_peer_sends_after_drop() {
    for suite in BOTH {
        close_rst_pair(
            suite,
            |mut c, sig| {
                sig.wait();
                c.send(b"GET / HTTP/1.1\r\n\r\n");
                c.close_notify();
                check_close_rst(c.finish(), true);
            },
            close_rst_shutdown_then_drop,
        );
    }
}

/// The client's pipelined request and close_notify (no FIN) are unread when the server writes X
/// and drops its stream without `shutdown`: the close must not find them unread (RST, tail of X
/// lost).
#[test]
fn close_rst_drop_without_shutdown_with_unread_peer_data() {
    for suite in BOTH {
        close_rst_pair(
            suite,
            |mut c, sig| {
                c.send(b"GET / HTTP/1.1\r\n\r\n");
                c.close_notify();
                sig.send();
                sig.wait();
                // No close_notify from the server: it never shut down.
                check_close_rst(c.finish(), false);
            },
            |mut s, sig| async move {
                sig.wait_rt().await;
                // Let the client's records arrive (loopback: well within this).
                crate::time::sleep(Duration::from_millis(50)).await;
                s.write_all(&close_rst_payload()).await.unwrap();
                assert_tail_unacked(&s);
                drop(s);
                crate::time::sleep(Duration::from_millis(20)).await;
                sig.send();
            },
        );
    }
}

/// As `close_rst_after_shutdown_peer_sends_after_drop`, but the client updates its keys (TLS 1.3
/// KeyUpdate) in the middle of what it sends during the server's linger: the kernel stops
/// decrypting there (`EKEYEXPIRED`) until the next receive key is set, and the linger must go on
/// reading past it. The linger ends with the client's close.
#[test]
fn close_rst_peer_key_update_during_linger() {
    close_rst_pair(
        TLS13,
        |mut c, sig| {
            sig.wait();
            c.send(b"a");
            c.conn.refresh_traffic_keys().unwrap();
            c.send(b"b");
            // Several records under the new key, so data follows the KeyUpdate for sure.
            for _ in 0..8 {
                c.send(&[b'c'; 1000]);
            }
            c.close_notify();
            check_close_rst(c.finish(), true);
        },
        close_rst_shutdown_then_drop,
    );
}

/// The client's close_notify and FIN were read: the dropped stream has nothing to wait for and
/// closes at once (no linger), still delivering X and a clean end. (Passes without the fix as
/// well: it guards against lingering where nothing can come, not against the reset.)
#[test]
fn close_rst_drop_after_peer_closed_does_not_linger() {
    for suite in BOTH {
        close_rst_pair(
            suite,
            |mut c, sig| {
                sig.wait();
                c.close_notify();
                c.sock.shutdown(std::net::Shutdown::Write).unwrap();
                sig.send();
                sig.wait();
                check_close_rst(c.finish(), false);
            },
            |mut s, sig| async move {
                s.write_all(&close_rst_payload()).await.unwrap();
                sig.send();
                sig.wait_rt().await;
                let mut buf = [0u8; 64];
                let n = s.read(&mut buf).await.unwrap();
                assert_eq!(n, 0, "expected the client's close_notify");
                assert_tail_unacked(&s);
                drop(s);
                assert_eq!(
                    super::drain::lingering(),
                    0,
                    "lingers after the peer closed"
                );
                crate::time::sleep(Duration::from_millis(20)).await;
                sig.send();
            },
        );
    }
}

// ---- the linger after `SHUT_WR` (`drain::close` with nothing held, #1394) ----

/// `drain::close` of a plain socket with nothing held, not shut, the peer not done.
fn close_nothing_held(io: crate::net::TcpStream) -> bool {
    super::drain::close(
        io,
        super::drain::Closing {
            target: None,
            shut: false,
            peer_done: false,
            rekey: None,
        },
    )
}

/// Lets the runtime run until no socket lingers on it, for at most 3 s of real time.
async fn until_no_linger() {
    let deadline = Instant::now() + Duration::from_secs(3);
    while super::drain::lingering() != 0 {
        assert!(Instant::now() < deadline, "still lingering");
        crate::task::yield_now().await;
        thread::sleep(Duration::from_millis(1));
    }
}

/// Nothing held: the write side is shut at once (the peer sees FIN), and the socket lingers,
/// discarding what the peer still sends, until the peer's FIN or the deadline (`SO_LINGER` 3 s
/// here, virtual clock). The close then finds nothing unread: no RST.
#[cfg(feature = "test-util")]
#[test]
fn close_linger_after_shut_wr_ends_at_the_deadline() {
    paused_runtime().block_on(async {
        let (io, mut peer) = tcp_pair().await;
        set_linger(io.as_raw_fd(), Some(3));
        assert!(close_nothing_held(io), "must linger until the peer's FIN");
        assert_eq!(settle(&mut peer).await, PeerSees::Fin);
        assert_eq!(super::drain::lingering(), 1);
        peer_write_all(&mut peer, b"late request").await;
        crate::time::advance(Duration::from_secs(2)).await;
        for _ in 0..20 {
            crate::task::yield_now().await;
        }
        assert_eq!(super::drain::lingering(), 1, "ended before the deadline");
        peer_write_all(&mut peer, b"more").await;
        crate::time::advance(Duration::from_secs(2)).await;
        until_no_linger().await;
        thread::sleep(Duration::from_millis(20));
        assert!(peer.take_error().unwrap().is_none(), "the close sent RST");
    });
}

/// Nothing held, and the peer's FIN arrives: the linger ends with it, before the deadline.
#[cfg(feature = "test-util")]
#[test]
fn close_linger_after_shut_wr_ends_at_the_peer_fin() {
    paused_runtime().block_on(async {
        let (io, mut peer) = tcp_pair().await;
        assert!(close_nothing_held(io), "must linger until the peer's FIN");
        assert_eq!(settle(&mut peer).await, PeerSees::Fin);
        peer_write_all(&mut peer, b"bye").await;
        peer.shutdown(std::net::Shutdown::Write).unwrap();
        until_no_linger().await;
        thread::sleep(Duration::from_millis(20));
        assert!(peer.take_error().unwrap().is_none(), "the close sent RST");
    });
}

/// The cap also counts sockets lingering with nothing held: over it, the next one closes at once
/// (after discarding what is readable).
#[cfg(feature = "test-util")]
#[test]
fn close_with_nothing_held_over_the_cap_closes_at_once() {
    let _max = LingerMax::set(1);
    paused_runtime().block_on(async {
        let (a, mut peer_a) = tcp_pair().await;
        let (b, mut peer_b) = tcp_pair().await;
        peer_write_all(&mut peer_b, b"unread").await;
        thread::sleep(Duration::from_millis(20));
        assert!(close_nothing_held(a), "first must linger");
        assert!(!close_nothing_held(b), "second is over the cap");
        assert_eq!(super::drain::lingering(), 1);
        assert_eq!(settle(&mut peer_b).await, PeerSees::Fin);
        assert_eq!(settle(&mut peer_a).await, PeerSees::Fin);
        thread::sleep(Duration::from_millis(20));
        assert!(peer_b.take_error().unwrap().is_none(), "the close sent RST");
    });
}

/// The runtime dropped while a socket lingers: the task's drop still discards what arrived
/// since its last poll before it closes the socket, so the close sends no RST.
#[test]
fn runtime_drop_discards_before_closing_a_lingering_socket() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    let mut peer = rt.block_on(async {
        let (io, mut peer) = tcp_pair().await;
        assert!(close_nothing_held(io), "must linger until the peer's FIN");
        assert_eq!(settle(&mut peer).await, PeerSees::Fin);
        peer
    });
    // Arrives while the runtime does not run: the task never sees it before its drop.
    {
        use std::io::Write;
        peer.write_all(b"late request").unwrap();
    }
    thread::sleep(Duration::from_millis(20));
    drop(rt);
    assert_eq!(super::drain::lingering(), 0);
    thread::sleep(Duration::from_millis(50));
    assert!(peer.take_error().unwrap().is_none(), "the close sent RST");
}

// ---- records held while the cap is full of lingerers after `SHUT_WR` (KTLS-LINGER-BUDGET) ----

/// (client `SO_RCVBUF`, set before connect; server `SO_SNDBUF`): the rounds that leave a record
/// held in the kernel in every suite (`FULL_TCP_BUFFERS` in `tests/ktls.rs`).
const HELD_BUFFERS: [(usize, libc::c_int); 2] = [(4 << 10, 4 << 10), (8 << 10, 16 << 10)];

/// Distinct bytes everywhere, so a cut or shifted record shows as a difference.
fn held_payload(mut seed: u64, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        out.extend_from_slice(&seed.to_le_bytes());
    }
    out.truncate(len);
    out
}

/// A plain buffered rustls client whose small receive buffer is set before connect (small
/// window scale, so TCP's size goal stays small and its memory check runs inside records). Reads
/// nothing until `go`, then everything until the end. Returns the plaintext and how it ended:
/// `Ok` on a close_notify, else the error (`UnexpectedEof`: TCP's FIN without close_notify).
fn held_client(
    addr: SocketAddr,
    suite: SupportedCipherSuite,
    rcvbuf: usize,
    go: mpsc::Receiver<()>,
) -> (Vec<u8>, io::Result<()>) {
    use std::io::Read;
    let sock = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    sock.set_recv_buffer_size(rcvbuf).unwrap();
    sock.connect(&addr.into()).unwrap();
    let mut sock: std::net::TcpStream = sock.into();
    sock.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    sock.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
    let mut conn =
        ClientConnection::new(client_config(suite), ServerName::try_from(DOMAIN).unwrap()).unwrap();
    while conn.is_handshaking() {
        conn.complete_io(&mut sock).unwrap();
    }
    while conn.wants_write() {
        conn.write_tls(&mut sock).unwrap();
    }
    go.recv_timeout(IO_TIMEOUT)
        .expect("no signal from the server");
    let mut got = Vec::new();
    let mut buf = vec![0u8; 64 << 10];
    let end = loop {
        match conn.reader().read(&mut buf) {
            Ok(0) => break Ok(()),
            Ok(n) => got.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if let Err(e) = conn.read_tls(&mut sock) {
                    break Err(e);
                }
                if let Err(e) = conn.process_new_packets() {
                    break Err(io::Error::new(io::ErrorKind::InvalidData, e));
                }
            }
            Err(e) => break Err(e),
        }
    };
    // Our FIN ends the server's linger, if any.
    drop(sock);
    (got, end)
}

/// One round of `held_records_linger_while_the_cap_is_full_of_shut_sockets`.
fn held_records_with_the_cap_full(
    suite: SupportedCipherSuite,
    round: usize,
    rcvbuf: usize,
    sndbuf: libc::c_int,
) {
    use super::drain::lingering;
    const CHUNK: usize = 64 << 10;
    const LEN: usize = 4 << 20;
    let _max = LingerMax::set(2);
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async move {
        // The cap is full of sockets lingering after `SHUT_WR` whose peers never send FIN (both
        // peers stay open until the end).
        let (a, peer_a) = tcp_pair().await;
        let (b, peer_b) = tcp_pair().await;
        assert!(close_nothing_held(a), "first must linger");
        assert!(close_nothing_held(b), "second must linger");
        assert_eq!(lingering(), 2, "the cap is not full");

        let data = held_payload(0x9e37_79b9_7f4a_7c15 ^ round as u64, LEN);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let client = thread::spawn(move || held_client(addr, suite, rcvbuf, go_rx));
        let (tcp, _) = listener.accept().await.unwrap();
        set_sock_int(tcp.as_raw_fd(), libc::SO_SNDBUF, sndbuf);
        let mut s = tcp.into_ktls(server_config(suite)).await.unwrap();
        // Fill the path until a write stays pending for 200 ms (the client reads nothing).
        let mut total = 0;
        loop {
            assert!(total + CHUNK <= LEN, "the send path never filled up");
            // A cancelled write wrote nothing (readiness, then one nonblocking send).
            match crate::time::timeout(
                Duration::from_millis(200),
                s.write(&data[total..total + CHUNK]),
            )
            .await
            {
                Ok(n) => total += n.unwrap(),
                Err(_) => break,
            }
        }
        assert!(
            s.records_held(),
            "{:?}, round {}: precondition: no record held in the kernel before the drop, the \
             test proves nothing",
            suite.suite(),
            round + 1,
        );
        drop(s);
        // Time for an immediate close to happen.
        crate::time::sleep(Duration::from_millis(20)).await;
        let _ = go_tx.send(());
        let deadline = Instant::now() + IO_TIMEOUT;
        while !client.is_finished() {
            assert!(Instant::now() < deadline, "client thread hung");
            crate::time::sleep(Duration::from_millis(2)).await;
        }
        let (got, end) = match client.join() {
            Ok(r) => r,
            Err(p) => std::panic::resume_unwind(p),
        };
        let diff = got.iter().zip(&data[..total]).position(|(a, b)| a != b);
        assert!(
            got.len() == total && diff.is_none(),
            "{:?}, round {}, rcvbuf {rcvbuf}, sndbuf {sndbuf}: server wrote {total} bytes, peer \
             got {} (lost {}), first difference at {diff:?}, then {end:?}",
            suite.suite(),
            round + 1,
            got.len(),
            total as i64 - got.len() as i64,
        );
        // The server never shut down: a FIN without close_notify, not a reset.
        assert!(
            matches!(&end, Err(e) if e.kind() == io::ErrorKind::UnexpectedEof),
            "{:?}, round {}: expected FIN (UnexpectedEof), got {end:?}",
            suite.suite(),
            round + 1,
        );
        // The two sockets after `SHUT_WR` still linger; the held stream, its records in TCP,
        // closed (that budget is full) instead of lingering on as a third.
        assert_eq!(
            lingering(),
            2,
            "the sockets lingering after SHUT_WR, and only those"
        );
        drop((peer_a, peer_b));
    });
    drop(rt);
    assert_no_linger_slots();
}

/// Issue #1390, KTLS-LINGER-BUDGET: the runtime's linger cap is full of sockets lingering after
/// `SHUT_WR` whose peers never send FIN; then a stream is dropped (no `shutdown()`) while the
/// kernel still holds records outside TCP (the client reads nothing, TCP's queue is full). That
/// stream must still linger until TCP has its records: closed at once, the kernel frees them and
/// the peer gets a cut stream. The client then reads every byte written, ended by a FIN (not a
/// reset), and the two shut sockets still linger.
#[test]
fn held_records_linger_while_the_cap_is_full_of_shut_sockets() {
    for suite in BOTH {
        for (round, &(rcvbuf, sndbuf)) in HELD_BUFFERS.iter().enumerate() {
            held_records_with_the_cap_full(suite, round, rcvbuf, sndbuf);
        }
    }
}

/// The two budgets are separate (KTLS-LINGER-BUDGET): with both caps at 1, one socket lingers
/// after `SHUT_WR` and one with records held at the same time; a second of either kind is over
/// its own cap and closes at once (FIN). The runtime's drop releases both slots.
#[cfg(feature = "test-util")]
#[test]
fn drop_linger_budgets_are_separate() {
    use super::drain::{
        linger_close, lingering, lingering_held, DrainTarget, DROP_LINGER_SHUT_MAX,
    };
    assert_eq!(DROP_LINGER_SHUT_MAX, 256);
    let _max = LingerMax::set(1);
    let mut rt = paused_runtime();
    let peers = rt.block_on(async {
        let (shut, mut peer_shut) = tcp_pair().await;
        let (held, mut peer_held) = tcp_pair().await;
        let (shut2, mut peer_shut2) = tcp_pair().await;
        let (held2, mut peer_held2) = tcp_pair().await;
        assert!(close_nothing_held(shut), "first after SHUT_WR must linger");
        assert_eq!(settle(&mut peer_shut).await, PeerSees::Fin);
        assert!(
            linger_close(held, DrainTarget::never()),
            "records held: lingers with the other budget full"
        );
        assert_eq!((lingering(), lingering_held()), (2, 1));
        assert!(
            !close_nothing_held(shut2),
            "second after SHUT_WR is over its cap"
        );
        assert!(
            !linger_close(held2, DrainTarget::never()),
            "second with records held is over its cap"
        );
        assert_eq!((lingering(), lingering_held()), (2, 1));
        assert_eq!(settle(&mut peer_shut2).await, PeerSees::Fin);
        assert_eq!(settle(&mut peer_held2).await, PeerSees::Fin);
        still_open(&mut peer_held).await;
        (peer_shut, peer_held)
    });
    drop(rt);
    assert_no_linger_slots();
    let (mut peer_shut, mut peer_held) = peers;
    closed_within_1s(&mut peer_held);
    closed_within_1s(&mut peer_shut);
}

/// Records held, then TCP takes them: with the budget after `SHUT_WR` full the socket closes at
/// once (FIN behind the records) and gives its slot back; with room there it moves to that
/// budget, shuts its write side and lingers on until the peer's FIN.
#[test]
fn held_linger_moves_to_the_shut_budget_or_closes() {
    use super::drain::{close, lingering, lingering_held, Closing, DrainTarget};
    use std::io::{Read, Write};
    let _max = LingerMax::set(1);
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async {
        for shut_full in [true, false] {
            let blocker = if shut_full {
                let (io, peer) = tcp_pair().await;
                assert!(close_nothing_held(io), "the blocker must linger");
                Some(peer)
            } else {
                None
            };
            let (io, mut peer) = tcp_pair().await;
            // "Held": TCP is 4 bytes short of the target until they are sent through a second
            // fd of the same socket, after the drop.
            let target = DrainTarget::ahead(io.as_raw_fd(), 4);
            // SAFETY: `dup` of an fd `io` keeps open; the new fd is owned by `sender` below.
            let dup = unsafe { libc::dup(io.as_raw_fd()) };
            assert!(dup >= 0, "{}", io::Error::last_os_error());
            // SAFETY: `dup` is a fresh fd owned by nothing else.
            let mut sender =
                unsafe { <std::net::TcpStream as std::os::fd::FromRawFd>::from_raw_fd(dup) };
            assert!(close(
                io,
                Closing {
                    target: Some(target),
                    shut: false,
                    peer_done: false,
                    rekey: None,
                },
            ));
            assert_eq!(lingering_held(), 1, "must linger with records held");
            still_open(&mut peer).await;
            sender.write_all(b"data").unwrap();
            drop(sender);
            let deadline = Instant::now() + Duration::from_secs(3);
            while lingering_held() != 0 {
                assert!(Instant::now() < deadline, "the held phase never ended");
                crate::time::sleep(Duration::from_millis(1)).await;
            }
            let mut got = [0u8; 4];
            peer.set_nonblocking(false).unwrap();
            peer.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
            peer.read_exact(&mut got).unwrap();
            assert_eq!(&got, b"data");
            peer.set_nonblocking(true).unwrap();
            assert_eq!(settle(&mut peer).await, PeerSees::Fin);
            if shut_full {
                assert_eq!(lingering(), 1, "closed at once: only the blocker lingers");
            } else {
                assert_eq!(lingering(), 1, "moved to the budget after SHUT_WR");
                peer.shutdown(std::net::Shutdown::Write).unwrap();
                until_no_linger().await;
            }
            thread::sleep(Duration::from_millis(20));
            assert!(peer.take_error().unwrap().is_none(), "the close sent RST");
            if let Some(mut blocker) = blocker {
                blocker.shutdown(std::net::Shutdown::Write).unwrap();
                until_no_linger().await;
                assert_eq!(settle(&mut blocker).await, PeerSees::Fin);
            }
        }
    });
    drop(rt);
    assert_no_linger_slots();
}

/// A socket that moved from the held budget to the one after `SHUT_WR`: the runtime's drop
/// closes it (FIN) and gives the slot back to the budget it is in now.
#[test]
fn runtime_drop_after_the_move_to_the_shut_budget() {
    use super::drain::{close, lingering, lingering_held, Closing, DrainTarget};
    use std::io::{Read, Write};
    let _max = LingerMax::set(1);
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap();
    let mut peer = rt.block_on(async {
        let (io, mut peer) = tcp_pair().await;
        let target = DrainTarget::ahead(io.as_raw_fd(), 4);
        // SAFETY: `dup` of an fd `io` keeps open; the new fd is owned by `sender` below.
        let dup = unsafe { libc::dup(io.as_raw_fd()) };
        assert!(dup >= 0, "{}", io::Error::last_os_error());
        // SAFETY: `dup` is a fresh fd owned by nothing else.
        let mut sender =
            unsafe { <std::net::TcpStream as std::os::fd::FromRawFd>::from_raw_fd(dup) };
        assert!(close(
            io,
            Closing {
                target: Some(target),
                shut: false,
                peer_done: false,
                rekey: None,
            },
        ));
        assert_eq!((lingering(), lingering_held()), (1, 1));
        sender.write_all(b"data").unwrap();
        drop(sender);
        let deadline = Instant::now() + Duration::from_secs(3);
        while lingering_held() != 0 {
            assert!(Instant::now() < deadline, "the held phase never ended");
            crate::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(lingering(), 1, "moved to the budget after SHUT_WR");
        let mut got = [0u8; 4];
        peer.set_nonblocking(false).unwrap();
        peer.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
        peer.read_exact(&mut got).unwrap();
        assert_eq!(&got, b"data");
        peer.set_nonblocking(true).unwrap();
        peer
    });
    drop(rt);
    assert_no_linger_slots();
    closed_within_1s(&mut peer);
    thread::sleep(Duration::from_millis(20));
    assert!(peer.take_error().unwrap().is_none(), "the close sent RST");
}
