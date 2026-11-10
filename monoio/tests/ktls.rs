//! kTLS server sessions (`TcpStream::into_ktls`) against a buffered rustls client on a std thread.
#![cfg(feature = "ktls")]

mod tls_common;

use std::{
    future::Future,
    io::{self, IoSlice, Read, Write},
    net::SocketAddr,
    sync::Arc,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use monoio::{
    io::{AsyncReadRent, AsyncReadRentExt, AsyncWriteRentExt},
    net::{
        ktls::{probe, Direction, KtlsCipher, KtlsStream, KtlsVersion, RecordType},
        TcpListener, TcpStream,
    },
    tls::rustls::TlsAcceptor,
    IoUringDriver, RuntimeBuilder,
};
use rustls::{
    crypto::{
        ring::{cipher_suite as cs, default_provider},
        CryptoProvider,
    },
    pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName},
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, SupportedCipherSuite,
};
use tls_common::{DOMAIN, ROOT_CA, SERVER_CERT, SERVER_KEY_PKCS1};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nHost: monoio.rs\r\n\r\n";

// ---- configs ----

fn provider(suite: SupportedCipherSuite) -> Arc<CryptoProvider> {
    Arc::new(CryptoProvider {
        cipher_suites: vec![suite],
        ..default_provider()
    })
}

/// kTLS-ready server config restricted to `suite`.
fn server_config(suite: SupportedCipherSuite) -> ServerConfig {
    let chain = CertificateDer::pem_slice_iter(SERVER_CERT)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(SERVER_KEY_PKCS1).unwrap();
    let mut cfg = ServerConfig::builder_with_provider(provider(suite))
        .with_protocol_versions(&[suite.version()])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
    cfg.enable_secret_extraction = true;
    cfg.require_ems = true;
    cfg.max_early_data_size = 0;
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    cfg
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
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Arc::new(cfg)
}

// ---- the rustls peer ----

struct Client {
    conn: ClientConnection,
    sock: std::net::TcpStream,
}

fn connect_std(addr: SocketAddr) -> std::net::TcpStream {
    let sock = std::net::TcpStream::connect(addr).unwrap();
    sock.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    sock.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
    sock
}

impl Client {
    fn connect(addr: SocketAddr, cfg: Arc<ClientConfig>) -> Self {
        let conn = ClientConnection::new(cfg, ServerName::try_from(DOMAIN).unwrap()).unwrap();
        Self {
            conn,
            sock: connect_std(addr),
        }
    }

    fn handshake(&mut self) -> io::Result<()> {
        while self.conn.is_handshaking() {
            self.conn.complete_io(&mut self.sock)?;
        }
        self.flush()
    }

    fn flush(&mut self) -> io::Result<()> {
        while self.conn.wants_write() {
            self.conn.write_tls(&mut self.sock)?;
        }
        Ok(())
    }

    /// rustls buffers at most 64 KiB: write and flush in turns.
    fn write_all(&mut self, mut data: &[u8]) -> io::Result<()> {
        while !data.is_empty() {
            let n = self.conn.writer().write(data)?;
            data = &data[n..];
            self.flush()?;
        }
        Ok(())
    }

    /// Plaintext read: `Ok(0)` only on a clean close (close_notify).
    fn read_some(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            match self.conn.reader().read(buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                r => return r,
            }
            self.conn.read_tls(&mut self.sock)?;
            if let Err(e) = self.conn.process_new_packets() {
                let _ = self.flush();
                return Err(io::Error::new(io::ErrorKind::InvalidData, e));
            }
        }
    }

    fn read_exact(&mut self, mut buf: &mut [u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.read_some(buf)? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                n => buf = &mut buf[n..],
            }
        }
        Ok(())
    }
}

/// Read the raw socket until the peer closes it (or it errors).
fn wait_closed(sock: &mut std::net::TcpStream) {
    let mut buf = [0u8; 4096];
    while let Ok(n) = sock.read(&mut buf) {
        if n == 0 {
            break;
        }
    }
}

// ---- server side ----

fn run<F: Future>(f: F) -> F::Output {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
        .block_on(f)
}

/// Start `client` on a thread against a fresh listener and accept its connection.
async fn accept_with<T, C>(client: C) -> (TcpStream, JoinHandle<T>)
where
    T: Send + 'static,
    C: FnOnce(SocketAddr) -> T + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || client(addr));
    let (tcp, _) = listener.accept().await.unwrap();
    (tcp, handle)
}

/// Wait for the client thread without blocking the runtime; re-raise its panic.
async fn join<T>(handle: JoinHandle<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !handle.is_finished() {
        assert!(Instant::now() < deadline, "client thread hung");
        monoio::time::sleep(Duration::from_millis(2)).await;
    }
    match handle.join() {
        Ok(v) => v,
        Err(p) => std::panic::resume_unwind(p),
    }
}

async fn read_exact(s: &mut KtlsStream, mut buf: &mut [u8]) {
    while !buf.is_empty() {
        let n = s.read(buf).await.unwrap();
        assert!(n > 0, "unexpected EOF");
        buf = &mut buf[n..];
    }
}

/// Write all of `data`, three slices per `write_vectored` call.
async fn write_vectored_all(s: &mut KtlsStream, mut data: &[u8]) {
    while !data.is_empty() {
        let (a, b) = (data.len() / 3, data.len() * 2 / 3);
        let bufs = [
            IoSlice::new(&data[..a]),
            IoSlice::new(&data[a..b]),
            IoSlice::new(&data[b..]),
        ];
        let n = s.write_vectored(&bufs).await.unwrap();
        assert!(n > 0);
        data = &data[n..];
    }
}

/// Seeded xorshift64 bytes.
fn xorshift(mut seed: u64, len: usize) -> Vec<u8> {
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

// ---- 1. version x cipher matrix ----

fn matrix(suite: SupportedCipherSuite, version: KtlsVersion, cipher: KtlsCipher, raw: (u16, u16)) {
    const CHUNK: usize = 64 * 1024;
    let burst = xorshift(0x9e37_79b9_7f4a_7c15, 100 * 1024);
    let echo = xorshift(0xdead_beef_cafe_f00d, 1 << 20);
    let ccfg = client_config(suite);
    run(async move {
        let (tcp, client) = accept_with({
            let burst = burst.clone();
            let echo = echo.clone();
            move |addr| {
                let mut c = Client::connect(addr, ccfg);
                // Queued before the handshake: leaves right behind the client Finished.
                c.conn.writer().write_all(REQUEST).unwrap();
                c.handshake().unwrap();
                c.write_all(&burst).unwrap();
                let mut back = vec![0u8; CHUNK];
                for (i, chunk) in echo.chunks(CHUNK).enumerate() {
                    c.write_all(chunk).unwrap();
                    c.read_exact(&mut back[..chunk.len()]).unwrap();
                    assert!(back[..chunk.len()] == *chunk, "echo chunk {i} differs");
                }
                c.conn.send_close_notify();
                c.flush().unwrap();
                // The server's close_notify: a clean EOF, not UnexpectedEof.
                let mut b = [0u8; 16];
                assert_eq!(c.read_some(&mut b).unwrap(), 0);
            }
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let info = s.handshake_info();
        assert_eq!(info.version, version);
        assert_eq!(info.cipher, cipher);
        assert_eq!(info.suite.suite(), suite.suite());
        assert_eq!(info.alpn_protocol.as_deref(), Some(&b"http/1.1"[..]));
        assert_eq!(info.server_name.as_deref(), Some(DOMAIN));
        assert_eq!(s.kernel_crypto(Direction::Tx).unwrap(), raw);
        assert_eq!(s.kernel_crypto(Direction::Rx).unwrap(), raw);

        // Request + pipelined burst, bit-exact.
        let mut got = vec![0u8; REQUEST.len() + burst.len()];
        read_exact(&mut s, &mut got).await;
        assert!(got[..REQUEST.len()] == *REQUEST, "request differs");
        assert!(got[REQUEST.len()..] == burst[..], "burst differs");

        // 1 MiB echo.
        let mut buf = vec![0u8; CHUNK];
        let mut off = 0;
        while off < echo.len() {
            let n = s.read(&mut buf).await.unwrap();
            assert!(n > 0, "EOF at {off}");
            assert!(buf[..n] == echo[off..off + n], "echo data differs at {off}");
            off += n;
            write_vectored_all(&mut s, &buf[..n]).await;
        }

        // close_notify both ways.
        let mut b = [0u8; 16];
        assert_eq!(s.read(&mut b).await.unwrap(), 0);
        assert!(s.is_read_closed());
        s.shutdown().await.unwrap();
        let e = s.write(b"late").await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::BrokenPipe);
        join(client).await;
    });
}

#[test]
fn tls12_aes128gcm() {
    matrix(
        cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
        KtlsVersion::Tls12,
        KtlsCipher::Aes128Gcm,
        (0x0303, 51),
    );
}

#[test]
fn tls12_aes256gcm() {
    matrix(
        cs::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        KtlsVersion::Tls12,
        KtlsCipher::Aes256Gcm,
        (0x0303, 52),
    );
}

#[test]
fn tls12_chacha20poly1305() {
    matrix(
        cs::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
        KtlsVersion::Tls12,
        KtlsCipher::Chacha20Poly1305,
        (0x0303, 54),
    );
}

#[test]
fn tls13_aes128gcm() {
    matrix(
        cs::TLS13_AES_128_GCM_SHA256,
        KtlsVersion::Tls13,
        KtlsCipher::Aes128Gcm,
        (0x0304, 51),
    );
}

#[test]
fn tls13_aes256gcm() {
    matrix(
        cs::TLS13_AES_256_GCM_SHA384,
        KtlsVersion::Tls13,
        KtlsCipher::Aes256Gcm,
        (0x0304, 52),
    );
}

#[test]
fn tls13_chacha20poly1305() {
    matrix(
        cs::TLS13_CHACHA20_POLY1305_SHA256,
        KtlsVersion::Tls13,
        KtlsCipher::Chacha20Poly1305,
        (0x0304, 54),
    );
}

// ---- 2. control records ----

/// What the client does once the server said "go" (sent only after the kernel has the keys, so
/// the records below can't be eaten by the userspace handshake).
#[derive(Clone, Copy)]
enum Act {
    KeyUpdate,
    CloseNotify,
}

fn control_client(suite: SupportedCipherSuite, act: Act) -> impl FnOnce(SocketAddr) + Send {
    move |addr| {
        let mut c = Client::connect(addr, client_config(suite));
        c.handshake().unwrap();
        c.write_all(b"hello").unwrap();
        let mut go = [0u8; 2];
        c.read_exact(&mut go).unwrap();
        assert_eq!(&go, b"go");
        match act {
            Act::KeyUpdate => c.conn.refresh_traffic_keys().unwrap(),
            Act::CloseNotify => c.conn.send_close_notify(),
        }
        c.flush().unwrap();
        wait_closed(&mut c.sock);
    }
}

#[test]
fn control_records_surface_via_cmsg() {
    let suite = cs::TLS13_AES_128_GCM_SHA256;
    run(async move {
        // KeyUpdate through recv_record: the raw message, update_requested.
        let (tcp, client) = accept_with(control_client(suite, Act::KeyUpdate)).await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let mut hello = [0u8; 5];
        read_exact(&mut s, &mut hello).await;
        assert_eq!(&hello, b"hello");
        s.write_all(b"go").await.unwrap();
        let mut buf = [0u8; 64];
        let (n, ty) = s.recv_record(&mut buf).await.unwrap();
        assert_eq!((n, ty), (5, RecordType::HANDSHAKE));
        assert_eq!(&buf[..5], &[24, 0, 0, 1, 1]);
        drop(s);
        join(client).await;

        // The same KeyUpdate on the plain read path: not supported yet.
        let (tcp, client) = accept_with(control_client(suite, Act::KeyUpdate)).await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let mut hello = [0u8; 5];
        read_exact(&mut s, &mut hello).await;
        s.write_all(b"go").await.unwrap();
        let e = s.read(&mut buf).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::Unsupported, "{e}");
        drop(s);
        join(client).await;

        // close_notify through recv_record.
        let (tcp, client) = accept_with(control_client(suite, Act::CloseNotify)).await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let mut hello = [0u8; 5];
        read_exact(&mut s, &mut hello).await;
        s.write_all(b"go").await.unwrap();
        let (n, ty) = s.recv_record(&mut buf).await.unwrap();
        assert_eq!((n, ty), (2, RecordType::ALERT));
        assert_eq!(&buf[..2], &[1, 0]);
        drop(s);
        join(client).await;
    });
}

// ---- 3. fallback before the handshake ----

/// A client that only connects and waits for the server to close.
fn idle_client(addr: SocketAddr) {
    wait_closed(&mut connect_std(addr));
}

#[test]
fn fallback_to_userspace_tls() {
    let suite = cs::TLS13_AES_128_GCM_SHA256;
    let mut cfg = server_config(suite);
    cfg.enable_secret_extraction = false;
    let cfg = Arc::new(cfg);
    run(async move {
        let (tcp, client) = accept_with(move |addr| {
            let mut c = Client::connect(addr, client_config(suite));
            c.handshake().unwrap();
            c.write_all(b"ping").unwrap();
            let mut b = [0u8; 4];
            c.read_exact(&mut b).unwrap();
            assert_eq!(&b, b"pong");
            c.conn.send_close_notify();
            c.flush().unwrap();
            wait_closed(&mut c.sock);
        })
        .await;
        let err = tcp.into_ktls(cfg.clone()).await.unwrap_err();
        assert!(err.is_fallback(), "{err}");
        assert!(
            err.to_string().contains("enable_secret_extraction"),
            "{err}"
        );
        let tcp = err.into_stream().unwrap();
        let mut tls = TlsAcceptor::from(cfg).accept(tcp).await.unwrap();
        let (res, buf) = tls.read_exact(vec![0u8; 4]).await;
        res.unwrap();
        assert_eq!(buf, b"ping");
        let (res, _) = tls.write_all(b"pong".to_vec()).await;
        res.unwrap();
        let (res, _) = tls.read(vec![0u8; 16]).await;
        assert_eq!(res.unwrap(), 0);
        drop(tls);
        join(client).await;
    });
}

#[test]
fn fallback_on_unfit_config() {
    run(async {
        // TLS 1.2 without extended master secret.
        let mut cfg = server_config(cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256);
        cfg.require_ems = false;
        let (tcp, client) = accept_with(idle_client).await;
        let err = tcp.into_ktls(Arc::new(cfg)).await.unwrap_err();
        assert!(err.is_fallback(), "{err}");
        assert!(err.to_string().contains("require_ems"), "{err}");
        drop(err);
        join(client).await;

        // 0-RTT.
        let mut cfg = server_config(cs::TLS13_AES_128_GCM_SHA256);
        cfg.max_early_data_size = 1024;
        let (tcp, client) = accept_with(idle_client).await;
        let err = tcp.into_ktls(Arc::new(cfg)).await.unwrap_err();
        assert!(err.is_fallback(), "{err}");
        assert!(err.to_string().contains("max_early_data_size"), "{err}");
        drop(err);
        join(client).await;
    });
}

// ---- 4. MONOIO_KTLS=off ----

const CHILD_MARKER: &str = "MONOIO_KTLS_TEST_CHILD";

/// Runs only in the child process started by `ktls_off_by_env`.
#[test]
fn ktls_off_by_env_child() {
    if std::env::var_os(CHILD_MARKER).is_none() {
        return;
    }
    let p = probe();
    assert!(!p.is_available(), "{p}");
    let reason = p.unavailable_reason().expect("a reason");
    assert!(reason.contains("MONOIO_KTLS"), "{reason}");
    run(async {
        let (tcp, client) = accept_with(idle_client).await;
        let err = tcp
            .into_ktls(Arc::new(server_config(cs::TLS13_AES_128_GCM_SHA256)))
            .await
            .unwrap_err();
        assert!(err.is_fallback(), "{err}");
        assert!(err.to_string().contains("MONOIO_KTLS"), "{err}");
        drop(err);
        join(client).await;
    });
    println!("ktls-off child ok");
}

#[test]
fn ktls_off_by_env() {
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "ktls_off_by_env_child", "--nocapture"])
        .env("MONOIO_KTLS", "off")
        .env(CHILD_MARKER, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "child failed: {}\n{stdout}\n{stderr}",
        out.status
    );
    // The child test really ran (the filter matched).
    assert!(stdout.contains("ktls-off child ok"), "{stdout}\n{stderr}");
}

// ---- 5. probe ----

#[test]
fn probe_supports_everything_here() {
    let p = probe();
    assert!(p.is_available(), "{p}");
    for v in KtlsVersion::ALL {
        for c in KtlsCipher::ALL {
            assert!(p.supports(v, c), "{v:?} {c:?}: {p}");
        }
    }
    assert_eq!(p.unavailable_reason(), None);
    assert!(p.missing().is_empty());
    let mut ktls_suites = 0;
    for suite in default_provider().cipher_suites {
        if KtlsCipher::of_suite(suite).is_some() {
            assert!(p.supports_suite(suite), "{:?}", suite.suite());
            ktls_suites += 1;
        } else {
            assert!(!p.supports_suite(suite), "{:?}", suite.suite());
        }
    }
    assert_eq!(ktls_suites, 9);
}

// ---- 6. cancellation ----

#[test]
fn dropped_handshake_closes_socket() {
    let suite = cs::TLS13_AES_128_GCM_SHA256;
    run(async move {
        let (tcp, client) = accept_with(move |addr| {
            let mut conn =
                ClientConnection::new(client_config(suite), ServerName::try_from(DOMAIN).unwrap())
                    .unwrap();
            let mut hello = Vec::new();
            while conn.wants_write() {
                conn.write_tls(&mut hello).unwrap();
            }
            let mut sock = connect_std(addr);
            sock.write_all(&hello[..hello.len() / 2]).unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            let start = Instant::now();
            let mut b = [0u8; 64];
            let n = sock.read(&mut b);
            assert!(
                matches!(n, Ok(0)),
                "expected EOF, got {n:?} after {:?}",
                start.elapsed()
            );
        })
        .await;
        let fut = tcp.into_ktls(Arc::new(server_config(suite)));
        monoio::select! {
            r = fut => panic!("handshake ended: {r:?}"),
            _ = monoio::time::sleep(Duration::from_millis(100)) => {}
        }
        join(client).await;
    });
}

// ---- 7. handshake failure ----

#[test]
fn handshake_failure_is_not_fallback() {
    run(async {
        let (tcp, client) = accept_with(|addr| {
            let mut c = Client::connect(addr, client_config(cs::TLS13_CHACHA20_POLY1305_SHA256));
            let e = c.handshake().unwrap_err();
            let tls = e
                .get_ref()
                .and_then(|e| e.downcast_ref::<rustls::Error>())
                .unwrap_or_else(|| panic!("not a TLS error: {e:?}"));
            assert!(
                matches!(tls, rustls::Error::AlertReceived(_)),
                "expected an alert, got {tls:?}"
            );
        })
        .await;
        let err = tcp
            .into_ktls(Arc::new(server_config(cs::TLS13_AES_128_GCM_SHA256)))
            .await
            .unwrap_err();
        assert!(!err.is_fallback(), "{err}");
        drop(err);
        join(client).await;
    });
}

// ---- hand-driven handshakes: exact control of what hits the socket ----

/// Drive the client handshake by hand (`read_tls`/`process_new_packets`/`write_tls`); the
/// output queued once it completed (TLS 1.3: Finished + queued data; TLS 1.2: the first
/// app-data flight) is returned unsent.
fn handshake_holding_last_flight(c: &mut Client) -> Vec<u8> {
    loop {
        while c.conn.wants_write() {
            c.conn.write_tls(&mut c.sock).unwrap();
        }
        let n = c.conn.read_tls(&mut c.sock).unwrap();
        assert!(n > 0, "EOF during the handshake");
        c.conn.process_new_packets().unwrap();
        if !c.conn.is_handshaking() {
            break;
        }
    }
    let mut out = Vec::new();
    while c.conn.wants_write() {
        c.conn.write_tls(&mut out).unwrap();
    }
    out
}

/// Client writes `len` bytes and reads the same back.
fn client_echo(c: &mut Client, seed: u64, len: usize) {
    let data = xorshift(seed, len);
    c.write_all(&data).unwrap();
    let mut back = vec![0u8; len];
    c.read_exact(&mut back).unwrap();
    assert!(back == data, "echo differs");
}

/// Server echoes `len` bytes.
async fn server_echo(s: &mut KtlsStream, seed: u64, len: usize) {
    let want = xorshift(seed, len);
    let mut got = vec![0u8; len];
    read_exact(s, &mut got).await;
    assert!(got == want, "echo data differs");
    s.write_all(&got).await.unwrap();
}

fn drain_split(suite: SupportedCipherSuite, tls13: bool) {
    const SPLIT_TAIL: usize = 7;
    let request = xorshift(0x1234_5678_9abc_def1, 40 * 1024);
    let ccfg = client_config(suite);
    run(async move {
        let (tcp, client) = accept_with({
            let request = request.clone();
            move |addr| {
                let mut c = Client::connect(addr, ccfg);
                c.sock.set_nodelay(true).unwrap();
                // Queued now, encrypted into the flight right after the handshake.
                c.conn.writer().write_all(&request).unwrap();
                let flight = handshake_holding_last_flight(&mut c);
                assert!(flight.len() > request.len(), "flight {}", flight.len());
                let (head, tail) = flight.split_at(flight.len() - SPLIT_TAIL);
                c.sock.write_all(head).unwrap();
                thread::sleep(Duration::from_millis(100));
                c.sock.write_all(tail).unwrap();
                client_echo(&mut c, 0x5555_aaaa_5555_aaaa, 64 * 1024);
                c.conn.send_close_notify();
                c.flush().unwrap();
                wait_closed(&mut c.sock);
            }
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        if tls13 {
            // The handshake stops right after the client Finished: the data behind it is
            // the kernel's, none of it was decrypted in userspace.
            assert_eq!(s.prefix_len(), 0);
        }
        let mut got = vec![0u8; request.len()];
        read_exact(&mut s, &mut got).await;
        assert!(got == request, "request differs");
        server_echo(&mut s, 0x5555_aaaa_5555_aaaa, 64 * 1024).await;
        let mut b = [0u8; 16];
        assert_eq!(s.read(&mut b).await.unwrap(), 0);
        drop(s);
        join(client).await;
    });
}

#[test]
fn handshake_drain_stops_at_record_boundary() {
    drain_split(cs::TLS13_AES_128_GCM_SHA256, true);
    drain_split(cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, false);
}

/// Client: Finished + KeyUpdate(update_requested) + data in one write, then wait for the close.
fn keyupdate_behind_finished_client(addr: SocketAddr) {
    let mut c = Client::connect(addr, client_config(cs::TLS13_AES_128_GCM_SHA256));
    let mut flight = handshake_holding_last_flight(&mut c);
    c.conn.refresh_traffic_keys().unwrap();
    c.conn
        .writer()
        .write_all(b"data after the key update")
        .unwrap();
    while c.conn.wants_write() {
        c.conn.write_tls(&mut flight).unwrap();
    }
    c.sock.write_all(&flight).unwrap();
    wait_closed(&mut c.sock);
}

/// A KeyUpdate pipelined right behind the client Finished must reach the kernel path (the
/// handshake never reads past the Finished record), not be consumed by rustls in userspace.
/// Rekeying is not implemented yet: the record surfaces as-is and plain reads fail with
/// `Unsupported`. KTLS-KEYS will extend this test to a full round trip under the new keys.
#[test]
fn keyupdate_pipelined_behind_finished() {
    let suite = cs::TLS13_AES_128_GCM_SHA256;
    run(async move {
        // recv_record: the raw KeyUpdate comes first.
        let (tcp, client) = accept_with(keyupdate_behind_finished_client).await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        assert_eq!(s.prefix_len(), 0);
        let mut buf = [0u8; 64];
        let (n, ty) = s.recv_record(&mut buf).await.unwrap();
        assert_eq!((n, ty), (5, RecordType::HANDSHAKE));
        assert_eq!(&buf[..5], &[24, 0, 0, 1, 1]);
        drop(s);
        join(client).await;

        // Plain read: an error, never the data and never a silent success.
        let (tcp, client) = accept_with(keyupdate_behind_finished_client).await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        match s.read(&mut buf).await {
            Ok(n) => panic!("read returned {:?}", &buf[..n]),
            Err(e) => assert_eq!(e.kind(), io::ErrorKind::Unsupported, "{e}"),
        }
        drop(s);
        join(client).await;
    });
}

// ---- TLS 1.2 AES-GCM explicit nonces ----

/// Logs every byte the client pulls from the socket.
struct Tap<'a> {
    sock: &'a mut std::net::TcpStream,
    log: &'a mut Vec<u8>,
}

impl Read for Tap<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.sock.read(buf)?;
        self.log.extend_from_slice(&buf[..n]);
        Ok(n)
    }
}

/// Explicit nonces (first 8 body bytes) of the server's encrypted records: everything after
/// its change_cipher_spec.
fn tls12_explicit_nonces(wire: &[u8]) -> Vec<[u8; 8]> {
    let mut out = Vec::new();
    let mut encrypted = false;
    let mut at = 0;
    while at + 5 <= wire.len() {
        let ty = wire[at];
        let len = u16::from_be_bytes([wire[at + 3], wire[at + 4]]) as usize;
        let body = &wire[at + 5..at + 5 + len];
        if encrypted {
            out.push(body[..8].try_into().unwrap());
        }
        if ty == 20 {
            encrypted = true;
        }
        at += 5 + len;
    }
    assert_eq!(at, wire.len(), "trailing partial record");
    out
}

fn gcm_nonces_unique(suite: SupportedCipherSuite) {
    const WRITES: usize = 20;
    let ccfg = client_config(suite);
    run(async move {
        let (tcp, client) = accept_with(move |addr| {
            let mut c = Client::connect(addr, ccfg);
            let mut wire = Vec::new();
            let mut got = Vec::new();
            loop {
                while c.conn.wants_write() {
                    c.conn.write_tls(&mut c.sock).unwrap();
                }
                let mut b = [0u8; 4096];
                match c.conn.reader().read(&mut b) {
                    Ok(0) => break,
                    Ok(n) => {
                        got.extend_from_slice(&b[..n]);
                        continue;
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => panic!("{e}"),
                }
                let mut tap = Tap {
                    sock: &mut c.sock,
                    log: &mut wire,
                };
                c.conn.read_tls(&mut tap).unwrap();
                c.conn.process_new_packets().unwrap();
            }
            let want: Vec<u8> = (0..WRITES)
                .flat_map(|i| format!("message {i:02}\n").into_bytes())
                .collect();
            assert_eq!(got, want);
            let nonces = tls12_explicit_nonces(&wire);
            // Finished + one record per write + close_notify.
            assert!(nonces.len() >= WRITES + 2, "{} records", nonces.len());
            let mut uniq = nonces.clone();
            uniq.sort();
            uniq.dedup();
            assert_eq!(
                uniq.len(),
                nonces.len(),
                "repeated GCM nonce: {nonces:02x?}"
            );
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        for i in 0..WRITES {
            s.write_all(format!("message {i:02}\n").as_bytes())
                .await
                .unwrap();
        }
        s.shutdown().await.unwrap();
        join(client).await;
    });
}

/// The kernel's TLS 1.2 GCM explicit nonce counts from the Finished's: no nonce repeats under
/// the server's key (the Finished and every kernel record).
#[test]
fn tls12_gcm_explicit_nonces_unique() {
    gcm_nonces_unique(cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256);
    gcm_nonces_unique(cs::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384);
}

// ---- close with a full send buffer ----

#[derive(Clone, Copy, Debug, PartialEq)]
enum CloseKind {
    /// `shutdown()` then drop at once.
    ShutdownDrop,
    /// Drop without `shutdown()`.
    Drop,
    /// `shutdown()`, keep the stream 500 ms, drop.
    ShutdownLinger,
}

fn setsockopt_int(fd: i32, opt: i32, val: i32) {
    use monoio::uring::libc;
    // SAFETY: an int option on a valid socket fd; `val` outlives the call.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            opt,
            &val as *const i32 as *const libc::c_void,
            std::mem::size_of::<i32>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "{}", io::Error::last_os_error());
}

fn full_send_buffer_close(suite: SupportedCipherSuite, kind: CloseKind) {
    use std::os::fd::AsRawFd;
    use std::sync::atomic::{AtomicBool, Ordering};
    const LEN: usize = 4 << 20;
    /// Left unread while the server closes; must fit in what the path buffers.
    const TAIL: usize = 64 << 10;
    let data = xorshift(0x4242_4242_1357_9bdf, LEN);
    let ccfg = client_config(suite);
    let done = Arc::new(AtomicBool::new(false));
    run(async move {
        let (tcp, client) = accept_with({
            let data = data.clone();
            let done = done.clone();
            move |addr| {
                let mut c = Client::connect(addr, ccfg);
                setsockopt_int(c.sock.as_raw_fd(), monoio::uring::libc::SO_RCVBUF, 64 << 10);
                c.handshake().unwrap();
                // Don't read for a while: the server's send path fills up.
                thread::sleep(Duration::from_millis(300));
                let mut got = vec![0u8; LEN];
                let mut n = 0;
                // Read all but a tail, then stop until the server has written everything,
                // closed and dropped: the close happens with the path full.
                while n < LEN - TAIL {
                    let k = c.read_some(&mut got[n..LEN - TAIL]).unwrap();
                    assert!(k > 0, "{kind:?}: EOF at {n}");
                    n += k;
                }
                let deadline = Instant::now() + Duration::from_secs(5);
                while !done.load(Ordering::Acquire) {
                    assert!(Instant::now() < deadline, "{kind:?}: server never finished");
                    thread::sleep(Duration::from_millis(5));
                }
                thread::sleep(Duration::from_millis(50));
                let end = loop {
                    if n == LEN {
                        break c.read_some(&mut [0u8; 16]);
                    }
                    match c.read_some(&mut got[n..]) {
                        Ok(0) => break Ok(0),
                        Ok(k) => n += k,
                        Err(e) => break Err(e),
                    }
                };
                assert_eq!(n, LEN, "{kind:?}: got {n} of {LEN} bytes, then {end:?}");
                assert!(got == data, "{kind:?}: data differs");
                match kind {
                    CloseKind::Drop => {}
                    _ => assert_eq!(end.unwrap(), 0, "{kind:?}: no clean close_notify EOF"),
                }
            }
        })
        .await;
        setsockopt_int(tcp.as_raw_fd(), monoio::uring::libc::SO_SNDBUF, 16 << 10);
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        s.write_all(&data).await.unwrap();
        match kind {
            CloseKind::ShutdownDrop => s.shutdown().await.unwrap(),
            CloseKind::Drop => {}
            CloseKind::ShutdownLinger => {
                s.shutdown().await.unwrap();
                monoio::time::sleep(Duration::from_millis(500)).await;
            }
        }
        drop(s);
        done.store(true, Ordering::Release);
        join(client).await;
    });
}

/// `write_all` into a full send buffer, then close: the peer must still get every byte (and
/// the close_notify after them).
#[test]
fn shutdown_after_full_send_buffer_loses_nothing() {
    for suite in [
        cs::TLS13_AES_128_GCM_SHA256,
        cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
    ] {
        full_send_buffer_close(suite, CloseKind::ShutdownDrop);
    }
}

#[test]
fn drop_after_full_send_buffer_loses_nothing() {
    for suite in [
        cs::TLS13_AES_128_GCM_SHA256,
        cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
    ] {
        full_send_buffer_close(suite, CloseKind::Drop);
    }
}

#[test]
fn shutdown_linger_after_full_send_buffer_loses_nothing() {
    for suite in [
        cs::TLS13_AES_128_GCM_SHA256,
        cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
    ] {
        full_send_buffer_close(suite, CloseKind::ShutdownLinger);
    }
}
