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
        aws_lc_rs::{cipher_suite as cs, default_provider},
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

fn fragmented_client_config(suite: SupportedCipherSuite) -> Arc<ClientConfig> {
    let mut cfg = Arc::unwrap_or_clone(client_config(suite));
    cfg.max_fragment_size = Some(64);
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

        // The same KeyUpdate on the plain read path: consumed (receive rekey), no data comes
        // after it, so the read stays pending; the requested reply goes out on flush.
        let (tcp, client) = accept_with(control_client(suite, Act::KeyUpdate)).await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let mut hello = [0u8; 5];
        read_exact(&mut s, &mut hello).await;
        s.write_all(b"go").await.unwrap();
        monoio::select! {
            r = s.read(&mut buf) => panic!("read ended: {r:?}"),
            _ = monoio::time::sleep(Duration::from_millis(200)) => {}
        }
        assert_eq!(s.rx_key_updates(), 1);
        assert_eq!(s.tx_key_updates(), 0);
        s.flush().await.unwrap();
        assert_eq!(s.tx_key_updates(), 1);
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

const AFTER_KEY_UPDATE: &[u8] = b"data after the key update";
const REPLY: &[u8] = b"reply under the new keys";

/// Client: Finished + KeyUpdate(update_requested) + data in one write. With `read_reply`, read
/// the server's reply (sent behind the server's KeyUpdate answer, under its next key); else wait
/// for the close.
fn keyupdate_behind_finished_client(addr: SocketAddr, read_reply: bool) {
    let mut c = Client::connect(addr, client_config(cs::TLS13_AES_128_GCM_SHA256));
    let mut flight = handshake_holding_last_flight(&mut c);
    c.conn.refresh_traffic_keys().unwrap();
    c.conn.writer().write_all(AFTER_KEY_UPDATE).unwrap();
    while c.conn.wants_write() {
        c.conn.write_tls(&mut flight).unwrap();
    }
    c.sock.write_all(&flight).unwrap();
    if read_reply {
        let mut got = vec![0u8; REPLY.len()];
        c.read_exact(&mut got).unwrap();
        assert_eq!(got, REPLY);
    } else {
        wait_closed(&mut c.sock);
    }
}

/// A KeyUpdate pipelined right behind the client Finished must reach the kernel path (the
/// handshake never reads past the Finished record), not be consumed by rustls in userspace.
/// Raw `recv_record` surfaces it uninterpreted; the plain read path rekeys, returns the data
/// behind it, and answers the request before the server's next data (the client decrypts the
/// reply under its next receive key).
#[test]
fn keyupdate_pipelined_behind_finished() {
    let suite = cs::TLS13_AES_128_GCM_SHA256;
    run(async move {
        // recv_record: the raw KeyUpdate comes first.
        let (tcp, client) = accept_with(|a| keyupdate_behind_finished_client(a, false)).await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        assert_eq!(s.prefix_len(), 0);
        let mut buf = [0u8; 64];
        let (n, ty) = s.recv_record(&mut buf).await.unwrap();
        assert_eq!((n, ty), (5, RecordType::HANDSHAKE));
        assert_eq!(&buf[..5], &[24, 0, 0, 1, 1]);
        assert_eq!(s.rx_key_updates(), 0);
        drop(s);
        join(client).await;

        // Plain read: the data behind the KeyUpdate, then a reply under the new keys.
        let (tcp, client) = accept_with(|a| keyupdate_behind_finished_client(a, true)).await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        assert_eq!(s.prefix_len(), 0);
        let mut got = vec![0u8; AFTER_KEY_UPDATE.len()];
        read_exact(&mut s, &mut got).await;
        assert_eq!(got, AFTER_KEY_UPDATE);
        assert_eq!(s.rx_key_updates(), 1);
        // The answer is queued, not sent, until our next data.
        assert_eq!(s.tx_key_updates(), 0);
        s.write_all(REPLY).await.unwrap();
        assert_eq!(s.tx_key_updates(), 1);
        assert_eq!(s.rx_key_updates(), 1);
        join(client).await;
        drop(s);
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

// ---- close with TCP's send queue full mid-record (issue #1390) ----

/// Suites for the full-TCP-queue close: TLS 1.2 and TLS 1.3 (AES-GCM and ChaCha20).
const FULL_TCP_SUITES: [SupportedCipherSuite; 3] = [
    cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
    cs::TLS13_AES_128_GCM_SHA256,
    cs::TLS13_CHACHA20_POLY1305_SHA256,
];
/// (peer `SO_RCVBUF`, server `SO_SNDBUF`), one round (a fresh connection) each per suite.
/// Where the queue fills relative to the record boundaries depends on both and on the record
/// overhead (measured on loopback, kernel 7.0, without the fix: the first two lose a record in
/// every suite, the others in TLS 1.3 only; with 64 KiB each the queue fills on a boundary).
const FULL_TCP_BUFFERS: [(usize, i32); 4] = [
    (4 << 10, 4 << 10),
    (8 << 10, 16 << 10),
    (4 << 10, 16 << 10),
    (16 << 10, 16 << 10),
];

/// What the peer sends after the server closed, before it reads anything.
#[derive(Clone, Copy, Debug, PartialEq)]
enum PeerSends {
    Nothing,
    /// A pipelined request: one application-data record.
    Request,
    /// The request, then a close_notify alert.
    RequestCloseNotify,
}

/// A pipelined request the peer sends into a lingering socket (one record).
const PIPELINED: usize = 4 << 10;

/// The inode of the socket open at `fd`, `None` when `fd` is not an open socket.
fn socket_inode(fd: i32) -> Option<u64> {
    use monoio::uring::libc;
    // SAFETY: `stat` is plain integers; all-zero is a valid value.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `st` is a live, writable `stat` for the duration of the call; on a closed fd the
    // call fails with EBADF and writes nothing.
    let rc = unsafe { libc::fstat(fd, &mut st) };
    (rc == 0 && st.st_mode & libc::S_IFMT == libc::S_IFSOCK).then_some(st.st_ino)
}

/// One round: the peer reads nothing until the server has filled the path (a 64 KiB write
/// stays pending for 200 ms) and closed. A record TCP took only part of when its queue filled
/// stays in kTLS; the close must not lose it. With `peer` other than `Nothing` (drop only), the
/// peer first sends into the lingering socket, then reads.
///
/// The peer's small receive buffer (set before connect: small window scale) bounds TCP's size
/// goal to half its window, so a 16 KiB record spans many skbs and TCP's memory check (at
/// each new skb) runs inside records; the server's small send buffer makes it trip early.
fn full_tcp_buffer_close(
    suite: SupportedCipherSuite,
    shutdown: bool,
    round: usize,
    peer: PeerSends,
) {
    use std::os::fd::AsRawFd;
    use std::sync::mpsc;
    const CHUNK: usize = 64 << 10;
    const LEN: usize = 4 << 20;
    assert!(!shutdown || peer == PeerSends::Nothing);
    let (rcvbuf, sndbuf) = FULL_TCP_BUFFERS[round];
    let data = xorshift(0x9e37_79b9_7f4a_7c15 ^ round as u64, LEN);
    let ccfg = client_config(suite);
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (total, (got, end)) = run(async {
        let (tcp, client) = accept_with(move |addr| {
            let sock =
                socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
            sock.set_recv_buffer_size(rcvbuf).unwrap();
            sock.connect(&addr.into()).unwrap();
            let sock: std::net::TcpStream = sock.into();
            sock.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
            sock.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
            let conn = ClientConnection::new(ccfg, ServerName::try_from(DOMAIN).unwrap()).unwrap();
            let mut c = Client { conn, sock };
            c.handshake().unwrap();
            go_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("server never closed");
            if peer != PeerSends::Nothing {
                c.write_all(&xorshift(0x5eed, PIPELINED)).unwrap();
            }
            if peer == PeerSends::RequestCloseNotify {
                c.conn.send_close_notify();
                c.flush().unwrap();
            }
            let mut got = Vec::new();
            let mut buf = vec![0u8; 64 << 10];
            let end = loop {
                match c.read_some(&mut buf) {
                    Ok(0) => break Ok(()),
                    Ok(k) => got.extend_from_slice(&buf[..k]),
                    Err(e) => break Err(e),
                }
            };
            (got, end)
        })
        .await;
        setsockopt_int(tcp.as_raw_fd(), monoio::uring::libc::SO_SNDBUF, sndbuf);
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let mut total = 0;
        loop {
            assert!(total + CHUNK <= LEN, "the send path never filled up");
            let chunk = &data[total..total + CHUNK];
            // A cancelled write wrote nothing (readiness, then one nonblocking send).
            match monoio::time::timeout(Duration::from_millis(200), s.write(chunk)).await {
                Ok(n) => total += n.unwrap(),
                Err(_) => break,
            }
        }
        if shutdown {
            // close_notify fits only once the peer reads.
            go_tx.send(()).unwrap();
            monoio::time::timeout(Duration::from_secs(10), s.shutdown())
                .await
                .expect("shutdown hung")
                .unwrap();
            drop(s);
        } else if peer == PeerSends::Nothing {
            drop(s);
            go_tx.send(()).unwrap();
        } else {
            let fd = s.as_raw_fd();
            let inode = socket_inode(fd).unwrap();
            drop(s);
            // Time for an immediate close to happen; a linger can't end meanwhile (the peer
            // reads nothing).
            monoio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(
                socket_inode(fd),
                Some(inode),
                "{:?}, round {}: the dropped stream did not linger (no record held), the test \
                 proves nothing",
                suite.suite(),
                round + 1,
            );
            go_tx.send(()).unwrap();
        }
        (total, join(client).await)
    });
    let diff = got.iter().zip(&data[..total]).position(|(a, b)| a != b);
    let what = match (shutdown, peer) {
        (true, _) => "shutdown".to_string(),
        (false, PeerSends::Nothing) => "drop".to_string(),
        (false, peer) => format!("drop, peer sends {peer:?}"),
    };
    assert!(
        got.len() == total && diff.is_none(),
        "{what}, round {}/{}, {:?}, rcvbuf {rcvbuf}, sndbuf {sndbuf}: server wrote {total} \
         bytes, peer got {} (lost {}), first difference at {diff:?}, then {end:?}",
        round + 1,
        FULL_TCP_BUFFERS.len(),
        suite.suite(),
        got.len(),
        total as i64 - got.len() as i64,
    );
    if shutdown {
        assert!(
            end.is_ok(),
            "{what}, round {}/{}, {:?}, rcvbuf {rcvbuf}, sndbuf {sndbuf}: no clean close_notify \
             EOF: {end:?}",
            round + 1,
            FULL_TCP_BUFFERS.len(),
            suite.suite(),
        );
    }
    if peer != PeerSends::Nothing {
        // A FIN without close_notify (the server dropped without `shutdown()`), not a reset.
        assert!(
            matches!(&end, Err(e) if e.kind() == io::ErrorKind::UnexpectedEof),
            "{what}, round {}/{}, {:?}, rcvbuf {rcvbuf}, sndbuf {sndbuf}: expected FIN \
             (UnexpectedEof), got {end:?}",
            round + 1,
            FULL_TCP_BUFFERS.len(),
            suite.suite(),
        );
    }
}

/// Fill TCP's send queue (the peer reads nothing), drop without `shutdown()`, then let the
/// peer read: every byte written must arrive.
#[test]
fn drop_with_full_tcp_buffer_delivers_every_record() {
    for suite in FULL_TCP_SUITES {
        for round in 0..FULL_TCP_BUFFERS.len() {
            full_tcp_buffer_close(suite, false, round, PeerSends::Nothing);
        }
    }
}

/// As above with `shutdown()` (it finishes once the peer reads): every byte, then a clean
/// close_notify EOF. Without the fix this lost a record only now and then (about 1 run in 10:
/// a race with the peer's first reads).
#[test]
fn shutdown_with_full_tcp_buffer_delivers_every_record() {
    for suite in FULL_TCP_SUITES {
        for round in 0..FULL_TCP_BUFFERS.len() {
            full_tcp_buffer_close(suite, true, round, PeerSends::Nothing);
        }
    }
}

/// Bug #1393: fill TCP's send queue, drop without `shutdown()` (records held: the stream
/// lingers), then the peer sends a pipelined request (and, in a second pass, a close_notify)
/// before it reads anything. Every byte written must still arrive, and the end must be a FIN,
/// not a reset: a close with unread receive data sends RST and drops TCP's send queue, so the
/// linger has to read and discard what arrives.
///
/// Deterministic: the linger ends only once TCP has every record, and TCP's queue is full until
/// the peer reads, which it does only after its records were sent (and on loopback, arrived:
/// they go out ahead of the ACKs its reads trigger). So the server's socket always holds unread
/// data while the linger waits; the test checks that the stream did linger.
#[test]
fn drop_with_peer_data_delivers_every_record_then_fin() {
    for suite in [
        cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
        cs::TLS13_AES_128_GCM_SHA256,
    ] {
        for peer in [PeerSends::Request, PeerSends::RequestCloseNotify] {
            // The rounds that hold a record in every suite (see `FULL_TCP_BUFFERS`).
            for round in 0..2 {
                full_tcp_buffer_close(suite, false, round, peer);
            }
        }
    }
}

// ---- KeyUpdate and the record limit (KTLS-KEYS) ----

const TLS13_SUITES: [SupportedCipherSuite; 3] = [
    cs::TLS13_AES_128_GCM_SHA256,
    cs::TLS13_AES_256_GCM_SHA384,
    cs::TLS13_CHACHA20_POLY1305_SHA256,
];

/// Echo sizes around the 16 KiB record boundary and past rustls' 64 KiB buffer.
const ECHO_SIZES: [usize; 6] = [1, 100, 16 * 1024, 16 * 1024 + 1, 40_000, 70_000];

/// The client rekeys (`refresh_traffic_keys`: KeyUpdate(update_requested)) before every echo;
/// the server rekeys its receive side and answers each request before its echo. Finally two
/// requests in a row get one answer.
fn client_keyupdates(suite: SupportedCipherSuite) {
    let ccfg = client_config(suite);
    run(async move {
        let (tcp, client) = accept_with(move |addr| {
            let mut c = Client::connect(addr, ccfg);
            c.handshake().unwrap();
            client_echo(&mut c, 1, 1000);
            for (i, &len) in ECHO_SIZES.iter().enumerate() {
                c.conn.refresh_traffic_keys().unwrap();
                client_echo(&mut c, 100 + i as u64, len);
            }
            c.conn.refresh_traffic_keys().unwrap();
            c.conn.refresh_traffic_keys().unwrap();
            client_echo(&mut c, 2, 50_000);
            c.conn.send_close_notify();
            c.flush().unwrap();
            assert_eq!(c.read_some(&mut [0u8; 16]).unwrap(), 0);
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        server_echo(&mut s, 1, 1000).await;
        assert_eq!((s.rx_key_updates(), s.tx_key_updates()), (0, 0));
        for (i, &len) in ECHO_SIZES.iter().enumerate() {
            server_echo(&mut s, 100 + i as u64, len).await;
            let k = i as u64 + 1;
            assert_eq!(
                (s.rx_key_updates(), s.tx_key_updates()),
                (k, k),
                "{:?} after echo {i}",
                suite.suite()
            );
        }
        server_echo(&mut s, 2, 50_000).await;
        let k = ECHO_SIZES.len() as u64;
        // Two requests, one answer (I3).
        assert_eq!((s.rx_key_updates(), s.tx_key_updates()), (k + 2, k + 1));
        assert_eq!(s.read(&mut [0u8; 16]).await.unwrap(), 0);
        s.shutdown().await.unwrap();
        join(client).await;
    });
}

#[test]
fn tls13_client_keyupdate_roundtrips() {
    for suite in TLS13_SUITES {
        client_keyupdates(suite);
    }
}

/// `request_key_update(true)`: sent before the next write (or on flush), the client answers
/// with its own KeyUpdate; `request_key_update(false)`: the client only rekeys its receive side.
fn server_keyupdates(suite: SupportedCipherSuite) {
    let ccfg = client_config(suite);
    run(async move {
        let (tcp, client) = accept_with(move |addr| {
            let mut c = Client::connect(addr, ccfg);
            c.handshake().unwrap();
            c.write_all(b"hello").unwrap();
            for i in 1..=3 {
                let mut b = [0u8; 5];
                c.read_exact(&mut b).unwrap();
                assert_eq!(b, *format!("ping{i}").as_bytes());
                c.write_all(format!("pong{i}").as_bytes()).unwrap();
            }
            client_echo(&mut c, 3, 70_000);
            c.conn.send_close_notify();
            c.flush().unwrap();
            assert_eq!(c.read_some(&mut [0u8; 16]).unwrap(), 0);
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let mut b = [0u8; 5];
        read_exact(&mut s, &mut b).await;
        assert_eq!(&b, b"hello");

        // Requested, sent with the next write.
        s.request_key_update(true).unwrap();
        assert_eq!(s.tx_key_updates(), 0, "queued, not sent");
        s.write_all(b"ping1").await.unwrap();
        assert_eq!(s.tx_key_updates(), 1);
        assert_eq!(s.tx_records(), 1, "only ping1 under the new key");
        read_exact(&mut s, &mut b).await;
        assert_eq!(&b, b"pong1");
        assert_eq!((s.rx_key_updates(), s.tx_key_updates()), (1, 1));

        // Requested, sent by flush.
        s.request_key_update(true).unwrap();
        s.flush().await.unwrap();
        assert_eq!(s.tx_key_updates(), 2);
        assert_eq!(s.tx_records(), 0);
        s.flush().await.unwrap();
        assert_eq!(s.tx_key_updates(), 2, "nothing queued: flush sends nothing");
        s.write_all(b"ping2").await.unwrap();
        read_exact(&mut s, &mut b).await;
        assert_eq!(&b, b"pong2");
        assert_eq!((s.rx_key_updates(), s.tx_key_updates()), (2, 2));

        // Not requested: the client doesn't answer.
        s.request_key_update(false).unwrap();
        s.write_all(b"ping3").await.unwrap();
        assert_eq!(s.tx_key_updates(), 3);
        read_exact(&mut s, &mut b).await;
        assert_eq!(&b, b"pong3");
        server_echo(&mut s, 3, 70_000).await;
        assert_eq!((s.rx_key_updates(), s.tx_key_updates()), (2, 3));
        assert_eq!(s.read(&mut [0u8; 16]).await.unwrap(), 0);
        s.shutdown().await.unwrap();
        join(client).await;
    });
}

#[test]
fn tls13_server_keyupdate_roundtrips() {
    for suite in TLS13_SUITES {
        server_keyupdates(suite);
    }
}

#[test]
fn tls12_request_key_update_unsupported() {
    let suite = cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256;
    run(async move {
        let (tcp, client) = accept_with(move |addr| {
            let mut c = Client::connect(addr, client_config(suite));
            c.handshake().unwrap();
            client_echo(&mut c, 4, 1000);
            c.conn.send_close_notify();
            c.flush().unwrap();
            wait_closed(&mut c.sock);
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let e = s.request_key_update(true).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::Unsupported, "{e}");
        let e = s.request_key_update(false).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::Unsupported, "{e}");
        // Nothing was queued: the stream works as before.
        server_echo(&mut s, 4, 1000).await;
        s.flush().await.unwrap();
        assert_eq!(s.tx_key_updates(), 0);
        assert_eq!(s.read(&mut [0u8; 16]).await.unwrap(), 0);
        drop(s);
        join(client).await;
    });
}

/// TLS 1.2 at a lowered record limit: close_notify, then `BrokenPipe` writes; reads go on.
fn tls12_record_limit(suite: SupportedCipherSuite) {
    const SMALL: usize = 100;
    const ALLOWED: u64 = 5;
    const AFTER: &[u8] = b"client data after the server's close_notify";
    let big = xorshift(5, 40_000);
    let ccfg = client_config(suite);
    run(async move {
        let (tcp, client) = accept_with({
            let big = big.clone();
            move |addr| {
                let mut c = Client::connect(addr, ccfg);
                c.handshake().unwrap();
                c.write_all(b"hello").unwrap();
                let mut got = vec![0u8; big.len()];
                c.read_exact(&mut got).unwrap();
                assert!(got == big, "big write differs");
                for i in 0..ALLOWED {
                    let mut b = [0u8; SMALL];
                    c.read_exact(&mut b).unwrap();
                    assert!(
                        b[..] == xorshift(10 + i, SMALL)[..],
                        "small write {i} differs"
                    );
                }
                // A clean close (close_notify), not a truncation.
                assert_eq!(c.read_some(&mut [0u8; 16]).unwrap(), 0);
                c.write_all(AFTER).unwrap();
                c.conn.send_close_notify();
                c.flush().unwrap();
                wait_closed(&mut c.sock);
            }
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let mut b = [0u8; 5];
        read_exact(&mut s, &mut b).await;
        // The count starts at rustls' write sequence: the server Finished went under this key.
        assert_eq!(s.tx_records(), 1);
        // ceil(n / 16384) records per send.
        let mut sent = 0;
        let mut records = 1;
        while sent < big.len() {
            let n = s.write(&big[sent..]).await.unwrap();
            sent += n;
            records += n.div_ceil(16384) as u64;
            assert_eq!(s.tx_records(), records);
        }
        let limit = records + ALLOWED;
        s.set_tx_record_limit(limit);
        for i in 0..ALLOWED {
            let data = xorshift(10 + i, SMALL);
            assert_eq!(s.write(&data).await.unwrap(), SMALL);
            assert_eq!(s.tx_records(), records + i + 1);
        }
        assert_eq!(s.tx_records(), limit);
        for _ in 0..2 {
            let e = s.write(b"over the limit").await.unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::BrokenPipe, "{e}");
            let e = s.write_all(b"over the limit").await.unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::BrokenPipe, "{e}");
            // The raw record API is closed too.
            let e = s
                .send_record(RecordType::APPLICATION_DATA, b"over the limit")
                .await
                .unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::BrokenPipe, "{e}");
        }
        assert_eq!(s.tx_key_updates(), 0);
        // Reads still work.
        let mut got = vec![0u8; AFTER.len()];
        read_exact(&mut s, &mut got).await;
        assert_eq!(got, AFTER);
        assert_eq!(s.read(&mut [0u8; 16]).await.unwrap(), 0);
        drop(s);
        join(client).await;
    });
}

#[test]
fn tls12_record_limit_closes_write_side() {
    tls12_record_limit(cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256);
    tls12_record_limit(cs::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384);
}

/// TLS 1.2 ChaCha20 has no default limit: lots of records, no close.
#[test]
fn tls12_chacha20_default_limit_never_closes() {
    const WRITES: usize = 3000;
    const LEN: usize = 300;
    let suite = cs::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256;
    let data = xorshift(6, WRITES * LEN);
    run(async move {
        let (tcp, client) = accept_with({
            let data = data.clone();
            move |addr| {
                let mut c = Client::connect(addr, client_config(suite));
                c.handshake().unwrap();
                c.write_all(b"hello").unwrap();
                let mut got = vec![0u8; data.len()];
                c.read_exact(&mut got).unwrap();
                assert!(got == data, "data differs");
                assert_eq!(c.read_some(&mut [0u8; 16]).unwrap(), 0);
            }
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let mut b = [0u8; 5];
        read_exact(&mut s, &mut b).await;
        let mut records = s.tx_records();
        assert_eq!(records, 1, "the server Finished");
        for chunk in data.chunks(LEN) {
            let mut at = 0;
            while at < chunk.len() {
                let n = s.write(&chunk[at..]).await.unwrap();
                at += n;
                records += 1;
            }
        }
        assert_eq!(s.tx_records(), records);
        assert!(records >= WRITES as u64);
        s.shutdown().await.unwrap();
        join(client).await;
    });
}

/// TLS 1.3 at a lowered record limit: automatic KeyUpdate(update_not_requested), the count
/// restarts, data stays bit-exact both ways.
fn tls13_record_limit(suite: SupportedCipherSuite) {
    const LIMIT: u64 = 4;
    let sizes = [
        100, 100, 100, 100, 40_000, 5, 70_000, 16_384, 1, 1, 1, 1, 1, 33_000,
    ];
    let total: usize = sizes.iter().sum();
    let data = xorshift(7, total);
    let ccfg = client_config(suite);
    run(async move {
        let (tcp, client) = accept_with({
            let data = data.clone();
            move |addr| {
                let mut c = Client::connect(addr, ccfg);
                c.handshake().unwrap();
                c.write_all(b"hello").unwrap();
                let mut got = vec![0u8; data.len()];
                c.read_exact(&mut got).unwrap();
                assert!(got == data, "data differs");
                client_echo(&mut c, 8, 50_000);
                c.conn.send_close_notify();
                c.flush().unwrap();
                assert_eq!(c.read_some(&mut [0u8; 16]).unwrap(), 0);
            }
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        let mut b = [0u8; 5];
        read_exact(&mut s, &mut b).await;
        s.set_tx_record_limit(LIMIT);
        let mut at = 0;
        for len in sizes {
            let before = s.tx_records();
            let rekeys = s.tx_key_updates();
            s.write_all(&data[at..at + len]).await.unwrap();
            at += len;
            if before >= LIMIT {
                assert!(s.tx_key_updates() > rekeys, "no rekey at {before} records");
            }
            if len <= 16_384 {
                // One record: at most the limit afterwards.
                assert!(s.tx_records() <= LIMIT, "{} records", s.tx_records());
            }
        }
        let rekeys = s.tx_key_updates();
        assert!(rekeys >= 3, "{:?}: {rekeys} rekeys", suite.suite());
        server_echo(&mut s, 8, 50_000).await;
        assert!(s.tx_key_updates() > rekeys);
        assert_eq!(
            s.rx_key_updates(),
            0,
            "the client was never asked to update"
        );
        assert_eq!(s.read(&mut [0u8; 16]).await.unwrap(), 0);
        s.shutdown().await.unwrap();
        join(client).await;
    });
}

/// A limit of 0 acts as 1: each write rekeys once, then sends (no KeyUpdate loop).
#[test]
fn tls13_record_limit_zero_rekeys_once_per_write() {
    let suite = cs::TLS13_AES_128_GCM_SHA256;
    let ccfg = client_config(suite);
    run(async move {
        let (tcp, client) = accept_with(move |addr| {
            let mut c = Client::connect(addr, ccfg);
            c.handshake().unwrap();
            for i in 0..3 {
                client_echo(&mut c, 20 + i, 100);
            }
            c.conn.send_close_notify();
            c.flush().unwrap();
            assert_eq!(c.read_some(&mut [0u8; 16]).unwrap(), 0);
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        s.set_tx_record_limit(0);
        for i in 0..3 {
            server_echo(&mut s, 20 + i, 100).await;
            assert_eq!(s.tx_key_updates(), i + 1);
            assert_eq!(s.tx_records(), 1);
        }
        assert_eq!(s.rx_key_updates(), 0);
        assert_eq!(s.read(&mut [0u8; 16]).await.unwrap(), 0);
        s.shutdown().await.unwrap();
        join(client).await;
    });
}

/// Our queued update_requested meets the peer's request: the single reply must be
/// update_not_requested (RFC 8446 §4.6.3), so the peer doesn't update a second time.
#[test]
fn tls13_peer_request_overrides_queued_request() {
    let suite = cs::TLS13_AES_128_GCM_SHA256;
    let ccfg = client_config(suite);
    run(async move {
        let (tcp, client) = accept_with(move |addr| {
            let mut c = Client::connect(addr, ccfg);
            c.handshake().unwrap();
            client_echo(&mut c, 30, 100);
            c.conn.refresh_traffic_keys().unwrap();
            client_echo(&mut c, 31, 100);
            client_echo(&mut c, 32, 100);
            c.conn.send_close_notify();
            c.flush().unwrap();
            assert_eq!(c.read_some(&mut [0u8; 16]).unwrap(), 0);
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        server_echo(&mut s, 30, 100).await;
        s.request_key_update(true).unwrap();
        server_echo(&mut s, 31, 100).await;
        server_echo(&mut s, 32, 100).await;
        // One update each way: the client did not answer our reply.
        assert_eq!((s.rx_key_updates(), s.tx_key_updates()), (1, 1));
        assert_eq!(s.read(&mut [0u8; 16]).await.unwrap(), 0);
        s.shutdown().await.unwrap();
        join(client).await;
    });
}

#[test]
fn tls13_record_limit_rekeys() {
    tls13_record_limit(cs::TLS13_AES_128_GCM_SHA256);
    tls13_record_limit(cs::TLS13_CHACHA20_POLY1305_SHA256);
}

// ---- malformed KeyUpdate: records crafted under the client's extracted keys ----

/// The TLS 1.3 AEAD and key/iv of one direction's extracted secrets.
fn tls13_keys(
    suite: SupportedCipherSuite,
    secrets: rustls::ConnectionTrafficSecrets,
) -> (
    &'static dyn rustls::crypto::cipher::Tls13AeadAlgorithm,
    rustls::crypto::cipher::AeadKey,
    rustls::crypto::cipher::Iv,
) {
    let SupportedCipherSuite::Tls13(s13) = suite else {
        panic!("TLS 1.3 only")
    };
    match secrets {
        rustls::ConnectionTrafficSecrets::Aes128Gcm { key, iv }
        | rustls::ConnectionTrafficSecrets::Aes256Gcm { key, iv }
        | rustls::ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => (s13.aead_alg, key, iv),
        _ => unreachable!(),
    }
}

/// Sends `msg` as one handshake record under the client's traffic key; returns the server's
/// first post-"go" record decrypted: (content type, plaintext), or None at EOF.
fn malformed_keyupdate_client(addr: SocketAddr, msg: &'static [u8]) -> Option<(u8, Vec<u8>)> {
    use rustls::crypto::cipher::{InboundOpaqueMessage, OutboundChunks, OutboundPlainMessage};
    let suite = cs::TLS13_AES_128_GCM_SHA256;
    let mut cfg = (*client_config(suite)).clone();
    cfg.enable_secret_extraction = true;
    let mut c = Client::connect(addr, Arc::new(cfg));
    c.handshake().unwrap();
    c.write_all(b"hello").unwrap();
    let mut go = [0u8; 2];
    c.read_exact(&mut go).unwrap();
    assert_eq!(&go, b"go");
    let Client { conn, mut sock } = c;
    let secrets = conn.dangerous_extract_secrets().unwrap();
    let (tx_seq, tx) = secrets.tx;
    let (rx_seq, rx) = secrets.rx;
    let (aead, key, iv) = tls13_keys(suite, tx);
    let mut enc = aead.encrypter(key, iv);
    let (aead, key, iv) = tls13_keys(suite, rx);
    let mut dec = aead.decrypter(key, iv);
    let record = enc
        .encrypt(
            OutboundPlainMessage {
                typ: rustls::ContentType::Handshake,
                version: rustls::ProtocolVersion::TLSv1_3,
                payload: OutboundChunks::Single(msg),
            },
            tx_seq,
        )
        .unwrap()
        .encode();
    sock.write_all(&record).unwrap();
    let mut hdr = [0u8; 5];
    match sock.read_exact(&mut hdr) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return None,
        Err(e) => panic!("{e}"),
    }
    let len = u16::from_be_bytes([hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len];
    sock.read_exact(&mut body).unwrap();
    let plain = dec
        .decrypt(
            InboundOpaqueMessage::new(
                rustls::ContentType::from(hdr[0]),
                rustls::ProtocolVersion::from(u16::from_be_bytes([hdr[1], hdr[2]])),
                &mut body,
            ),
            rx_seq,
        )
        .unwrap();
    let out = (u8::from(plain.typ), plain.payload.to_vec());
    wait_closed(&mut sock);
    Some(out)
}

/// A malformed TLS 1.3 KeyUpdate: fatal alert to the peer, sticky `InvalidData` on our reads.
#[test]
fn tls13_malformed_keyupdate_is_fatal() {
    const ALERT: u8 = 21;
    const UNEXPECTED_MESSAGE: u8 = 10;
    const ILLEGAL_PARAMETER: u8 = 47;
    const DECODE_ERROR: u8 = 50;
    let suite = cs::TLS13_AES_128_GCM_SHA256;
    let cases: [(&'static [u8], &[u8]); 5] = [
        // length 0
        (&[24, 0, 0, 0], &[DECODE_ERROR]),
        // length 2
        (&[24, 0, 0, 2, 0, 0], &[DECODE_ERROR]),
        // request value 2
        (&[24, 0, 0, 1, 2], &[ILLEGAL_PARAMETER]),
        // a second message in the same record
        (
            &[24, 0, 0, 1, 0, 24, 0, 0, 1, 0],
            &[DECODE_ERROR, UNEXPECTED_MESSAGE],
        ),
        // trailing garbage
        (&[24, 0, 0, 1, 1, 0xff], &[DECODE_ERROR, UNEXPECTED_MESSAGE]),
    ];
    run(async move {
        for (msg, descs) in cases {
            let (tcp, client) = accept_with(move |a| malformed_keyupdate_client(a, msg)).await;
            let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
            let mut hello = [0u8; 5];
            read_exact(&mut s, &mut hello).await;
            s.write_all(b"go").await.unwrap();
            let mut buf = [0u8; 64];
            for _ in 0..2 {
                let e = s.read(&mut buf).await.unwrap_err();
                assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{msg:?}: {e}");
            }
            assert_eq!(s.rx_key_updates(), 0, "{msg:?}");
            drop(s);
            let (ty, alert) = join(client)
                .await
                .unwrap_or_else(|| panic!("{msg:?}: no alert before EOF"));
            assert_eq!(ty, ALERT, "{msg:?}: record type");
            assert_eq!(alert.len(), 2, "{msg:?}: {alert:?}");
            assert_eq!(alert[0], 2, "{msg:?}: not fatal: {alert:?}");
            assert!(descs.contains(&alert[1]), "{msg:?}: alert {alert:?}");
        }
    });
}

// ---- interop: openssl s_client `k`/`K` key updates ----

/// The s_client process, killed on drop (a failed wait must not leave it holding the socket).
struct SClient {
    child: std::process::Child,
    stdin: Option<std::process::ChildStdin>,
    stdout: Arc<std::sync::Mutex<Vec<u8>>>,
    stderr: Arc<std::sync::Mutex<Vec<u8>>>,
}

impl Drop for SClient {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn pump(mut from: impl Read + Send + 'static) -> Arc<std::sync::Mutex<Vec<u8>>> {
    let out = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = out.clone();
    thread::spawn(move || {
        let mut b = [0u8; 4096];
        while let Ok(n) = from.read(&mut b) {
            if n == 0 {
                break;
            }
            sink.lock().unwrap().extend_from_slice(&b[..n]);
        }
    });
    out
}

fn count(hay: &[u8], needle: &str) -> usize {
    hay.windows(needle.len())
        .filter(|w| *w == needle.as_bytes())
        .count()
}

impl SClient {
    fn spawn(addr: SocketAddr, suite: &str) -> Self {
        use std::process::{Command, Stdio};
        let mut child = Command::new("openssl")
            .args(["s_client", "-connect", &addr.to_string(), "-tls1_3"])
            .args(["-ciphersuites", suite])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("`openssl` must be installed for this test");
        let stdout = pump(child.stdout.take().unwrap());
        let stderr = pump(child.stderr.take().unwrap());
        let stdin = child.stdin.take();
        Self {
            child,
            stdin,
            stdout,
            stderr,
        }
    }

    fn send(&mut self, line: &str) {
        let stdin = self.stdin.as_mut().unwrap();
        stdin.write_all(line.as_bytes()).unwrap();
        stdin.flush().unwrap();
    }

    fn dump(&self) -> String {
        format!(
            "stdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&self.stdout.lock().unwrap()),
            String::from_utf8_lossy(&self.stderr.lock().unwrap())
        )
    }

    /// Wait (bounded) until `needle` shows up `n` times on stdout (or stderr).
    fn wait_for(&self, stderr: bool, needle: &str, n: usize) {
        let deadline = Instant::now() + IO_TIMEOUT;
        loop {
            let buf = if stderr { &self.stderr } else { &self.stdout };
            if count(&buf.lock().unwrap(), needle) >= n {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {needle:?} x{n}\n{}",
                self.dump()
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// Close stdin (s_client sends close_notify and exits); bounded wait, then kill.
    fn finish(mut self) -> String {
        self.stdin = None;
        let deadline = Instant::now() + IO_TIMEOUT;
        while self.child.try_wait().unwrap().is_none() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        // Let the pumps take the last output.
        thread::sleep(Duration::from_millis(50));
        self.dump()
    }
}

fn openssl_keyupdate(suite: SupportedCipherSuite, name: &'static str) {
    run(async move {
        let (tcp, client) = accept_with(move |addr| {
            let mut sc = SClient::spawn(addr, name);
            sc.send("hello1\n");
            sc.wait_for(false, "hello1", 1);
            // `k`: KeyUpdate(update_not_requested). Wait until s_client took the command, so
            // the next line isn't read together with it.
            sc.send("k\n");
            sc.wait_for(true, "KEYUPDATE", 1);
            sc.send("hello2\n");
            sc.wait_for(false, "hello2", 1);
            // `K`: KeyUpdate(update_requested).
            sc.send("K\n");
            sc.wait_for(true, "KEYUPDATE", 2);
            sc.send("hello3\n");
            sc.wait_for(false, "hello3", 1);
            sc.finish()
        })
        .await;
        let mut s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        assert_eq!(s.version(), KtlsVersion::Tls13);
        let echo = async {
            let mut buf = vec![0u8; 4096];
            let mut echoed = Vec::new();
            let end = loop {
                match s.read(&mut buf).await {
                    Ok(0) => break Ok(()),
                    Ok(n) => {
                        echoed.extend_from_slice(&buf[..n]);
                        s.write_all(&buf[..n]).await.unwrap();
                    }
                    Err(e) => break Err(e),
                }
            };
            (echoed, end)
        };
        let (echoed, end) = monoio::select! {
            r = echo => r,
            _ = monoio::time::sleep(Duration::from_secs(30)) => panic!("echo loop hung"),
        };
        let out = join(client).await;
        assert_eq!(echoed, b"hello1\nhello2\nhello3\n", "{name}\n{out}");
        assert!(end.is_ok(), "{name}: echo loop ended with {end:?}\n{out}");
        assert_eq!(count(out.as_bytes(), "KEYUPDATE"), 2, "{name}\n{out}");
        assert_eq!(s.rx_key_updates(), 2, "{name}\n{out}");
        assert_eq!(s.tx_key_updates(), 1, "{name}\n{out}");
    });
}

#[test]
fn openssl_s_client_keyupdate_interop() {
    openssl_keyupdate(cs::TLS13_AES_128_GCM_SHA256, "TLS_AES_128_GCM_SHA256");
    openssl_keyupdate(cs::TLS13_AES_256_GCM_SHA384, "TLS_AES_256_GCM_SHA384");
    openssl_keyupdate(
        cs::TLS13_CHACHA20_POLY1305_SHA256,
        "TLS_CHACHA20_POLY1305_SHA256",
    );
}

// ---- review #38 comment 45: a ClientHello spanning many records still yields the SNI ----

fn sni_fragmented(suite: SupportedCipherSuite) {
    let ccfg = fragmented_client_config(suite);
    run(async move {
        let (tcp, client) = accept_with(move |addr| {
            let mut c = Client::connect(addr, ccfg);
            c.handshake().unwrap();
        })
        .await;
        let s = tcp.into_ktls(Arc::new(server_config(suite))).await.unwrap();
        assert_eq!(s.handshake_info().server_name.as_deref(), Some(DOMAIN));
        join(client).await;
    });
}

#[test]
fn sni_survives_fragmented_client_hello_tls12() {
    sni_fragmented(cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256);
}

#[test]
fn sni_survives_fragmented_client_hello_tls13() {
    sni_fragmented(cs::TLS13_AES_128_GCM_SHA256);
}
