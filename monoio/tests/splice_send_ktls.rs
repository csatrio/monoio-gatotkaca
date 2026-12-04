//! `net::splice_send` into a `KtlsStream` (features `splice` + `ktls`): the kernel encrypts the
//! spliced file range straight from the page cache, and a buffered rustls client on a std thread
//! must decrypt exactly the file bytes. TLS 1.2 and 1.3 with every kTLS cipher, a KeyUpdate in
//! the middle of a splice (TLS 1.3), the record limit closing the write side (TLS 1.2), and
//! writes refused while a splice is in flight.
//!
//! Miri does not apply to these tests: they run real io_uring, splice(2) and kTLS syscalls.
#![cfg(all(feature = "splice", feature = "ktls"))]

mod tls_common;

use std::{
    future::Future,
    io::{self, Read, Write},
    net::SocketAddr,
    sync::Arc,
    task::Poll,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use monoio::{
    fs::File,
    net::{
        ktls::{Direction, KtlsStream, KtlsVersion},
        splice_send::{splice_file_to, PipePool, SpliceFileTo},
        TcpListener, TcpStream,
    },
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
use tempfile::NamedTempFile;
use tls_common::{DOMAIN, ROOT_CA, SERVER_CERT, SERVER_KEY_PKCS1};

const IO_TIMEOUT: Duration = Duration::from_secs(30);
const HANG_GUARD: Duration = Duration::from_secs(30);
/// Seed of the offsets and the file contents; printed by every test.
const SEED: u64 = 0x6b74_6c73_5911_ce00;
/// Largest TLS record payload.
const RECORD: u64 = 16_384;

// ---- configs (as in tests/ktls.rs) ----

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
    Arc::new(cfg)
}

fn client_config(suite: SupportedCipherSuite) -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(ROOT_CA).unwrap())
        .unwrap();
    let cfg = ClientConfig::builder_with_provider(provider(suite))
        .with_protocol_versions(&[suite.version()])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(cfg)
}

// ---- the rustls peer ----

struct Client {
    conn: ClientConnection,
    sock: std::net::TcpStream,
}

impl Client {
    fn connect(addr: SocketAddr, cfg: Arc<ClientConfig>) -> Self {
        let conn = ClientConnection::new(cfg, ServerName::try_from(DOMAIN).unwrap()).unwrap();
        let sock = std::net::TcpStream::connect(addr).unwrap();
        sock.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
        sock.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
        Self { conn, sock }
    }

    /// Handshake, then a few bytes the server reads: both sides are past the handshake.
    fn start(&mut self) {
        while self.conn.is_handshaking() {
            self.conn.complete_io(&mut self.sock).unwrap();
        }
        self.conn.writer().write_all(b"hello").unwrap();
        self.flush().unwrap();
    }

    fn flush(&mut self) -> io::Result<()> {
        while self.conn.wants_write() {
            self.conn.write_tls(&mut self.sock)?;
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
            if self.conn.read_tls(&mut self.sock)? == 0 {
                // TCP EOF: rustls reports it (UnexpectedEof without a close_notify).
                return self.conn.reader().read(buf);
            }
            if let Err(e) = self.conn.process_new_packets() {
                let _ = self.flush();
                return Err(io::Error::new(io::ErrorKind::InvalidData, e));
            }
            // rustls answers nothing here (no KeyUpdate request is sent), but flush anyway.
            self.flush()?;
        }
    }

    /// Everything until the server's close_notify; panics on any other end.
    fn read_to_close(&mut self) -> Vec<u8> {
        let mut got = Vec::new();
        let mut buf = vec![0u8; 64 << 10];
        loop {
            match self.read_some(&mut buf) {
                Ok(0) => return got,
                Ok(n) => got.extend_from_slice(&buf[..n]),
                Err(e) => panic!("client: {e} after {} bytes", got.len()),
            }
        }
    }
}

// ---- helpers ----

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
    let deadline = Instant::now() + Duration::from_secs(40);
    while !handle.is_finished() {
        assert!(Instant::now() < deadline, "client thread hung");
        monoio::time::sleep(Duration::from_millis(2)).await;
    }
    match handle.join() {
        Ok(v) => v,
        Err(p) => std::panic::resume_unwind(p),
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

/// A seeded offset with `offset + len <= file_len`, never 512-aligned.
fn unaligned_offset(seed: u64, file_len: u64, len: u64) -> u64 {
    let room = file_len - len;
    let mut off = xorshift(seed, 8)
        .iter()
        .fold(0u64, |a, &b| a << 8 | u64::from(b))
        % room;
    if off.is_multiple_of(512) {
        off += 1;
    }
    assert!(off + len <= file_len);
    off
}

fn source(data: &[u8]) -> NamedTempFile {
    let f = NamedTempFile::new().unwrap();
    std::fs::write(f.path(), data).unwrap();
    f
}

fn assert_bytes(got: &[u8], want: &[u8], what: &str) {
    if got != want {
        let first = got
            .iter()
            .zip(want)
            .position(|(a, b)| a != b)
            .unwrap_or(got.len().min(want.len()));
        panic!(
            "{what}: {} bytes received, {} expected, first difference at {first}",
            got.len(),
            want.len()
        );
    }
}

/// Accept a rustls client that runs `client` after its handshake, and hand the server the kTLS
/// stream (past the client's "hello").
async fn ktls_pair<T, C>(suite: SupportedCipherSuite, client: C) -> (KtlsStream, JoinHandle<T>)
where
    T: Send + 'static,
    C: FnOnce(&mut Client) -> T + Send + 'static,
{
    let ccfg = client_config(suite);
    let (tcp, handle) = accept_with(move |addr| {
        let mut c = Client::connect(addr, ccfg);
        c.start();
        client(&mut c)
    })
    .await;
    let mut s = tcp.into_ktls(server_config(suite)).await.unwrap();
    let mut b = [0u8; 5];
    let mut at = 0;
    while at < b.len() {
        let n = s.read(&mut b[at..]).await.unwrap();
        assert!(n > 0, "EOF before the client's hello");
        at += n;
    }
    assert_eq!(&b, b"hello");
    // The record layer is in the kernel.
    s.kernel_crypto(Direction::Tx).unwrap();
    (s, handle)
}

// ---- 1. every version and cipher ----

/// More than 1 MiB of a file at an unaligned offset, spliced into the kTLS stream: the client
/// decrypts exactly those bytes, then a clean close; at least one record per 16 KiB was counted.
fn splice_matrix(suite: SupportedCipherSuite, version: KtlsVersion) {
    const FILE_LEN: usize = (2 << 20) + 333;
    let seed = SEED ^ u64::from(u16::from(suite.suite()));
    let data = xorshift(seed, FILE_LEN);
    let tmp = source(&data);
    let len = (1u64 << 20) + 12_345;
    let off = unaligned_offset(seed ^ 1, FILE_LEN as u64, len);
    println!("{:?}: seed {seed:#x} offset {off} len {len}", suite.suite());
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let (mut s, client) = ktls_pair(suite, |c| c.read_to_close()).await;
        assert_eq!(s.version(), version);
        let records = s.tx_records();
        monoio::time::timeout(HANG_GUARD, splice_file_to(&file, off, len, &mut s))
            .await
            .expect("transfer hung")
            .unwrap();
        let counted = s.tx_records() - records;
        assert!(
            counted >= len.div_ceil(RECORD),
            "{counted} records counted for {len} bytes"
        );
        assert_eq!(s.tx_key_updates(), 0);
        assert_eq!(PipePool::idle(), 1, "the drained pipe went back");
        s.shutdown().await.unwrap();
        let got = join(client).await;
        drop(s);
        assert_bytes(
            &got,
            &data[off as usize..(off + len) as usize],
            "kTLS splice",
        );
    });
}

#[test]
fn tls12_aes128gcm() {
    splice_matrix(
        cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
        KtlsVersion::Tls12,
    );
}

#[test]
fn tls12_aes256gcm() {
    splice_matrix(
        cs::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        KtlsVersion::Tls12,
    );
}

#[test]
fn tls12_chacha20poly1305() {
    splice_matrix(
        cs::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
        KtlsVersion::Tls12,
    );
}

#[test]
fn tls13_aes128gcm() {
    splice_matrix(cs::TLS13_AES_128_GCM_SHA256, KtlsVersion::Tls13);
}

#[test]
fn tls13_aes256gcm() {
    splice_matrix(cs::TLS13_AES_256_GCM_SHA384, KtlsVersion::Tls13);
}

#[test]
fn tls13_chacha20poly1305() {
    splice_matrix(cs::TLS13_CHACHA20_POLY1305_SHA256, KtlsVersion::Tls13);
}

// ---- 2. record limit: KeyUpdate (TLS 1.3) ----

/// A record limit of 8: KeyUpdates go out between the drains of one splice transfer; rustls
/// follows them and decrypts exactly the file bytes.
fn tls13_keyupdate(suite: SupportedCipherSuite) {
    const FILE_LEN: usize = (4 << 20) + 1;
    const LIMIT: u64 = 8;
    let seed = SEED ^ 0x1300 ^ u64::from(u16::from(suite.suite()));
    let data = xorshift(seed, FILE_LEN);
    let tmp = source(&data);
    let len = (3u64 << 20) + 17;
    let off = unaligned_offset(seed ^ 1, FILE_LEN as u64, len);
    println!(
        "keyupdate {:?}: seed {seed:#x} offset {off} len {len}",
        suite.suite()
    );
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let (mut s, client) = ktls_pair(suite, |c| c.read_to_close()).await;
        s.set_tx_record_limit(LIMIT);
        monoio::time::timeout(HANG_GUARD, splice_file_to(&file, off, len, &mut s))
            .await
            .expect("transfer hung")
            .unwrap();
        // One epoch holds at most LIMIT - 1 records before its last drain plus the records of
        // that drain (<= 1 MiB, 64 records): >= ceil(len / 16 KiB) records need >= 2 updates.
        let updates = s.tx_key_updates();
        println!("keyupdate {:?}: {updates} KeyUpdates", suite.suite());
        assert!(updates >= 2, "{updates} KeyUpdates");
        assert_eq!(s.rx_key_updates(), 0);
        assert_eq!(PipePool::idle(), 1);
        s.shutdown().await.unwrap();
        let got = join(client).await;
        drop(s);
        assert_bytes(&got, &data[off as usize..(off + len) as usize], "KeyUpdate");
    });
}

#[test]
fn tls13_keyupdate_during_splice() {
    tls13_keyupdate(cs::TLS13_AES_128_GCM_SHA256);
    tls13_keyupdate(cs::TLS13_CHACHA20_POLY1305_SHA256);
}

// ---- 3. record limit: close (TLS 1.2) ----

/// TLS 1.2 has no KeyUpdate: at the record limit the stream sends close_notify and the transfer
/// fails with `BrokenPipe`. The client gets exactly the bytes sent, then a clean close; the pipe
/// is not pooled.
fn tls12_limit(suite: SupportedCipherSuite) {
    const FILE_LEN: usize = (4 << 20) + 1;
    let seed = SEED ^ 0x1200 ^ u64::from(u16::from(suite.suite()));
    let data = xorshift(seed, FILE_LEN);
    let tmp = source(&data);
    let len = (3u64 << 20) + 17;
    let off = unaligned_offset(seed ^ 1, FILE_LEN as u64, len);
    println!(
        "tls12 limit {:?}: seed {seed:#x} offset {off} len {len}",
        suite.suite()
    );
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let (mut s, client) = ktls_pair(suite, |c| c.read_to_close()).await;
        let limit = s.tx_records() + 3;
        s.set_tx_record_limit(limit);
        let mut t = SpliceFileTo::new(&file, off, len);
        let res = monoio::time::timeout(
            HANG_GUARD,
            std::future::poll_fn(|cx| t.poll_send(cx, &mut s)),
        )
        .await
        .expect("transfer hung");
        let err = res.expect_err("the record limit closes the write side");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe, "{err}");
        let sent = t.sent();
        assert!(sent > 0 && sent < len, "{t:?}");
        assert!(s.tx_records() >= limit);
        assert_eq!(s.tx_key_updates(), 0);
        assert_eq!(PipePool::idle(), 0, "a failed transfer pooled its pipe");
        assert!(matches!(
            std::future::poll_fn(|cx| Poll::Ready(t.poll_send(cx, &mut s))).await,
            Poll::Ready(Err(_))
        ));
        // Writes stay closed.
        let e = s.write(b"late").await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::BrokenPipe, "{e}");
        let got = join(client).await;
        drop(s);
        assert_eq!(got.len() as u64, sent, "the client got other than sent()");
        assert_bytes(
            &got,
            &data[off as usize..off as usize + got.len()],
            "before close_notify",
        );
    });
}

#[test]
fn tls12_record_limit_closes_during_splice() {
    tls12_limit(cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256);
    tls12_limit(cs::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256);
}

// ---- 4. no other write while a splice is in flight ----

/// A drain in flight, blocked on a client that reads nothing yet: a write, a record or a
/// shutdown of the stream now fails with `ResourceBusy` instead of putting a record between the
/// spliced bytes. After the transfer the stream writes again, and the client gets exactly the
/// file bytes, then the later write.
#[test]
fn write_during_splice_is_refused() {
    const FILE_LEN: usize = (2 << 20) + 99;
    let suite = cs::TLS13_AES_128_GCM_SHA256;
    let seed = SEED ^ 0xb5;
    let data = xorshift(seed, FILE_LEN);
    let tmp = source(&data);
    let len = (1u64 << 20) + 5;
    let off = unaligned_offset(seed ^ 1, FILE_LEN as u64, len);
    println!("busy: seed {seed:#x} offset {off} len {len}");
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let (go, gate) = std::sync::mpsc::channel::<()>();
        let (mut s, client) = ktls_pair(suite, move |c| {
            gate.recv_timeout(IO_TIMEOUT)
                .expect("client: the gate never opened");
            c.read_to_close()
        })
        .await;
        let sndbuf: monoio::uring::libc::c_int = 8 << 10;
        // SAFETY: an int option on the stream's open socket fd; `sndbuf` outlives the call and
        // the length is its size.
        let rc = unsafe {
            monoio::uring::libc::setsockopt(
                std::os::fd::AsRawFd::as_raw_fd(&s),
                monoio::uring::libc::SOL_SOCKET,
                monoio::uring::libc::SO_SNDBUF,
                (&sndbuf as *const monoio::uring::libc::c_int).cast(),
                std::mem::size_of_val(&sndbuf) as monoio::uring::libc::socklen_t,
            )
        };
        assert_eq!(rc, 0, "{}", io::Error::last_os_error());

        let mut t = SpliceFileTo::new(&file, off, len);
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            let r = std::future::poll_fn(|cx| Poll::Ready(t.poll_send(cx, &mut s))).await;
            assert!(r.is_pending(), "ended with the client not reading: {r:?}");
            if format!("{t:?}").contains("\"draining\"") {
                break;
            }
            assert!(Instant::now() < deadline, "no drain started: {t:?}");
            monoio::time::sleep(Duration::from_millis(1)).await;
        }
        // The blocking socket keeps the drain in the kernel: still in flight after a while.
        monoio::time::sleep(Duration::from_millis(50)).await;
        assert!(format!("{t:?}").contains("\"draining\""), "{t:?}");

        let busy = |e: io::Error, what: &str| {
            assert_eq!(e.kind(), io::ErrorKind::ResourceBusy, "{what}: {e}");
        };
        busy(s.write(b"interloper").await.unwrap_err(), "write");
        busy(
            s.write_vectored(&[io::IoSlice::new(b"a"), io::IoSlice::new(b"b")])
                .await
                .unwrap_err(),
            "write_vectored",
        );
        busy(s.shutdown().await.unwrap_err(), "shutdown");

        go.send(()).unwrap();
        monoio::time::timeout(
            HANG_GUARD,
            std::future::poll_fn(|cx| t.poll_send(cx, &mut s)),
        )
        .await
        .expect("transfer hung")
        .unwrap();
        assert_eq!(PipePool::idle(), 1);
        s.write_all(b"tail").await.unwrap();
        s.shutdown().await.unwrap();
        let got = join(client).await;
        drop(s);
        let mut want = data[off as usize..(off + len) as usize].to_vec();
        want.extend_from_slice(b"tail");
        assert_bytes(&got, &want, "busy");
    });
}
