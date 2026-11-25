//! `tokio::gk::splice` into a `tokio::gk::ktls::KtlsStream`: the kernel encrypts a file range
//! straight from the page cache. A tokio `TcpStream` goes through `into_ktls`, writes a header
//! with tokio's `AsyncWriteExt`, splices more than 1 MiB of a file at an unaligned offset (several
//! pipe loads, many records), then closes with close_notify; a rustls client on a blocking std
//! socket decrypts exactly header || range, then a clean end of stream. TLS 1.3 (AES-128-GCM,
//! ChaCha20-Poly1305) and TLS 1.2 (AES-256-GCM).
//!
//! Needs the kernel's `tls` module. Miri does not apply: these are real io_uring / splice / kTLS
//! syscalls.
#![warn(rust_2018_idioms)]
#![cfg(all(
    target_os = "linux",
    feature = "net",
    feature = "fs",
    feature = "macros",
    feature = "io-util",
    feature = "rt",
    feature = "time",
    feature = "gk-ktls"
))]

use std::future::Future;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{CipherSuite, ClientConfig, ServerConfig, SupportedProtocolVersion};
use tokio::fs::File;
use tokio::gk::ktls::{self, KtlsCipher, KtlsStream, KtlsVersion};
use tokio::gk::splice::{splice_file_to, PipePool};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const CERT: &[u8] = include_bytes!("../../monoio/tests/certs/server.crt");
const KEY: &[u8] = include_bytes!("../../monoio/tests/certs/server.key");
const CA: &[u8] = include_bytes!("../../monoio/tests/certs/rootCA.crt");

const REQUEST: &[u8] = b"GET /file HTTP/1.1\r\nHost: monoio.rs\r\n\r\n";
const FILE_LEN: usize = 4 * 1024 * 1024;
/// More than 1 MiB: several pipe loads, and records split across splices.
const RANGE_LEN: usize = 2 * 1024 * 1024 + 4093;

// The `splice_file_to` future over a `KtlsStream` is `Send`.
const _: for<'a, 'b> fn(&'a File, &'b mut KtlsStream) = |file, stream| {
    fn send<T: Send>(_: &T) {}
    send(&splice_file_to(file, 0, 1, stream));
};

/// Bounds a wait that must end: a hang fails the test by name.
async fn guard<F: Future>(what: &str, f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(30), f)
        .await
        .unwrap_or_else(|_| panic!("{what}: timed out (hang)"))
}

fn pattern(len: usize, seed: u32) -> Vec<u8> {
    let mut x = seed.wrapping_mul(2_654_435_761) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x as u8
        })
        .collect()
}

/// A file with known content under the temp dir, removed on drop.
struct TestFile {
    path: PathBuf,
    data: Vec<u8>,
}

impl TestFile {
    fn new(name: &str, seed: u32) -> TestFile {
        let path =
            std::env::temp_dir().join(format!("gk_splice_ktls_{}_{name}", std::process::id()));
        let data = pattern(FILE_LEN, seed);
        std::fs::write(&path, &data).unwrap();
        TestFile { path, data }
    }
}

impl Drop for TestFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn server_config() -> Arc<ServerConfig> {
    let chain = CertificateDer::pem_slice_iter(CERT)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(KEY).unwrap();
    let mut cfg =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .unwrap();
    cfg.enable_secret_extraction = true;
    cfg.require_ems = true;
    Arc::new(cfg)
}

fn client_config(
    version: &'static SupportedProtocolVersion,
    suite: CipherSuite,
) -> Arc<ClientConfig> {
    let mut provider = rustls::crypto::ring::default_provider();
    provider.cipher_suites.retain(|s| s.suite() == suite);
    assert_eq!(provider.cipher_suites.len(), 1, "{suite:?}");
    let mut roots = rustls::RootCertStore::empty();
    for ca in CertificateDer::pem_slice_iter(CA) {
        roots.add(ca.unwrap()).unwrap();
    }
    Arc::new(
        ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[version])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

/// The rustls client: sends the request, then returns everything it decrypts up to the server's
/// close_notify (a clean end of stream; a cut connection fails the `read_to_end`).
fn tls_client(addr: SocketAddr, cfg: Arc<ClientConfig>) -> JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let sock = std::net::TcpStream::connect(addr).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let name = ServerName::try_from("monoio.rs").unwrap();
        let conn = rustls::ClientConnection::new(cfg, name).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, sock);
        tls.write_all(REQUEST).unwrap();
        tls.flush().unwrap();
        let mut got = Vec::new();
        tls.read_to_end(&mut got).unwrap();
        got
    })
}

/// Serves one connection over kTLS with `want` negotiated: reads the request, writes a header,
/// splices `RANGE_LEN` bytes of the file at an unaligned offset, closes with close_notify. The
/// client must decrypt exactly header || range; the completed transfer pools its pipe.
async fn splice_case(
    version: &'static SupportedProtocolVersion,
    suite: CipherSuite,
    want: (KtlsVersion, KtlsCipher),
    seed: u32,
) {
    let support = ktls::probe();
    assert!(
        support.supports(want.0, want.1),
        "kTLS {want:?} unavailable: {:?}",
        support.unavailable_reason()
    );
    PipePool::clear();
    let f = TestFile::new(&format!("{:?}", want.1), seed);
    let file = File::open(&f.path).await.unwrap();
    // Odd, so never page-aligned.
    let offset = (seed as usize * 40_503 % (FILE_LEN - RANGE_LEN)) | 1;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = tls_client(
        listener.local_addr().unwrap(),
        client_config(version, suite),
    );
    let (tcp, _) = guard("accept", listener.accept()).await.unwrap();
    let mut stream = match guard("into_ktls", ktls::into_ktls(tcp, server_config())).await {
        Ok(s) => s,
        Err((e, back)) => panic!("into_ktls: {e} (fallback: {})", back.is_some()),
    };
    let info = stream.handshake_info();
    assert_eq!((info.version, info.cipher), want);
    assert_eq!(info.suite.suite(), suite);

    let mut req = vec![0u8; REQUEST.len()];
    guard("request", AsyncReadExt::read_exact(&mut stream, &mut req))
        .await
        .unwrap();
    assert_eq!(req, REQUEST);

    let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {RANGE_LEN}\r\n\r\n");
    guard(
        "header",
        AsyncWriteExt::write_all(&mut stream, head.as_bytes()),
    )
    .await
    .unwrap();
    guard("flush", AsyncWriteExt::flush(&mut stream))
        .await
        .unwrap();
    guard(
        "splice into kTLS",
        splice_file_to(&file, offset as u64, RANGE_LEN as u64, &mut stream),
    )
    .await
    .unwrap();
    assert_eq!(
        PipePool::idle(),
        1,
        "the completed transfer returns its pipe"
    );
    guard("close_notify", AsyncWriteExt::shutdown(&mut stream))
        .await
        .unwrap();
    drop(stream);

    let got = guard("client", tokio::task::spawn_blocking(move || client.join()))
        .await
        .unwrap()
        .expect("client thread panicked");
    let want_bytes = [head.as_bytes(), &f.data[offset..offset + RANGE_LEN]].concat();
    if got != want_bytes {
        let first = got.iter().zip(&want_bytes).position(|(a, b)| a != b);
        panic!(
            "client decrypted {} bytes, want {}; first difference at {first:?}",
            got.len(),
            want_bytes.len()
        );
    }
}

#[tokio::test]
async fn tls13_aes128_splice() {
    splice_case(
        &rustls::version::TLS13,
        CipherSuite::TLS13_AES_128_GCM_SHA256,
        (KtlsVersion::Tls13, KtlsCipher::Aes128Gcm),
        1,
    )
    .await;
}

#[tokio::test]
async fn tls13_chacha20_splice() {
    splice_case(
        &rustls::version::TLS13,
        CipherSuite::TLS13_CHACHA20_POLY1305_SHA256,
        (KtlsVersion::Tls13, KtlsCipher::Chacha20Poly1305),
        2,
    )
    .await;
}

#[tokio::test]
async fn tls12_aes256_splice() {
    splice_case(
        &rustls::version::TLS12,
        CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        (KtlsVersion::Tls12, KtlsCipher::Aes256Gcm),
        3,
    )
    .await;
}
