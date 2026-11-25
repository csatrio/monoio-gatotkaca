//! `tokio::gk::ktls`: a tokio `TcpStream` turned into a kTLS stream, driven through tokio's
//! `AsyncReadExt`/`AsyncWriteExt`, against a rustls client on a blocking std socket.
//!
//! - TLS 1.3 and TLS 1.2: request, vectored response, 256 KiB echo (bit-exact), close_notify both
//!   ways;
//! - fallback: a config kTLS refuses gives the untouched tokio stream back, which still carries
//!   plain TCP;
//! - `IORING_OP_SEND_ZC` on a kTLS socket is refused with `EOPNOTSUPP` and sends nothing.
//!
//! The tests run on monoio io_uring runtimes (the shim has no tokio runtime yet, SH-RT) and need
//! the kernel's `tls` module.
#![warn(rust_2018_idioms)]
#![cfg(all(
    target_os = "linux",
    feature = "net",
    feature = "macros",
    feature = "io-util",
    feature = "rt",
    feature = "gk-ktls"
))]

use std::future::Future;
use std::io::{IoSlice, Read, Write};
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{CipherSuite, ClientConfig, ServerConfig, SupportedProtocolVersion};
use tokio::gk::ktls::{self, KtlsCipher, KtlsStream, KtlsVersion};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

const CERT: &[u8] = include_bytes!("../../monoio/tests/certs/server.crt");
const KEY: &[u8] = include_bytes!("../../monoio/tests/certs/server.key");
const CA: &[u8] = include_bytes!("../../monoio/tests/certs/rootCA.crt");

const REQUEST: &[u8] = b"GET /hello HTTP/1.1\r\nHost: monoio.rs\r\n\r\n";
const BODY_LEN: usize = 64 * 1024;
const ECHO_LEN: usize = 256 * 1024;
const ECHO_CHUNK: usize = 16 * 1024;

// The kTLS stream moves between threads like a tokio `TcpStream`.
const _: fn() = || {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<KtlsStream>();
};

/// Runs `f` on a fresh monoio io_uring runtime (timer enabled), bounded by 20 s.
fn run<F: Future>(f: F) -> F::Output {
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
        .block_on(async {
            monoio::time::timeout(Duration::from_secs(20), f)
                .await
                .expect("test timed out")
        })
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

fn server_config(secret_extraction: bool) -> Arc<ServerConfig> {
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
    cfg.enable_secret_extraction = secret_extraction;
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

/// The rustls client: request, response check, chunked echo, close_notify, clean EOF.
fn tls_client(addr: SocketAddr, cfg: Arc<ClientConfig>) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let sock = std::net::TcpStream::connect(addr).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let name = ServerName::try_from("monoio.rs").unwrap();
        let conn = rustls::ClientConnection::new(cfg, name).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, sock);

        tls.write_all(REQUEST).unwrap();
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {BODY_LEN}\r\n\r\n");
        let mut response = vec![0u8; head.len() + BODY_LEN];
        tls.read_exact(&mut response).unwrap();
        assert_eq!(&response[..head.len()], head.as_bytes());
        assert!(
            response[head.len()..] == pattern(BODY_LEN, 1)[..],
            "body differs"
        );

        let data = pattern(ECHO_LEN, 2);
        let mut back = vec![0u8; ECHO_CHUNK];
        for chunk in data.chunks(ECHO_CHUNK) {
            tls.write_all(chunk).unwrap();
            tls.read_exact(&mut back[..chunk.len()]).unwrap();
            assert!(back[..chunk.len()] == *chunk, "echo differs");
        }

        tls.conn.send_close_notify();
        tls.flush().unwrap();
        // The server answers with its own close_notify: a clean end of stream, not an
        // `UnexpectedEof`.
        let mut rest = Vec::new();
        tls.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "{} unexpected bytes", rest.len());
    })
}

/// Generic, so that the calls resolve to tokio's `AsyncReadExt`/`AsyncWriteExt` (the trait impls
/// under test) rather than `KtlsStream`'s inherent methods of the same names.
async fn serve<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S) {
    let mut req = Vec::new();
    let mut buf = vec![0u8; 4096];
    while !req.ends_with(b"\r\n\r\n") {
        let n = stream.read(&mut buf).await.unwrap();
        assert_ne!(n, 0, "EOF in the request");
        req.extend_from_slice(&buf[..n]);
    }
    assert_eq!(req, REQUEST);

    assert!(stream.is_write_vectored());
    let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {BODY_LEN}\r\n\r\n");
    let body = pattern(BODY_LEN, 1);
    let mut bufs = [IoSlice::new(head.as_bytes()), IoSlice::new(&body)];
    let mut bufs = &mut bufs[..];
    let mut first = true;
    while !bufs.is_empty() {
        let n = stream.write_vectored(bufs).await.unwrap();
        assert_ne!(n, 0);
        if first {
            // One `sendmsg` over both slices: more than the head went out.
            assert!(n > head.len(), "first vectored write took only {n} bytes");
            first = false;
        }
        IoSlice::advance_slices(&mut bufs, n);
    }

    let mut echoed = 0;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = stream.read(&mut buf).await.unwrap();
        if n == 0 {
            break;
        }
        stream.write_all(&buf[..n]).await.unwrap();
        echoed += n;
    }
    assert_eq!(echoed, ECHO_LEN);
    stream.flush().await.unwrap();
    stream.shutdown().await.unwrap();
}

fn echo_case(
    version: &'static SupportedProtocolVersion,
    suite: CipherSuite,
    want: (KtlsVersion, KtlsCipher),
) {
    let support = ktls::probe();
    assert!(
        support.supports(want.0, want.1),
        "kTLS {want:?} unavailable: {:?}",
        support.unavailable_reason()
    );
    let client = run(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = tls_client(
            listener.local_addr().unwrap(),
            client_config(version, suite),
        );
        let (tcp, _) = listener.accept().await.unwrap();
        let mut stream = match ktls::into_ktls(tcp, server_config(true)).await {
            Ok(s) => s,
            Err((e, back)) => panic!("into_ktls: {e} (fallback: {})", back.is_some()),
        };
        let info = stream.handshake_info();
        assert_eq!((info.version, info.cipher), want);
        assert_eq!(info.suite.suite(), suite);
        serve(&mut stream).await;
        client
    });
    client.join().unwrap();
}

#[test]
fn tls13_chacha20_echo() {
    echo_case(
        &rustls::version::TLS13,
        CipherSuite::TLS13_CHACHA20_POLY1305_SHA256,
        (KtlsVersion::Tls13, KtlsCipher::Chacha20Poly1305),
    );
}

#[test]
fn tls12_aes256_echo() {
    echo_case(
        &rustls::version::TLS12,
        CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        (KtlsVersion::Tls12, KtlsCipher::Aes256Gcm),
    );
}

#[test]
fn fallback_returns_tokio_stream() {
    let client = run(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = std::thread::spawn(move || {
            let mut sock = std::net::TcpStream::connect(addr).unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(15)))
                .unwrap();
            let data = pattern(32 * 1024, 3);
            sock.write_all(&data).unwrap();
            sock.shutdown(std::net::Shutdown::Write).unwrap();
            let mut back = Vec::new();
            sock.read_to_end(&mut back).unwrap();
            assert!(back == data, "plain echo differs");
        });
        let (tcp, _) = listener.accept().await.unwrap();
        // `enable_secret_extraction = false`: refused before the handshake, socket untouched.
        let (e, back) = match ktls::into_ktls(tcp, server_config(false)).await {
            Ok(_) => panic!("into_ktls accepted a config without secret extraction"),
            Err(err) => err,
        };
        assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput, "{e}");
        let mut tcp = back.expect("the stream comes back on a config refusal");

        let mut buf = vec![0u8; 8192];
        loop {
            let n = tcp.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            tcp.write_all(&buf[..n]).await.unwrap();
        }
        tcp.shutdown().await.unwrap();
        client
    });
    client.join().unwrap();
}

/// The bytes the server sends over the kTLS record layer after the zero-copy attempt.
const TRAILER: &[u8] = b"trailer after SEND_ZC\n";
const ZC_LEN: usize = 64 * 1024;

/// A zero-copy send (`IORING_OP_SEND_ZC`, the engine's `write_bytes_zc`) on a kTLS socket fails
/// at once with `EOPNOTSUPP` and puts nothing on the wire; the stream still works afterwards.
///
/// Why: installing any TCP ULP clears `SOCK_SUPPORT_ZC` on the socket (`__tcp_set_ulp`,
/// net/ipv4/tcp_ulp.c, Linux 7.0 line 140), and the io_uring issue handler refuses a socket
/// without it (`io_send_zc`, io_uring/net.c, Linux 7.0 line 1472:
/// `if (!test_bit(SOCK_SUPPORT_ZC, &sock->flags)) return -EOPNOTSUPP;`). The refused request
/// still posts its notification CQE (the op had a notification attached at prep), which reports
/// `IORING_NOTIF_USAGE_ZC_COPIED` since no skb used the buffer (io_uring/notif.c).
///
/// If a kernel ever accepts it, this test fails and says whether the peer got the bytes.
#[test]
fn send_zc_on_ktls_socket_is_refused() {
    let support = ktls::probe();
    assert!(
        support.supports(KtlsVersion::Tls13, KtlsCipher::Aes128Gcm),
        "kTLS TLS 1.3 AES-128-GCM unavailable: {:?}",
        support.unavailable_reason()
    );
    let (res, usage, client) = run(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cfg = client_config(
            &rustls::version::TLS13,
            CipherSuite::TLS13_AES_128_GCM_SHA256,
        );
        // Sends the request, then reads everything up to the server's close_notify.
        let client = std::thread::spawn(move || -> Result<Vec<u8>, String> {
            let sock = std::net::TcpStream::connect(addr).unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(15)))
                .unwrap();
            let name = ServerName::try_from("monoio.rs").unwrap();
            let conn = rustls::ClientConnection::new(cfg, name).unwrap();
            let mut tls = rustls::StreamOwned::new(conn, sock);
            tls.write_all(REQUEST).map_err(|e| format!("write: {e}"))?;
            let mut got = Vec::new();
            tls.read_to_end(&mut got)
                .map_err(|e| format!("read after {} bytes: {e}", got.len()))?;
            Ok(got)
        });
        let (tcp, _) = listener.accept().await.unwrap();
        let mut stream = match ktls::into_ktls(tcp, server_config(true)).await {
            Ok(s) => s,
            Err((e, back)) => panic!("into_ktls: {e} (fallback: {})", back.is_some()),
        };
        assert_eq!(
            (
                stream.handshake_info().version,
                stream.handshake_info().cipher
            ),
            (KtlsVersion::Tls13, KtlsCipher::Aes128Gcm)
        );
        let mut req = vec![0u8; REQUEST.len()];
        AsyncReadExt::read_exact(&mut stream, &mut req)
            .await
            .unwrap();
        assert_eq!(req, REQUEST);

        // A second engine stream on a dup of the kTLS socket: same socket, so the TLS ULP and
        // the cleared `SOCK_SUPPORT_ZC` apply to it.
        // SAFETY: `stream` owns this open fd and outlives the borrow (the dup is made at once).
        let dup = unsafe { BorrowedFd::borrow_raw(stream.as_raw_fd()) }
            .try_clone_to_owned()
            .unwrap();
        let raw = monoio::net::TcpStream::from_std(std::net::TcpStream::from(dup)).unwrap();
        let before = monoio::zero_copy_usage();
        let res = raw
            .write_bytes_zc(bytes::Bytes::from(pattern(ZC_LEN, 4)))
            .await;
        // Wait for the notification CQE of the send (if the kernel posts one).
        let mut after = monoio::zero_copy_usage();
        for _ in 0..500 {
            if after.notifications > before.notifications {
                break;
            }
            monoio::time::sleep(Duration::from_millis(2)).await;
            after = monoio::zero_copy_usage();
        }
        drop(raw);
        let usage = (
            after.notifications - before.notifications,
            after.copied - before.copied,
        );

        // The kTLS stream itself still carries records.
        AsyncWriteExt::write_all(&mut stream, TRAILER)
            .await
            .unwrap();
        AsyncWriteExt::flush(&mut stream).await.unwrap();
        AsyncWriteExt::shutdown(&mut stream).await.unwrap();
        (res, usage, client)
    });
    let got = client.join().unwrap();
    match res {
        Err(e) => {
            assert_eq!(
                e.raw_os_error(),
                Some(libc::EOPNOTSUPP),
                "SEND_ZC on kTLS failed with another error: {e}"
            );
            // The refused op still posts its notification, reported as copied (no skb used the
            // buffer). This binary has no other zero-copy sends, so the counts are exact.
            assert_eq!(usage, (1, 1), "(notifications, copied) of the refused send");
            let got = got.expect("the peer's TLS session survives the refused send");
            assert!(
                got == TRAILER,
                "the peer got {} bytes, not only the trailer",
                got.len()
            );
        }
        Ok(n) => {
            let peer = match got {
                Ok(got) => {
                    let mut want = pattern(ZC_LEN, 4)[..n].to_vec();
                    want.extend_from_slice(TRAILER);
                    format!(
                        "peer got {} bytes, exact zc payload + trailer: {}",
                        got.len(),
                        got == want
                    )
                }
                Err(e) => format!("peer TLS error: {e}"),
            };
            panic!(
                "the kernel accepted SEND_ZC on a kTLS socket: {n} of {ZC_LEN} bytes sent, \
                 (notifications, copied) = {usage:?}; {peer}"
            );
        }
    }
}
