//! Cancel safety of the rustls stream (R7): a TLS read or write dropped mid-operation (here by
//! `time::timeout`) leaves the staging buffer with the cancelled io_uring op. Using the stream
//! again must return an `io::Error`, never panic or touch a missing buffer.
#![cfg(feature = "tls-rustls")]

mod tls_common;

use std::{io, sync::Arc, time::Duration};

use monoio::{
    io::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentExt},
    net::TcpStream,
    time::{sleep, timeout},
    tls::rustls::{ClientTlsStream, TlsAcceptor, TlsConnector},
};
use rustls::{
    pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName},
    ClientConfig, RootCertStore, ServerConfig,
};
use tls_common::*;

fn acceptor() -> TlsAcceptor {
    let chain = CertificateDer::pem_slice_iter(SERVER_CERT)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(SERVER_KEY_PKCS1).unwrap();
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

async fn connect(addr: std::net::SocketAddr) -> ClientTlsStream<TcpStream> {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(ROOT_CA).unwrap())
        .unwrap();
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let tcp = TcpStream::connect(addr).await.unwrap();
    TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from(DOMAIN).unwrap(), tcp)
        .await
        .unwrap()
}

/// A server that finishes the handshake, waits `delay`, then echoes until EOF. It sends nothing
/// before the delay, so a client read started earlier stays in flight.
fn delayed_echo_server(delay: Duration) -> std::net::SocketAddr {
    let acceptor = acceptor();
    spawn_server(move |stream| {
        let acceptor = acceptor.clone();
        async move {
            if let Ok(mut tls) = acceptor.accept(stream).await {
                sleep(delay).await;
                let (res, _) = tls.write_all(b"late").await;
                if res.is_ok() {
                    let _ = echo(tls).await;
                }
            }
        }
    })
}

/// A server that finishes the handshake and then never reads, so the client's socket buffer
/// fills and its write stays in flight. It keeps the connection open for `hold`.
fn stalled_server(hold: Duration) -> std::net::SocketAddr {
    let acceptor = acceptor();
    spawn_server(move |stream| {
        let acceptor = acceptor.clone();
        async move {
            if let Ok(tls) = acceptor.accept(stream).await {
                sleep(hold).await;
                drop(tls);
            }
        }
    })
}

fn assert_lost(res: io::Result<usize>, what: &str) {
    let err = res.expect_err(what);
    assert_eq!(err.kind(), io::ErrorKind::Other, "{what}: {err}");
}

#[monoio::test(timer_enabled = true)]
async fn read_cancelled_mid_op_then_reused() {
    let addr = delayed_echo_server(Duration::from_millis(300));
    let mut stream = connect(addr).await;

    // The server sends nothing for 300 ms: the read is in flight when the timeout drops it.
    let cancelled = timeout(Duration::from_millis(30), stream.read(vec![0u8; 64])).await;
    assert!(cancelled.is_err(), "the read should time out");

    // The staging buffer went with the cancelled op; reading again reports that (it used to
    // panic with "buffer mut expected").
    let (res, _) = stream.read(vec![0u8; 64]).await;
    assert_lost(res, "read after a cancelled read");
    // The error is permanent, not a one-off.
    let (res, _) = stream.read(vec![0u8; 64]).await;
    assert_lost(res, "second read after a cancelled read");
}

#[monoio::test(timer_enabled = true)]
async fn write_cancelled_mid_op_then_reused() {
    let addr = stalled_server(Duration::from_secs(5));
    let mut stream = connect(addr).await;

    // Far more than the loopback socket buffers hold: the peer does not read, so the write
    // blocks in the staging buffer's write op until the timeout drops it.
    let big = payload(64 * 1024 * 1024);
    let cancelled = timeout(Duration::from_millis(200), stream.write_all(big)).await;
    assert!(cancelled.is_err(), "the write should time out");

    // Writing, flushing or shutting down again must not panic ("buffer ref expected").
    let (res, _) = stream.write_all(b"after".to_vec()).await;
    assert_lost(res, "write after a cancelled write");
    let err = stream
        .flush()
        .await
        .expect_err("flush after a cancelled write");
    assert_eq!(err.kind(), io::ErrorKind::Other, "flush: {err}");
    let err = stream
        .shutdown()
        .await
        .expect_err("shutdown after a cancelled write");
    assert_eq!(err.kind(), io::ErrorKind::Other, "shutdown: {err}");
}

#[monoio::test(timer_enabled = true)]
async fn write_cancelled_then_read_reports_no_panic() {
    // After a cancelled write, the read side still has its buffer: reading must not panic. The
    // server sends nothing before the client gives up, so a timeout here is fine too.
    let addr = stalled_server(Duration::from_millis(500));
    let mut stream = connect(addr).await;
    let big = payload(64 * 1024 * 1024);
    let cancelled = timeout(Duration::from_millis(200), stream.write_all(big)).await;
    assert!(cancelled.is_err(), "the write should time out");

    // The server closes after 500 ms without close_notify: an error or EOF, but no panic.
    match timeout(Duration::from_secs(5), stream.read(vec![0u8; 64])).await {
        Ok((Ok(n), _)) => assert_eq!(n, 0, "nothing was sent"),
        Ok((Err(_), _)) => (),
        Err(_) => panic!("the read should end when the server closes"),
    }
}
