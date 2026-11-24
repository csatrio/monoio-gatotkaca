//! Cancel and error safety of the rustls stream.
//!
//! - R7: a TLS read or write dropped mid-operation (here by `time::timeout`) leaves the staging
//!   buffer with the cancelled io_uring op. Using the stream again must return an `io::Error`,
//!   never panic or touch a missing buffer, also on the alert path of a later TLS error.
//! - A failed socket write may have sent part of the staging buffer: later writes must fail
//!   too, never send those bytes a second time.
#![cfg(feature = "tls-rustls")]

mod tls_common;

use std::{
    cell::{Cell, RefCell},
    future::Future,
    io,
    rc::Rc,
    sync::Arc,
    time::Duration,
};

use monoio::{
    buf::{IoBuf, IoBufMut, IoVecBuf, IoVecBufMut},
    io::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentExt},
    net::TcpStream,
    time::{sleep, timeout},
    tls::rustls::{ClientTlsStream, TlsAcceptor, TlsConnector},
    BufResult,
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

fn connector() -> TlsConnector {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(ROOT_CA).unwrap())
        .unwrap();
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    TlsConnector::from(Arc::new(config))
}

async fn connect(addr: std::net::SocketAddr) -> ClientTlsStream<TcpStream> {
    let tcp = TcpStream::connect(addr).await.unwrap();
    connector()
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

/// A server that finishes the handshake, then sends a forged application-data record (bad MAC)
/// on the raw socket and holds the connection for `hold` without reading.
fn corrupt_record_server(hold: Duration) -> std::net::SocketAddr {
    let acceptor = acceptor();
    spawn_server(move |stream| {
        let acceptor = acceptor.clone();
        async move {
            if let Ok(tls) = acceptor.accept(stream).await {
                // The handshake flushed everything rustls had (tickets included).
                let (mut tcp, _session) = tls.into_parts();
                // TLS 1.3 application data, 32 bytes that do not authenticate.
                let mut record = vec![0x17, 0x03, 0x03, 0x00, 0x20];
                record.extend_from_slice(&[0xa5; 32]);
                let (res, _) = tcp.write_all(record).await;
                if res.is_ok() {
                    sleep(hold).await;
                }
            }
        }
    })
}

/// After a cancelled write lost the write staging buffer, a TLS error on the read side makes the
/// stream send rustls' alert through that buffer. That path panicked before R7; it must give the
/// read's own error, and the write side stays failed.
#[monoio::test(timer_enabled = true)]
async fn lost_write_buffer_then_tls_error_reports_it_without_panic() {
    let addr = corrupt_record_server(Duration::from_secs(5));
    let mut stream = connect(addr).await;
    let big = payload(64 * 1024 * 1024);
    let cancelled = timeout(Duration::from_millis(200), stream.write_all(big)).await;
    assert!(cancelled.is_err(), "the write should time out");

    // The forged record fails to decrypt: rustls queues a bad_record_mac alert and the read
    // tries to send it through the lost write buffer (that error is dropped).
    let (res, _) = timeout(Duration::from_secs(5), stream.read(vec![0u8; 64]))
        .await
        .expect("the forged record is already there");
    let err = res.expect_err("a record that does not decrypt");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData, "read: {err}");

    // The write side is still the lost one, not something the alert attempt changed.
    let (res, _) = stream.write_all(b"after".to_vec()).await;
    assert_lost(res, "write after the alert attempt");
}

/// What a write through [`FaultyIo`] does next.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fault {
    /// Pass every write through.
    Off,
    /// Send only the first half of the next write (a short write, as a full socket gives).
    ShortWrite,
    /// Fail the next write with this kind without sending anything (as ENOBUFS would), then
    /// pass through.
    FailNext(io::ErrorKind),
}

/// `TcpStream` with a scripted write failure: a short write followed by an error, so that the
/// TLS stream's `write_all` of its staging buffer fails after part of it is on the wire. Real
/// sockets fail like this (a transient error after a partial send); the error kind is not
/// `Interrupted`, so `write_all` gives up.
struct FaultyIo {
    inner: TcpStream,
    fault: Rc<Cell<Fault>>,
    /// The kind of the injected error.
    kind: io::ErrorKind,
}

impl AsyncReadRent for FaultyIo {
    fn read<T: IoBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        self.inner.read(buf)
    }

    fn readv<T: IoVecBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        self.inner.readv(buf)
    }
}

impl AsyncWriteRent for FaultyIo {
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        match self.fault.get() {
            Fault::Off => self.inner.write(buf).await,
            Fault::ShortWrite => {
                self.fault.set(Fault::FailNext(self.kind));
                let half = buf.bytes_init() / 2;
                assert!(half > 0, "a short write needs at least 2 bytes");
                let (res, slice) = self.inner.write_all(buf.slice(..half)).await;
                (res, slice.into_inner())
            }
            Fault::FailNext(kind) => {
                self.fault.set(Fault::Off);
                (
                    Err(io::Error::new(kind, "injected transient write error")),
                    buf,
                )
            }
        }
    }

    async fn writev<T: IoVecBuf>(&mut self, buf_vec: T) -> BufResult<usize, T> {
        assert_eq!(
            self.fault.get(),
            Fault::Off,
            "the TLS stream writes its staging buffer with write"
        );
        self.inner.writev(buf_vec).await
    }

    fn flush(&mut self) -> impl Future<Output = io::Result<()>> {
        self.inner.flush()
    }

    fn shutdown(&mut self) -> impl Future<Output = io::Result<()>> {
        self.inner.shutdown()
    }
}

/// How the server's read of the client's data ended.
#[derive(Debug)]
struct Received {
    plaintext: Vec<u8>,
    end: io::Result<()>,
}

/// A server that reads plaintext until EOF or an error and stores what it got in `out`.
fn recording_server(out: Rc<RefCell<Option<Received>>>) -> std::net::SocketAddr {
    let acceptor = acceptor();
    spawn_server(move |stream| {
        let acceptor = acceptor.clone();
        let out = out.clone();
        async move {
            let mut tls = acceptor.accept(stream).await.expect("server handshake");
            let mut plaintext = Vec::new();
            let mut buf = vec![0u8; 64 * 1024];
            let end = loop {
                let (res, b) = tls.read(buf).await;
                buf = b;
                match res {
                    Ok(0) => break Ok(()),
                    Ok(n) => plaintext.extend_from_slice(&buf[..n]),
                    Err(e) => break Err(e),
                }
            };
            *out.borrow_mut() = Some(Received { plaintext, end });
        }
    })
}

/// A socket write that fails after part of the staging buffer went out leaves the TLS byte
/// stream cut mid-record. Retrying must not send the staging buffer again from its start (the
/// peer would get the sent prefix twice and fail the record MAC): every later write, flush and
/// shutdown fails, and the peer sees only a clean prefix of the data, then the end of the
/// connection.
#[monoio::test(timer_enabled = true)]
async fn failed_write_all_is_sticky_and_never_resends() {
    failed_write_all(io::ErrorKind::Other, false).await;
}

/// As above with a `WouldBlock` from the socket: it must not come out as `WouldBlock` (or
/// `Interrupted`), which callers would retry forever.
#[monoio::test(timer_enabled = true)]
async fn failed_write_all_would_block_is_not_retryable() {
    failed_write_all(io::ErrorKind::WouldBlock, false).await;
}

/// As above with write coalescing: the failure comes from `flush`. Later small writes only
/// buffer and may return `Ok` (documented), but every flush and the shutdown fail, and nothing
/// is resent.
#[monoio::test(timer_enabled = true)]
async fn failed_flush_with_coalescing_is_sticky_and_never_resends() {
    failed_write_all(io::ErrorKind::Other, true).await;
}

async fn failed_write_all(kind: io::ErrorKind, coalesce: bool) {
    let received = Rc::new(RefCell::new(None));
    let addr = recording_server(received.clone());
    let fault = Rc::new(Cell::new(Fault::Off));
    let tcp = TcpStream::connect(addr).await.unwrap();
    let io = FaultyIo {
        inner: tcp,
        fault: fault.clone(),
        kind,
    };
    let mut stream = connector()
        .connect(ServerName::try_from(DOMAIN).unwrap(), io)
        .await
        .unwrap();
    stream.set_write_coalescing(coalesce);

    // 40 KiB: three records, all in one staging buffer, sent with one `write_all`, of which
    // the first half (more than one full record) reaches the socket before the error. With
    // coalescing, `write_all` only stages them and `flush` sends.
    let data = payload(40 * 1024);
    fault.set(Fault::ShortWrite);
    let (res, _) = stream.write_all(data.clone()).await;
    let res = if coalesce {
        res.expect("a coalesced write only stages the records");
        stream.flush().await
    } else {
        res.map(drop)
    };
    let err = res.expect_err("the injected write error");
    assert_ne!(err.kind(), io::ErrorKind::Interrupted, "{err}");
    assert_ne!(err.kind(), io::ErrorKind::WouldBlock, "{err}");
    assert_eq!(fault.get(), Fault::Off, "the fault script ran to the end");

    // Retries: each must fail (the socket itself works again), so nothing is resent. Checked
    // after the peer's view, which shows whether a retry put duplicate bytes on the wire.
    let mut succeeded = Vec::new();
    let mut retryable = Vec::new();
    let mut note = |what: String, res: io::Result<()>| match res {
        Ok(()) => succeeded.push(what),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) =>
        {
            retryable.push(format!("{what}: {e}"))
        }
        Err(_) => (),
    };
    for i in 0..3 {
        let (res, _) = stream.write_all(b"retry".to_vec()).await;
        if !coalesce {
            note(format!("write {i}"), res.map(drop));
        }
        note(format!("flush {i}"), stream.flush().await);
    }
    note("shutdown".to_string(), stream.shutdown().await);
    drop(stream);

    let got = timeout(Duration::from_secs(5), async {
        loop {
            if let Some(got) = received.borrow_mut().take() {
                return got;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the server sees the connection end");
    // A clean cut: no MAC failure from duplicated bytes, and only a prefix of `data`.
    if let Err(e) = &got.end {
        assert_ne!(
            e.kind(),
            io::ErrorKind::InvalidData,
            "the peer got corrupt TLS (resent bytes?): {e}"
        );
    }
    assert!(
        data.starts_with(&got.plaintext),
        "the peer got {} bytes that are not a prefix of the data",
        got.plaintext.len()
    );
    assert!(
        !got.plaintext.is_empty(),
        "the first record was sent whole before the error"
    );
    assert!(
        succeeded.is_empty(),
        "calls that succeeded after the failed write_all: {succeeded:?}"
    );
    assert!(
        retryable.is_empty(),
        "retryable errors after the failed write_all: {retryable:?}"
    );
}
