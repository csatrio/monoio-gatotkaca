#![cfg(feature = "tls-rustls")]
//! Both halves of a split rustls stream active at the same time.

mod tls_common;

use std::{cell::Cell, rc::Rc};

use monoio::{
    io::{AsyncReadRentExt, AsyncWriteRent, AsyncWriteRentExt, Splitable},
    net::TcpStream,
    tls::rustls::{ClientTlsStream, ServerTlsStream, TlsAcceptor, TlsConnector},
};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName};
use tls_common::*;

/// The stream stays `Send` (when `IO` is) but is `!Sync`: its halves share it through `&Stream`.
const _: () = {
    const fn send<T: Send>() {}
    send::<ClientTlsStream<TcpStream>>();
    send::<ServerTlsStream<TcpStream>>();

    // Naming `<T as NotSync<_>>::OK` is ambiguous (a compile error) exactly when `T: Sync`.
    trait NotSync<A> {
        const OK: () = ();
    }
    impl<T: ?Sized> NotSync<()> for T {}
    struct IsSync;
    impl<T: ?Sized + Sync> NotSync<IsSync> for T {}
    <ClientTlsStream<TcpStream> as NotSync<_>>::OK
};

fn acceptor() -> TlsAcceptor {
    let chain = CertificateDer::pem_slice_iter(SERVER_CERT)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(SERVER_KEY_PKCS1).unwrap();
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .unwrap();
    TlsAcceptor::from(config)
}

fn connector() -> TlsConnector {
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(ROOT_CA).unwrap())
        .unwrap();
    TlsConnector::from(
        rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

async fn connect(
    connector: TlsConnector,
    addr: std::net::SocketAddr,
) -> ClientTlsStream<TcpStream> {
    let tcp = TcpStream::connect(addr).await.unwrap();
    connector
        .connect(ServerName::try_from(DOMAIN).unwrap(), tcp)
        .await
        .unwrap()
}

/// A second payload pattern, different from `payload`.
fn payload_b(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i.wrapping_mul(7) % 253) as u8).collect()
}

const MIB: usize = 1 << 20;

/// The write half sends 1 MiB in uneven chunks from a spawned task while the read half reads the
/// echo; then the halves are reunited and the stream is used unsplit.
async fn split_echo(connector: TlsConnector) {
    let acceptor = acceptor();
    let addr = spawn_server(move |stream| {
        let acceptor = acceptor.clone();
        async move {
            if let Ok(tls) = acceptor.accept(stream).await {
                let _ = echo(tls).await;
            }
        }
    });
    let stream = connect(connector, addr).await;
    let (mut reader, mut writer) = stream.into_split();

    let data = payload(MIB);
    let expected = data.clone();
    let write_task = monoio::spawn(async move {
        let mut off = 0;
        let mut i = 0;
        while off < data.len() {
            let len = [1, 7_000, 16_384, 70_000, 3][i % 5].min(data.len() - off);
            let (res, _) = writer.write_all(data[off..off + len].to_vec()).await;
            res.unwrap();
            off += len;
            i += 1;
        }
        writer.flush().await.unwrap();
        writer
    });
    let (res, got) = reader.read_exact(vec![0; MIB]).await;
    res.unwrap();
    let writer = write_task.await.unwrap();
    assert!(got == expected, "echoed payload differs");

    let mut stream = reader.reunite(writer).unwrap();
    let (res, _) = stream.write_all(b"after reunite".to_vec()).await;
    res.unwrap();
    stream.flush().await.unwrap();
    let (res, got) = stream.read_exact(vec![0; 13]).await;
    res.unwrap();
    assert_eq!(&got, b"after reunite");
}

#[monoio::test]
async fn split_halves_concurrent_echo() {
    split_echo(connector()).await;
}

#[monoio::test]
async fn split_halves_concurrent_echo_coalescing() {
    split_echo(connector().write_coalescing(true)).await;
}

/// The peer sends 4 MiB while the client's write half is blocked in the middle of one 16 MiB
/// `write_all` (the peer reads nothing more until it has sent everything); the client's read half
/// receives it all before the write finishes. Both directions are checked.
#[monoio::test]
async fn peer_sends_while_write_half_is_mid_write() {
    const UP: usize = 16 * MIB;
    const DOWN: usize = 4 * MIB;
    const HEAD: usize = 64 * 1024;

    let acceptor = acceptor();
    let (tx, rx) = local_sync::oneshot::channel::<Vec<u8>>();
    let tx = std::cell::RefCell::new(Some(tx));
    let addr = spawn_server(move |stream| {
        let acceptor = acceptor.clone();
        let tx = tx.borrow_mut().take();
        async move {
            let tls = acceptor.accept(stream).await.unwrap();
            let (mut r, mut w) = tls.into_split();
            // The client's write has started.
            let (res, mut all) = r.read_exact(vec![0; HEAD]).await;
            res.unwrap();
            let (res, _) = w.write_all(payload_b(DOWN)).await;
            res.unwrap();
            w.flush().await.unwrap();
            let (res, rest) = r.read_exact(vec![0; UP - HEAD]).await;
            res.unwrap();
            all.extend_from_slice(&rest);
            let _ = tx.unwrap().send(all);
        }
    });

    let stream = connect(connector(), addr).await;
    let (mut reader, mut writer) = stream.into_split();
    let write_done = Rc::new(Cell::new(false));
    let done = write_done.clone();
    let write_task = monoio::spawn(async move {
        let (res, _) = writer.write_all(payload(UP)).await;
        res.unwrap();
        writer.flush().await.unwrap();
        done.set(true);
        writer
    });
    let (res, got) = reader.read_exact(vec![0; DOWN]).await;
    res.unwrap();
    assert!(
        !write_done.get(),
        "the write half finished before the peer's data arrived"
    );
    assert!(got == payload_b(DOWN), "peer payload differs");
    let _writer = write_task.await.unwrap();
    assert!(rx.await.unwrap() == payload(UP), "client payload differs");
}
