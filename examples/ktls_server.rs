//! An HTTPS server on kernel TLS: rustls runs the handshake, then the kernel encrypts and decrypts
//! the records (`TcpStream::into_ktls`). Responses leave as one `sendmsg` over `[head, body]`
//! (the kernel encrypts straight from both slices; nothing is flattened in userspace).
//!
//! `cargo run -p monoio-examples --features ktls --example ktls-server -- --port 50443`, then
//! `curl -sk https://127.0.0.1:50443/big | wc -c` (`/big` or any other path: 1 MiB; `/<n>`: n
//! bytes). The port comes from `--port N`, else `$PORT`, else 50443. Needs the kernel's `tls`
//! module; exits non-zero if a connection can't use kTLS (no silent userspace fallback here).

use std::{io, io::IoSlice, sync::Arc, time::Duration};

use monoio::{
    net::{ktls, TcpListener, TcpStream},
    tls::rustls::rustls::{
        self,
        pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
        ServerConfig,
    },
};

const BIG: usize = 1024 * 1024;
const MAX_HEAD: usize = 16 * 1024;

#[monoio::main(enable_timer = true)]
async fn main() {
    let port = port();
    let support = ktls::probe();
    if !support.is_available() {
        eprintln!(
            "ktls-server: kTLS unavailable: {}",
            support.unavailable_reason().unwrap_or_default()
        );
        std::process::exit(2);
    }
    let cfg = config();
    let listener = TcpListener::bind(("127.0.0.1", port))
        .unwrap_or_else(|e| panic!("unable to listen on 127.0.0.1:{port}: {e}"));
    println!("ktls-server: listening on https://127.0.0.1:{port}");
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                monoio::spawn(serve(stream, cfg.clone()));
            }
            Err(e) => eprintln!("ktls-server: accept: {e}"),
        }
    }
}

fn port() -> u16 {
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == "--port" {
            return args.next().and_then(|p| p.parse().ok()).expect("--port N");
        }
    }
    std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(50443)
}

/// A kTLS-ready config: secret extraction on, extended master secret required for TLS 1.2, only
/// suites the kernel runs (ring's defaults are all TLS 1.3 / ECDHE AEAD suites).
fn config() -> Arc<ServerConfig> {
    let chain = CertificateDer::pem_slice_iter(include_bytes!("../monoio/tests/certs/server.crt"))
        .collect::<Result<Vec<_>, _>>()
        .expect("invalid certificate");
    let key = PrivateKeyDer::from_pem_slice(include_bytes!("../monoio/tests/certs/server.key"))
        .expect("invalid private key");
    let mut cfg =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .expect("protocol versions")
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .expect("invalid cert chain or key");
    cfg.enable_secret_extraction = true;
    cfg.require_ems = true;
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Arc::new(cfg)
}

async fn serve(stream: TcpStream, cfg: Arc<ServerConfig>) {
    let mut tls = match stream.into_ktls(cfg).await {
        Ok(tls) => tls,
        // `TCP_ULP` refuses a socket the peer already closed (a port probe): nothing to serve.
        Err(e) if e.error().kind() == io::ErrorKind::NotConnected => return,
        Err(e) if e.is_fallback() => {
            eprintln!(
                "ktls-server: WARNING: kTLS unavailable for this connection, no fallback: {e}"
            );
            std::process::exit(1);
        }
        Err(e) => {
            // The handshake itself failed (bad client, alert): not a kTLS problem.
            eprintln!("ktls-server: handshake: {e}");
            return;
        }
    };
    if let Err(e) = respond(&mut tls).await {
        eprintln!("ktls-server: {e}");
    }
}

async fn respond(tls: &mut ktls::KtlsStream) -> io::Result<()> {
    let mut head = Vec::new();
    let mut buf = [0u8; 4096];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = tls.read(&mut buf).await?;
        if n == 0 || head.len() + n > MAX_HEAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "bad request head",
            ));
        }
        head.extend_from_slice(&buf[..n]);
    }
    let path = head
        .split(|&b| b == b' ')
        .nth(1)
        .and_then(|p| std::str::from_utf8(p).ok())
        .unwrap_or("/");
    let len = path.trim_start_matches('/').parse().unwrap_or(BIG);

    let body: Vec<u8> = (0..len).map(|i| b'a' + (i % 26) as u8).collect();
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: \
         {len}\r\nConnection: close\r\n\r\n"
    );
    let mut slices = [IoSlice::new(head.as_bytes()), IoSlice::new(&body)];
    let mut slices = &mut slices[..];
    while !slices.is_empty() {
        let n = tls.write_vectored(slices).await?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        IoSlice::advance_slices(&mut slices, n);
    }
    tls.shutdown().await?;
    // Wait (briefly) for the client's close_notify or FIN, so that closing with its bytes unread
    // doesn't reset the connection under the response.
    let _ = monoio::time::timeout(Duration::from_secs(1), async {
        while tls.read(&mut buf).await? > 0 {}
        io::Result::Ok(())
    })
    .await;
    Ok(())
}
