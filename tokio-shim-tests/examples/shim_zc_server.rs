//! HTTP server for the shim's zero-copy proof (`scripts/check/strace-zc.sh`), built the way salvo uses
//! the shim: `#[tokio::main]` (the shim's multi-thread runtime), `tokio::spawn` per connection,
//! hyper-util's `TokioIo` and `TokioExecutor`, and hyper-util's auto builder (HTTP/1 and h2c prior
//! knowledge on the same port). `GET /big` answers a 64 KiB static body; any other path `hello\n`.
//!
//! `--tls` (feature `ktls`) moves every connection into kernel TLS with `tokio::gk::ktls::into_ktls`
//! (ALPN h2 and http/1.1). A connection that can't use kTLS is closed with a warning (this example has
//! no userspace TLS fallback, so the proof can't silently pass through rustls).
//!
//! `--zc` (feature `zc`, Z1; `scripts/zc/cases/send-zc.sh`) serves plain HTTP/1 by hand instead: the
//! response head goes out through the stream's vectored write, the 256 KiB body is lent to the stream
//! (`tokio::gk::zc::ZcLender`) and written with `write_all`, so it leaves with `SEND_ZC`. When the
//! connection ends it prints `ZC send_zc_ops=N` and `ZC zc_notifs=N` (this thread's ring counters
//! over the connection, after waiting up to 2 s for the notifications).
//!
//! `cargo run -p tokio-shim-tests --example shim_zc_server [--features ktls|zc] -- --port 8080 [--tls|--zc]`

use std::convert::Infallible;
use std::net::SocketAddr;

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;

static BIG: [u8; 65536] = [b'x'; 65536];

async fn handle(req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let body = match req.uri().path() {
        // `from_static`: no allocation or copy per request.
        "/big" => Bytes::from_static(&BIG),
        _ => Bytes::from_static(b"hello\n"),
    };
    Ok(Response::new(Full::new(body)))
}

struct Args {
    port: u16,
    tls: bool,
    zc: bool,
}

fn args() -> Args {
    let mut out = Args {
        port: 8080,
        tls: false,
        zc: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--port" => out.port = args.next().and_then(|p| p.parse().ok()).expect("--port N"),
            "--tls" => out.tls = true,
            "--zc" => out.zc = true,
            other => panic!("unknown argument {other}"),
        }
    }
    out
}

async fn serve<I>(io: I)
where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let conn = auto::Builder::new(TokioExecutor::new());
    if let Err(e) = conn
        .serve_connection(TokioIo::new(io), service_fn(handle))
        .await
    {
        eprintln!("shim_zc_server: connection: {e}");
    }
}

#[tokio::main]
async fn main() {
    let args = args();
    let addr = SocketAddr::from(([127, 0, 0, 1], args.port));
    #[cfg(feature = "ktls")]
    let tls_cfg = args.tls.then(ktls::config);
    #[cfg(not(feature = "ktls"))]
    assert!(!args.tls, "--tls needs the `ktls` feature");
    #[cfg(not(feature = "zc"))]
    assert!(!args.zc, "--zc needs the `zc` feature");

    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
    eprintln!(
        "shim_zc_server listening on {}://{addr}",
        if args.tls { "https" } else { "http" }
    );
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(s) => s,
            Err(e) => {
                eprintln!("shim_zc_server: accept: {e}");
                continue;
            }
        };
        #[cfg(feature = "ktls")]
        if let Some(cfg) = tls_cfg.clone() {
            tokio::spawn(async move {
                match tokio::gk::ktls::into_ktls(stream, cfg).await {
                    Ok(tls) => serve(tls).await,
                    // A port probe closes before the handshake: nothing to serve.
                    Err((e, _)) if e.kind() == std::io::ErrorKind::NotConnected => {}
                    Err((e, Some(_))) => {
                        eprintln!(
                            "shim_zc_server: WARNING: kTLS unavailable, connection closed: {e}"
                        )
                    }
                    Err((e, None)) => eprintln!("shim_zc_server: handshake: {e}"),
                }
            });
            continue;
        }
        #[cfg(feature = "zc")]
        if args.zc {
            tokio::spawn(zc::serve(stream));
            continue;
        }
        tokio::spawn(serve(stream));
    }
}

#[cfg(feature = "zc")]
mod zc {
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use tokio::gk::zc::{zc_stats, TcpStreamZcExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const BODY_LEN: usize = 256 * 1024;

    /// One request per connection: read the head, answer `BODY_LEN` bytes, close.
    pub async fn serve(mut stream: tokio::net::TcpStream) {
        let before = zc_stats().expect("in a runtime");
        let mut req = Vec::with_capacity(1024);
        let mut buf = [0u8; 1024];
        while !req.windows(4).any(|w| w == b"\r\n\r\n") {
            match stream.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => req.extend_from_slice(&buf[..n]),
            }
        }
        let head =
            format!("HTTP/1.1 200 OK\r\ncontent-length: {BODY_LEN}\r\nconnection: close\r\n\r\n");
        // An owned body, as a WebSocket payload or a file chunk would be.
        let body = Bytes::from(vec![b'z'; BODY_LEN]);
        stream.zc_lender().lend(&body);
        let res = async {
            stream.write_all(head.as_bytes()).await?;
            stream.write_all(&body).await?;
            stream.shutdown().await
        }
        .await;
        if let Err(e) = res {
            eprintln!("shim_zc_server: zc connection: {e}");
        }
        drop(stream);
        let sends = zc_stats().expect("in a runtime").sends - before.sends;
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut notifs = zc_stats().expect("in a runtime").notifs - before.notifs;
        while notifs < sends && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
            notifs = zc_stats().expect("in a runtime").notifs - before.notifs;
        }
        println!("ZC send_zc_ops={sends}");
        println!("ZC zc_notifs={notifs}");
    }
}

#[cfg(feature = "ktls")]
mod ktls {
    use std::sync::Arc;

    use monoio::tls::rustls::rustls::{
        self,
        pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
        ServerConfig,
    };

    /// A kTLS-ready config (as the engine's `ktls-server` example): secret extraction on, extended
    /// master secret required for TLS 1.2, ring's default suites (all kernel-runnable AEADs).
    pub fn config() -> Arc<ServerConfig> {
        let chain =
            CertificateDer::pem_slice_iter(include_bytes!("../../monoio/tests/certs/server.crt"))
                .collect::<Result<Vec<_>, _>>()
                .expect("invalid certificate");
        let key =
            PrivateKeyDer::from_pem_slice(include_bytes!("../../monoio/tests/certs/server.key"))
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
        cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Arc::new(cfg)
    }
}
