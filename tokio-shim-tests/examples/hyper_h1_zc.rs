//! HTTP/1 server on the shim's `tokio::net::TcpStream` for the zero-copy proof (`scripts/zc/shim-h1.sh`):
//! `GET /big` answers a 64 KiB static body that hyper flushes with the head in one `writev`.
//!
//! `cargo run --release -p tokio-shim-tests --example hyper_h1_zc -- --port 8080`
//!
//! No tokio runtime yet (SH-RT): a single-threaded monoio runtime, `monoio::spawn` per connection.

use std::convert::Infallible;
use std::net::SocketAddr;

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use tokio_shim_tests::TokioIo;

static BIG: [u8; 65536] = [b'x'; 65536];

async fn handle(req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let body = match req.uri().path() {
        // `from_static`: no allocation or copy per request.
        "/big" => Bytes::from_static(&BIG),
        _ => Bytes::from_static(b"hello\n"),
    };
    Ok(Response::new(Full::new(body)))
}

fn port_arg() -> u16 {
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == "--port" {
            return args.next().and_then(|p| p.parse().ok()).expect("--port N");
        }
    }
    8080
}

fn main() {
    let addr = SocketAddr::from(([127, 0, 0, 1], port_arg()));
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_timer()
        .build()
        .expect("monoio runtime")
        .block_on(async move {
            let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
            eprintln!("hyper_h1_zc listening on http://{addr}");
            loop {
                let (stream, _) = match listener.accept().await {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("accept: {e}");
                        continue;
                    }
                };
                monoio::spawn(async move {
                    let conn = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service_fn(handle));
                    if let Err(e) = conn.await {
                        eprintln!("connection: {e}");
                    }
                });
            }
        })
}
