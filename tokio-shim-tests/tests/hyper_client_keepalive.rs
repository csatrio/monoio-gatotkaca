//! Long-lived hyper http1 client keep-alive connections on a multi-worker shim runtime (#1329).
//!
//! The client and its connection driver are separate tasks. hyper's `SendRequest::send_request`
//! fails with "operation was canceled" (source: "connection was not ready") when it is called
//! before the driver has asked for the next request; `SendRequest::ready` waits for that.
//! On tokio a task woken from a worker runs in that worker's LIFO slot after the waking task yields,
//! which hides the race; the shim places tasks at spawn time and never migrates them, so a woken
//! client runs at once on its own worker. Calling `ready()` first is hyper's contract and works on
//! both. Known difference: issue #1330, shim README "Known differences".
//!
//! `GK_HYPER_KA_RUNS=N` repeats each test N times (default 3).

use std::convert::Infallible;
use std::error::Error as _;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Request, Response};
use tokio_shim_tests::TokioIo;

const WORKERS: usize = 4;
const CONNS: usize = 64;
const REQS: usize = 200;

async fn handle(_req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    Ok(Response::new(Full::new(Bytes::from_static(b"hello\n"))))
}

/// `CONNS` client connections of `REQS` requests each against a plain hyper http1 server; with
/// `wait_ready`, each request awaits `SendRequest::ready` first.
async fn keep_alive_round(wait_ready: bool) -> Result<(), String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), hyper::service::service_fn(handle))
                    .await;
            });
        }
    });
    let clients: Vec<_> = (0..CONNS)
        .map(|c| {
            tokio::spawn(async move {
                let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
                let (mut send, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(|e| format!("conn {c}: handshake: {e}"))?;
                let driver = tokio::spawn(conn);
                for i in 0..REQS {
                    if wait_ready {
                        send.ready()
                            .await
                            .map_err(|e| format!("conn {c} req {i}: ready: {e}"))?;
                    }
                    let req = Request::get("/")
                        .header("host", "localhost")
                        .body(Full::new(Bytes::new()))
                        .unwrap();
                    let resp = send.send_request(req).await.map_err(|e| {
                        format!("conn {c} req {i}: send: {e} (source: {:?})", e.source())
                    })?;
                    let body = resp
                        .into_body()
                        .collect()
                        .await
                        .map_err(|e| format!("conn {c} req {i}: body: {e}"))?
                        .to_bytes();
                    assert_eq!(&body[..], b"hello\n");
                }
                drop(send);
                driver
                    .await
                    .unwrap()
                    .map_err(|e| format!("conn {c}: driver: {e}"))
            })
        })
        .collect();
    let mut res = Ok(());
    for client in clients {
        if let Err(e) = client.await.unwrap() {
            res = Err(e);
        }
    }
    server.abort();
    res
}

/// Runs `keep_alive_round` on a fresh 4-worker runtime `GK_HYPER_KA_RUNS` times; returns the
/// failures.
fn rounds(wait_ready: bool) -> Vec<String> {
    let runs: usize = std::env::var("GK_HYPER_KA_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3);
    let mut fails = Vec::new();
    for r in 0..runs {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(WORKERS)
            .enable_all()
            .build()
            .unwrap();
        // The timer is created inside the runtime.
        let out = rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(60), keep_alive_round(wait_ready)).await
        });
        match out {
            Ok(Ok(())) => {}
            Ok(Err(e)) => fails.push(format!("run {r}: {e}")),
            Err(_) => fails.push(format!("run {r}: timeout")),
        }
    }
    eprintln!(
        "hyper keep-alive (ready: {wait_ready}): {} of {runs} runs failed",
        fails.len()
    );
    fails
}

/// #1329: long-lived keep-alive connections stay usable for every request.
#[test]
fn hyper_client_keep_alive_multi_worker() {
    let fails = rounds(true);
    assert!(fails.is_empty(), "{fails:#?}");
}

/// Without `ready()`, `send_request` can lose the race with the connection driver (see the module
/// docs).
#[test]
#[ignore = "known difference: a woken task isn't run in the waker's LIFO slot; call SendRequest::ready() before send_request"]
fn hyper_client_keep_alive_without_ready() {
    let fails = rounds(false);
    assert!(fails.is_empty(), "{fails:#?}");
}
