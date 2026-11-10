//! `tokio::io::{stdin, stdout, stderr}` over the engine's blocking pool (shim-specific; tokio has no
//! stable stdio tests). The vendored `Blocking<T>` copies through its own buffer, as tokio's does.
#![warn(rust_2018_idioms)]
#![cfg(all(
    feature = "rt-multi-thread",
    feature = "macros",
    feature = "io-std",
    feature = "io-util"
))]

use tokio::io::{stderr, stdin, stdout, AsyncWriteExt, Stderr, Stdin, Stdout};

fn assert_send_sync_unpin<T: Send + Sync + Unpin>() {}

#[test]
fn stdio_is_send_sync() {
    assert_send_sync_unpin::<Stdin>();
    assert_send_sync_unpin::<Stdout>();
    assert_send_sync_unpin::<Stderr>();
}

async fn write_all_flush() {
    let mut out = stdout();
    out.write_all(b"io_std_shim: stdout line\n").await.unwrap();
    out.flush().await.unwrap();

    let mut err = stderr();
    err.write_all(b"io_std_shim: stderr line\n").await.unwrap();
    err.flush().await.unwrap();
    err.shutdown().await.unwrap();
}

#[tokio::test]
async fn current_thread_write_flush() {
    write_all_flush().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_thread_write_flush() {
    write_all_flush().await;
    let hs: Vec<_> = (0..4)
        .map(|i| {
            tokio::spawn(async move {
                let mut out = stdout();
                out.write_all(format!("io_std_shim: task {i}\n").as_bytes())
                    .await
                    .unwrap();
                out.flush().await.unwrap();
            })
        })
        .collect();
    for h in hs {
        h.await.unwrap();
    }
}

#[tokio::test]
async fn large_write_is_chunked_not_lost() {
    // more than the pipe buffer of a captured stdout is fine: libtest captures output in memory
    let mut out = stdout();
    let data = vec![b'x'; 300 * 1024];
    out.write_all(&data).await.unwrap();
    out.write_all(b"\n").await.unwrap();
    out.flush().await.unwrap();
}

#[test]
#[should_panic]
fn write_without_runtime_panics() {
    // the blocking pool needs a runtime (tokio: "there is no reactor running ...")
    use futures::executor::block_on;
    let mut out = stdout();
    let _ = block_on(out.write_all(b"hello\n"));
}

#[tokio::test]
async fn stdin_constructs_without_reading() {
    // Reading would block a pool thread on whatever `cargo test` inherited; only build and drop it.
    let _stdin = stdin();
}
