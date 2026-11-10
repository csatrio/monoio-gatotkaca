//! `TcpStream::split`, adapted from tokio 1.54.1
//! `tests/tcp_split.rs` (MIT, Copyright (c) Tokio Contributors).
//!
//! Adaptations (the shim has no tokio runtime yet, SH-RT; see `tests/support/mod.rs`):
//! - `#[tokio::test] async fn f()` → `#[test] fn f() { run(async { .. }) }` (`run_io` for the tests
//!   returning `io::Result`) on a monoio io_uring runtime, bounded by a timeout;
//! - the std peer thread is unchanged (the runtime thread blocks in `join` only at the end).
//!
//! Skipped: none.
#![warn(rust_2018_idioms)]
#![cfg(all(
    feature = "net",
    feature = "macros",
    feature = "io-util",
    feature = "time"
))]

#[macro_use]
mod support;

use std::io::Result;
use std::io::{Read, Write};
use std::{net, thread};
use support::run_io;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[test]
fn split() -> Result<()> {
    run_io(async {
        const MSG: &[u8] = b"split";

        let listener = net::TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;

        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.write_all(MSG).unwrap();

            let mut read_buf = [0u8; 32];
            let read_len = stream.read(&mut read_buf).unwrap();
            assert_eq!(&read_buf[..read_len], MSG);
        });

        let mut stream = TcpStream::connect(&addr).await?;
        let (mut read_half, mut write_half) = stream.split();

        let mut read_buf = [0u8; 32];
        let peek_len1 = read_half.peek(&mut read_buf[..]).await?;
        let peek_len2 = read_half.peek(&mut read_buf[..]).await?;
        assert_eq!(peek_len1, peek_len2);

        let read_len = read_half.read(&mut read_buf[..]).await?;
        assert_eq!(peek_len1, read_len);
        assert_eq!(&read_buf[..read_len], MSG);

        assert_eq!(write_half.write(MSG).await?, MSG.len());
        handle.join().unwrap();
        Ok(())
    })
}
