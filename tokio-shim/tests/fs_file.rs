//! `tokio::fs` tests ported from tokio 1.54.1 `tests/fs_file.rs` (MIT, Copyright (c) Tokio
//! Contributors), run on the shim.
//!
//! Adaptations (the shim has no tokio runtime yet, SH-RT; see `tests/support/mod.rs`):
//! - `#[tokio::test] async fn f()` -> `#[test] fn f() { run(async { .. }) }` on a monoio io_uring
//!   runtime, bounded by a timeout;
//! - `tempfile::{tempdir, NamedTempFile}` -> `support::{tempdir, tempfile}`;
//! - `tokio_test::{assert_ok, assert_err}` -> local copies in `support`;
//! - the `full`/emscripten/wasi/miri/windows cfgs are dropped (Linux only);
//!
//! Skipped: the windows-only tests (`file_debug_fmt` windows variant, `windows_handle`).
#![warn(rust_2018_idioms)]
#![cfg(all(
    feature = "fs",
    feature = "macros",
    feature = "io-util",
    feature = "time"
))]

#[macro_use]
mod support;

use support::{run, task};

use futures::future::FutureExt;
use std::io::prelude::*;
use std::io::IoSlice;
use support::tempfile;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader, SeekFrom};

const HELLO: &[u8] = b"hello world...";

#[test]
fn basic_read() {
    run(async {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();

        let mut file = File::open(tempfile.path()).await.unwrap();

        let mut buf = [0; 1024];
        let n = file.read(&mut buf).await.unwrap();

        assert_eq!(n, HELLO.len());
        assert_eq!(&buf[..n], HELLO);
    });
}

#[test]
fn basic_write() {
    run(async {
        let tempfile = tempfile();

        let mut file = File::create(tempfile.path()).await.unwrap();

        file.write_all(HELLO).await.unwrap();
        file.flush().await.unwrap();

        let file = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(file, HELLO);
    });
}

#[test]
fn basic_write_and_shutdown() {
    run(async {
        let tempfile = tempfile();

        let mut file = File::create(tempfile.path()).await.unwrap();

        file.write_all(HELLO).await.unwrap();
        file.shutdown().await.unwrap();

        let file = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(file, HELLO);
    });
}

#[test]
fn write_vectored() {
    run(async {
        let tempfile = tempfile();

        let mut file = File::create(tempfile.path()).await.unwrap();

        let ret = file
            .write_vectored(&[IoSlice::new(HELLO), IoSlice::new(HELLO)])
            .await
            .unwrap();
        assert_eq!(ret, HELLO.len() * 2);
        file.flush().await.unwrap();

        let file = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(file, [HELLO, HELLO].concat());
    });
}

#[test]
fn write_vectored_and_shutdown() {
    run(async {
        let tempfile = tempfile();

        let mut file = File::create(tempfile.path()).await.unwrap();

        let ret = file
            .write_vectored(&[IoSlice::new(HELLO), IoSlice::new(HELLO)])
            .await
            .unwrap();
        assert_eq!(ret, HELLO.len() * 2);
        file.shutdown().await.unwrap();

        let file = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(file, [HELLO, HELLO].concat());
    });
}

#[test]
fn rewind_seek_position() {
    run(async {
        let tempfile = tempfile();

        let mut file = File::create(tempfile.path()).await.unwrap();

        file.seek(SeekFrom::Current(10)).await.unwrap();

        file.rewind().await.unwrap();

        assert_eq!(file.stream_position().await.unwrap(), 0);
    });
}

#[test]
fn buf_reader_seek_after_write() {
    run(async {
        for (seek, expected) in [
            (SeekFrom::Start(0), 0),
            (SeekFrom::End(-2), HELLO.len() - 2),
            (SeekFrom::Current(-2), HELLO.len() - 2),
        ] {
            let file = File::from_std(tempfile().into_file());
            let mut reader = BufReader::new(file);

            reader.write_all(HELLO).await.unwrap();
            assert_eq!(reader.seek(seek).await.unwrap(), expected as u64);

            let mut contents = Vec::new();
            reader.read_to_end(&mut contents).await.unwrap();
            assert_eq!(contents, &HELLO[expected..]);
        }
    });
}

#[test]
fn coop() {
    run(async {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();

        let mut task = task::spawn(async {
            let mut file = File::open(tempfile.path()).await.unwrap();

            let mut buf = [0; 1024];

            loop {
                let _ = file.read(&mut buf).await.unwrap();
                file.seek(std::io::SeekFrom::Start(0)).await.unwrap();
            }
        });

        for _ in 0..1_000 {
            if task.poll().is_pending() {
                return;
            }
        }

        panic!("did not yield");
    });
}

/// Issue #1318: a loop of seeks alone (no reads) yields to the scheduler. In
/// tokio every seek goes through `spawn_blocking`'s `JoinHandle`, which spends a coop budget
/// unit; the shim's `lseek` completes synchronously and must spend one too. The loop is bounded
/// (`SEEKS`) so a seek that never yields makes the task complete instead of hanging the test.
#[test]
fn coop_seek_only() {
    run(async {
        const SEEKS: usize = 10_000;
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();
        // Opened outside the task: an `open` that goes Pending would let the test pass by itself.
        let mut file = File::from_std(std::fs::File::open(tempfile.path()).unwrap());

        let mut task = task::spawn(async move {
            for _ in 0..SEEKS {
                file.seek(std::io::SeekFrom::Start(0)).await.unwrap();
            }
        });

        // One poll runs the whole loop unless a seek spends the budget and returns Pending.
        assert!(
            task.poll().is_pending(),
            "did not yield: {SEEKS} seeks completed in one poll without a Pending (#1318)"
        );
    });
}

/// Issue #1339: a flush-only loop yields. Each `start_seek` leaves a completed op in flight;
/// `flush` waits on it, which in tokio polls the `spawn_blocking` `JoinHandle` and spends a coop
/// budget unit. The loop is bounded so a flush that never yields makes the task complete.
#[test]
fn coop_flush_only() {
    run(async {
        const FLUSHES: usize = 10_000;
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();
        let mut file = File::from_std(std::fs::File::open(tempfile.path()).unwrap());

        let mut task = task::spawn(async move {
            for _ in 0..FLUSHES {
                tokio::io::AsyncSeek::start_seek(
                    std::pin::Pin::new(&mut file),
                    std::io::SeekFrom::Start(0),
                )
                .unwrap();
                file.flush().await.unwrap();
            }
        });

        assert!(
            task.poll().is_pending(),
            "did not yield: {FLUSHES} flushes completed in one poll without a Pending (#1339)"
        );
    });
}

#[test]
#[cfg_attr(
    target_os = "emscripten",
    ignore = "emscripten libc does not implement dup()/try_clone()"
)]
fn write_to_clone() {
    run(async {
        let tempfile = tempfile();

        let file = File::create(tempfile.path()).await.unwrap();
        let mut clone = file.try_clone().await.unwrap();

        clone.write_all(HELLO).await.unwrap();
        clone.flush().await.unwrap();

        let contents = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(contents, HELLO);
    });
}

#[test]
fn write_into_std() {
    run(async {
        let tempfile = tempfile();

        let file = File::create(tempfile.path()).await.unwrap();
        let mut std_file = file.into_std().await;

        std_file.write_all(HELLO).unwrap();

        let contents = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(contents, HELLO);
    });
}

#[test]
fn write_into_std_immediate() {
    run(async {
        let tempfile = tempfile();

        let file = File::create(tempfile.path()).await.unwrap();
        let mut std_file = file.try_into_std().unwrap();

        std_file.write_all(HELLO).unwrap();

        let contents = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(contents, HELLO);
    });
}

#[test]
fn read_file_from_std() {
    run(async {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();

        let std_file = std::fs::File::open(tempfile.path()).unwrap();
        let mut file = File::from(std_file);

        let mut buf = [0; 1024];
        let n = file.read(&mut buf).await.unwrap();
        assert_eq!(n, HELLO.len());
        assert_eq!(&buf[..n], HELLO);
    });
}

#[test]
fn empty_read() {
    run(async {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();

        let mut file = File::open(tempfile.path()).await.unwrap();

        // Perform an empty read and get a length of zero.
        assert!(matches!(file.read(&mut []).now_or_never(), Some(Ok(0))));

        // Check that we don't get EOF on the next read.
        let mut buf = [0; 1024];
        let n = file.read(&mut buf).await.unwrap();

        assert_eq!(n, HELLO.len());
        assert_eq!(&buf[..n], HELLO);
    });
}

#[test]
fn set_max_buf_size_read() {
    run(async {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();
        let mut file = File::open(tempfile.path()).await.unwrap();
        let mut buf = [0; 1024];
        file.set_max_buf_size(1);

        // A single read operation reads a maximum of 1 byte.
        assert_eq!(file.read(&mut buf).await.unwrap(), 1);
    });
}

#[test]
fn set_max_buf_size_write() {
    run(async {
        let tempfile = tempfile();
        let mut file = File::create(tempfile.path()).await.unwrap();
        file.set_max_buf_size(1);

        // A single write operation writes a maximum of 1 byte.
        assert_eq!(file.write(HELLO).await.unwrap(), 1);
    });
}

#[test]
#[should_panic(expected = "`max_buf_size` must be greater than 0")]
fn set_max_buf_size_panics_on_zero() {
    run(async {
        let tempfile = tempfile();
        let mut file = File::open(tempfile.path()).await.unwrap();
        file.set_max_buf_size(0);
    });
}

#[test]
#[cfg_attr(miri, ignore)]
#[cfg(unix)]
fn file_debug_fmt() {
    run(async {
        let tempfile = tempfile();

        let file = File::open(tempfile.path()).await.unwrap();

        assert_eq!(
            &format!("{file:?}")[0..33],
            "tokio::fs::File { std: File { fd:"
        );
    });
}

#[test]
#[cfg(windows)]
fn file_debug_fmt() {
    run(async {
        let tempfile = tempfile();

        let file = File::open(tempfile.path()).await.unwrap();

        assert_eq!(
            &format!("{:?}", file)[0..37],
            "tokio::fs::File { std: File { handle:"
        );
    });
}

#[test]
#[cfg(unix)]
fn unix_fd_is_valid() {
    run(async {
        use std::os::unix::io::AsRawFd;
        let tempfile = tempfile();

        let file = File::create(tempfile.path()).await.unwrap();
        assert!(file.as_raw_fd() as u64 > 0);
    });
}

#[test]
#[cfg(unix)]
fn read_file_from_unix_fd() {
    run(async {
        use std::os::unix::io::{FromRawFd, IntoRawFd};

        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();

        let file1 = File::open(tempfile.path()).await.unwrap();
        let raw_fd = file1.into_std().await.into_raw_fd();
        assert!(raw_fd > 0);

        let mut file2 = unsafe { File::from_raw_fd(raw_fd) };

        let mut buf = [0; 1024];
        let n = file2.read(&mut buf).await.unwrap();
        assert_eq!(n, HELLO.len());
        assert_eq!(&buf[..n], HELLO);
    });
}

#[test]
#[cfg(windows)]
fn windows_handle() {
    run(async {
        use std::os::windows::io::AsRawHandle;
        let tempfile = tempfile();

        let file = File::create(tempfile.path()).await.unwrap();
        assert!(file.as_raw_handle() as u64 > 0);
    });
}
