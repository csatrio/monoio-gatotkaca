//! Helpers shared by the ported tokio net tests (`mod support;`): a monoio runtime per test, the
//! `tokio_test` pieces they use (`task::spawn` mock task, `assert_ok!`, `assert_pending!`,
//! `assert_ready_ok!`, after tokio-test 0.4.6, MIT, Copyright (c) Tokio Contributors) and a
//! temporary directory (stands in for `tempfile`).
//!
//! The shim has no tokio runtime yet (SH-RT): `run` replaces `#[tokio::test]`, `monoio::spawn`
//! replaces `tokio::spawn`, `monoio::task::yield_now` replaces `tokio::task::yield_now`.
#![allow(dead_code, unused_macros)]

pub mod panic;

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// Every test is bounded by this.
pub const LIMIT: Duration = Duration::from_secs(20);

/// Runs `f` on a fresh monoio io_uring runtime (timer enabled), bounded by [`LIMIT`].
pub fn run<F: Future>(f: F) -> F::Output {
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(LIMIT, f)
                .await
                .expect("test timed out")
        })
}

/// `tokio_test::task`: poll a future by hand with a waker that records wake-ups.
pub mod task {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};

    struct Flag(AtomicBool);

    impl futures::task::ArcWake for Flag {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            arc_self.0.store(true, Ordering::SeqCst);
        }
    }

    pub struct Spawn<T> {
        flag: Arc<Flag>,
        waker: Waker,
        future: Pin<Box<T>>,
    }

    pub fn spawn<T>(future: T) -> Spawn<T> {
        let flag = Arc::new(Flag(AtomicBool::new(false)));
        Spawn {
            waker: futures::task::waker(flag.clone()),
            flag,
            future: Box::pin(future),
        }
    }

    impl<T: Future> Spawn<T> {
        pub fn poll(&mut self) -> Poll<T::Output> {
            self.flag.0.store(false, Ordering::SeqCst);
            let mut cx = Context::from_waker(&self.waker);
            self.future.as_mut().poll(&mut cx)
        }

        pub fn is_woken(&self) -> bool {
            self.flag.0.load(Ordering::SeqCst)
        }
    }

    impl<T: Future> Future for Spawn<T> {
        type Output = T::Output;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T::Output> {
            self.future.as_mut().poll(cx)
        }
    }
}

macro_rules! assert_ok {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(e) => panic!("assertion failed: Err({:?})", e),
        }
    };
}

macro_rules! assert_err {
    ($e:expr) => {
        match $e {
            Ok(v) => panic!("assertion failed: Ok({:?})", v),
            Err(e) => e,
        }
    };
}

macro_rules! assert_pending {
    ($e:expr) => {
        match $e {
            std::task::Poll::Pending => {}
            std::task::Poll::Ready(v) => panic!("ready; value = {:?}", v),
        }
    };
}

macro_rules! assert_ready_ok {
    ($e:expr) => {
        match $e {
            std::task::Poll::Ready(Ok(v)) => v,
            std::task::Poll::Ready(Err(e)) => panic!("error = {:?}", e),
            std::task::Poll::Pending => panic!("pending"),
        }
    };
}

/// A directory under the system temp dir, removed on drop (`tempfile::TempDir`).
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn tempdir() -> std::io::Result<TempDir> {
    static N: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "tokio-shim-uds-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&path)?;
    Ok(TempDir(path))
}

/// [`run`] for the tests that return `io::Result<()>` (fixes the async block's output type for `?`).
pub fn run_io<F: Future<Output = std::io::Result<()>>>(f: F) -> std::io::Result<()> {
    run(f)
}

/// A file in its own temporary directory (stands in for `tempfile::NamedTempFile`): writable through
/// `std::io::Write`, and `into_file` gives the open `std::fs::File`.
pub struct TempFile {
    _dir: TempDir,
    path: PathBuf,
    file: std::fs::File,
}

impl TempFile {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn into_file(self) -> std::fs::File {
        self.file
    }
}

impl AsRef<Path> for TempFile {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl std::io::Write for TempFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.file.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

pub fn tempfile() -> TempFile {
    let dir = tempdir().unwrap();
    let path = dir.path().join("tempfile");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    TempFile {
        _dir: dir,
        path,
        file,
    }
}
