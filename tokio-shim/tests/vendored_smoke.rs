//! Smoke tests for the vendored tokio code (`io`, `sync`, `select!`/`join!`/`pin!`) driven by a plain
//! `futures` executor: none of this needs a runtime. The full tokio test subset runs in
//! tokio-shim-tests once the runtime shim (SH-RT) exists.
#![cfg(all(feature = "io-util", feature = "sync", feature = "macros"))]

use futures::executor::block_on;
use std::sync::Arc;
use tokio::io::{
    duplex, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
    BufWriter, ReadBuf,
};
use tokio::sync::{broadcast, mpsc, oneshot, watch, Mutex, Notify, OnceCell, RwLock, Semaphore};

#[test]
fn mpsc_oneshot_roundtrip() {
    block_on(async {
        let (tx, mut rx) = mpsc::channel::<u32>(2);
        let (otx, orx) = oneshot::channel::<&'static str>();
        let producer = async move {
            for i in 0..5 {
                tx.send(i).await.unwrap();
            }
            otx.send("done").unwrap();
        };
        let consumer = async move {
            let mut sum = 0;
            while let Some(v) = rx.recv().await {
                sum += v;
            }
            (sum, orx.await.unwrap())
        };
        let ((), (sum, msg)) = tokio::join!(producer, consumer);
        assert_eq!((sum, msg), (10, "done"));
    });
}

#[test]
fn mutex_rwlock_semaphore_notify_watch_broadcast_oncecell() {
    block_on(async {
        let m = Arc::new(Mutex::new(0));
        *m.lock().await += 1;
        assert_eq!(*m.lock().await, 1);

        let rw = RwLock::new(5);
        {
            let r1 = rw.read().await;
            let r2 = rw.read().await;
            assert_eq!(*r1 + *r2, 10);
        }
        *rw.write().await = 7;
        assert_eq!(*rw.read().await, 7);

        let sem = Semaphore::new(2);
        let p = sem.acquire_many(2).await.unwrap();
        assert!(sem.try_acquire().is_err());
        drop(p);
        assert!(sem.try_acquire().is_ok());

        let n = Notify::new();
        n.notify_one();
        n.notified().await;

        let (wtx, mut wrx) = watch::channel(0);
        wtx.send(3).unwrap();
        wrx.changed().await.unwrap();
        assert_eq!(*wrx.borrow(), 3);

        let (btx, mut b1) = broadcast::channel(4);
        let mut b2 = btx.subscribe();
        btx.send("x").unwrap();
        assert_eq!(b1.recv().await.unwrap(), "x");
        assert_eq!(b2.recv().await.unwrap(), "x");

        let cell = OnceCell::new();
        assert_eq!(*cell.get_or_init(|| async { 42 }).await, 42);
    });
}

#[test]
fn blocking_recv_parks_the_thread() {
    let (tx, mut rx) = mpsc::channel::<u8>(1);
    let t = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(20));
        tx.blocking_send(9).unwrap();
    });
    assert_eq!(rx.blocking_recv(), Some(9));
    t.join().unwrap();
}

#[test]
fn select_is_biased_and_fair() {
    block_on(async {
        let (a, b) = (std::future::ready(1), std::future::ready(2));
        let v = tokio::select! {
            biased;
            x = a => x,
            y = b => y,
        };
        assert_eq!(v, 1);

        let mut seen = [false; 2];
        for _ in 0..200 {
            let v = tokio::select! {
                x = std::future::ready(0usize) => x,
                y = std::future::ready(1usize) => y,
            };
            seen[v] = true;
        }
        assert_eq!(
            seen,
            [true, true],
            "unbiased select! must pick both branches"
        );
    });
}

#[test]
fn io_util_duplex_copy_lines_and_vectored() {
    block_on(async {
        let (mut a, mut b) = duplex(64);
        a.write_all(b"hello\nworld\n").await.unwrap();
        drop(a);
        let mut reader = BufReader::new(&mut b);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(line, "hello\n");
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, b"world\n");

        let mut out = Vec::new();
        {
            let mut w = BufWriter::new(&mut out);
            w.write_all(b"abc").await.unwrap();
            w.flush().await.unwrap();
        }
        assert_eq!(out, b"abc");

        let mut src: &[u8] = b"copy me";
        let mut dst = Vec::new();
        let n = tokio::io::copy(&mut src, &mut dst).await.unwrap();
        assert_eq!((n, &dst[..]), (7, &b"copy me"[..]));
    });
}

#[test]
fn read_buf_uninit_semantics() {
    let mut storage = [std::mem::MaybeUninit::<u8>::uninit(); 8];
    let mut buf = ReadBuf::uninit(&mut storage);
    assert_eq!(buf.remaining(), 8);
    buf.put_slice(b"abcd");
    assert_eq!(buf.filled(), b"abcd");
    assert_eq!(buf.remaining(), 4);
    buf.clear();
    assert!(buf.filled().is_empty());
}

#[test]
fn async_traits_are_object_safe_and_send() {
    fn assert_send<T: Send>() {}
    assert_send::<tokio::io::DuplexStream>();
    assert_send::<tokio::sync::mpsc::Sender<Vec<u8>>>();
    assert_send::<tokio::sync::Notify>();
    let _: Option<Box<dyn AsyncRead + Unpin>> = None;
    let _: Option<Box<dyn AsyncWrite + Unpin>> = None;
}

#[test]
fn pin_macro_and_ready_join() {
    block_on(async {
        let fut = async { 5 };
        tokio::pin!(fut);
        assert_eq!((&mut fut).await, 5);
        let (a, b) = tokio::join!(async { 1 }, async { 2 });
        assert_eq!(a + b, 3);
        let r: Result<(i32, i32), &str> = tokio::try_join!(async { Ok(1) }, async { Ok(2) });
        assert_eq!(r, Ok((1, 2)));
    });
}
