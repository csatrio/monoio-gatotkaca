//! `tokio::gk::splice` (static-file tier T2): a `tokio::fs::File` range spliced into a tokio
//! `TcpStream` (page cache → pipe → socket, `IORING_OP_SPLICE`), checked against the invariants of
//! the engine module (`monoio/src/net/splice_send.rs`) through the shim's API:
//!
//! - integrity: empty, 1 byte, 64 KiB - 1 and more than 1 MiB (several pipe loads), each at a
//!   seeded unaligned offset; the peer gets exactly `file[offset..offset + len]`;
//! - the pollable `SpliceFileTo` (`poll_send`, `sent`, `remaining`);
//! - a file truncated mid-transfer fails it with `UnexpectedEof` (no hang), after exactly the
//!   bytes before the new end;
//! - a transfer dropped mid-way, a failed one and one whose peer is gone never give their pipe
//!   back to the `PipePool`; a completed one does, and the next transfer reuses it;
//! - writes (plain, zero-copy, a zero-copy send still in flight) before the splice reach the peer
//!   first, in order;
//! - the futures are `Send` and run in spawned tasks (current-thread and multi-thread runtimes).
//!
//! The pool is per thread: the checks of `PipePool::idle()` run on current-thread runtimes, whose
//! tasks (and the splice ops) all run on the test's thread. A "stalled" transfer is one to a peer
//! that does not read, over small socket buffers: it cannot complete before the peer reads.
//! Every wait is bounded (`tokio::time::timeout` as a hang guard only).
//!
//! Miri does not apply: these are real io_uring / splice syscalls.
#![warn(rust_2018_idioms)]
#![cfg(all(
    target_os = "linux",
    feature = "net",
    feature = "fs",
    feature = "macros",
    feature = "io-util",
    feature = "rt",
    feature = "rt-multi-thread",
    feature = "time",
    feature = "gk"
))]

use std::future::{poll_fn, Future};
use std::io::{self, IoSlice};
use std::net::{SocketAddr, TcpStream as StdTcpStream};
use std::path::PathBuf;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use socket2::{Domain, Socket, Type};
use tokio::fs::File;
use tokio::gk::splice::{splice_file, splice_file_to, PipePool, SpliceFileTo};
use tokio::gk::zc::TcpStreamZcExt;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;
/// Size of the test files: a few pipe loads (a pipe holds at most 1 MiB).
const FILE_LEN: usize = 8 * MIB;

// The transfer state machine moves between threads with its task.
const _: fn() = || {
    fn send<T: Send>() {}
    send::<SpliceFileTo>();
};

// The `splice_file_to` future over a tokio `TcpStream` is `Send` (hyper's executor spawns it).
const _: for<'a, 'b> fn(&'a File, &'b mut TcpStream) = |file, stream| {
    fn send<T: Send>(_: &T) {}
    send(&splice_file_to(file, 0, 1, stream));
};

/// Bounds a wait that must end: a hang fails the test by name instead of blocking it.
async fn guard<F: Future>(what: &str, f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(20), f)
        .await
        .unwrap_or_else(|_| panic!("{what}: timed out (hang)"))
}

fn pattern(len: usize, seed: u32) -> Vec<u8> {
    let mut x = seed.wrapping_mul(2_654_435_761) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x as u8
        })
        .collect()
}

/// Seeded offsets: odd, so never page-aligned.
struct Rng(u64);

impl Rng {
    fn offset(&mut self, below: usize) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % below as u64) | 1
    }
}

/// A file with known content under the temp dir, removed on drop.
struct TestFile {
    path: PathBuf,
    data: Vec<u8>,
}

impl TestFile {
    fn new(name: &str, len: usize, seed: u32) -> TestFile {
        let path =
            std::env::temp_dir().join(format!("gk_splice_{}_{name}_{seed}", std::process::id()));
        let data = pattern(len, seed);
        std::fs::write(&path, &data).unwrap();
        TestFile { path, data }
    }

    async fn open(&self) -> File {
        File::open(&self.path).await.unwrap()
    }

    fn range(&self, offset: u64, len: usize) -> &[u8] {
        &self.data[offset as usize..offset as usize + len]
    }

    fn truncate(&self, len: u64) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(&self.path)
            .unwrap()
            .set_len(len)
            .unwrap();
    }
}

impl Drop for TestFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// A connected loopback pair of tokio streams, `(sender, peer)` (call inside the runtime).
/// `small`: 64 KiB `SO_SNDBUF` on the sender and 64 KiB `SO_RCVBUF` on the listener before
/// `listen` (the peer's window stays small from the handshake on), so less than 1 MiB fits in
/// flight and a transfer of a few MiB stalls until the peer reads.
fn pair(small: bool) -> (TcpStream, TcpStream) {
    let listener = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    if small {
        listener.set_recv_buffer_size(64 * KIB).unwrap();
    }
    listener
        .bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into())
        .unwrap();
    listener.listen(1).unwrap();
    let addr = listener.local_addr().unwrap().as_socket().unwrap();
    let listener: std::net::TcpListener = listener.into();

    let client = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    if small {
        client.set_send_buffer_size(64 * KIB).unwrap();
    }
    client.connect(&addr.into()).unwrap();
    let client: StdTcpStream = client.into();
    let (peer, _) = listener.accept().unwrap();
    client.set_nonblocking(true).unwrap();
    peer.set_nonblocking(true).unwrap();
    (
        TcpStream::from_std(client).unwrap(),
        TcpStream::from_std(peer).unwrap(),
    )
}

/// The peer reads to EOF in its own task; the bytes come back from the handle.
fn read_all(mut peer: TcpStream) -> JoinHandle<io::Result<Vec<u8>>> {
    tokio::spawn(async move {
        let mut got = Vec::new();
        peer.read_to_end(&mut got).await?;
        Ok(got)
    })
}

/// Everything the peer read until EOF.
async fn peer_bytes(reader: JoinHandle<io::Result<Vec<u8>>>) -> Vec<u8> {
    guard("peer read_to_end", reader).await.unwrap().unwrap()
}

/// Shuts the sender down (FIN) and returns everything the peer read.
async fn finish(mut s: TcpStream, reader: JoinHandle<io::Result<Vec<u8>>>) -> Vec<u8> {
    guard("shutdown", s.shutdown()).await.unwrap();
    drop(s);
    peer_bytes(reader).await
}

fn assert_bytes(got: &[u8], want: &[u8], what: &str) {
    if got != want {
        let first = got.iter().zip(want).position(|(a, b)| a != b);
        panic!(
            "{what}: peer got {} bytes, want {}; first difference at {first:?}",
            got.len(),
            want.len()
        );
    }
}

/// One complete transfer on a fresh connection with a reading peer: the pool keeps one pipe.
async fn seed_pool(file: &File, f: &TestFile) {
    let (mut s, peer) = pair(false);
    let reader = read_all(peer);
    guard("seed transfer", splice_file_to(file, 3, 1000, &mut s))
        .await
        .unwrap();
    assert_bytes(&finish(s, reader).await, f.range(3, 1000), "seed transfer");
    assert_eq!(PipePool::idle(), 1, "a completed transfer returns its pipe");
}

/// Polls `t` until it has sent something and is `Pending` again: the peer reads nothing and the
/// socket buffers are small, so it is stuck there (see `pair`). Panics if it ends instead.
async fn drive_until_sending(t: &mut SpliceFileTo, s: &mut TcpStream) {
    let ended = guard(
        "first bytes of the transfer",
        poll_fn(|cx| match t.poll_send(cx, s) {
            Poll::Ready(r) => Poll::Ready(Some(r)),
            Poll::Pending if t.sent() > 0 => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }),
    )
    .await;
    if let Some(r) = ended {
        panic!(
            "the transfer ended while the peer reads nothing: {r:?} after {} bytes",
            t.sent()
        );
    }
}

/// 1. Integrity of `splice_file_to`: len 0 (nothing sent, no pipe taken), 1, 64 KiB - 1 and
///    2 MiB + 4093 (several pipe loads), each at a seeded unaligned offset on its own connection;
///    the peer gets exactly `file[offset..offset + len]`. The first completed transfer leaves one
///    pipe in the pool and the next ones reuse it.
#[tokio::test]
async fn integrity_at_unaligned_offsets() {
    PipePool::clear();
    let f = TestFile::new("integrity", FILE_LEN, 1);
    let file = f.open().await;
    let mut rng = Rng(0x5eed_1234_abcd_0001);

    for len in [0usize, 1, 64 * KIB - 1, 2 * MIB + 4093] {
        let offset = rng.offset(FILE_LEN - len);
        assert_ne!(offset % 4096, 0);
        let idle = PipePool::idle();
        let (mut s, peer) = pair(false);
        let reader = read_all(peer);
        guard(
            "splice_file_to",
            splice_file_to(&file, offset, len as u64, &mut s),
        )
        .await
        .unwrap_or_else(|e| panic!("len {len} at {offset}: {e}"));
        if len == 0 {
            assert_eq!(PipePool::idle(), idle, "len 0 took a pipe");
        } else {
            assert_eq!(PipePool::idle(), 1, "len {len}: the pipe went back once");
        }
        let got = finish(s, reader).await;
        assert_bytes(
            &got,
            f.range(offset, len),
            &format!("len {len} at {offset}"),
        );
    }
}

/// 2. The poll API: `splice_file` submits nothing before its first `poll_send` (no pipe taken),
///    then `poll_send` through `poll_fn` until `Ready(Ok)`: `sent()` is the length, nothing
///    remains, the pipe is back, a further poll repeats `Ok`, and the peer has the exact range.
#[tokio::test]
async fn poll_send_state_machine() {
    PipePool::clear();
    let f = TestFile::new("poll", FILE_LEN, 2);
    let file = f.open().await;
    let offset = Rng(0x5eed_0002).offset(MIB);
    let len = 3 * MIB + 17;

    let unused = splice_file(&file, offset, len as u64);
    assert_eq!(unused.sent(), 0);
    assert_eq!(unused.remaining(), len as u64);
    drop(unused);
    assert_eq!(PipePool::idle(), 0, "an unpolled transfer took a pipe");

    let (mut s, peer) = pair(false);
    let reader = read_all(peer);
    let mut t = splice_file(&file, offset, len as u64);
    guard("poll_send", poll_fn(|cx| t.poll_send(cx, &mut s)))
        .await
        .unwrap();
    assert_eq!(t.sent(), len as u64);
    assert_eq!(t.remaining(), 0);
    assert_eq!(PipePool::idle(), 1);
    let again = poll_fn(|cx| Poll::Ready(t.poll_send(cx, &mut s))).await;
    assert!(
        matches!(again, Poll::Ready(Ok(()))),
        "a completed transfer polled again: {again:?}"
    );
    let got = finish(s, reader).await;
    assert_bytes(&got, f.range(offset, len), "poll_send");
}

/// 3. A file truncated while the transfer is stalled (the peer reads nothing yet): once the peer
///    reads, the transfer fails with `UnexpectedEof` instead of waiting, after exactly the bytes
///    up to the new end; the peer gets those bytes, then EOF; the pipe is not given back.
#[tokio::test]
async fn truncated_file_fails_with_unexpected_eof() {
    PipePool::clear();
    let f = TestFile::new("truncate", FILE_LEN, 3);
    let file = f.open().await;
    seed_pool(&file, &f).await;

    let offset = Rng(0x5eed_0003).offset(64 * KIB);
    let len = 6 * MIB;
    // Far past what fits in flight before the peer reads (pipe + socket buffers < 1.5 MiB).
    let new_end = offset + 3 * MIB as u64 + 777;

    let (mut s, peer) = pair(true);
    let mut t = splice_file(&file, offset, len as u64);
    drive_until_sending(&mut t, &mut s).await;
    assert_eq!(PipePool::idle(), 0, "the transfer holds the pooled pipe");
    assert!(t.sent() < new_end - offset, "sent {}", t.sent());

    f.truncate(new_end);
    let reader = read_all(peer);
    let err = guard("truncated transfer", poll_fn(|cx| t.poll_send(cx, &mut s)))
        .await
        .expect_err("a truncated file must fail the transfer");
    assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "{err}");
    assert_eq!(t.sent(), new_end - offset, "the bytes before the new end");
    assert_eq!(PipePool::idle(), 0, "a failed transfer returned its pipe");
    let again = poll_fn(|cx| Poll::Ready(t.poll_send(cx, &mut s))).await;
    assert!(
        matches!(again, Poll::Ready(Err(_))),
        "a failed transfer polled again: {again:?}"
    );

    // The stream's output is cut: close it. The peer sees exactly the bytes before the new end.
    drop(t);
    drop(s);
    let got = peer_bytes(reader).await;
    assert!(got.len() < len, "the peer got the whole range");
    assert_bytes(
        &got,
        &f.data[offset as usize..new_end as usize],
        "truncated transfer",
    );
}

/// 3b. Ranges that cannot be sent fail at once: past the end of the file (`UnexpectedEof`, the
///     pipe it took is closed) and `offset + len` above `i64::MAX` (`InvalidInput`, before any
///     pipe is taken).
#[tokio::test]
async fn range_past_the_end_and_overflow_fail_fast() {
    PipePool::clear();
    let f = TestFile::new("range", 64 * KIB, 4);
    let file = f.open().await;
    seed_pool(&file, &f).await;

    let (mut s, peer) = pair(false);
    let reader = read_all(peer);
    let err = guard(
        "overflow",
        splice_file_to(&file, i64::MAX as u64 - 5, 10, &mut s),
    )
    .await
    .expect_err("offset + len above i64::MAX");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
    assert_eq!(PipePool::idle(), 1, "the overflow check took a pipe");

    let err = guard(
        "past the end",
        splice_file_to(&file, 64 * KIB as u64 + 9, 100, &mut s),
    )
    .await
    .expect_err("a range past the end of the file");
    assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "{err}");
    assert_eq!(PipePool::idle(), 0, "a failed transfer returned its pipe");

    let got = finish(s, reader).await;
    assert!(got.is_empty(), "{} bytes sent", got.len());
}

/// 4. Transfers dropped mid-way (the `splice_file_to` future after its bounded wait timed out,
///    and a `SpliceFileTo` stalled after its first bytes): their pipes are closed, not pooled,
///    and each cut stream carries a prefix of the range. A fresh connection then gets an intact
///    range; its new pipe goes back to the pool and the next transfer reuses it.
#[tokio::test]
async fn dropped_transfer_closes_its_pipe_then_pool_reuse() {
    PipePool::clear();
    let f = TestFile::new("drop", FILE_LEN, 5);
    let file = f.open().await;
    seed_pool(&file, &f).await;
    let mut rng = Rng(0x5eed_0005);
    let len = 6 * MIB;

    // (a) The future, dropped when the timeout gives up on it (the peer reads nothing).
    let offset = rng.offset(64 * KIB);
    let (mut s, peer) = pair(true);
    let r = tokio::time::timeout(
        Duration::from_millis(200),
        splice_file_to(&file, offset, len as u64, &mut s),
    )
    .await;
    assert!(r.is_err(), "the stalled transfer completed: {r:?}");
    assert_eq!(PipePool::idle(), 0, "a dropped transfer returned its pipe");
    let reader = read_all(peer);
    drop(s);
    let got = peer_bytes(reader).await;
    assert!(got.len() < len, "the peer got the whole range");
    assert_bytes(&got, f.range(offset, got.len()), "dropped future (prefix)");

    // (b) The state machine, dropped once it has sent bytes and waits for the socket.
    let offset = rng.offset(64 * KIB);
    let (mut s, peer) = pair(true);
    let mut t = splice_file(&file, offset, len as u64);
    drive_until_sending(&mut t, &mut s).await;
    let sent = t.sent();
    drop(t);
    assert_eq!(PipePool::idle(), 0, "a dropped transfer returned its pipe");
    let reader = read_all(peer);
    drop(s);
    let got = peer_bytes(reader).await;
    assert!(
        got.len() as u64 >= sent && got.len() < len,
        "peer got {}, sent {sent}",
        got.len()
    );
    assert_bytes(
        &got,
        f.range(offset, got.len()),
        "dropped transfer (prefix)",
    );

    // (c) A fresh connection: a new pipe, intact data, the pipe back in the pool and reused.
    for round in 0..2 {
        let offset = rng.offset(MIB);
        let len = 2 * MIB + 333;
        let (mut s, peer) = pair(false);
        let reader = read_all(peer);
        guard(
            "transfer after the drops",
            splice_file_to(&file, offset, len as u64, &mut s),
        )
        .await
        .unwrap();
        assert_eq!(
            PipePool::idle(),
            1,
            "round {round}: the pipe went back once"
        );
        let got = finish(s, reader).await;
        assert_bytes(&got, f.range(offset, len), "after the drops");
    }
}

/// 5. The peer closes (with unread data: a reset) while the transfer is stalled: the transfer
///    fails with `BrokenPipe` or `ConnectionReset`, without hanging, and does not pool its pipe.
#[tokio::test]
async fn peer_close_fails_the_transfer() {
    PipePool::clear();
    let f = TestFile::new("peer_close", FILE_LEN, 6);
    let file = f.open().await;
    seed_pool(&file, &f).await;

    let offset = Rng(0x5eed_0006).offset(64 * KIB);
    let (mut s, peer) = pair(true);
    let mut t = splice_file(&file, offset, 6 * MIB as u64);
    drive_until_sending(&mut t, &mut s).await;
    drop(peer);
    let err = guard(
        "transfer to a closed peer",
        poll_fn(|cx| t.poll_send(cx, &mut s)),
    )
    .await
    .expect_err("the peer is gone");
    assert!(
        matches!(
            err.kind(),
            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
        ),
        "{err} ({:?})",
        err.kind()
    );
    assert_eq!(PipePool::idle(), 0, "a failed transfer returned its pipe");
}

/// 6a. A plain `write_all` before the splice and another after it: the peer gets the header, the
///     file range, the trailer, in that order.
#[tokio::test]
async fn write_all_then_splice_in_order() {
    let f = TestFile::new("order_plain", FILE_LEN, 7);
    let file = f.open().await;
    let offset = Rng(0x5eed_0007).offset(MIB);
    let len = MIB + 4097;
    let header = pattern(1000, 70);
    let trailer = pattern(333, 71);

    let (mut s, peer) = pair(false);
    let reader = read_all(peer);
    s.write_all(&header).await.unwrap();
    guard(
        "splice after write_all",
        splice_file_to(&file, offset, len as u64, &mut s),
    )
    .await
    .unwrap();
    s.write_all(&trailer).await.unwrap();
    let got = finish(s, reader).await;
    let want = [&header[..], f.range(offset, len), &trailer[..]].concat();
    assert_bytes(&got, &want, "header, file, trailer");
}

/// 6b. A completed zero-copy send (`write_bytes_zc`) before the splice: its bytes come first.
#[tokio::test]
async fn zc_write_then_splice_in_order() {
    let f = TestFile::new("order_zc", FILE_LEN, 8);
    let file = f.open().await;
    let offset = Rng(0x5eed_0008).offset(MIB);
    let len = MIB + 1;
    let payload = Bytes::from(pattern(64 * KIB, 80));

    let (mut s, peer) = pair(false);
    let reader = read_all(peer);
    let mut done = 0;
    while done < payload.len() {
        let n = guard("write_bytes_zc", s.write_bytes_zc(payload.slice(done..)))
            .await
            .unwrap();
        assert_ne!(n, 0);
        done += n;
    }
    guard(
        "splice after a zc send",
        splice_file_to(&file, offset, len as u64, &mut s),
    )
    .await
    .unwrap();
    let got = finish(s, reader).await;
    let want = [&payload[..], f.range(offset, len)].concat();
    assert_bytes(&got, &want, "zc payload, file");
}

/// 6c. A lent zero-copy write still in flight (`Pending`, its future dropped) when the splice
///     starts: the splice waits for that send to settle, so the sent part of the payload reaches
///     the peer before the file range. The retried write then reports the count once.
#[tokio::test]
async fn in_flight_zc_write_goes_before_the_splice() {
    let f = TestFile::new("order_inflight", FILE_LEN, 9);
    let file = f.open().await;
    let offset = Rng(0x5eed_0009).offset(MIB);
    let len = 2 * MIB + 5;
    let payload = Bytes::from(pattern(64 * KIB, 90));

    let (mut s, peer) = pair(false);
    let reader = read_all(peer);
    assert!(s.zc_lender().lend(&payload));
    let bufs = [IoSlice::new(&payload)];
    let p = poll_fn(|cx| Poll::Ready(Pin::new(&mut s).poll_write_vectored(cx, &bufs))).await;
    assert!(p.is_pending(), "first poll of a lent write: {p:?}");

    guard(
        "splice behind a zc send",
        splice_file_to(&file, offset, len as u64, &mut s),
    )
    .await
    .unwrap();
    let n = guard(
        "retried zc write",
        poll_fn(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)),
    )
    .await
    .unwrap();
    assert!(n > 0 && n <= payload.len(), "n = {n}");
    let got = finish(s, reader).await;
    let want = [&payload[..n], f.range(offset, len)].concat();
    assert_bytes(&got, &want, "in-flight zc payload, file");
}

/// 8a. `tokio::spawn` of a transfer (the future must be `Send`) on the current-thread runtime:
///     the task owns the file and the stream; the peer gets the exact range.
#[tokio::test]
async fn spawned_transfer() {
    let f = TestFile::new("spawn", FILE_LEN, 10);
    let file = f.open().await;
    let offset = Rng(0x5eed_000a).offset(MIB);
    let len = 2 * MIB + 99;

    let (s, peer) = pair(false);
    let reader = read_all(peer);
    let task = tokio::spawn(async move {
        let mut s = s;
        splice_file_to(&file, offset, len as u64, &mut s).await?;
        Ok::<_, io::Error>(s)
    });
    let s = guard("spawned transfer", task).await.unwrap().unwrap();
    let got = finish(s, reader).await;
    assert_bytes(&got, f.range(offset, len), "spawned transfer");
}

/// 8b. Accepted-then-spawned, as a server does it, on a multi-thread runtime: four transfers,
///     each stream and file handle made on the test's thread and moved into a task on a worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawned_transfers_on_multi_thread_runtime() {
    let f = TestFile::new("spawn_mt", FILE_LEN, 11);
    let mut rng = Rng(0x5eed_000b);
    let mut tasks = Vec::new();
    for i in 0..4 {
        let offset = rng.offset(MIB);
        let len = MIB + 1000 * i + 1;
        let file = f.open().await;
        let (s, peer) = pair(false);
        let reader = read_all(peer);
        let task = tokio::spawn(async move {
            let mut s = s;
            splice_file_to(&file, offset, len as u64, &mut s).await?;
            s.shutdown().await?;
            Ok::<_, io::Error>(())
        });
        tasks.push((offset, len, task, reader));
    }
    for (offset, len, task, reader) in tasks {
        guard("spawned transfer", task).await.unwrap().unwrap();
        let got = peer_bytes(reader).await;
        assert_bytes(&got, f.range(offset, len), "multi-thread transfer");
    }
}
