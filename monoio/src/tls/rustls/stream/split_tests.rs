//! Both halves of split rustls streams in use at the same time, run under miri
//! (`scripts/check/loom-miri.sh`). Miri runs neither io_uring nor ring/aws-lc, so the streams sit
//! on an in-memory transport ([`MemIo`]) polled by a round-robin executor with a no-op waker,
//! and rustls gets a pure-Rust fake crypto provider ([`toy`]).
//!
//! What miri checks here (the aliasing rules on [`Stream`]):
//! - the read and the write future of one stream are alive and suspended at the same time, each
//!   holding its borrow of the stream (and its side state) across `Pending`, and are polled
//!   interleaved: `MemIo` returns `Pending` at least once per call and whenever its pipe is
//!   empty (read) or full (write), so a TLS read stops between buffer refills and a TLS write in
//!   the middle of sending its staging buffer;
//! - the session is shared by both sides: a KeyUpdate queued through `&Stream` (as user code
//!   holding a half can) while the other half is suspended; the peer's read half takes it in, its
//!   write half sends the reply; data still flows both ways afterwards;
//! - a write half's `shutdown` sends close_notify and the peer's read half then reads `Ok(0)`;
//!   dropping one half while the other one is suspended mid-operation;
//! - `reunite` after concurrent use, and the reunited stream used unsplit;
//! - all of it with write coalescing off and on.

use std::{
    cell::{Cell, RefCell, UnsafeCell},
    fmt,
    future::Future,
    io,
    ops::DerefMut,
    pin::Pin,
    ptr,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use rustls::{ClientConnection, ConnectionCommon, ServerConnection};

use super::{Stream, StreamOptions};
use crate::{
    buf::{IoBuf, IoBufMut, IoVecBuf, IoVecBufMut},
    io::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentExt, Split, Splitable},
    tls::io_wrapper::MIN_BUFFER_SIZE,
    BufResult,
};

type Client = Stream<MemIo, ClientConnection>;
type Server = Stream<MemIo, ServerConnection>;

// ---------------------------------------------------------------------------------------------
// In-memory transport
// ---------------------------------------------------------------------------------------------

/// Bytes a pipe holds at most: a writer waits while it is full, until the peer reads. Smaller
/// than a TLS record, so sending one takes several writes interleaved with the peer's reads.
const PIPE_CAP: usize = 4096;

/// Per `MemIo` read, by operation number: the most bytes it moves (uneven, so records arrive in
/// pieces, down to one byte) and how many times it is `Pending` before it tries (at least once:
/// every read suspends). Reads are slower than writes, so the pipes fill up and writers wait.
const IO_READS: [(usize, u32); 5] = [(2048, 1), (1, 3), (1500, 1), (333, 2), (900, 1)];
/// Per `MemIo` write, as `IO_READS`.
const IO_WRITES: [(usize, u32); 5] = [(4096, 1), (1, 1), (4096, 2), (2900, 1), (4096, 1)];

/// Pending at its first `n` polls, then ready (the executor polls again, no waker needed).
struct Yield(u32);

impl Future for Yield {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        if self.0 == 0 {
            Poll::Ready(())
        } else {
            self.0 -= 1;
            Poll::Pending
        }
    }
}

fn yield_once() -> Yield {
    Yield(1)
}

/// One direction of the link: written by one `MemIo`'s write side, read by the peer `MemIo`'s
/// read side. Only borrowed inside one poll, never across an await.
#[derive(Default)]
struct Pipe {
    buf: RefCell<Vec<u8>>,
    /// The writer shut down: reads return `Ok(0)` once `buf` is empty.
    closed: Cell<bool>,
    /// Bytes moved in plus bytes moved out (progress, for the deadlock check).
    moved: Cell<u64>,
}

impl Pipe {
    fn progress(&self) -> u64 {
        self.moved.get() + u64::from(self.closed.get())
    }
}

/// What one side of a `MemIo` did. A side's future holds `&mut` to its own log across its
/// awaits, the way the TLS stream's side futures hold their side state: if the other side's
/// future touched it meanwhile, miri would report it.
#[derive(Debug, Default)]
struct SideLog {
    ops: usize,
    bytes: u64,
    /// Polls that found the pipe empty (read side) or full (write side).
    waits: u64,
}

/// An in-memory duplex transport (no runtime: miri cannot run io_uring).
struct MemIo {
    rx: Rc<Pipe>,
    tx: Rc<Pipe>,
    /// Read side only.
    rd: UnsafeCell<SideLog>,
    /// Write side only.
    wr: UnsafeCell<SideLog>,
}

impl MemIo {
    fn new(rx: Rc<Pipe>, tx: Rc<Pipe>) -> Self {
        Self {
            rx,
            tx,
            rd: UnsafeCell::default(),
            wr: UnsafeCell::default(),
        }
    }

    /// # Safety
    ///
    /// Read side: no other read-side future of this `MemIo` is alive while this one is, and
    /// nothing else touches `rd` meanwhile (`Split`'s caller contract, or `&mut self`).
    async unsafe fn do_read<T: IoBufMut>(&self, mut buf: T) -> BufResult<usize, T> {
        // SAFETY: by this function's contract the read side is unique, and only the read side
        // uses `rd`; the `&mut` is held across the awaits below on purpose.
        let log = unsafe { &mut *self.rd.get() };
        log.ops += 1;
        let (limit, yields) = IO_READS[log.ops % IO_READS.len()];
        Yield(yields).await;
        loop {
            let n = {
                let mut pipe = self.rx.buf.borrow_mut();
                let n = pipe.len().min(buf.bytes_total()).min(limit);
                // SAFETY: `buf` has `bytes_total` writable bytes at `write_ptr`, the pipe has
                // `pipe.len()` initialized ones, `n` is at most both, and the two do not overlap
                // (the pipe owns its `Vec`); `set_init(n)` covers exactly the bytes just written.
                unsafe {
                    ptr::copy_nonoverlapping(pipe.as_ptr(), buf.write_ptr(), n);
                    buf.set_init(n);
                }
                pipe.drain(..n);
                n
            };
            if n > 0 || self.rx.closed.get() || buf.bytes_total() == 0 {
                log.bytes += n as u64;
                self.rx.moved.set(self.rx.moved.get() + n as u64);
                return (Ok(n), buf);
            }
            log.waits += 1;
            yield_once().await;
        }
    }

    /// # Safety
    ///
    /// Write side: no other write-side future of this `MemIo` is alive while this one is, and
    /// nothing else touches `wr` meanwhile (`Split`'s caller contract, or `&mut self`).
    async unsafe fn do_write<T: IoBuf>(&self, buf: T) -> BufResult<usize, T> {
        // SAFETY: as in `do_read`, for the write side and `wr`.
        let log = unsafe { &mut *self.wr.get() };
        log.ops += 1;
        let (limit, yields) = IO_WRITES[log.ops % IO_WRITES.len()];
        Yield(yields).await;
        loop {
            if self.tx.closed.get() {
                return (Err(io::ErrorKind::BrokenPipe.into()), buf);
            }
            let len = buf.bytes_init();
            let n = {
                let mut pipe = self.tx.buf.borrow_mut();
                let n = (PIPE_CAP - pipe.len()).min(len).min(limit);
                if n > 0 {
                    // SAFETY: `buf` holds `bytes_init` (>= `n`) initialized bytes at `read_ptr`
                    // and is not written while this slice lives.
                    pipe.extend_from_slice(unsafe {
                        std::slice::from_raw_parts(buf.read_ptr(), n)
                    });
                }
                n
            };
            if n > 0 || len == 0 {
                log.bytes += n as u64;
                self.tx.moved.set(self.tx.moved.get() + n as u64);
                return (Ok(n), buf);
            }
            log.waits += 1;
            yield_once().await;
        }
    }

    /// # Safety
    ///
    /// As for `do_write`.
    async unsafe fn do_flush(&self) -> io::Result<()> {
        // SAFETY: as in `do_write`.
        let log = unsafe { &mut *self.wr.get() };
        log.ops += 1;
        yield_once().await;
        Ok(())
    }

    /// # Safety
    ///
    /// As for `do_write`.
    async unsafe fn do_shutdown(&self) -> io::Result<()> {
        // SAFETY: as in `do_write`.
        let log = unsafe { &mut *self.wr.get() };
        log.ops += 1;
        yield_once().await;
        self.tx.closed.set(true);
        Ok(())
    }
}

impl fmt::Debug for MemIo {
    // Only the pipes: `rd` and `wr` belong to the side futures, and `Stream`'s `Debug` may run
    // (through a half's `as_ref`) while they are suspended.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let len = |p: &Pipe| p.buf.try_borrow().map(|b| b.len()).ok();
        f.debug_struct("MemIo")
            .field("rx_buffered", &len(&self.rx))
            .field("tx_buffered", &len(&self.tx))
            .finish_non_exhaustive()
    }
}

// SAFETY: the read-side methods touch only `rd` and the `rx` pipe, the write-side methods only
// `wr` and the `tx` pipe, and the safe `&self` methods (`Debug`) only the pipes. `rd` and `wr`
// are side-private: `Split`'s caller contract (one future per side, no `&mut MemIo`) makes the
// `&mut` each side future holds to its own unique. A pipe is shared with the peer `MemIo`'s
// opposite side (and `Debug`), but only through its `RefCell`/`Cell`s within one poll, never
// across an await. `MemIo` is `!Sync` (`UnsafeCell`, `Rc`), so all of this is on one thread.
unsafe impl Split for MemIo {
    async unsafe fn read_shared<T: IoBufMut>(&self, buf: T) -> BufResult<usize, T> {
        // SAFETY: read side, under `Split`'s caller contract (forwarded by this method's).
        unsafe { self.do_read(buf) }.await
    }

    async unsafe fn readv_shared<T: IoVecBufMut>(&self, _buf: T) -> BufResult<usize, T> {
        unreachable!("the TLS stream does no vectored IO on its transport")
    }

    async unsafe fn write_shared<T: IoBuf>(&self, buf: T) -> BufResult<usize, T> {
        // SAFETY: write side, under `Split`'s caller contract (forwarded by this method's).
        unsafe { self.do_write(buf) }.await
    }

    async unsafe fn writev_shared<T: IoVecBuf>(&self, _buf: T) -> BufResult<usize, T> {
        unreachable!("the TLS stream does no vectored IO on its transport")
    }

    async unsafe fn flush_shared(&self) -> io::Result<()> {
        // SAFETY: as in `write_shared`.
        unsafe { self.do_flush() }.await
    }

    async unsafe fn shutdown_shared(&self) -> io::Result<()> {
        // SAFETY: as in `write_shared`.
        unsafe { self.do_shutdown() }.await
    }
}

// The unsplit stream (handshake, after `reunite`) uses these.
impl AsyncReadRent for MemIo {
    async fn read<T: IoBufMut>(&mut self, buf: T) -> BufResult<usize, T> {
        // SAFETY: the future borrows `self` mutably: it is the only future of this `MemIo`.
        unsafe { self.do_read(buf) }.await
    }

    async fn readv<T: IoVecBufMut>(&mut self, _buf: T) -> BufResult<usize, T> {
        unreachable!("the TLS stream does no vectored IO on its transport")
    }
}

impl AsyncWriteRent for MemIo {
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        // SAFETY: as in `read`.
        unsafe { self.do_write(buf) }.await
    }

    async fn writev<T: IoVecBuf>(&mut self, _buf: T) -> BufResult<usize, T> {
        unreachable!("the TLS stream does no vectored IO on its transport")
    }

    async fn flush(&mut self) -> io::Result<()> {
        // SAFETY: as in `read`.
        unsafe { self.do_flush() }.await
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        // SAFETY: as in `read`.
        unsafe { self.do_shutdown() }.await
    }
}

/// The two pipes between a client and a server `MemIo`.
struct Link {
    c2s: Rc<Pipe>,
    s2c: Rc<Pipe>,
}

impl Link {
    fn progress(&self) -> u64 {
        self.c2s.progress() + self.s2c.progress()
    }
}

/// A client and a server transport joined by two pipes.
fn mem_link() -> (MemIo, MemIo, Link) {
    let (c2s, s2c) = (Rc::new(Pipe::default()), Rc::new(Pipe::default()));
    let client = MemIo::new(s2c.clone(), c2s.clone());
    let server = MemIo::new(c2s.clone(), s2c.clone());
    (client, server, Link { c2s, s2c })
}

// ---------------------------------------------------------------------------------------------
// Executor
// ---------------------------------------------------------------------------------------------

/// Rounds in a row in which no byte moves and no future finishes that mean a deadlock: every
/// await in these tests ends in a `MemIo` yield, which lets its future move bytes (if it can)
/// within a few polls.
const IDLE_ROUNDS: u32 = 64;
/// Rounds after which a phase counts as a livelock (the longest takes about a hundred).
const MAX_ROUNDS: u32 = 100_000;

#[derive(Debug)]
struct Rounds {
    total: u32,
    /// Rounds in which every future was pending (all suspended at once, borrows held).
    all_pending: u32,
}

/// A tuple of pinned futures of different types, polled in order (a tuple and this trait, not an
/// array of trait objects).
trait Futures<const N: usize> {
    /// Poll every future not `done` yet, in order; `(pending, finished)`: how many are still
    /// pending, and whether one finished in this pass.
    fn poll_each(&mut self, cx: &mut Context<'_>, done: &mut [bool; N]) -> (usize, bool);
}

macro_rules! impl_futures {
    ($n:literal: $($f:ident $i:tt),+) => {
        impl<$($f: Future<Output = ()>),+> Futures<$n> for ($(Pin<&mut $f>,)+) {
            fn poll_each(&mut self, cx: &mut Context<'_>, done: &mut [bool; $n]) -> (usize, bool) {
                let (mut pending, mut finished) = (0, false);
                $(
                    if !done[$i] {
                        if self.$i.as_mut().poll(cx).is_ready() {
                            done[$i] = true;
                            finished = true;
                        } else {
                            pending += 1;
                        }
                    }
                )+
                (pending, finished)
            }
        }
    };
}

impl_futures!(2: A 0, B 1);
impl_futures!(4: A 0, B 1, C 2, D 3);

/// Poll the futures round-robin, in order, with a no-op waker until all are done (no runtime:
/// miri cannot run io_uring). Panics on a deadlock or a livelock.
fn run<const N: usize>(link: &Link, mut futs: impl Futures<N>) -> Rounds {
    let mut cx = Context::from_waker(Waker::noop());
    let mut done = [false; N];
    let mut rounds = Rounds {
        total: 0,
        all_pending: 0,
    };
    let (mut last, mut idle) = (link.progress(), 0);
    loop {
        rounds.total += 1;
        assert!(
            rounds.total < MAX_ROUNDS,
            "no end after {MAX_ROUNDS} rounds"
        );
        let (pending, finished) = futs.poll_each(&mut cx, &mut done);
        if pending == 0 {
            return rounds;
        }
        if pending == N {
            rounds.all_pending += 1;
        }
        let now = link.progress();
        if finished || now != last {
            (last, idle) = (now, 0);
        } else {
            idle += 1;
            assert!(
                idle < IDLE_ROUNDS,
                "deadlock: {pending} futures pending, no progress for {idle} rounds ({rounds:?}, \
                 c2s {}, s2c {} bytes)",
                link.c2s.buf.borrow().len(),
                link.s2c.buf.borrow().len()
            );
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum Op {
    /// `write_all` of the next n bytes.
    W(usize),
    Flush,
    Shutdown,
}
use Op::{Flush, Shutdown, W};

fn total(script: &[Op]) -> usize {
    script
        .iter()
        .map(|op| if let W(n) = op { *n } else { 0 })
        .sum()
}

/// Deterministic test data that does not repeat: copies of a 4099-byte (prime) pseudo-random
/// block, each rotated one byte further than the one before. Built from block copies because
/// miri is slow per byte.
fn pattern(len: usize, seed: u64) -> Vec<u8> {
    const BLOCK: usize = 4099;
    let mut block = vec![0u8; BLOCK];
    toy::apply_keystream(seed, &mut block);
    let mut out = Vec::with_capacity(len + BLOCK);
    let mut k = 0;
    while out.len() < len {
        out.extend_from_slice(&block[k..]);
        out.extend_from_slice(&block[..k]);
        k += 1;
    }
    out.truncate(len);
    out
}

/// Run a writer script over `data`.
async fn send<S: AsyncWriteRent>(w: &mut S, data: &[u8], script: &[Op]) {
    let mut off = 0;
    for &op in script {
        match op {
            W(n) => {
                let (res, _) = w.write_all(data[off..off + n].to_vec()).await;
                assert_eq!(res.expect("write"), n);
                off += n;
            }
            Flush => w.flush().await.expect("flush"),
            Shutdown => w.shutdown().await.expect("shutdown"),
        }
    }
    assert_eq!(off, data.len(), "script does not cover the data");
}

/// Read sizes, in turn: from one byte to more than a record.
const READ_SIZES: [usize; 6] = [1, 7, 5000, 17000, 300, 16384];

/// Read exactly `want` bytes; `between(r, n)` runs after each read (`n` bytes so far), while no
/// read future of `r` is alive.
async fn recv<R: AsyncReadRent>(
    r: &mut R,
    want: usize,
    mut between: impl FnMut(&R, usize),
) -> Vec<u8> {
    let mut out = Vec::with_capacity(want);
    let mut i = 0;
    while out.len() < want {
        let (res, buf) = r
            .read(Vec::with_capacity(READ_SIZES[i % READ_SIZES.len()]))
            .await;
        i += 1;
        let n = res.expect("read");
        assert!(n > 0, "EOF after {} of {want} bytes", out.len());
        out.extend_from_slice(&buf[..n]);
        between(r, out.len());
    }
    assert_eq!(
        out.len(),
        want,
        "read more than the peer sent in this phase"
    );
    out
}

/// Read until `Ok(0)` (the peer's close_notify).
async fn recv_to_eof<R: AsyncReadRent>(r: &mut R) -> Vec<u8> {
    let mut out = Vec::new();
    for i in 0.. {
        let (res, buf) = r
            .read(Vec::with_capacity(READ_SIZES[i % READ_SIZES.len()]))
            .await;
        match res.expect("read") {
            0 => break,
            n => out.extend_from_slice(&buf[..n]),
        }
    }
    out
}

/// Queue a TLS 1.3 KeyUpdate (update_requested) on the session through `&Stream`, the way user
/// code holding a half can (`as_ref`), and use the stream's `Debug` (it borrows the session too).
/// The caller runs it while the stream's other half is suspended mid-operation: no future may
/// hold the session borrowed across an await, or this panics.
fn rekey<C, SD>(stream: &Stream<MemIo, C>)
where
    C: DerefMut<Target = ConnectionCommon<SD>> + fmt::Debug,
{
    assert!(!format!("{stream:?}").is_empty());
    stream
        .session
        .borrow_mut()
        .refresh_traffic_keys()
        .expect("refresh_traffic_keys");
}

/// A client and a server stream over a fresh link, after a handshake driven on both at once.
fn connect(coalesce: bool) -> (Client, Server, Link) {
    let (client_io, server_io, link) = mem_link();
    // The smallest staging buffers: a record or so fills them, so even coalesced writes go
    // out in the middle of a script.
    let opts = StreamOptions {
        read_buffer: Some(MIN_BUFFER_SIZE),
        write_buffer: Some(MIN_BUFFER_SIZE),
        write_coalescing: false,
    };
    let session = ClientConnection::new(toy::client_config(), toy::server_name()).expect("client");
    let mut client = Stream::with_options(client_io, session, opts);
    let session = ServerConnection::new(toy::server_config()).expect("server");
    let mut server = Stream::with_options(server_io, session, opts);
    {
        let c = std::pin::pin!(async {
            client.handshake().await.expect("client handshake");
        });
        let s = std::pin::pin!(async {
            server.handshake().await.expect("server handshake");
        });
        run(&link, (c, s));
    }
    let session = client.session.get_mut();
    assert_eq!(
        session.protocol_version(),
        Some(rustls::ProtocolVersion::TLSv1_3)
    );
    assert_eq!(
        session.negotiated_cipher_suite().map(|s| s.suite()),
        Some(toy::SUITE_ID)
    );
    assert!(!server.session.get_mut().is_handshaking());
    // Before splitting: it needs `&mut`.
    client.set_write_coalescing(coalesce);
    server.set_write_coalescing(coalesce);
    (client, server, link)
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

/// Client to server in the first phase: uneven writes, one larger than a 16 KiB record.
const A1: &[Op] = &[W(1), W(7000), Flush, W(16385), W(3), Flush];
/// Server to client in the first phase: a write of exactly one record, then one that makes the
/// data cross a record boundary.
const B1: &[Op] = &[W(5000), W(16384), Flush, W(2), W(3000), Flush];
/// The client reader queues its KeyUpdate once it has read this much (its writer mid-stream).
const REKEY_AFTER: usize = 8 * 1024;

fn concurrent_halves(coalesce: bool) {
    let (client, server, link) = connect(coalesce);
    let keys_at_start = toy::keys_installed();
    let (mut cr, mut cw) = client.into_split();
    let (mut sr, mut sw) = server.into_split();

    // Phase 1: both directions at once, all four halves busy; the client queues a KeyUpdate.
    let a = pattern(total(A1), 1);
    let b = pattern(total(B1), 2);
    let (mut got_a, mut got_b) = (Vec::new(), Vec::new());
    let client_writer_done = Cell::new(false);
    let mut rekeyed_mid_write = None;
    let rounds = {
        let cr_f = std::pin::pin!(async {
            got_b = recv(&mut cr, b.len(), |cr, n| {
                if rekeyed_mid_write.is_none() && n >= REKEY_AFTER {
                    let stream: &Client = cr.as_ref();
                    rekey(stream);
                    rekeyed_mid_write = Some(!client_writer_done.get());
                }
            })
            .await;
        });
        let sr_f = std::pin::pin!(async {
            got_a = recv(&mut sr, a.len(), |_, _| ()).await;
        });
        let cw_f = std::pin::pin!(async {
            send(&mut cw, &a, A1).await;
            client_writer_done.set(true);
        });
        let sw_f = std::pin::pin!(async {
            send(&mut sw, &b, B1).await;
        });
        run(&link, (cr_f, sr_f, cw_f, sw_f))
    };
    assert!(got_a == a, "client to server data differs");
    assert!(got_b == b, "server to client data differs");
    assert!(
        rounds.all_pending > 0,
        "the four halves were never suspended at once: {rounds:?}"
    );
    assert_eq!(
        rekeyed_mid_write,
        Some(true),
        "the KeyUpdate was not queued while the client's write half was busy"
    );

    // Phase 2: a little more each way (new keys); the server queues a KeyUpdate from its reader
    // after the first read.
    let a2 = pattern(3000, 3);
    let b2 = pattern(2500, 4);
    let (mut got_a2, mut got_b2) = (Vec::new(), Vec::new());
    let mut server_rekeyed = false;
    {
        let cr_f = std::pin::pin!(async {
            got_b2 = recv(&mut cr, b2.len(), |_, _| ()).await;
        });
        let sr_f = std::pin::pin!(async {
            got_a2 = recv(&mut sr, a2.len(), |sr, _| {
                if !server_rekeyed {
                    let stream: &Server = sr.as_ref();
                    rekey(stream);
                    server_rekeyed = true;
                }
            })
            .await;
        });
        let cw_f = std::pin::pin!(async {
            send(&mut cw, &a2, &[W(3000), Flush]).await;
        });
        let sw_f = std::pin::pin!(async {
            send(&mut sw, &b2, &[W(1000), W(1500), Flush]).await;
        });
        run(&link, (cr_f, sr_f, cw_f, sw_f));
    }
    assert!(got_a2 == a2 && got_b2 == b2, "phase 2 data differs");
    assert!(server_rekeyed);

    // Reunite (both argument orders) and use the streams unsplit.
    let mut client = cr.reunite(cw).expect("halves of the client stream");
    let mut server = sw.reunite(sr).expect("halves of the server stream");
    for io in [&mut client.io, &mut server.io] {
        let (rd, wr) = (io.rd.get_mut(), io.wr.get_mut());
        assert!(rd.waits > 0, "a read never waited for the peer: {rd:?}");
        assert!(wr.waits > 0, "a write never waited for the peer: {wr:?}");
    }
    let c3 = pattern(1200, 5);
    let d3 = pattern(900, 6);
    let (mut got_c3, mut got_d3) = (Vec::new(), Vec::new());
    {
        let c = std::pin::pin!(async {
            send(&mut client, &c3, &[W(1200), Flush]).await;
            got_d3 = recv(&mut client, d3.len(), |_, _| ()).await;
        });
        let s = std::pin::pin!(async {
            got_c3 = recv(&mut server, c3.len(), |_, _| ()).await;
            send(&mut server, &d3, &[W(900), Flush]).await;
        });
        run(&link, (c, s));
    }
    assert!(got_c3 == c3 && got_d3 == d3, "unsplit data differs");

    // Split again and shut down each way: close_notify, then `Ok(0)` on the peer's read half.
    let (mut cr, mut cw) = client.into_split();
    let (mut sr, mut sw) = server.into_split();
    let e = pattern(700, 7);
    let (mut client_got, mut server_got) = (None, None);
    {
        let cr_f = std::pin::pin!(async {
            client_got = Some(recv_to_eof(&mut cr).await);
        });
        let sr_f = std::pin::pin!(async {
            server_got = Some(recv_to_eof(&mut sr).await);
        });
        let cw_f = std::pin::pin!(async {
            send(&mut cw, &[], &[Shutdown]).await;
        });
        let sw_f = std::pin::pin!(async {
            send(&mut sw, &e, &[W(700), Shutdown]).await;
        });
        run(&link, (cr_f, sr_f, cw_f, sw_f));
    }
    assert_eq!(server_got.as_deref(), Some(&[][..]));
    assert!(
        client_got.as_deref() == Some(&e[..]),
        "data before close_notify differs"
    );
    assert!(link.c2s.closed.get() && link.s2c.closed.get());

    // Two KeyUpdates (one per side, each answered): each changes the sender's and the
    // receiver's key twice, so four new encrypters and four new decrypters.
    let keys = toy::keys_installed();
    assert_eq!(
        (keys.0 - keys_at_start.0, keys.1 - keys_at_start.1),
        (4, 4),
        "key updates (encrypters, decrypters)"
    );
}

#[test]
fn split_halves_concurrent() {
    concurrent_halves(false);
}

#[test]
fn split_halves_concurrent_coalesced() {
    concurrent_halves(true);
}

/// Drop the server's write half while its read half has a read pending, and the client's read
/// half while its write half is suspended in the middle of sending its staging buffer.
#[test]
fn drop_half_while_other_suspended() {
    let (client, server, link) = connect(true);
    let (cr, mut cw) = client.into_split();
    let (mut sr, sw) = server.into_split();
    let x = pattern(20000, 8);
    let mut cx = Context::from_waker(Waker::noop());
    let mut got = None;
    {
        let mut sr_f = std::pin::pin!(async {
            got = Some(recv_to_eof(&mut sr).await);
        });
        // Nothing sent yet: the read waits (the server's tickets went the other way).
        for _ in 0..4 {
            assert!(sr_f.as_mut().poll(&mut cx).is_pending());
        }
        // `Drop` of the write half forms `&Stream` and makes (and drops) a shutdown future while
        // the read future holds its borrows.
        drop(sw);

        let mut cw_f = std::pin::pin!(async {
            send(&mut cw, &x, &[W(20000), Shutdown]).await;
        });
        // The client writer alone, until the pipe is full: nobody reads, so it is stuck in the
        // middle of writing its staging buffer.
        for _ in 0..64 {
            if link.c2s.buf.borrow().len() == PIPE_CAP {
                break;
            }
            assert!(cw_f.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(link.c2s.buf.borrow().len(), PIPE_CAP);
        assert!(cw_f.as_mut().poll(&mut cx).is_pending());
        drop(cr);

        run(&link, (sr_f, cw_f));
    }
    assert!(
        got.as_deref() == Some(&x[..]),
        "data before close_notify differs"
    );
    assert!(link.c2s.closed.get());
}

// ---------------------------------------------------------------------------------------------
// Fake crypto provider
// ---------------------------------------------------------------------------------------------

/// A pure-Rust stand-in for a rustls crypto provider (miri cannot run ring or aws-lc): TLS 1.3
/// only, deterministic, and **no security at all**. One TLS 1.3 suite: a toy hash, HMAC over it,
/// rustls' `HkdfUsingHmac`, and a toy AEAD (keystream XOR plus a keyed checksum as the tag) that
/// builds the TLS 1.3 record like rustls' ring provider. One key exchange group (the shared
/// secret is the XOR of both public keys), a counter as "random", a server key whose "signature"
/// is the toy hash of the message, and a verifier that checks only that.
mod toy {
    use std::{
        cell::Cell,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        },
    };

    use rustls::{
        client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        crypto::{
            cipher::{
                make_tls13_aad, AeadKey, InboundOpaqueMessage, InboundPlainMessage, Iv,
                MessageDecrypter, MessageEncrypter, Nonce, OutboundOpaqueMessage,
                OutboundPlainMessage, PrefixedPayload, Tls13AeadAlgorithm,
                UnsupportedOperationError,
            },
            hash::{self, HashAlgorithm},
            hmac,
            tls13::HkdfUsingHmac,
            ActiveKeyExchange, CipherSuiteCommon, CryptoProvider, GetRandomFailed, KeyProvider,
            SecureRandom, SharedSecret, SupportedKxGroup, WebPkiSupportedAlgorithms,
        },
        pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
        sign::{CertifiedKey, Signer, SigningKey, SingleCertAndKey},
        version::TLS13,
        CipherSuite, ClientConfig, ConnectionTrafficSecrets, ContentType, DigitallySignedStruct,
        Error, NamedGroup, ProtocolVersion, ServerConfig, SignatureAlgorithm, SignatureScheme,
        SupportedCipherSuite, Tls13CipherSuite,
    };

    /// The suite id the toy suite claims (any TLS 1.3 id does; nothing here is AES).
    pub(super) const SUITE_ID: CipherSuite = CipherSuite::TLS13_AES_128_GCM_SHA256;

    /// splitmix64: one step of the generator from state `z`.
    fn mix(mut z: u64) -> u64 {
        z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// xorshift64 step: a bijection (only `0` maps to `0`), shifts and XORs only.
    fn xorshift(mut x: u64) -> u64 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    }

    fn u64_le(bytes: &[u8]) -> u64 {
        let mut word = [0u8; 8];
        word[..bytes.len()].copy_from_slice(bytes);
        u64::from_le_bytes(word)
    }

    // --- hash, HMAC ------------------------------------------------------------------------

    const HASH_LEN: usize = 32;
    const HMAC_BLOCK: usize = 64;

    /// Toy hash: four xorshift64 lanes (byte `i` is XORed into lane `i % 4`, which then steps),
    /// finished by splitmix over the length and the lanes.
    #[derive(Clone)]
    struct ToyHashCtx {
        lanes: [u64; 4],
        len: u64,
    }

    impl ToyHashCtx {
        fn new() -> Self {
            Self {
                lanes: [
                    0xcbf2_9ce4_8422_2325,
                    0x6a09_e667_f3bc_c908,
                    0xbb67_ae85_84ca_a73b,
                    0x3c6e_f372_fe94_f82b,
                ],
                len: 0,
            }
        }

        // The hot loops here and in the AEAD avoid method calls (an `Iterator::next` or a
        // `wrapping_mul` per byte): each one is slow under miri.
        fn absorb(&mut self, data: &[u8]) {
            let (mut i, n) = (0, data.len());
            while i < n {
                let lane = &mut self.lanes[(self.len & 3) as usize];
                *lane = xorshift(*lane ^ data[i] as u64);
                self.len += 1;
                i += 1;
            }
        }

        fn digest(&self) -> [u8; HASH_LEN] {
            let mut acc = mix(self.len);
            for lane in self.lanes {
                acc = mix(acc ^ lane);
            }
            let mut out = [0u8; HASH_LEN];
            for (word, lane) in out.as_chunks_mut::<8>().0.iter_mut().zip(self.lanes) {
                acc = mix(acc ^ lane);
                *word = acc.to_le_bytes();
            }
            out
        }
    }

    fn digest(data: &[u8]) -> [u8; HASH_LEN] {
        let mut ctx = ToyHashCtx::new();
        ctx.absorb(data);
        ctx.digest()
    }

    struct ToyHash;

    impl hash::Hash for ToyHash {
        fn start(&self) -> Box<dyn hash::Context> {
            Box::new(ToyHashCtx::new())
        }

        fn hash(&self, data: &[u8]) -> hash::Output {
            hash::Output::new(&digest(data))
        }

        fn output_len(&self) -> usize {
            HASH_LEN
        }

        fn algorithm(&self) -> HashAlgorithm {
            HashAlgorithm::SHA256
        }
    }

    impl hash::Context for ToyHashCtx {
        fn fork_finish(&self) -> hash::Output {
            hash::Output::new(&self.digest())
        }

        fn fork(&self) -> Box<dyn hash::Context> {
            Box::new(self.clone())
        }

        fn finish(self: Box<Self>) -> hash::Output {
            hash::Output::new(&self.digest())
        }

        fn update(&mut self, data: &[u8]) {
            self.absorb(data);
        }
    }

    /// HMAC (RFC 2104) over the toy hash.
    struct ToyHmac;

    struct ToyHmacKey {
        inner: ToyHashCtx,
        outer: ToyHashCtx,
    }

    impl hmac::Hmac for ToyHmac {
        fn with_key(&self, key: &[u8]) -> Box<dyn hmac::Key> {
            let mut block = [0u8; HMAC_BLOCK];
            if key.len() > HMAC_BLOCK {
                block[..HASH_LEN].copy_from_slice(&digest(key));
            } else {
                block[..key.len()].copy_from_slice(key);
            }
            let (mut inner, mut outer) = (ToyHashCtx::new(), ToyHashCtx::new());
            inner.absorb(&block.map(|b| b ^ 0x36));
            outer.absorb(&block.map(|b| b ^ 0x5c));
            Box::new(ToyHmacKey { inner, outer })
        }

        fn hash_output_len(&self) -> usize {
            HASH_LEN
        }
    }

    impl hmac::Key for ToyHmacKey {
        fn sign_concat(&self, first: &[u8], middle: &[&[u8]], last: &[u8]) -> hmac::Tag {
            let mut inner = self.inner.clone();
            inner.absorb(first);
            for part in middle {
                inner.absorb(part);
            }
            inner.absorb(last);
            let mut outer = self.outer.clone();
            outer.absorb(&inner.digest());
            hmac::Tag::new(&outer.digest())
        }

        fn tag_len(&self) -> usize {
            HASH_LEN
        }
    }

    // --- AEAD ------------------------------------------------------------------------------

    const KEY_LEN: usize = 16;
    const TAG_LEN: usize = 16;

    thread_local! {
        /// Encrypters and decrypters made on this thread: one per key change (handshake keys,
        /// traffic keys, each KeyUpdate). The tests drive client and server on one thread.
        static KEYS: Cell<(u32, u32)> = const { Cell::new((0, 0)) };
    }

    /// (encrypters, decrypters) made so far on this thread.
    pub(super) fn keys_installed() -> (u32, u32) {
        KEYS.with(Cell::get)
    }

    struct ToyAead;

    impl Tls13AeadAlgorithm for ToyAead {
        fn encrypter(&self, key: AeadKey, iv: Iv) -> Box<dyn MessageEncrypter> {
            KEYS.with(|k| k.set((k.get().0 + 1, k.get().1)));
            Box::new(ToyCipher::new(&key, iv))
        }

        fn decrypter(&self, key: AeadKey, iv: Iv) -> Box<dyn MessageDecrypter> {
            KEYS.with(|k| k.set((k.get().0, k.get().1 + 1)));
            Box::new(ToyCipher::new(&key, iv))
        }

        fn key_len(&self) -> usize {
            KEY_LEN
        }

        fn extract_keys(
            &self,
            _key: AeadKey,
            _iv: Iv,
        ) -> Result<ConnectionTrafficSecrets, UnsupportedOperationError> {
            Err(UnsupportedOperationError)
        }
    }

    /// Toy AEAD: XOR with an xorshift64 keystream seeded by the key and the record nonce; the
    /// tag is a keyed checksum of the record header (`make_tls13_aad`) and the ciphertext.
    struct ToyCipher {
        key: u64,
        iv: Iv,
    }

    impl ToyCipher {
        fn new(key: &AeadKey, iv: Iv) -> Self {
            Self {
                key: u64_le(&digest(key.as_ref())[..8]),
                iv,
            }
        }

        fn record_seed(&self, seq: u64) -> u64 {
            let nonce = Nonce::new(&self.iv, seq).0;
            let (lo, hi) = nonce.split_at(8);
            mix(self.key ^ mix(u64_le(lo) ^ mix(u64_le(hi))))
        }
    }

    /// XOR `data` with the xorshift64 stream from `seed` (also the test data generator).
    pub(super) fn apply_keystream(seed: u64, data: &mut [u8]) {
        let mut state = mix(seed) | 1;
        let (words, rest) = data.as_chunks_mut::<8>();
        let (mut i, n) = (0, words.len());
        while i < n {
            state = xorshift(state);
            words[i] = (u64::from_le_bytes(words[i]) ^ state).to_le_bytes();
            i += 1;
        }
        let last = xorshift(state).to_le_bytes();
        for (b, k) in rest.iter_mut().zip(last) {
            *b ^= k;
        }
    }

    fn tag(seed: u64, aad: [u8; 5], ciphertext: &[u8]) -> [u8; TAG_LEN] {
        let mut a = mix(seed ^ 0x7461_675f_6b65_7931);
        let mut b = mix(a ^ u64_le(&aad));
        let (words, rest) = ciphertext.as_chunks::<8>();
        let (mut i, n) = (0, words.len());
        while i < n {
            a = xorshift(a ^ u64::from_le_bytes(words[i]));
            b = (b ^ a).rotate_left(1);
            i += 1;
        }
        a = mix(a ^ u64_le(rest) ^ (ciphertext.len() as u64).rotate_left(40));
        b = mix(b ^ a);
        let mut out = [0u8; TAG_LEN];
        out[..8].copy_from_slice(&a.to_le_bytes());
        out[8..].copy_from_slice(&b.to_le_bytes());
        out
    }

    impl MessageEncrypter for ToyCipher {
        fn encrypt(
            &mut self,
            msg: OutboundPlainMessage<'_>,
            seq: u64,
        ) -> Result<OutboundOpaqueMessage, Error> {
            // TLSInnerPlaintext (content, then the real content type, no padding), sealed, then
            // the tag: as rustls' ring provider does it.
            let total_len = self.encrypted_payload_len(msg.payload.len());
            let mut payload = PrefixedPayload::with_capacity(total_len);
            payload.extend_from_chunks(&msg.payload);
            payload.extend_from_slice(&[u8::from(msg.typ)]);
            let seed = self.record_seed(seq);
            apply_keystream(seed, payload.as_mut());
            let tag = tag(seed, make_tls13_aad(total_len), payload.as_ref());
            payload.extend_from_slice(&tag);
            Ok(OutboundOpaqueMessage::new(
                ContentType::ApplicationData,
                ProtocolVersion::TLSv1_2,
                payload,
            ))
        }

        fn encrypted_payload_len(&self, payload_len: usize) -> usize {
            payload_len + 1 + TAG_LEN
        }
    }

    impl MessageDecrypter for ToyCipher {
        fn decrypt<'a>(
            &mut self,
            mut msg: InboundOpaqueMessage<'a>,
            seq: u64,
        ) -> Result<InboundPlainMessage<'a>, Error> {
            let payload = &mut msg.payload;
            let Some(body_len) = payload.len().checked_sub(TAG_LEN) else {
                return Err(Error::DecryptError);
            };
            let seed = self.record_seed(seq);
            let aad = make_tls13_aad(payload.len());
            let (body, received) = payload.split_at_mut(body_len);
            if tag(seed, aad, body) != *received {
                return Err(Error::DecryptError);
            }
            apply_keystream(seed, body);
            payload.truncate(body_len);
            msg.into_tls13_unpadded_message()
        }
    }

    // --- key exchange, random, keys --------------------------------------------------------

    const KX_LEN: usize = 32;

    #[derive(Debug)]
    struct ToyKx;

    impl SupportedKxGroup for ToyKx {
        fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
            let mut pub_key = [0u8; KX_LEN];
            ToyRandom
                .fill(&mut pub_key)
                .map_err(|_| Error::FailedToGetRandomBytes)?;
            Ok(Box::new(ToyKxActive { pub_key }))
        }

        fn name(&self) -> NamedGroup {
            NamedGroup::X25519
        }
    }

    struct ToyKxActive {
        pub_key: [u8; KX_LEN],
    }

    impl ActiveKeyExchange for ToyKxActive {
        /// Both sides get `own ^ peer`: the same bytes.
        fn complete(self: Box<Self>, peer_pub_key: &[u8]) -> Result<SharedSecret, Error> {
            if peer_pub_key.len() != KX_LEN {
                return Err(Error::General("toy key share of the wrong size".into()));
            }
            let secret: Vec<u8> = self
                .pub_key
                .iter()
                .zip(peer_pub_key)
                .map(|(a, b)| a ^ b)
                .collect();
            Ok(SharedSecret::from(secret))
        }

        fn pub_key(&self) -> &[u8] {
            &self.pub_key
        }

        fn group(&self) -> NamedGroup {
            NamedGroup::X25519
        }
    }

    /// "Random" bytes: splitmix over a process-wide counter.
    #[derive(Debug)]
    struct ToyRandom;

    static RANDOM_STATE: AtomicU64 = AtomicU64::new(1);

    impl SecureRandom for ToyRandom {
        fn fill(&self, buf: &mut [u8]) -> Result<(), GetRandomFailed> {
            for chunk in buf.chunks_mut(8) {
                let word = mix(RANDOM_STATE.fetch_add(1, Ordering::Relaxed));
                chunk.copy_from_slice(&word.to_le_bytes()[..chunk.len()]);
            }
            Ok(())
        }
    }

    #[derive(Debug)]
    struct NoKeys;

    impl KeyProvider for NoKeys {
        fn load_private_key(
            &self,
            _key_der: PrivateKeyDer<'static>,
        ) -> Result<Arc<dyn SigningKey>, Error> {
            Err(Error::General("the toy provider loads no keys".into()))
        }
    }

    /// The server's key: signs with "ED25519", the signature being the toy hash of the message.
    #[derive(Debug)]
    struct ToyKey;

    impl SigningKey for ToyKey {
        fn choose_scheme(&self, offered: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
            offered
                .contains(&SignatureScheme::ED25519)
                .then(|| Box::new(ToyKey) as Box<dyn Signer>)
        }

        fn algorithm(&self) -> SignatureAlgorithm {
            SignatureAlgorithm::ED25519
        }
    }

    impl Signer for ToyKey {
        fn sign(&self, message: &[u8]) -> Result<Vec<u8>, Error> {
            Ok(digest(message).to_vec())
        }

        fn scheme(&self) -> SignatureScheme {
            SignatureScheme::ED25519
        }
    }

    /// The certificate the server presents: any bytes do, nothing parses it.
    const CERT: &[u8] = b"toy certificate";

    /// Accepts the toy certificate and the toy key's signatures.
    #[derive(Debug)]
    struct ToyVerifier;

    impl ServerCertVerifier for ToyVerifier {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, Error> {
            if end_entity.as_ref() == CERT {
                Ok(ServerCertVerified::assertion())
            } else {
                Err(Error::General("not the toy certificate".into()))
            }
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            Err(Error::General("the toy provider is TLS 1.3 only".into()))
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            _cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            if dss.scheme == SignatureScheme::ED25519 && dss.signature() == digest(message) {
                Ok(HandshakeSignatureValid::assertion())
            } else {
                Err(Error::General("bad toy signature".into()))
            }
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            vec![SignatureScheme::ED25519]
        }
    }

    // --- provider, configs -----------------------------------------------------------------

    static SUITE: Tls13CipherSuite = Tls13CipherSuite {
        common: CipherSuiteCommon {
            suite: SUITE_ID,
            hash_provider: &ToyHash,
            // No automatic key updates: the tests count the explicit ones.
            confidentiality_limit: u64::MAX,
        },
        hkdf_provider: &HkdfUsingHmac(&ToyHmac),
        aead_alg: &ToyAead,
        quic: None,
    };

    fn provider() -> Arc<CryptoProvider> {
        Arc::new(CryptoProvider {
            cipher_suites: vec![SupportedCipherSuite::Tls13(&SUITE)],
            kx_groups: vec![&ToyKx],
            // Only for webpki certificate verification, which the toy verifier replaces.
            signature_verification_algorithms: WebPkiSupportedAlgorithms {
                all: &[],
                mapping: &[],
            },
            secure_random: &ToyRandom,
            key_provider: &NoKeys,
        })
    }

    pub(super) fn server_name() -> ServerName<'static> {
        ServerName::try_from("toy.test").expect("server name")
    }

    pub(super) fn client_config() -> Arc<ClientConfig> {
        let config = ClientConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&TLS13])
            .expect("client protocol versions")
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(ToyVerifier))
            .with_no_client_auth();
        Arc::new(config)
    }

    pub(super) fn server_config() -> Arc<ServerConfig> {
        let key = CertifiedKey::new(vec![CertificateDer::from(CERT.to_vec())], Arc::new(ToyKey));
        let config = ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&TLS13])
            .expect("server protocol versions")
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(SingleCertAndKey::from(key)));
        Arc::new(config)
    }
}
