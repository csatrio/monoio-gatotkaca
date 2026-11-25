//! Registered-buffer file reads for zero-copy sends (static-file tier T1, STIER-FIXED; feature
//! `gk`).
//!
//! [`read_fixed_at`] reads a file chunk into a registered buffer of this core's pool
//! (`IORING_OP_READ_FIXED`) and hands it out as a [`FixedBytes`]: an ordinary [`Bytes`] over the
//! pool memory (`Bytes::from_owner`, no copy), plus the handle the lend side channel needs. Lend
//! it to the stream with [`ZcLender::lend_fixed`](super::zc::ZcLender::lend_fixed) (feature
//! `net`) before writing it: a write of the stream that meets a range of it (all of it, or any
//! sub-slice, e.g. an HTTP/2 DATA frame) then leaves with `SEND_ZC` on the registered buffer
//! (`buf_index`): no user copy, and no kernel copy on the send.
//!
//! # The per-core pool
//! Each runtime thread makes its pool on its first `read_fixed_at`, with the size [`configure`]
//! set last ([`DEFAULT_BUF_COUNT`] buffers of [`DEFAULT_BUF_SIZE`] by default). Registered memory
//! counts against `RLIMIT_MEMLOCK`. The read is an ordinary owned read instead
//! (`FileUringExt::read_bytes_at`, same bytes and contract, [`FixedBytes::is_fixed`] false) when:
//! - the pool cannot be made (no runtime, the memlock limit, a full buffer table: then not tried
//!   again on that thread);
//! - every buffer is in use (the pool is exhausted);
//! - `len` is larger than a buffer.
//!
//! # Invariants
//! 1. **Home thread.** The engine's buffer handle (`FrozenFixedBuf`) is single-threaded (`Rc`),
//!    while `FixedBytes` is `Send + Sync`. The handle is only ever cloned or dropped on the thread
//!    that read it (its home): [`Homebound`] checks the thread on every access. A `FixedBytes`
//!    whose last clone is dropped on another thread posts the handle, untouched, to its home
//!    thread's mailbox; the home thread drops it at its next [`read_fixed_at`] or [`stats`]. A
//!    mailbox whose thread has ended takes nothing: the handle is leaked (its buffer stays out of
//!    the pool) rather than touched off its thread. The bytes themselves are read through a plain
//!    pointer from any thread: a frozen buffer is never written and lives while the handle does.
//! 2. **Buffer lifetime.** A buffer goes back to the pool only when its last holder is gone: every
//!    `FixedBytes`/`Bytes` clone and every zero-copy send of a range of it, which holds its own
//!    handle until the kernel's notification CQE (engine E23), also when its future or its stream
//!    was dropped earlier. A lend registry entry is no holder: it keeps only a weak handle (#1497).
//! 3. **Reads own their buffer.** The read op owns the buffer until its CQE. It runs in a task on
//!    the current runtime, so dropping the future of `read_fixed_at` does not cancel it: the
//!    result (and the buffer with it) is dropped on the home thread when the read ends.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::io;
use std::mem::ManuallyDrop;
use std::ops::{Deref, RangeBounds};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use monoio::uring::{FixedBuf, FixedBufPool, FrozenFixedBuf};

use crate::fs::File;

/// Buffer size of a pool made without [`configure`]: 64 KiB.
pub const DEFAULT_BUF_SIZE: usize = 64 * 1024;

/// Buffer count of a pool made without [`configure`].
pub const DEFAULT_BUF_COUNT: u16 = 32;

static CONFIG: Mutex<(u16, usize)> = Mutex::new((DEFAULT_BUF_COUNT, DEFAULT_BUF_SIZE));

fn config() -> (u16, usize) {
    *CONFIG.lock().unwrap_or_else(|e| e.into_inner())
}

/// Sets the buffer count and size of the pools made from now on (each runtime thread makes its
/// pool on its first [`read_fixed_at`]; a pool that exists keeps its size). A pool that cannot
/// be registered with these values (a zero count or size, more than 1 GiB per buffer, the
/// memlock limit) leaves that thread on ordinary reads.
pub fn configure(count: u16, buf_size: usize) {
    *CONFIG.lock().unwrap_or_else(|e| e.into_inner()) = (count, buf_size);
}

/// The state of this thread's pool, see [`stats`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct FixedPoolStats {
    /// Buffers handed out and not back yet (held by `FixedBytes` or by sends that wait for their
    /// notification).
    pub in_use: usize,
    /// Buffers in the pool.
    pub capacity: usize,
    /// The size of each buffer: the longest read that can use one.
    pub buf_size: usize,
}

/// The pool of this thread, if it made one on the current runtime's ring. Takes back first the
/// buffers whose last `FixedBytes` was dropped on another thread (invariant 1).
pub fn stats() -> Option<FixedPoolStats> {
    // Dropped before the count is read, and outside the thread-local's borrow.
    drop(with_core(|core| core.mailbox.take_all()));
    with_core(|core| {
        core.pool
            .as_ref()
            .filter(|p| p.is_on_current_ring())
            .map(|p| FixedPoolStats {
                in_use: p.stats().in_use,
                capacity: p.capacity(),
                buf_size: p.buf_size(),
            })
    })
    .flatten()
}

/// Reads up to `len` bytes of `file` at `pos` into a registered buffer of this thread's pool, or
/// with an ordinary owned read when no buffer can be used (see the [module docs](self)).
///
/// Resolves to the bytes read: fewer than `len` only at the end of the file (or on a short read;
/// read the rest at the next position), none at or past the end. Positional: the file cursor is
/// neither used nor moved. Unlike `FileUringExt::read_bytes_at`, a registered read does not wait
/// for cursor writes in flight on the same `File`: use it on files you only read.
///
/// The registered read is submitted when this is called; dropping the future does not cancel it
/// (its buffer returns to the pool when it ends). The future is `Send`.
pub fn read_fixed_at(
    file: &File,
    len: usize,
    pos: u64,
) -> impl Future<Output = io::Result<FixedBytes>> + Send + '_ {
    let fixed = if len == 0 {
        None
    } else {
        start_read(file, len, pos)
    };
    async move {
        match fixed {
            Some(read) => read.await,
            None => file
                .inner
                .read_bytes_at(len, pos)
                .await
                .map(FixedBytes::from),
        }
    }
}

// ===== the bytes =====

/// Bytes read by [`read_fixed_at`]: a [`Bytes`] (no copy) that may live in a registered buffer.
///
/// Cheap to clone and to [`slice`](Self::slice); `Send + Sync`. The registered buffer goes back to
/// its pool when the last clone, the last `Bytes` made from it and the last zero-copy send of it
/// are gone (a lend of it holds it only weakly). A plain one ([`is_fixed`](Self::is_fixed) false) is an ordinary
/// `Bytes` (the read did not use the pool, or it was made with `From<Bytes>`).
#[derive(Clone, Default)]
pub struct FixedBytes {
    bytes: Bytes,
    home: Option<Arc<Home>>,
}

impl FixedBytes {
    /// The bytes.
    #[inline]
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    /// The bytes, as an ordinary `Bytes` (which keeps the registered buffer, if any, out of the
    /// pool while it lives). A `Bytes` alone cannot be lent as a registered buffer: lend the
    /// `FixedBytes`, then write its bytes.
    #[inline]
    pub fn into_bytes(self) -> Bytes {
        self.bytes
    }

    /// Whether the bytes live in a registered buffer.
    #[inline]
    pub fn is_fixed(&self) -> bool {
        self.home.is_some()
    }

    /// The registered buffer's index in its ring's buffer table, if the bytes live in one.
    pub fn buf_index(&self) -> Option<u16> {
        self.home.as_ref().map(|h| h.buf_index)
    }

    /// The bytes in `range` (as [`Bytes::slice`]; no copy), still in the same registered buffer.
    ///
    /// # Panics
    /// If the range is out of bounds.
    pub fn slice(&self, range: impl RangeBounds<usize>) -> FixedBytes {
        FixedBytes {
            bytes: self.bytes.slice(range),
            home: self.home.clone(),
        }
    }

    /// The registered buffer behind the bytes (for the lend side channel).
    #[cfg_attr(not(feature = "net"), allow(dead_code))]
    pub(crate) fn home(&self) -> Option<&Arc<Home>> {
        self.home.as_ref()
    }

    fn fixed(
        buf: FrozenFixedBuf,
        mailbox: Arc<Mailbox<FrozenFixedBuf>>,
        pool_capacity: usize,
    ) -> FixedBytes {
        let ptr = buf.as_ptr() as usize;
        let len = buf.len();
        let buf_index = buf.buf_index();
        let home = Arc::new(Home {
            buf: Homebound::new(buf, mailbox),
            ptr,
            len,
            buf_index,
            pool_capacity,
        });
        let bytes = Bytes::from_owner(Owner(home.clone()));
        debug_assert_eq!(bytes.as_ptr() as usize, ptr);
        FixedBytes {
            bytes,
            home: Some(home),
        }
    }
}

impl From<Bytes> for FixedBytes {
    /// A plain `FixedBytes` (no registered buffer).
    fn from(bytes: Bytes) -> Self {
        FixedBytes { bytes, home: None }
    }
}

impl From<FixedBytes> for Bytes {
    fn from(b: FixedBytes) -> Self {
        b.bytes
    }
}

impl Deref for FixedBytes {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

impl AsRef<[u8]> for FixedBytes {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl fmt::Debug for FixedBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FixedBytes")
            .field("len", &self.bytes.len())
            .field("buf_index", &self.buf_index())
            .finish()
    }
}

/// A registered buffer's frozen view, kept on its home thread, and where its bytes are.
pub(crate) struct Home {
    buf: Homebound<FrozenFixedBuf>,
    /// `[ptr, ptr + len)`: the bytes of `buf`, fixed for its life.
    ptr: usize,
    len: usize,
    buf_index: u16,
    /// Buffers of the pool it came from (the bound of a stream's registered lends, `gk::zc`).
    #[cfg_attr(not(feature = "net"), allow(dead_code))]
    pub(crate) pool_capacity: usize,
}

impl Home {
    /// A registered view of `[ptr, ptr + len)` (no copy), if that lies in this buffer and this is
    /// the buffer's home thread; it keeps the buffer out of the pool while it lives.
    #[cfg_attr(not(feature = "net"), allow(dead_code))]
    pub(crate) fn range_here(&self, ptr: usize, len: usize) -> Option<FrozenFixedBuf> {
        let off = ptr.checked_sub(self.ptr)?;
        if off.checked_add(len)? > self.len {
            return None;
        }
        self.buf.get().map(|b| b.slice_ref(off..off + len))
    }

    /// An owned `Bytes` of `[ptr, ptr + len)` (no copy), if that lies in this buffer, on any
    /// thread; it keeps the buffer out of the pool while it lives (a zero-copy send off the home
    /// thread, which the lend registry, holding no clone, makes from here).
    #[cfg_attr(not(feature = "net"), allow(dead_code))]
    pub(crate) fn owned(self: Arc<Self>, ptr: usize, len: usize) -> Option<Bytes> {
        let off = ptr.checked_sub(self.ptr)?;
        if off.checked_add(len)? > self.len {
            return None;
        }
        Some(Bytes::from_owner(Owner(self)).slice(off..off + len))
    }
}

/// The owner of a `FixedBytes`'s `Bytes`.
struct Owner(Arc<Home>);

impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        let h = &self.0;
        // SAFETY: `[ptr, ptr + len)` are the initialized bytes of `h.buf`, a frozen view: nothing
        // writes them (only `FrozenFixedBuf::try_into_mut` could, on the last view, and no code
        // calls it), and the buffer stays mapped while a view lives, which `h.buf` is until this
        // owner (and so `h`) is dropped, and even then until its home thread drops it
        // (invariant 1). The pointer was taken from the view itself.
        unsafe { std::slice::from_raw_parts(h.ptr as *const u8, h.len) }
    }
}

// ===== thread affinity =====

/// A token of the current thread, unique for the life of the process (a `ThreadId` cannot be
/// read in every thread-local destructor; this can: a `const` `Cell` has no destructor).
fn thread_token() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    thread_local! {
        static TOKEN: Cell<u64> = const { Cell::new(0) };
    }
    TOKEN.with(|t| match t.get() {
        0 => {
            let v = NEXT.fetch_add(1, Ordering::Relaxed);
            t.set(v);
            v
        }
        v => v,
    })
}

/// A value that is only touched on the thread that made it (its home), wrapped so that it can be
/// shared with and dropped on any thread (invariant 1).
pub(crate) struct Homebound<T> {
    value: ManuallyDrop<T>,
    home: u64,
    mailbox: Arc<Mailbox<T>>,
}

// SAFETY: `value` is only ever accessed (borrowed through `get`, or dropped) on the thread whose
// token is `home`: `get` checks the token, and `Drop` drops the value only there; elsewhere it
// moves it, untouched, into the home thread's mailbox (a `Stray`, which again drops it only on
// that thread, or leaks it). Moving the bytes of a value without using it is not an access.
unsafe impl<T> Send for Homebound<T> {}
// SAFETY: a shared `&Homebound` reaches `value` only through `get`, on the home thread, so no two
// threads use the value at once.
unsafe impl<T> Sync for Homebound<T> {}

impl<T> Homebound<T> {
    pub(crate) fn new(value: T, mailbox: Arc<Mailbox<T>>) -> Self {
        Homebound {
            value: ManuallyDrop::new(value),
            home: thread_token(),
            mailbox,
        }
    }

    /// The value, on its home thread only.
    pub(crate) fn get(&self) -> Option<&T> {
        (thread_token() == self.home).then_some(&*self.value)
    }
}

impl<T> Drop for Homebound<T> {
    fn drop(&mut self) {
        // SAFETY: `value` is not used again: `self` is being dropped.
        let value = unsafe { ManuallyDrop::take(&mut self.value) };
        let stray = Stray {
            value: ManuallyDrop::new(value),
            home: self.home,
        };
        if thread_token() == self.home {
            // Dropped right here (the home thread).
            drop(stray);
        } else {
            self.mailbox.post(stray);
        }
    }
}

/// A value on its way back to its home thread; dropped only there, leaked anywhere else.
pub(crate) struct Stray<T> {
    value: ManuallyDrop<T>,
    home: u64,
}

// SAFETY: as for `Homebound`: `value` is dropped only on the thread whose token is `home`, and not
// used otherwise.
unsafe impl<T> Send for Stray<T> {}

impl<T> Drop for Stray<T> {
    fn drop(&mut self) {
        if thread_token() == self.home {
            // SAFETY: the home thread; `value` is not used again.
            unsafe { ManuallyDrop::drop(&mut self.value) }
        }
        // Elsewhere the value is leaked: never touched off its thread (invariant 1).
    }
}

/// Values dropped off their home thread, waiting for it. `None` once the thread ended.
pub(crate) struct Mailbox<T> {
    strays: Mutex<Option<Vec<Stray<T>>>>,
}

impl<T> Mailbox<T> {
    pub(crate) fn new() -> Self {
        Mailbox {
            strays: Mutex::new(Some(Vec::new())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<Vec<Stray<T>>>> {
        // Nothing panics under the lock.
        self.strays.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn post(&self, stray: Stray<T>) {
        let refused = {
            let mut g = self.lock();
            match g.as_mut() {
                Some(v) => {
                    v.push(stray);
                    None
                }
                None => Some(stray),
            }
        };
        // The home thread has ended: leaked (a `Stray` is only dropped at home).
        drop(refused);
    }

    /// The values posted so far, to drop on the home thread (outside any borrow).
    pub(crate) fn take_all(&self) -> Vec<Stray<T>> {
        self.lock().as_mut().map(std::mem::take).unwrap_or_default()
    }

    /// The home thread ends: takes what was posted and refuses what comes later.
    pub(crate) fn close(&self) -> Vec<Stray<T>> {
        self.lock().take().unwrap_or_default()
    }
}

// ===== the per-thread pool =====

struct Core {
    /// Made on the first read; replaced when the thread runs another runtime.
    pool: Option<FixedBufPool>,
    /// Making the pool failed: this thread reads the ordinary way.
    failed: bool,
    mailbox: Arc<Mailbox<FrozenFixedBuf>>,
}

impl Drop for Core {
    fn drop(&mut self) {
        // The thread ends: drop what came back, refuse the rest (it is leaked, invariant 1).
        drop(self.mailbox.close());
    }
}

thread_local! {
    static CORE: RefCell<Option<Core>> = const { RefCell::new(None) };
}

/// Runs `f` on this thread's state; `None` while the thread-local is being destroyed.
fn with_core<R>(f: impl FnOnce(&mut Core) -> R) -> Option<R> {
    CORE.try_with(|c| {
        let mut c = c.try_borrow_mut().ok()?;
        let core = c.get_or_insert_with(|| Core {
            pool: None,
            failed: false,
            mailbox: Arc::new(Mailbox::new()),
        });
        Some(f(core))
    })
    .ok()
    .flatten()
}

/// A buffer of this thread's pool for a read of `len` bytes, and the mailbox of this thread.
/// The third value is the pool's capacity.
fn take_buf(len: usize) -> Option<(FixedBuf, Arc<Mailbox<FrozenFixedBuf>>, usize)> {
    if !monoio::in_runtime() {
        return None;
    }
    let (strays, old, got) = with_core(|core| {
        let strays = core.mailbox.take_all();
        // A pool of a runtime this thread ran before: its ring is not this one.
        let old = core.pool.take_if(|p| !p.is_on_current_ring());
        if core.pool.is_none() && !core.failed {
            let (count, size) = config();
            match FixedBufPool::new(count, size) {
                Ok(p) => core.pool = Some(p),
                Err(_) => core.failed = true,
            }
        }
        let got = core
            .pool
            .as_ref()
            .filter(|p| len <= p.buf_size())
            .and_then(|p| Some((p.get()?, p.capacity())))
            .map(|(b, cap)| (b, core.mailbox.clone(), cap));
        (strays, old, got)
    })?;
    // Dropped outside the thread-local's borrow.
    drop(strays);
    drop(old);
    got
}

// ===== the read =====

enum Slot {
    Waiting(Option<Waker>),
    Done(io::Result<FixedBytes>),
    Taken,
}

type ReadShared = Arc<Mutex<Slot>>;

fn lock_slot(s: &ReadShared) -> MutexGuard<'_, Slot> {
    // Nothing panics under the lock.
    s.lock().unwrap_or_else(|e| e.into_inner())
}

/// Posts the read's result, or, if its task is dropped first (its runtime was dropped), an error.
struct Post(Option<ReadShared>);

impl Post {
    fn post(&mut self, res: io::Result<FixedBytes>) {
        let Some(shared) = self.0.take() else { return };
        let waker = match std::mem::replace(&mut *lock_slot(&shared), Slot::Done(res)) {
            Slot::Waiting(w) => w,
            Slot::Done(_) | Slot::Taken => unreachable!("read result posted twice"),
        };
        if let Some(w) = waker {
            w.wake();
        }
        // If the future is gone, `shared` is the last reference: the result (and its buffer) is
        // dropped here, on the home thread.
    }
}

impl Drop for Post {
    fn drop(&mut self) {
        self.post(Err(io::Error::other(
            "the runtime was dropped before the registered-buffer read completed",
        )));
    }
}

/// The caller's side of a registered read running in a task.
struct FixedRead {
    shared: ReadShared,
}

impl Future for FixedRead {
    type Output = io::Result<FixedBytes>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut slot = lock_slot(&self.shared);
        match &mut *slot {
            Slot::Waiting(w) => {
                match w {
                    Some(w) if w.will_wake(cx.waker()) => {}
                    _ => *w = Some(cx.waker().clone()),
                }
                Poll::Pending
            }
            Slot::Done(_) => match std::mem::replace(&mut *slot, Slot::Taken) {
                Slot::Done(res) => Poll::Ready(res),
                _ => unreachable!(),
            },
            Slot::Taken => panic!("read_fixed_at polled after completion"),
        }
    }
}

/// Submits a registered read if a buffer is free (invariant 3).
fn start_read(file: &File, len: usize, pos: u64) -> Option<FixedRead> {
    let (buf, mailbox, pool_capacity) = take_buf(len)?;
    // Pushes the SQE now; a failed submission resolves with the error (and the buffer).
    let op = file.inner.read_fixed_at_len_op(buf, pos, len);
    let shared: ReadShared = Arc::new(Mutex::new(Slot::Waiting(None)));
    let mut post = Post(Some(shared.clone()));
    monoio::spawn(async move {
        let (res, buf) = op.await;
        let res = match res {
            Ok(0) => {
                drop(buf);
                Ok(FixedBytes::default())
            }
            Ok(_) => Ok(FixedBytes::fixed(buf.freeze(), mailbox, pool_capacity)),
            Err(e) => {
                drop(buf);
                Err(e)
            }
        };
        post.post(res);
    });
    Some(FixedRead { shared })
}

#[cfg(test)]
mod tests {
    //! Thread affinity alone (no io_uring): run under miri too (`scripts/check/loom-miri.sh`).
    use super::*;
    use std::marker::PhantomData;
    use std::sync::atomic::AtomicUsize;

    /// Counts its drops and checks they happen on the thread that made it.
    /// It owns no heap memory, so a probe leaked on purpose (a value that cannot reach its home
    /// thread) leaves miri's leak check on for the rest of the module.
    struct Probe {
        home: u64,
        drops: &'static AtomicUsize,
        // `!Send`, like the engine's buffer handle.
        _not_send: PhantomData<*const ()>,
    }

    impl Probe {
        fn new(drops: &'static AtomicUsize) -> Self {
            Probe {
                home: thread_token(),
                drops,
                _not_send: PhantomData,
            }
        }
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            assert_eq!(thread_token(), self.home, "dropped off its home thread");
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn tokens_are_per_thread() {
        let here = thread_token();
        assert_eq!(here, thread_token());
        let there = std::thread::spawn(thread_token).join().unwrap();
        assert_ne!(here, there);
    }

    #[test]
    fn dropped_at_home() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let drops = &DROPS;
        let mailbox = Arc::new(Mailbox::new());
        let h = Homebound::new(Probe::new(drops), mailbox.clone());
        assert!(h.get().is_some());
        drop(h);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(mailbox.take_all().is_empty());
    }

    #[test]
    fn foreign_drop_goes_home() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let drops = &DROPS;
        let mailbox = Arc::new(Mailbox::new());
        let h = Arc::new(Homebound::new(Probe::new(drops), mailbox.clone()));
        let h2 = h.clone();
        std::thread::spawn(move || {
            // Not reachable off its thread.
            assert!(h2.get().is_none());
            drop(h2);
        })
        .join()
        .unwrap();
        // The last reference is dropped on another thread.
        std::thread::spawn(move || drop(h)).join().unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        let strays = mailbox.take_all();
        assert_eq!(strays.len(), 1);
        drop(strays);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn closed_mailbox_leaks() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let drops = &DROPS;
        let mailbox = Arc::new(Mailbox::new());
        let h = Homebound::new(Probe::new(drops), mailbox.clone());
        assert!(mailbox.close().is_empty());
        std::thread::spawn(move || drop(h)).join().unwrap();
        // Refused and leaked, never dropped off its thread.
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert!(mailbox.take_all().is_empty());
    }

    #[test]
    fn stray_dropped_off_home_is_leaked() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let drops = &DROPS;
        let mailbox = Arc::new(Mailbox::new());
        let h = Homebound::new(Probe::new(drops), mailbox.clone());
        std::thread::spawn(move || drop(h)).join().unwrap();
        let strays = mailbox.take_all();
        std::thread::spawn(move || drop(strays)).join().unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn concurrent_foreign_drops_and_drains() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let drops = &DROPS;
        let mailbox = Arc::new(Mailbox::new());
        let n = 8;
        let values: Vec<_> = (0..n)
            .map(|_| Homebound::new(Probe::new(drops), mailbox.clone()))
            .collect();
        let (a, b): (Vec<_>, Vec<_>) = values
            .into_iter()
            .enumerate()
            .partition(|(i, _)| i % 2 == 0);
        let t1 = std::thread::spawn(move || drop(a));
        let t2 = std::thread::spawn(move || drop(b));
        let mut drained = 0;
        while drained < n {
            let s = mailbox.take_all();
            drained += s.len();
            drop(s);
            std::thread::yield_now();
        }
        t1.join().unwrap();
        t2.join().unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), n);
    }

    #[test]
    fn fixed_bytes_traits() {
        fn send_sync_clone<T: Send + Sync + Clone + Unpin + 'static>() {}
        send_sync_clone::<FixedBytes>();
        let plain = FixedBytes::from(Bytes::from_static(b"abc"));
        assert!(!plain.is_fixed());
        assert_eq!(plain.buf_index(), None);
        assert_eq!(&plain.slice(1..)[..], b"bc");
        assert!(stats().is_none(), "no pool outside a runtime");
    }
}
