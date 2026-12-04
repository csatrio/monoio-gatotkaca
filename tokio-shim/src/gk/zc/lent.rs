//! The lend registry of one stream (the module docs of [`gk::zc`](super), invariants 1, 2 and 4,
//! and "Registered buffers"). No io_uring: its unit tests (`gk::zc::tests`) run under miri, and
//! its model (`loom_tests` below) under loom (`scripts/check/loom-miri.sh`). A loom build leaves
//! out `crate::net`, so it compiles this file alone (`gk.rs`).

use std::collections::VecDeque;
use std::fmt;
use std::io::IoSlice;
use std::sync::{Arc, Weak};

use bytes::Bytes;
use monoio::uring::FrozenFixedBuf;

use crate::gk::fixed::Home;
use crate::loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use crate::loom::sync::{Mutex, MutexGuard};

/// Size from which a write is sent zero-copy (16 KiB; the engine's `ZC_MIN_LEN`).
pub const ZC_MIN_LEN: usize = monoio::net::ZC_MIN_LEN;

/// Size from which a slice of a lent registered buffer ([`ZcLender::lend_fixed`]) is sent
/// zero-copy (256 B, fixed: the h2 DATA chain threshold).
///
/// [`ZcLender::lend_fixed`]: super::ZcLender::lend_fixed
pub const FIXED_ZC_MIN_LEN: usize = 256;

/// Most plain lent buffers ([`ZcLender::lend`]) a stream keeps; lending one more evicts the
/// oldest plain one. Registered lends ([`ZcLender::lend_fixed`]) have their own bound: the
/// capacity of their buffer's pool, at least `MAX_LENT` (see [`Lent::lend_fixed`]).
///
/// [`ZcLender::lend`]: super::ZcLender::lend
/// [`ZcLender::lend_fixed`]: super::ZcLender::lend_fixed
pub const MAX_LENT: usize = 8;

/// The lent buffers of one stream. `count` mirrors `entries.len()` so that writers can skip the
/// lock when nothing is lent; it is only a hint (a stale value costs one lock or one missed
/// zero-copy), never a soundness condition: the entries themselves are only read under the lock.
pub(crate) struct Lent {
    count: AtomicUsize,
    entries: Mutex<VecDeque<Entry>>,
    /// Zero-copy does not work on this socket (`EOPNOTSUPP`/`EINVAL` from `SEND_ZC`, or no
    /// duplicate fd): lending is refused from now on.
    disabled: AtomicBool,
}

/// One lent buffer.
struct Entry {
    kind: Kind,
    /// A write found a range in it (it may be in flight or partly sent): `unlend` leaves it.
    used: bool,
}

enum Kind {
    /// Lent with [`ZcLender::lend`](super::ZcLender::lend): the registry's clone keeps the bytes
    /// alive and unchanged (invariant 1).
    Plain(Bytes),
    /// Lent with [`ZcLender::lend_fixed`](super::ZcLender::lend_fixed).
    Fixed(FixedEntry),
}

/// A lent range of a registered buffer. The registry does not hold the buffer: it goes back to
/// its pool once the writer dropped every clone of its bytes and every send of a range of it had
/// its notification (each send holds its own view), whatever the registry still lists. A range
/// that can never be written in full (the writer dropped it: an HTTP/2 stream reset, or a tail it
/// copied) thus never keeps the buffer out of the pool (#1497).
struct FixedEntry {
    /// `[ptr, ptr + len)`: the lent bytes.
    ptr: usize,
    len: usize,
    /// Upgraded only while a write looks the range up; dead once the buffer's holders are gone.
    source: WeakSource,
    /// Bytes of the range not sent yet (zero-copy, or by `writev` from the lent memory itself):
    /// the entry leaves the registry at 0.
    remaining: usize,
}

impl Entry {
    /// `[start, start + len)`: the lent bytes.
    fn range(&self) -> (usize, usize) {
        match &self.kind {
            Kind::Plain(b) => (b.as_ptr() as usize, b.len()),
            Kind::Fixed(f) => (f.ptr, f.len),
        }
    }

    fn is_fixed(&self) -> bool {
        matches!(self.kind, Kind::Fixed(_))
    }

    /// A registered buffer whose holders are all gone: no write can meet its bytes again.
    fn is_dead(&self) -> bool {
        matches!(&self.kind, Kind::Fixed(f) if f.source.strong_count() == 0)
    }
}

/// The registered buffer of a found range, held (alive) while this lives: a ring buffer's
/// [`Home`], or in tests a `TestBuf` stand-in, so that the registry tests and models run without
/// a ring, under miri and loom (an enum, not a trait object: one `match` per call).
#[derive(Clone)]
pub(crate) enum Source {
    Home(Arc<Home>),
    #[cfg(test)]
    Test(Arc<test_buf::TestBuf>),
}

impl Source {
    /// A registered view of exactly `[ptr, ptr + len)` (no copy) if that lies in the buffer and
    /// the buffer can be used on this thread; it keeps the buffer out of its pool while it lives.
    pub(crate) fn range_here(&self, ptr: usize, len: usize) -> Option<FrozenFixedBuf> {
        match self {
            Source::Home(h) => h.range_here(ptr, len),
            #[cfg(test)]
            Source::Test(_) => None,
        }
    }

    /// An owned `Bytes` of exactly `[ptr, ptr + len)` (no copy) if that lies in the buffer; it
    /// keeps the buffer out of its pool while it lives (a send on another thread than the
    /// buffer's home).
    pub(crate) fn owned(self, ptr: usize, len: usize) -> Option<Bytes> {
        match self {
            Source::Home(h) => Home::owned(h, ptr, len),
            #[cfg(test)]
            Source::Test(t) => test_buf::TestBuf::owned(t, ptr, len),
        }
    }

    /// The registry's weak handle of this buffer.
    pub(crate) fn downgrade(&self) -> WeakSource {
        match self {
            Source::Home(h) => WeakSource::Home(Arc::downgrade(h)),
            #[cfg(test)]
            Source::Test(t) => WeakSource::Test(Arc::downgrade(t)),
        }
    }
}

impl PartialEq for Source {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Source::Home(a), Source::Home(b)) => Arc::ptr_eq(a, b),
            #[cfg(test)]
            (Source::Test(a), Source::Test(b)) => Arc::ptr_eq(a, b),
            #[cfg(test)]
            _ => false,
        }
    }
}

/// A [`Source`], weakly: what the registry and a retry keep, which never holds the buffer.
#[derive(Clone)]
pub(crate) enum WeakSource {
    Home(Weak<Home>),
    #[cfg(test)]
    Test(Weak<test_buf::TestBuf>),
}

impl WeakSource {
    pub(crate) fn upgrade(&self) -> Option<Source> {
        match self {
            WeakSource::Home(w) => w.upgrade().map(Source::Home),
            #[cfg(test)]
            WeakSource::Test(w) => w.upgrade().map(Source::Test),
        }
    }

    pub(crate) fn strong_count(&self) -> usize {
        match self {
            WeakSource::Home(w) => w.strong_count(),
            #[cfg(test)]
            WeakSource::Test(w) => w.strong_count(),
        }
    }
}

impl Eq for Source {}

impl fmt::Debug for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Source")
    }
}

/// Where a run of bytes lies in the lent buffers.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Found {
    /// Not inside any lent buffer (or a short tail of one, which then left the registry).
    None,
    /// Inside a lent registered buffer, but shorter than [`FIXED_ZC_MIN_LEN`] and not reaching its
    /// end: it goes out through `writev`, which reports what it wrote with
    /// [`Lent::sent_plain`].
    Short,
    /// Inside a plain lent buffer: the owned clone of exactly those bytes, and whether they end
    /// where the buffer ends.
    Owned { bytes: Bytes, to_end: bool },
    /// Inside a lent registered buffer, from [`FIXED_ZC_MIN_LEN`] on: its buffer.
    Fixed { source: Source },
}

impl Lent {
    pub(crate) fn new() -> Self {
        Lent {
            count: AtomicUsize::new(0),
            entries: Mutex::new(VecDeque::new()),
            disabled: AtomicBool::new(false),
        }
    }

    fn lock(&self) -> MutexGuard<'_, VecDeque<Entry>> {
        // Nothing panics under the lock; the deque stays consistent (a poisoned lock is taken
        // over).
        self.entries.lock()
    }

    /// Drops the entries of registered buffers whose holders are all gone. Under the lock; it
    /// drops only `Weak`s.
    fn sweep(e: &mut VecDeque<Entry>) {
        e.retain(|x| !x.is_dead());
    }

    /// Whether anything is lent (a hint; see the type docs).
    #[inline]
    pub(crate) fn any(&self) -> bool {
        self.count.load(Ordering::Acquire) != 0
    }

    /// Refuses lending from now on and drops what is lent.
    pub(crate) fn disable(&self) {
        self.disabled.store(true, Ordering::Release);
        let dropped = {
            let mut e = self.lock();
            self.count.store(0, Ordering::Release);
            std::mem::take(&mut *e)
        };
        drop(dropped);
    }

    pub(crate) fn lend(&self, buf: Bytes) {
        self.push(
            Entry {
                kind: Kind::Plain(buf),
                used: false,
            },
            MAX_LENT,
        );
    }

    /// Lends `[ptr, ptr + len)` of the registered buffer `source` (which the caller's bytes keep
    /// alive). `pool_capacity` is the buffer count of its pool: the registry keeps up to that many
    /// live registered lends (at least [`MAX_LENT`]); lending one more evicts the oldest
    /// registered one. Live ones hold a pool buffer each (dead ones are swept first), so a writer
    /// that lends one chunk per buffer (hyper's h2 body pipe, which lends the next chunk of every
    /// stream before it waits for capacity) never loses a live lend. The cap counts entries, not
    /// buffers: several live lends of one buffer (slices of it lent apart, or lent again) or of
    /// several pools can reach it, and the oldest is then evicted (its rest goes out through
    /// `writev`: a copy, never unsound). Either way the list holds at most `pool_capacity` (at
    /// least `MAX_LENT`) registered entries plus `MAX_LENT` plain ones.
    pub(crate) fn lend_fixed(
        &self,
        ptr: usize,
        len: usize,
        source: WeakSource,
        pool_capacity: usize,
    ) {
        self.push(
            Entry {
                kind: Kind::Fixed(FixedEntry {
                    ptr,
                    len,
                    source,
                    remaining: len,
                }),
                used: false,
            },
            pool_capacity.max(MAX_LENT),
        );
    }

    /// Adds `entry`; if `cap` entries of its kind are listed (after the sweep), the oldest of
    /// them is evicted first. The other kind's entries are never evicted for it.
    fn push(&self, entry: Entry, cap: usize) {
        if self.disabled.load(Ordering::Acquire) {
            return;
        }
        let evicted = {
            let mut e = self.lock();
            // Checked again under the lock: `disable` empties the deque under it.
            if self.disabled.load(Ordering::Relaxed) {
                return;
            }
            Self::sweep(&mut e);
            let fixed = entry.is_fixed();
            let listed = e.iter().filter(|x| x.is_fixed() == fixed).count();
            let evicted = if listed >= cap {
                let oldest = e.iter().position(|x| x.is_fixed() == fixed);
                oldest.and_then(|i| e.remove(i))
            } else {
                None
            };
            e.push_back(entry);
            self.count.store(e.len(), Ordering::Release);
            evicted
        };
        // Dropped outside the lock (it may free a large buffer).
        drop(evicted);
    }

    /// The index of the live entry that holds all of `[ptr, ptr + len)`, and whether the run
    /// ends where the entry ends. `len > 0`.
    fn find_in(entries: &VecDeque<Entry>, ptr: usize, len: usize) -> Option<(usize, bool)> {
        let end = ptr.checked_add(len)?;
        entries.iter().enumerate().find_map(|(i, e)| {
            let (start, e_len) = e.range();
            let e_end = start + e_len;
            (start <= ptr && end <= e_end && !e.is_dead()).then_some((i, end == e_end))
        })
    }

    /// Looks up `[ptr, ptr + len)`. If it lies in a lent buffer but is shorter than
    /// [`ZC_MIN_LEN`] ([`FIXED_ZC_MIN_LEN`] for a registered buffer) and reaches that buffer's
    /// end, the buffer is dropped from the registry: the rest of it goes out through `writev`, and
    /// a later write of it only gets shorter. A shorter run inside a registered buffer that does
    /// not reach its end is [`Found::Short`].
    pub(crate) fn find(&self, ptr: usize, len: usize) -> Found {
        if len == 0 {
            return Found::None;
        }
        let mut removed = None;
        let found = {
            let mut e = self.lock();
            Self::sweep(&mut e);
            let found = match Self::find_in(&e, ptr, len) {
                None => Found::None,
                Some((i, to_end)) => match &e[i].kind {
                    Kind::Plain(_) if len < ZC_MIN_LEN => {
                        if to_end {
                            removed = e.remove(i);
                        }
                        Found::None
                    }
                    Kind::Plain(b) => {
                        let start = b.as_ptr() as usize;
                        // In range: `ptr - start + len <= b.len()`.
                        let bytes = b.slice(ptr - start..ptr - start + len);
                        e[i].used = true;
                        Found::Owned { bytes, to_end }
                    }
                    Kind::Fixed(_) if len < FIXED_ZC_MIN_LEN => {
                        if to_end {
                            removed = e.remove(i);
                            Found::None
                        } else {
                            Found::Short
                        }
                    }
                    Kind::Fixed(f) => match f.source.upgrade() {
                        Some(source) => {
                            e[i].used = true;
                            Found::Fixed { source }
                        }
                        // Its last holder went away since the sweep: nothing can write it.
                        None => {
                            removed = e.remove(i);
                            Found::None
                        }
                    },
                },
            };
            self.count.store(e.len(), Ordering::Release);
            found
        };
        // Dropped outside the lock (it may free a large buffer).
        drop(removed);
        found
    }

    /// Drops the lent buffer that ends at `end` (its last byte was sent zero-copy).
    pub(crate) fn remove_ending_at(&self, end: usize) {
        let removed = {
            let mut e = self.lock();
            let i = e.iter().position(|e| {
                let (start, len) = e.range();
                start + len == end && len != 0
            });
            let removed = i.and_then(|i| e.remove(i));
            self.count.store(e.len(), Ordering::Release);
            removed
        };
        drop(removed);
    }

    /// Counts `n` sent bytes from `ptr` on against the registered lent buffer that holds them;
    /// drops it from the registry once all its bytes were sent. Under the lock.
    fn count_sent(e: &mut VecDeque<Entry>, ptr: usize, n: usize) {
        let Some((i, _)) = Self::find_in(e, ptr, n) else {
            return;
        };
        if let Kind::Fixed(f) = &mut e[i].kind {
            f.remaining = f.remaining.saturating_sub(n);
            if f.remaining == 0 {
                // Only a `Weak` is dropped under the lock.
                e.remove(i);
            }
        }
    }

    /// `n` bytes from `ptr` on of a registered lent buffer were sent zero-copy: drops the buffer
    /// from the registry once all its bytes were sent.
    pub(crate) fn sent_fixed(&self, ptr: usize, n: usize) {
        if n == 0 {
            return;
        }
        let mut e = self.lock();
        Self::count_sent(&mut e, ptr, n);
        self.count.store(e.len(), Ordering::Release);
    }

    /// `writev` wrote the first `n` bytes of `bufs`: counts those that lie in a registered lent
    /// buffer (its [`Found::Short`] runs, sent from the lent memory itself) like
    /// [`sent_fixed`](Self::sent_fixed), so a chunk whose last bytes went out that way leaves the
    /// registry too.
    pub(crate) fn sent_plain(&self, bufs: &[IoSlice<'_>], mut n: usize) {
        let mut e = self.lock();
        for b in bufs {
            if n == 0 {
                break;
            }
            let k = b.len().min(n);
            n -= k;
            if k != 0 {
                Self::count_sent(&mut e, b.as_ptr() as usize, k);
            }
        }
        self.count.store(e.len(), Ordering::Release);
    }

    /// Drops the lent buffer that holds `[ptr, ptr + len)` (its bytes go out through `writev`
    /// from now on).
    pub(crate) fn remove_containing(&self, ptr: usize, len: usize) {
        let removed = {
            let mut e = self.lock();
            let removed = Self::find_in(&e, ptr, len).and_then(|(i, _)| e.remove(i));
            self.count.store(e.len(), Ordering::Release);
            removed
        };
        drop(removed);
    }

    /// Drops the newest lent buffer that is exactly `[ptr, ptr + len)` and that no write has used;
    /// whether there was one.
    pub(crate) fn unlend(&self, ptr: usize, len: usize) -> bool {
        let removed = {
            let mut e = self.lock();
            let i = e.iter().rposition(|e| !e.used && e.range() == (ptr, len));
            let removed = i.and_then(|i| e.remove(i));
            self.count.store(e.len(), Ordering::Release);
            removed
        };
        let did = removed.is_some();
        // Dropped outside the lock (it may free a large buffer).
        drop(removed);
        did
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().len()
    }
}

/// A registered buffer without a ring, for the registry's tests and models: it counts the live
/// ones of its pool (the `in_use` of `gk::fixed::stats`), and its holders are what a
/// `FixedBytes` is (an `Arc` of it).
#[cfg(test)]
pub(crate) mod test_buf {
    use super::*;
    use crate::loom::sync::atomic::AtomicUsize;

    /// The pool capacity a test lend reports (the default pool's).
    pub(crate) const TEST_POOL_CAPACITY: usize = crate::gk::fixed::DEFAULT_BUF_COUNT as usize;

    /// The buffers of one test.
    #[derive(Clone)]
    pub(crate) struct TestPool(Arc<AtomicUsize>);

    impl TestPool {
        pub(crate) fn new() -> Self {
            TestPool(Arc::new(AtomicUsize::new(0)))
        }

        /// Buffers alive (out of the pool).
        pub(crate) fn in_use(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }

        /// A buffer of `len` bytes; the returned `Arc` is the writer's hold on it.
        pub(crate) fn buf(&self, len: usize, v: u8) -> Arc<TestBuf> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Arc::new(TestBuf {
                mem: vec![v; len].into_boxed_slice(),
                pool: self.clone(),
            })
        }
    }

    pub(crate) struct TestBuf {
        mem: Box<[u8]>,
        pool: TestPool,
    }

    impl TestBuf {
        pub(crate) fn ptr(&self) -> usize {
            self.mem.as_ptr() as usize
        }

        pub(crate) fn len(&self) -> usize {
            self.mem.len()
        }

        pub(crate) fn mem(&self) -> &[u8] {
            &self.mem
        }

        /// The registry's handle of a lend of `this`.
        pub(crate) fn weak(this: &Arc<TestBuf>) -> WeakSource {
            WeakSource::Test(Arc::downgrade(this))
        }

        /// Lends all of `this` to `l`.
        pub(crate) fn lend_to(this: &Arc<TestBuf>, l: &Lent) {
            l.lend_fixed(this.ptr(), this.len(), Self::weak(this), TEST_POOL_CAPACITY);
        }
    }

    impl Drop for TestBuf {
        fn drop(&mut self) {
            self.pool.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct Owner(Arc<TestBuf>);

    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            &self.0.mem
        }
    }

    impl TestBuf {
        /// An owned `Bytes` of `[ptr, ptr + len)` if it lies in the buffer (never a registered
        /// view: a test buffer has no ring).
        pub(crate) fn owned(self: Arc<Self>, ptr: usize, len: usize) -> Option<Bytes> {
            let off = ptr.checked_sub(self.ptr())?;
            if off.checked_add(len)? > self.len() {
                return None;
            }
            Some(Bytes::from_owner(Owner(self)).slice(off..off + len))
        }
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    //! The release paths of a lent registered buffer (#1497): the stream's writer (lookups,
    //! sends, the plain `writev`) against the HTTP/2 side that drops its clone of the chunk (a
    //! stream reset, or a tail it copied), and a lender. Loom switches threads at the registry
    //! lock, its count and the test pool's counter (`TestBuf::drop`), so the models explore the
    //! order of registry operations against the last drop; the `std::sync::Weak` upgrade itself
    //! is not modelled at atomic granularity. The buffer is back in the pool (`in_use` 0) as
    //! soon as its last holder is gone, never while a send holds it, and whatever the registry
    //! still lists.
    use super::test_buf::{TestBuf, TestPool};
    use super::*;
    use loom::sync::Arc as LoomArc;
    use loom::thread;

    const LEN: usize = 1024;

    /// A send of a lent range races with a reset that drops the writer's chunk: the send's view
    /// keeps the buffer out of the pool until its notification (here: the view is dropped), and
    /// then it is back although the chunk was never sent in full.
    #[test]
    fn reset_while_a_send_holds_the_buffer() {
        loom::model(|| {
            let pool = TestPool::new();
            let lent = LoomArc::new(Lent::new());
            let chunk = pool.buf(LEN, 1);
            TestBuf::lend_to(&chunk, &lent);
            let ptr = chunk.ptr();
            // The writer's slice: the stream's write borrows it (h2 holds the frame meanwhile).
            let frame = chunk.clone();

            let writer = {
                let (lent, pool) = (lent.clone(), pool.clone());
                thread::spawn(move || {
                    let view = match lent.find(ptr, LEN / 2) {
                        Found::Fixed { source } => source,
                        other => panic!("the borrowed frame was not found: {other:?}"),
                    };
                    // The write call ends: h2 drops the frame it wrote.
                    drop(frame);
                    // Submitted; the kernel holds the view until the notification.
                    assert_eq!(pool.in_use(), 1, "released while a send holds it");
                    lent.sent_fixed(ptr, LEN / 2);
                    drop(view);
                })
            };
            // RST_STREAM: h2 drops the rest of the chunk (`clear_queue`).
            drop(chunk);
            writer.join().unwrap();

            assert_eq!(pool.in_use(), 0, "a reset chunk kept its buffer");
            // The registry lists it until a lookup or lend sweeps it.
            assert_eq!(lent.find(ptr, LEN / 2), Found::None);
            assert_eq!(lent.len(), 0);
            assert!(!lent.any());
        });
    }

    /// A 1-byte tail that the writer copies (h2-zc copies DATA frames under 256 B) never passes
    /// the stream: the head goes out zero-copy, the writer drops the chunk, and a lender lends
    /// the next chunk meanwhile. The first buffer is back once both holders are gone; the
    /// registry keeps at most the live lend, and `any` matches it.
    #[test]
    fn copied_tail_and_a_new_lend() {
        loom::model(|| {
            let pool = TestPool::new();
            let lent = LoomArc::new(Lent::new());
            let first = pool.buf(LEN, 1);
            TestBuf::lend_to(&first, &lent);
            let ptr = first.ptr();
            let next = pool.buf(LEN, 2);

            let writer = {
                let (lent, first) = (lent.clone(), first.clone());
                thread::spawn(move || {
                    match lent.find(ptr, LEN - 1) {
                        Found::Fixed { source } => {
                            lent.sent_fixed(ptr, LEN - 1);
                            drop(source);
                        }
                        other => panic!("{other:?}"),
                    }
                    // The 1-byte tail is copied: the chunk is dropped without it.
                    drop(first);
                })
            };
            let lender = {
                let (lent, next) = (lent.clone(), next.clone());
                thread::spawn(move || TestBuf::lend_to(&next, &lent))
            };
            drop(first);
            writer.join().unwrap();
            lender.join().unwrap();

            assert_eq!(
                pool.in_use(),
                1,
                "the first buffer is not back (or the next one is)"
            );
            assert_eq!(lent.find(ptr, LEN - 1), Found::None);
            assert_eq!(lent.len(), 1, "only the live lend is listed");
            assert!(lent.any());
            drop(next);
            assert_eq!(pool.in_use(), 0);
        });
    }

    /// A short run sent by `writev` from the lent memory itself completes the chunk: it leaves
    /// the registry while the writer still holds it, whichever of the zero-copy head and the
    /// short tail is reported first.
    #[test]
    fn short_tail_by_writev_completes_the_entry() {
        loom::model(|| {
            let pool = TestPool::new();
            let lent = LoomArc::new(Lent::new());
            let chunk = pool.buf(LEN, 3);
            TestBuf::lend_to(&chunk, &lent);
            let ptr = chunk.ptr();
            let short = FIXED_ZC_MIN_LEN - 1;
            let head = LEN - short;

            let zc = {
                let lent = lent.clone();
                thread::spawn(move || lent.sent_fixed(ptr + short, head))
            };
            // The `IoSlice` borrows the chunk's own memory, as the writer's `writev` does.
            assert_eq!(lent.find(ptr, short), Found::Short);
            lent.sent_plain(&[IoSlice::new(&chunk.mem()[..short])], short);
            zc.join().unwrap();

            assert_eq!(lent.len(), 0, "a fully sent chunk is still lent");
            assert!(!lent.any());
            assert_eq!(pool.in_use(), 1, "the writer still holds it");
            drop(chunk);
            assert_eq!(pool.in_use(), 0);
        });
    }

    /// STIER-ZC-FIXED-BOUND: a lender lends `MAX_LENT` more live chunks (hyper's h2 body pipe
    /// lends the next chunk of other streams) while the writer sends the first one. The first
    /// is never evicted, whichever order the lends and the lookup take: its bytes go out from
    /// its registered buffer, and every buffer is back in the pool once its holders are gone.
    #[test]
    fn lends_past_max_lent_keep_the_chunk_being_sent() {
        loom::model(|| {
            let pool = TestPool::new();
            let lent = LoomArc::new(Lent::new());
            let first = pool.buf(LEN, 1);
            TestBuf::lend_to(&first, &lent);
            let ptr = first.ptr();
            let next: Vec<_> = (0..MAX_LENT).map(|i| pool.buf(LEN, i as u8)).collect();

            let writer = {
                let (lent, first) = (lent.clone(), first.clone());
                thread::spawn(move || {
                    let view = match lent.find(ptr, LEN) {
                        Found::Fixed { source } => source,
                        other => panic!("the chunk being sent was evicted: {other:?}"),
                    };
                    drop(first);
                    lent.sent_fixed(ptr, LEN);
                    drop(view);
                })
            };
            let lender = {
                let (lent, next) = (lent.clone(), next.clone());
                thread::spawn(move || {
                    for c in &next {
                        TestBuf::lend_to(c, &lent);
                    }
                })
            };
            drop(first);
            writer.join().unwrap();
            lender.join().unwrap();

            assert_eq!(pool.in_use(), MAX_LENT, "the sent chunk kept its buffer");
            assert_eq!(lent.len(), MAX_LENT, "a live lend was evicted");
            for c in &next {
                assert!(matches!(lent.find(c.ptr(), LEN), Found::Fixed { .. }));
            }
            drop(next);
            assert_eq!(pool.in_use(), 0);
            assert_eq!(lent.find(ptr, LEN), Found::None);
            assert_eq!(lent.len(), 0);
            assert!(!lent.any());
        });
    }

    /// The eviction itself, against a send: lends of a pool whose bound is `MAX_LENT` (a pool of
    /// fewer buffers) fill the registry while the writer looks the first chunk up and sends it.
    /// Whether the lookup or the eviction of that entry comes first, the buffer is never back in
    /// the pool while the send's view lives, it is back once its holders are gone, and the
    /// registry ends with exactly the newer live lends.
    #[test]
    fn eviction_while_a_send_holds_the_buffer() {
        loom::model(|| {
            const SMALL_POOL: usize = MAX_LENT / 2;
            let pool = TestPool::new();
            let lent = LoomArc::new(Lent::new());
            let lend = |c: &Arc<TestBuf>, l: &Lent| {
                l.lend_fixed(c.ptr(), c.len(), TestBuf::weak(c), SMALL_POOL)
            };
            let first = pool.buf(LEN, 1);
            lend(&first, &lent);
            let ptr = first.ptr();
            let next: Vec<_> = (0..MAX_LENT).map(|i| pool.buf(LEN, i as u8)).collect();

            let writer = {
                let (lent, pool, first) = (lent.clone(), pool.clone(), first.clone());
                thread::spawn(move || match lent.find(ptr, LEN) {
                    Found::Fixed { source } => {
                        drop(first);
                        // The view holds it (and the lender's `MAX_LENT` chunks are alive).
                        assert_eq!(
                            pool.in_use(),
                            MAX_LENT + 1,
                            "released while a send holds it"
                        );
                        lent.sent_fixed(ptr, LEN);
                        drop(source);
                    }
                    // Evicted first: the chunk goes out through `writev`.
                    Found::None => drop(first),
                    other => panic!("{other:?}"),
                })
            };
            let lender = {
                let (lent, next) = (lent.clone(), next.clone());
                thread::spawn(move || {
                    for c in &next {
                        lend(c, &lent);
                    }
                })
            };
            drop(first);
            writer.join().unwrap();
            lender.join().unwrap();

            assert_eq!(pool.in_use(), MAX_LENT, "the first buffer is not back");
            assert_eq!(lent.find(ptr, LEN), Found::None);
            assert_eq!(lent.len(), MAX_LENT, "not exactly the newer live lends");
            for c in &next {
                assert!(matches!(lent.find(c.ptr(), LEN), Found::Fixed { .. }));
            }
            drop(next);
            assert_eq!(pool.in_use(), 0);
        });
    }
}
