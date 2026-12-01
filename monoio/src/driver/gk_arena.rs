//! [`ChannelArena`]: the memory of a `GkTreiberChannel` (`adaptif-gatotkaca-utils`), in mmap'd
//! segments, without locks (the design of the former `lf_queue` arena).
//!
//! - **Segments.** A fixed table of [`MAX_SEGMENTS`] slots. Segment `k` has `initial << k`
//!   bytes (at most [`MAX_SEGMENT`]), or more if one allocation needs it (at most
//!   [`MAX_ALLOC_SEGMENT`]). A thread that finds the newest segment full maps the next one
//!   (`MAP_NORESERVE`, so pages are only faulted in when used) and installs it with one CAS on
//!   its slot; a thread that loses the race unmaps its mapping and uses the winner's. Segments
//!   stay mapped until the last clone of the arena drops, so a block index always points to
//!   valid memory.
//! - **Bump.** One atomic word packs `(segment, offset)`: a block is carved with one CAS, and a
//!   full segment is left for the next with one CAS. The tail of a segment too small for a
//!   block stays unused.
//! - **Free lists.** Freed blocks go to a list per exact (size, alignment), reused first. A list
//!   is claimed with one CAS on its key the first time its shape is freed ([`SHAPES`] lists; a
//!   channel uses about five shapes, and a block of a shape beyond that is not reused). The head
//!   packs `(tag << 32) | index` (as the former `lf_queue` free list did): every pop and push bumps the tag,
//!   so a head popped and pushed back in between (ABA) makes the CAS fail.
//! - **Block header.** Every block has an 8-byte header right before it, which the arena owns:
//!   the free-list link and the block's own index. A sender that read a stale head reads the
//!   link of a block that may be in use again, so the link must not be in memory the channel
//!   writes; in the header it never is, and the stale read only makes the CAS fail.
//! - `limit` caps the bytes mapped: once reached, `allocate` returns `None`, which a channel
//!   reports as `OUT_OF_MEMORY` (creating) or `Full` (an unbounded send that must grow).
//! - Every clone shares the mapping. A channel keeps a clone in its shared state and in every
//!   sender's thread channel, so senders cached by other threads keep the memory mapped after
//!   the receiver and the factory are gone.
//! - Those clones live in the arena's own memory, which LeakSanitizer does not scan (anonymous
//!   mmaps are not roots): an arena whose only handles are there looks leaked to it while it is
//!   still in use. So whoever holds a channel, sender or receiver outside the arena (the event
//!   channel's `Shared`, the driver, a `RemoteTarget`) keeps a clone of the arena next to it.

use std::{
    alloc::Layout,
    ptr::{self, NonNull},
    sync::atomic::{AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, Ordering},
};

use crate::utils::gk_rc::{gk_new, impl_gk_rc, GkRefCounted};

use adaptif_gatotkaca_utils::{crossbeam_utils::Backoff, GkChannelMemory};

/// Segment slots: past them, `allocate` fails. 64 MiB segments from the 8th on, so at least
/// 3.5 GiB.
pub(crate) const MAX_SEGMENTS: usize = 64;
/// Largest segment mapped by doubling.
pub(crate) const MAX_SEGMENT: usize = 64 << 20;
/// Segments stay below this: a block offset is stored in 8-byte units in 26 bits.
pub(crate) const MAX_ALLOC_SEGMENT: usize = 1 << (OFFSET_BITS + UNIT_SHIFT);
/// Free lists, one per block shape.
pub(crate) const SHAPES: usize = 16;

/// A block index: `segment << OFFSET_BITS | offset / 8` (offset of the block's first byte).
const OFFSET_BITS: u32 = 26;
const UNIT_SHIFT: u32 = 3;
/// No block: an empty free list.
const NIL: u32 = u32::MAX;
/// Bump state before the first segment.
const NO_SEGMENT: u64 = u64::MAX;
/// The segment's own header (its length), in front of its first block.
const SEGMENT_HEADER: usize = 64;
/// The block header: free-list link and the block's index.
const BLOCK_HEADER: usize = 8;

/// Memory for `GkTreiberChannel`s; see the module docs. Cheap to clone.
#[derive(Clone)]
pub(crate) struct ChannelArena(GkRefCounted<Inner>);

struct Inner {
    ref_count: AtomicU32,
    /// Segment `k`, null until mapped. Its first word holds its length.
    segments: [AtomicPtr<u8>; MAX_SEGMENTS],
    /// `segment << 32 | offset` of the next free byte, or [`NO_SEGMENT`].
    bump: AtomicU64,
    /// Bytes of segment 0; segment `k` has `initial << k` (at most [`MAX_SEGMENT`]).
    initial: usize,
    free: [FreeList; SHAPES],
    limit: usize,
    /// Bytes handed out and not given back (block sizes as rounded by `block_of`).
    in_use: AtomicUsize,
    /// Bytes mapped (and reserved: a thread counts a segment before it maps it).
    mapped: AtomicUsize,
}

/// Freed blocks of one shape.
struct FreeList {
    /// `size << 8 | log2(align) + 1`; 0 while unclaimed.
    key: AtomicU64,
    /// `tag << 32 | index` of the first block.
    head: AtomicU64,
}

/// In front of every block; owned by the arena.
#[repr(C, align(8))]
struct BlockHeader {
    /// Next block in the free list.
    next: AtomicU32,
    /// This block's index.
    index: u32,
}

impl_gk_rc!(Inner);

/// `Inner`s alive in this process (tests only).
#[cfg(test)]
pub(crate) static LIVE_ARENAS: AtomicUsize = AtomicUsize::new(0);

impl ChannelArena {
    /// An arena that maps `initial` bytes on its first allocation (rounded up to a page) and
    /// at most `limit` bytes in all. Nothing is mapped until then.
    pub(crate) fn new(initial: usize, limit: usize) -> Self {
        let page = page_size();
        #[cfg(test)]
        LIVE_ARENAS.fetch_add(1, Ordering::Relaxed);
        Self(gk_new(Inner {
            ref_count: AtomicU32::new(1),
            segments: std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())),
            bump: AtomicU64::new(NO_SEGMENT),
            initial: initial.max(1).next_multiple_of(page).min(MAX_SEGMENT),
            free: std::array::from_fn(|_| FreeList {
                key: AtomicU64::new(0),
                head: AtomicU64::new(NIL as u64),
            }),
            limit,
            in_use: AtomicUsize::new(0),
            mapped: AtomicUsize::new(0),
        }))
    }

    /// Bytes handed out and not given back.
    #[allow(dead_code)]
    pub(crate) fn in_use(&self) -> usize {
        self.0.in_use.load(Ordering::Relaxed)
    }

    /// Bytes mapped (reserved; pages are faulted in on first use).
    #[allow(dead_code)]
    pub(crate) fn mapped(&self) -> usize {
        self.0.mapped.load(Ordering::Relaxed)
    }

    /// Handles to this arena (this one included).
    #[cfg(test)]
    pub(crate) fn ref_count(&self) -> u32 {
        self.0.ref_count.load(Ordering::Acquire)
    }

    /// Size and alignment a block really takes, and its free-list key.
    fn block_of(layout: Layout) -> (usize, usize, u64) {
        let align = layout.align().max(BLOCK_HEADER);
        let size = layout.size().max(1).next_multiple_of(align);
        (
            size,
            align,
            (size as u64) << 8 | (align.trailing_zeros() as u64 + 1),
        )
    }
}

impl Inner {
    /// Segment `k` (non-null) and its length.
    fn segment(&self, k: usize) -> Option<(*mut u8, usize)> {
        let seg = self.segments[k].load(Ordering::Acquire);
        // SAFETY: an installed segment starts with its length, written before it was published.
        (!seg.is_null()).then(|| (seg, unsafe { seg.cast::<usize>().read() }))
    }

    /// The block at `index`, whose segment is installed. The pointer comes from the segment's, so
    /// it may reach the whole block: never make a block's pointer from its `&BlockHeader`, which
    /// covers the header only.
    fn block(&self, index: u32) -> *mut u8 {
        let k = (index >> OFFSET_BITS) as usize;
        let offset = ((index & ((1 << OFFSET_BITS) - 1)) as usize) << UNIT_SHIFT;
        let seg = self.segments[k].load(Ordering::Acquire);
        debug_assert!(!seg.is_null());
        // SAFETY: a block index names a block in an installed segment.
        unsafe { seg.add(offset) }
    }

    /// The header of the block at `index`, whose segment is installed.
    fn header(&self, index: u32) -> &BlockHeader {
        // SAFETY: every block has its header right in front of it; segments stay mapped while
        // the arena lives.
        unsafe { &*self.block(index).sub(BLOCK_HEADER).cast::<BlockHeader>() }
    }

    /// Pop a block of shape `key`, if one was freed.
    fn pop_free(&self, key: u64) -> Option<NonNull<u8>> {
        let list = self.free.iter().find(|l| {
            let k = l.key.load(Ordering::Acquire);
            k == key || k == 0
        })?;
        if list.key.load(Ordering::Acquire) != key {
            return None;
        }
        let backoff = Backoff::new();
        loop {
            let head = list.head.load(Ordering::Acquire);
            let index = head as u32;
            if index == NIL {
                return None;
            }
            // A stale read (the block was popped and is in use again) only makes the CAS fail:
            // the header is arena memory, never written by the block's user.
            let next = self.header(index).next.load(Ordering::Relaxed);
            let new = pack(tag(head).wrapping_add(1), next);
            if list
                .head
                .compare_exchange_weak(head, new, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                return NonNull::new(self.block(index));
            }
            backoff.spin();
        }
    }

    /// Carve a fresh block from the newest segment, mapping the next one when it is full.
    fn bump(&self, size: usize, align: usize) -> Option<NonNull<u8>> {
        let backoff = Backoff::new();
        loop {
            let state = self.bump.load(Ordering::Acquire);
            if state == NO_SEGMENT {
                self.advance(state, 0, size, align)?;
                continue;
            }
            let k = (state >> 32) as usize;
            let offset = state as u32 as usize;
            let (seg, len) = self
                .segment(k)
                .expect("bump points to an installed segment");
            let base = seg.addr();
            let start = (base + offset + BLOCK_HEADER).checked_next_multiple_of(align)?;
            let end = start.checked_add(size)?;
            if end > base + len {
                // The rest of this segment is too small: it stays unused.
                self.advance(state, k + 1, size, align)?;
                continue;
            }
            let next = (k as u64) << 32 | (end - base) as u64;
            if self
                .bump
                .compare_exchange_weak(state, next, Ordering::AcqRel, Ordering::Relaxed)
                .is_err()
            {
                backoff.spin();
                continue;
            }
            let index = (k as u32) << OFFSET_BITS | ((start - base) >> UNIT_SHIFT) as u32;
            // Same provenance as the segment; the range is ours alone now.
            let block = seg.with_addr(start);
            // SAFETY: the header lies in the carved range, in front of the block.
            unsafe {
                block
                    .sub(BLOCK_HEADER)
                    .cast::<BlockHeader>()
                    .write(BlockHeader {
                        next: AtomicU32::new(NIL),
                        index,
                    })
            };
            return NonNull::new(block);
        }
    }

    /// Move the bump from `state` to segment `k`, mapping it if nobody did yet. `None` when the
    /// segment can't be mapped (limit, slots or the OS).
    fn advance(&self, state: u64, k: usize, size: usize, align: usize) -> Option<()> {
        if k >= MAX_SEGMENTS {
            return None;
        }
        if self.segments[k].load(Ordering::Acquire).is_null() {
            self.map(k, size, align)?;
        }
        let first = (k as u64) << 32 | SEGMENT_HEADER as u64;
        // Fails if another thread moved on already: the caller looks again either way.
        let _ = self
            .bump
            .compare_exchange(state, first, Ordering::AcqRel, Ordering::Relaxed);
        Some(())
    }

    /// Map segment `k` with room for a `size` block at `align`, and install it unless another
    /// thread was first. `None` when over the limit or the mapping fails.
    fn map(&self, k: usize, size: usize, align: usize) -> Option<()> {
        let page = page_size();
        let need = (SEGMENT_HEADER + BLOCK_HEADER)
            .checked_add(align)?
            .checked_add(size)?
            .checked_next_multiple_of(page)?;
        let want = (self.initial << k.min(31)).min(MAX_SEGMENT).max(need);
        // Reserve the bytes against the limit first; the last segment gets what is left.
        let mut mapped = self.mapped.load(Ordering::Relaxed);
        let len = loop {
            let room = self.limit.saturating_sub(mapped) / page * page;
            let len = want.min(room);
            // Below `MAX_ALLOC_SEGMENT`, so no block index can be `NIL`.
            if len < need || len >= MAX_ALLOC_SEGMENT {
                return None;
            }
            match self.mapped.compare_exchange_weak(
                mapped,
                mapped + len,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break len,
                Err(m) => mapped = m,
            }
        };
        let flags = libc::MAP_PRIVATE | libc::MAP_ANONYMOUS;
        // No swap reserved for pages never touched. Miri maps only private anonymous memory
        // without other flags; the mapping is the same otherwise.
        #[cfg(not(miri))]
        let flags = flags | libc::MAP_NORESERVE;
        // SAFETY: an anonymous private mapping, faulted in lazily.
        let seg = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                flags,
                -1,
                0,
            )
        };
        if seg == libc::MAP_FAILED {
            self.mapped.fetch_sub(len, Ordering::Relaxed);
            return None;
        }
        let seg = seg.cast::<u8>();
        // SAFETY: fresh memory, ours until published.
        unsafe { seg.cast::<usize>().write(len) };
        if self.segments[k]
            .compare_exchange(ptr::null_mut(), seg, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            // Another thread installed this segment first: use that one.
            // SAFETY: our own mapping, never published.
            unsafe { libc::munmap(seg.cast(), len) };
            self.mapped.fetch_sub(len, Ordering::Relaxed);
        }
        Some(())
    }

    /// The free list of shape `key`, claiming an unused one. `None` when all are taken.
    fn list_for(&self, key: u64) -> Option<&FreeList> {
        for list in &self.free {
            match list
                .key
                .compare_exchange(0, key, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Some(list),
                Err(k) if k == key => return Some(list),
                Err(_) => {}
            }
        }
        None
    }
}

// SAFETY: blocks come from our mappings, sized and aligned per `block_of`, handed out once (the
// bump CAS and the free-list CAS give each block to one caller) until freed; the mappings live
// until the last clone drops.
unsafe impl GkChannelMemory for ChannelArena {
    fn allocate(&self, layout: Layout) -> Option<NonNull<u8>> {
        let (size, align, key) = Self::block_of(layout);
        let block = self.0.pop_free(key).or_else(|| self.0.bump(size, align))?;
        self.0.in_use.fetch_add(size, Ordering::Relaxed);
        Some(block)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        let (size, _, key) = Self::block_of(layout);
        self.0.in_use.fetch_sub(size, Ordering::Relaxed);
        // SAFETY: every block has its header right in front of it.
        let header = unsafe { &*ptr.as_ptr().sub(BLOCK_HEADER).cast::<BlockHeader>() };
        // Every list taken by other shapes: the block is not reused (unmapped with the arena).
        let Some(list) = self.0.list_for(key) else {
            return;
        };
        let backoff = Backoff::new();
        let mut head = list.head.load(Ordering::Relaxed);
        loop {
            header.next.store(head as u32, Ordering::Relaxed);
            let new = pack(tag(head).wrapping_add(1), header.index);
            match list
                .head
                .compare_exchange_weak(head, new, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(h) => {
                    head = h;
                    backoff.spin();
                }
            }
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        #[cfg(test)]
        LIVE_ARENAS.fetch_sub(1, Ordering::Relaxed);
        for k in 0..MAX_SEGMENTS {
            if let Some((seg, len)) = self.segment(k) {
                // SAFETY: mapped by `map` with this length; the last handle is gone, so no
                // block is in use any more.
                unsafe { libc::munmap(seg.cast(), len) };
            }
        }
    }
}

fn pack(tag: u32, index: u32) -> u64 {
    (tag as u64) << 32 | index as u64
}

fn tag(head: u64) -> u32 {
    (head >> 32) as u32
}

fn page_size() -> usize {
    // SAFETY: sysconf has no preconditions.
    unsafe { libc::sysconf(libc::_SC_PAGESIZE) as usize }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use adaptif_gatotkaca_utils::{
        GkThreadWaker, GkTreiberChannel, GkTreiberChannelConfig, GkTreiberChannelError,
        GkTrySendError,
    };

    use super::*;

    type Chan<T> = GkTreiberChannel<T, GkThreadWaker, ChannelArena>;

    fn small() -> GkTreiberChannelConfig {
        GkTreiberChannelConfig::DEFAULT
            .with_slab_nodes(64)
            .with_grow_nodes(64)
            .with_spin_polls(0)
    }

    #[test]
    fn reuses_freed_blocks() {
        let arena = ChannelArena::new(4096, 1 << 20);
        let layout = Layout::from_size_align(40, 8).unwrap();
        let a = arena.allocate(layout).unwrap();
        assert_eq!(arena.in_use(), 40);
        assert_eq!(arena.mapped(), page_size());
        unsafe { arena.deallocate(a, layout) };
        assert_eq!(arena.in_use(), 0);
        let b = arena.allocate(layout).unwrap();
        assert_eq!(a, b);
        // Over-aligned blocks are aligned.
        let big = Layout::from_size_align(256, 128).unwrap();
        let c = arena.allocate(big).unwrap();
        assert_eq!(c.as_ptr().addr() % 128, 0);
        unsafe {
            arena.deallocate(b, layout);
            arena.deallocate(c, big);
        }
        assert_eq!(arena.in_use(), 0);
        // Each shape has its own list.
        assert_eq!(arena.allocate(big).unwrap(), c);
        assert_eq!(arena.allocate(layout).unwrap(), a);
    }

    #[test]
    fn grows_by_segments_and_respects_the_limit() {
        let page = page_size();
        let arena = ChannelArena::new(page, 4 * page);
        let layout = Layout::from_size_align(page / 2, 8).unwrap();
        let mut blocks = Vec::new();
        while let Some(p) = arena.allocate(layout) {
            blocks.push(p);
        }
        // Segments of 1 and 2 pages, then 1 page left of the limit; each segment has a header
        // and each block one: 1 + 3 + 1 half pages.
        assert_eq!(blocks.len(), 5);
        assert_eq!(arena.mapped(), 4 * page);
        // A single allocation larger than any segment left fails.
        assert!(arena
            .allocate(Layout::from_size_align(2 * page, 8).unwrap())
            .is_none());
        for p in blocks {
            unsafe { arena.deallocate(p, layout) };
        }
        assert_eq!(arena.in_use(), 0);
    }

    #[test]
    fn large_block_gets_its_own_segment() {
        let page = page_size();
        let arena = ChannelArena::new(page, 1 << 30);
        let small = Layout::from_size_align(64, 8).unwrap();
        let big = Layout::from_size_align(10 * page, 64).unwrap();
        let a = arena.allocate(small).unwrap();
        let b = arena.allocate(big).unwrap();
        assert_eq!(b.as_ptr().addr() % 64, 0);
        // The whole block is writable.
        unsafe { b.as_ptr().write_bytes(0xab, big.size()) };
        let c = arena.allocate(small).unwrap();
        assert_ne!(a, c);
        unsafe {
            arena.deallocate(a, small);
            arena.deallocate(b, big);
            arena.deallocate(c, small);
        }
        assert_eq!(arena.in_use(), 0);
    }

    /// Threads allocate, fill, check and free blocks of several shapes at once: no block is
    /// handed to two threads, and every byte comes back.
    #[test]
    fn concurrent_allocate_and_free() {
        let arena = ChannelArena::new(page_size(), 1 << 30);
        let shapes = [(24, 8), (64, 8), (200, 16), (4096, 64), (40_000, 128)];
        // Under miri, just enough to reuse blocks of every shape from several threads.
        let (threads, rounds) = if cfg!(miri) {
            (3u8, 12)
        } else {
            (8, 20_000usize)
        };
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let arena = arena.clone();
                std::thread::spawn(move || {
                    let mut held = Vec::new();
                    for i in 0..rounds {
                        let (size, align) = shapes[(i + t as usize) % shapes.len()];
                        let layout = Layout::from_size_align(size, align).unwrap();
                        let p = arena.allocate(layout).unwrap();
                        assert_eq!(p.as_ptr().addr() % align, 0);
                        unsafe { p.as_ptr().write_bytes(t, size) };
                        held.push((p, layout));
                        if held.len() > 16 || i % 3 == 0 {
                            let (p, layout) = held.swap_remove(i % held.len());
                            let bytes =
                                unsafe { std::slice::from_raw_parts(p.as_ptr(), layout.size()) };
                            assert!(bytes.iter().all(|&b| b == t), "block shared by threads");
                            unsafe { arena.deallocate(p, layout) };
                        }
                    }
                    for (p, layout) in held {
                        unsafe { arena.deallocate(p, layout) };
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(arena.in_use(), 0);
    }

    #[test]
    fn full_arena_makes_unbounded_send_full() {
        let arena = ChannelArena::new(page_size(), 16 * page_size());
        let chan = Chan::<u64>::with_memory(small(), arena.clone()).unwrap();
        let mut rx = chan.receiver().unwrap();
        let mut tx = chan.sender().unwrap();
        let mut sent = 0u64;
        loop {
            match tx.try_send(sent) {
                Ok(()) => sent += 1,
                Err(GkTrySendError::Full(_)) => break,
                Err(GkTrySendError::Closed(_)) => unreachable!(),
            }
        }
        assert!(sent >= 64);
        for i in 0..sent {
            assert_eq!(rx.try_recv(), Some(i));
        }
        // Emptied nodes came home: sending works again.
        tx.try_send(7).unwrap();
        assert_eq!(rx.try_recv(), Some(7));
        drop((tx, rx, chan));
        assert_eq!(arena.in_use(), 0);
    }

    struct Counted(std::sync::Arc<AtomicUsize>);
    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn many_threads_and_leftovers_are_dropped() {
        let arena = ChannelArena::new(page_size(), 1 << 30);
        let drops = std::sync::Arc::new(AtomicUsize::new(0));
        let chan = Chan::<Counted>::with_memory(small(), arena.clone()).unwrap();
        let mut rx = chan.receiver().unwrap();
        const PER: usize = 20_000;
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let mut tx = chan.sender().unwrap();
                let drops = drops.clone();
                std::thread::spawn(move || {
                    for _ in 0..PER {
                        assert!(tx.send(Counted(drops.clone())).is_ok());
                    }
                })
            })
            .collect();
        let mut got = 0;
        while got < 4 * PER - 100 {
            if rx.try_recv().is_some() {
                got += 1;
            }
        }
        for h in handles {
            h.join().unwrap();
        }
        // 100 left in the channel: dropped with the receiver.
        drop(rx);
        drop(chan);
        assert_eq!(drops.load(Ordering::Relaxed), 4 * PER);
        assert_eq!(arena.in_use(), 0);
    }

    #[test]
    fn sender_outlives_receiver_and_factory() {
        let arena = ChannelArena::new(page_size(), 1 << 20);
        let chan = Chan::<String>::with_memory(small(), arena.clone()).unwrap();
        let rx = chan.receiver().unwrap();
        let mut tx = chan.sender().unwrap();
        tx.send("queued".into()).unwrap();
        drop(arena);
        drop(chan);
        drop(rx);
        // The memory is still mapped (the sender holds a clone): this must not fault.
        assert!(matches!(
            tx.try_send("late".into()),
            Err(GkTrySendError::Closed(_))
        ));
        let arena2 = ChannelArena::new(page_size(), 1 << 20);
        let chan2 = Chan::<String>::with_memory(small(), arena2).unwrap();
        drop(chan2.receiver().unwrap());
        assert_eq!(chan2.sender().err(), Some(GkTreiberChannelError::CLOSED));
        drop(tx);
    }

    /// Building and dropping multi-thread runtimes (the engine's builder, and the tokio-style
    /// one the shim uses, with a `block_on` and a spawn from this thread) frees every arena:
    /// control channels and remote-waker queues (#1461). `LIVE_ARENAS` counts the whole process,
    /// so the check runs alone, in a child process of this test binary.
    #[cfg(feature = "sync")]
    #[test]
    fn runtime_drop_frees_every_arena() {
        const CHILD: &str = "GK_ARENA_LEAK_CHILD";
        const NAME: &str = "driver::gk_arena::tests::runtime_drop_frees_every_arena";
        if std::env::var_os(CHILD).is_none() {
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args([NAME, "--exact", "--test-threads=1"])
                .env(CHILD, "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&out.stdout);
            assert!(
                out.status.success() && stdout.contains("1 passed"),
                "child run failed:\n{stdout}\n{}",
                String::from_utf8_lossy(&out.stderr)
            );
            return;
        }
        // Threads that outlive a drop (none should) get a moment.
        let settled = || {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while LIVE_ARENAS.load(Ordering::Relaxed) != 0 && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            LIVE_ARENAS.load(Ordering::Relaxed)
        };
        assert_eq!(settled(), 0, "arenas alive before the first runtime");
        for i in 0..4 {
            let rt = crate::RuntimeBuilder::<crate::IoUringDriver>::new()
                .enable_timer()
                .multi_thread()
                .worker_threads(2)
                .build()
                .unwrap();
            assert!(LIVE_ARENAS.load(Ordering::Relaxed) > 0);
            drop(rt);
            assert_eq!(
                settled(),
                0,
                "engine runtime {i}: arenas left after its drop"
            );

            let rt = crate::multi_thread::compat::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let n = rt.block_on(async { crate::multi_thread::compat::spawn(async { 7 }).await });
            assert_eq!(n.unwrap(), 7);
            drop(rt);
            assert_eq!(
                settled(),
                0,
                "tokio-style runtime {i}: arenas left after its drop"
            );
        }
    }
    /// A long-lived runtime wakes a task of each of several short-lived runtimes on other
    /// threads, each dropped after the wake (#1462). The long-lived runtime's cached target of
    /// a dropped runtime (its sender and arena handle) is swept at its next wake of another
    /// runtime, and the last one before it parks: the live arenas return to the baseline
    /// instead of growing by one per dropped runtime. Child process, as above.
    ///
    /// The waker is handed out only once its task has returned `Pending` (#1474): woken while
    /// it still runs, the task is only marked notified (`transition_to_notified_without_submit`),
    /// with no remote wake, so no target would be cached and the count would stay at the
    /// baseline for good (a busy machine lost that race, deadline or not).
    #[cfg(feature = "sync")]
    #[test]
    fn remote_targets_of_dropped_runtimes_are_swept() {
        use std::{
            cell::Cell,
            future::poll_fn,
            rc::Rc,
            sync::mpsc,
            task::{Poll, Waker},
        };

        const CHILD: &str = "GK_ARENA_SWEEP_CHILD";
        const NAME: &str = "driver::gk_arena::tests::remote_targets_of_dropped_runtimes_are_swept";
        const ROUNDS: usize = 6;
        if std::env::var_os(CHILD).is_none() {
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args([NAME, "--exact", "--test-threads=1"])
                .env(CHILD, "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&out.stdout);
            assert!(
                out.status.success() && stdout.contains("1 passed"),
                "child run failed:\n{stdout}\n{}",
                String::from_utf8_lossy(&out.stderr)
            );
            return;
        }
        // The live count once it equals `want` (threads that outlive a drop get a moment; a
        // generous bound for a loaded machine, it returns as soon as the count is reached).
        let settled = |want: usize| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while LIVE_ARENAS.load(Ordering::Relaxed) != want
                && std::time::Instant::now() < deadline
            {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            LIVE_ARENAS.load(Ordering::Relaxed)
        };
        let mut long = crate::RuntimeBuilder::<crate::IoUringDriver>::new()
            .enable_timer()
            .build()
            .unwrap();
        let baseline = LIVE_ARENAS.load(Ordering::Relaxed);
        assert!(baseline > 0);
        for round in 0..ROUNDS {
            let (tx, rx) = mpsc::channel::<Waker>();
            let short = std::thread::spawn(move || {
                let mut rt = crate::RuntimeBuilder::<crate::IoUringDriver>::new()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    // A task of this runtime that parks with its waker in `slot` and ends once
                    // woken. The waker goes out from here, once the task has parked: then it is
                    // not running, and a wake from another thread is a remote wake.
                    let slot = Rc::new(Cell::new(None::<Waker>));
                    let parked = slot.clone();
                    let mut polled = false;
                    let task = crate::spawn(poll_fn(move |cx| {
                        if polled {
                            return Poll::Ready(());
                        }
                        polled = true;
                        parked.set(Some(cx.waker().clone()));
                        Poll::Pending
                    }));
                    let waker = loop {
                        crate::task::yield_now().await;
                        if let Some(waker) = slot.take() {
                            break waker;
                        }
                    };
                    tx.send(waker).unwrap();
                    task.await.unwrap();
                });
            });
            let waker = rx.recv().unwrap();
            // Woken from the long-lived runtime: it caches a target of the short-lived one.
            // Before that, the wake sweeps the target of the runtime dropped last round.
            long.block_on(async move { waker.wake() });
            short.join().unwrap();
            // The short-lived runtime is gone; the long-lived one holds only its arena (one).
            assert_eq!(
                settled(baseline + 1),
                baseline + 1,
                "round {round}: arenas of dropped runtimes still held"
            );
        }
        // A park sweeps the last one.
        long.block_on(async { crate::time::sleep(std::time::Duration::from_millis(1)).await });
        assert_eq!(
            settled(baseline),
            baseline,
            "the last dropped runtime's arena is still held after a park"
        );
        drop(long);
        assert_eq!(
            settled(0),
            0,
            "arenas left after the long-lived runtime's drop"
        );
    }
}

/// Run by miri (scripts/check/loom-miri.sh), which reports leaks: arena handles alone, without
/// a ring or a channel.
#[cfg(test)]
mod miri_tests {
    use std::{
        sync::{atomic::AtomicUsize, mpsc, Arc},
        task::{Context, Poll, Waker},
    };

    use adaptif_gatotkaca_utils::{
        GkAsyncWaker, GkTreiberChannel, GkTreiberChannelConfig, GkWaker,
    };

    use super::*;

    /// A freed block that is handed out again can be written whole.
    #[test]
    fn reused_block_is_writable() {
        let arena = ChannelArena::new(4096, 1 << 20);
        let layout = Layout::from_size_align(40, 8).unwrap();
        let first = arena.allocate(layout).unwrap();
        // SAFETY: allocated with this layout.
        unsafe { arena.deallocate(first, layout) };
        let again = arena.allocate(layout).unwrap();
        assert_eq!(again, first);
        // SAFETY: a 40-byte block that is ours, given back with its layout.
        unsafe {
            again.as_ptr().write_bytes(7, 40);
            arena.deallocate(again, layout);
        }
        assert_eq!(arena.in_use(), 0);
    }

    /// A channel waker whose `unpark` gives other threads a turn, so that the receiver also
    /// takes the task-cell path.
    struct Yielding;

    impl GkWaker for Yielding {
        fn prepare(&mut self) {}

        fn park(&self, _: Option<std::time::Duration>) {
            std::thread::yield_now();
        }

        fn unpark(&self) {
            std::thread::yield_now();
        }
    }

    impl GkAsyncWaker for Yielding {
        fn register(&mut self, _: &Waker) {}
    }

    /// A value that owns memory and counts its drops.
    struct Value(Arc<AtomicUsize>, #[allow(dead_code)] String);

    impl Drop for Value {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// The channel over this arena, which hands freed blocks out again: new senders, sends and
    /// sender drops while the receiver takes and retires them, then while the receiver is
    /// dropped. Every value is dropped once the sends and the receiver's drop have returned, with
    /// a sender still alive, and the arena ends unused.
    fn churn(receiver_polls: usize, lifo: bool) {
        let arena = ChannelArena::new(4096, 1 << 22);
        {
            let config = GkTreiberChannelConfig::DEFAULT
                .with_slab_nodes(1)
                .with_grow_nodes(1)
                .with_spin_polls(0)
                .with_lifo(lifo);
            let chan = GkTreiberChannel::<Value, Yielding, ChannelArena>::with_memory(
                config,
                arena.clone(),
            )
            .unwrap();
            let mut rx = chan.receiver_with_waker(Yielding).unwrap();
            let keep = chan.sender().unwrap();
            let made = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(AtomicUsize::new(0));
            let (alive_tx, alive_rx) = mpsc::channel();
            let threads: Vec<_> = (0..2)
                .map(|_| {
                    let (chan, made, dropped) = (chan.clone(), made.clone(), dropped.clone());
                    let alive = alive_tx.clone();
                    std::thread::spawn(move || {
                        for _ in 0..4 {
                            let Ok(mut tx) = chan.sender() else { break };
                            for _ in 0..2 {
                                made.fetch_add(1, Ordering::SeqCst);
                                let _ = tx.try_send(Value(dropped.clone(), "x".into()));
                                std::thread::yield_now();
                            }
                        }
                        // One sender that outlives the receiver.
                        let mut last = chan.sender().ok();
                        if let Some(tx) = last.as_mut() {
                            made.fetch_add(1, Ordering::SeqCst);
                            let _ = tx.try_send(Value(dropped.clone(), "y".into()));
                        }
                        let (release, held) = mpsc::channel::<()>();
                        alive.send(release).unwrap();
                        let _ = held.recv();
                        drop(last);
                    })
                })
                .collect();
            let mut cx = Context::from_waker(Waker::noop());
            for _ in 0..receiver_polls {
                if let Poll::Ready(Ok(value)) = rx.poll_recv(&mut cx) {
                    drop(value);
                }
                std::thread::yield_now();
            }
            drop(rx);
            let releases: Vec<_> = (0..2).map(|_| alive_rx.recv().unwrap()).collect();
            assert_eq!(
                dropped.load(Ordering::SeqCst),
                made.load(Ordering::SeqCst),
                "a value is stranded"
            );
            drop(releases);
            threads.into_iter().for_each(|t| t.join().unwrap());
            drop(keep);
        }
        assert_eq!(arena.in_use(), 0, "a block was not given back");
        assert_eq!(arena.ref_count(), 1);
    }

    #[test]
    fn churn_receiver_dropped_early() {
        churn(3, false);
    }

    #[test]
    fn churn_receiver_dropped_late() {
        churn(40, false);
    }

    #[test]
    fn churn_lifo() {
        churn(20, true);
    }

    /// Clones on other threads, a block carved and given back through different clones: when the
    /// last handle drops, `Inner` and its segment are freed (miri fails the test on a leak).
    #[test]
    fn new_clone_drop() {
        let arena = ChannelArena::new(4096, 1 << 20);
        let clones: Vec<ChannelArena> = (0..3).map(|_| arena.clone()).collect();
        assert_eq!(arena.ref_count(), 4);
        let t = std::thread::spawn(move || {
            let layout = Layout::from_size_align(40, 8).unwrap();
            let p = clones[0].allocate(layout).unwrap();
            // SAFETY: allocated just above with this layout, from a clone of this arena.
            unsafe { clones[1].deallocate(p, layout) };
            assert_eq!(clones[2].in_use(), 0);
            drop(clones);
        });
        t.join().unwrap();
        assert_eq!(arena.ref_count(), 1);
        // Never mapped: dropped as well.
        drop(ChannelArena::new(4096, 1 << 20).clone());
    }
}
