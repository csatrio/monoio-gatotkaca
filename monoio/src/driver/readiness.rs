//! Cached readiness of a socket, fed by multishot `IORING_OP_POLL_ADD`.
//!
//! This is the readiness mode under the borrowed-buffer APIs (`poll_read_ready` +
//! [`try_recv_uninit`](super::shared_fd::SharedFd::try_recv_uninit) etc.): wait until the
//! kernel reports an event, then make the syscall on the caller's own memory. No io_uring op
//! ever holds a borrowed buffer, so dropping the caller's future at any point is sound.
//!
//! # Model (tokio's `ScheduledIo`)
//!
//! - One cached [`Ready`] set per file. It starts as `READABLE | WRITABLE`: the first read
//!   or write is tried before anything is armed (a spurious `WouldBlock` costs one syscall; an
//!   armed poll would cost a ring round trip even when data is already there). Those two bits
//!   are flagged as *assumed* until the direction's first event: `poll_read_ready` /
//!   `poll_write_ready` take them as set, while a [`Readiness`] (`ready()`, `readable()`,
//!   `writable()`) ignores them and arms the poll, which reports the current state at once,
//!   so `readable()` on a fresh socket waits for data as in tokio.
//! - The CQE mask is the socket's wakeup key, not a fresh `poll(2)`: every data wakeup carries
//!   `POLLPRI` too (`sock_def_readable`), so there is no `PRIORITY` readiness (it would be set
//!   on every read).
//! - One multishot poll per direction (per ring, see "Threads"), armed lazily: only when a
//!   direction is polled while its bits are clear, or when [`try_io`](ScheduledIo::try_io)
//!   finds them clear or gets a `WouldBlock` (no waiter then; tokio's edge-triggered
//!   registration reports the next edge to a later `try_io` the same way, issue #1317). It
//!   then stays armed for the life of the file; each wakeup of the socket posts a CQE with
//!   the `poll(2)` mask, which the driver queues in the op slot, merged into one
//!   (`MultishotOp::set_coalesce`), and wakes the op's waker.
//! - `poll_ready` folds the queued masks into the cached set and returns the bits of its
//!   direction; [`clear`](ScheduledIo::clear) drops bits after the caller saw `WouldBlock`.
//!   A CQE that arrives between the fold and the clear stays queued and is folded on the next
//!   poll, so no event is lost (at worst one spurious wakeup, as in tokio).
//! - Bits already cached are not handed out blind: the events this ring's poll queued since are
//!   folded first, so a caller that never sees `WouldBlock` (a loop on `ready()` waiting for
//!   `is_read_closed()`) sees the peer's close as tokio's reactor would. If this ring has no
//!   poll of the direction armed (it ended, or the bits came from another ring's poll), a
//!   cached hit arms one, except for the optimistic initial bits.
//! - Every wait runs one skeleton, `ScheduledIo::poll_dir_with`: check and fold, register,
//!   op lock, fold or arm, check again. Its ring side is a `PollOps`; the loom models
//!   (`readiness::loom_tests`) run the same skeleton with one that has no ring.
//! - The kernel may end a multishot poll (final CQE without `F_MORE`, e.g. on CQ overflow or
//!   a cancel); the next poll of that direction with clear bits arms a new one. On a kernel
//!   without multishot poll (< 5.13) every poll is single-shot and is re-armed this way.
//! - Wakers, per direction, as in tokio: one *dedicated* slot for `poll_read_ready` /
//!   `poll_write_ready` (a reader and a writer can wait at the same time; two tasks polling
//!   the same direction this way is last-poller-wins), plus a list for the
//!   [`Readiness`] futures (`ready()`, `readable()`, `writable()`, `AsyncFd`), where every
//!   waiter is woken. The op slot holds one waker: the direction's [`Waiters`], which wakes
//!   all of them. A waiter registers *before* the queued events are folded and the cache is
//!   checked, so an event cannot slip between the check and the registration. A dropped
//!   `Readiness` removes its entry (cancel safe in `select!`).
//! - Each fold bumps a tick stored next to the bits (24 bits, wrapping, never 0). A `Ready`
//!   handed out carries the tick it saw; [`clear`](ScheduledIo::clear) does nothing if the
//!   tick moved since, so a `WouldBlock` on one thread cannot erase an event another thread
//!   folded meanwhile (tokio's `Tick::Clear`).
//! - The dedicated-slot polls (`poll_read_ready`/`poll_write_ready`) take one unit of the
//!   task's coop budget when they return `Ready` (tokio's `Registration::poll_ready`);
//!   `async_io` takes one per successful call; `Readiness` takes none (as tokio).
//!
//! # Lifetime
//!
//! The state lives in the `SharedFd`'s shared `Inner` and the ops name the file by fd/slot
//! only (no `SharedFd` clone, which would be a reference cycle). Before the fd is closed or
//! handed out (`try_unwrap`) the state is [`shutdown`](ScheduledIo::shutdown): dropping the
//! ops pushes their `AsyncCancel` (on the current ring: ahead of the close), and the kernel
//! holds its own file reference until each poll has ended. On a ring of this thread that is
//! not being driven (the file is dropped outside of `block_on`) the cancel is submitted at
//! once (`ring::run_on`), else it would wait for that runtime's next `block_on` with the socket
//! kept open. When the fd is handed out (`try_unwrap`, issue #141) the current ring is
//! submitted too, before the fd is returned, so the caller's close really closes the socket. A
//! poll armed on another thread's
//! ring is cancelled when that runtime runs the release posted to it; until then the kernel
//! keeps the socket open (no FIN to the peer), although its fd is already closed. A ring can
//! only cancel its own ops, so this cannot be done from the closing thread.
//!
//! # Threads
//!
//! The state is `Send + Sync` (a socket may move to another runtime thread, and its halves may
//! be polled from two). The cached set is an atomic; each direction's polls are
//! [`DetachedMulti`]s (ring id, slot index, data: no driver `Rc`) behind a small lock, so two
//! threads polling the same direction take turns. A poll is only ever driven on the ring it
//! was armed on, and a direction has at most one poll per ring. A task waiting on a direction
//! waits on a poll of its own ring (armed then if there is none): it never depends on another
//! runtime being driven. The kernel reports the current state at once on arming, so no event
//! is lost.
//!
//! When a ring arms its poll, the polls of other rings on which no task waits for the
//! direction any more are released on their own ring (posted there if it is another thread's,
//! see `driver::ring`): the file moved to this ring. A poll of a ring whose task waits too is
//! kept, so two runtimes waiting on one socket (an `Arc<UdpSocket>` shared by two cores) cost
//! one `POLL_ADD` each for the life of the socket, not one `POLL_ADD` and one cancel per wake
//! (#54). Every poll's CQE wakes all waiters of the direction; a waiter woken by another ring's
//! CQE folds its own ring's (the kernel posts the event to every poll). Shutdown releases all
//! polls the same way, from whichever thread drops the file.
//!
//! Only an arm made for a registered waiter lets other rings' polls go. The arms made with no
//! waiter (a cached hit, and [`try_io`](ScheduledIo::try_io), `Waiter::Nobody`) keep them, and
//! `Nobody` never counts as a waiter of its ring: two runtimes that only `try_send`/`try_recv`
//! on one socket (neither registers a waiter) would otherwise each let the other's poll go on
//! every `WouldBlock`, a `POLL_ADD` and a cancel per call (#1338). Each ring that uses the
//! direction keeps one poll instead, so a direction has at most one poll per ring that ever
//! used it; one left on a ring the file moved away from is let go by the next arm for a waiter,
//! or at shutdown.

use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, OnceLock,
    },
    task::{Context, Poll, Wake, Waker},
};

// loom's atomic under `--cfg loom`, for the model tests in `readiness::loom_tests`. The waker
// `Arc`s stay std's (`Wake` needs one); `SpinLock` switches itself.
#[cfg(loom)]
use loom::sync::atomic::AtomicU32;
#[cfg(not(loom))]
use std::sync::atomic::AtomicU32;

use super::{
    op::{
        multishot::DetachedMulti,
        poll::{multishot_poll_supported, PollMulti},
    },
    ring::{self, RingId},
    shared_fd::FdRef,
};
use crate::{
    io::{ready::TICK_MAX, Interest, Ready},
    task::coop,
    utils::spin_lock::SpinLock,
};

/// How a [`Readiness`] names its file at each poll (the fixed slot only on its own ring, so
/// it is looked up per poll, not stored).
pub(crate) trait FdSource {
    fn fd_ref(&self) -> FdRef;
}

impl FdSource for std::os::fd::RawFd {
    #[inline]
    fn fd_ref(&self) -> FdRef {
        FdRef::Raw(*self)
    }
}

/// A direction of a socket's readiness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
    Read,
    Write,
}

/// Cache flag: the read direction's `READABLE` is the optimistic initial bit, not an event.
const ASSUMED_READ: u32 = 0x40;
/// Cache flag: the write direction's `WRITABLE` is the optimistic initial bit.
const ASSUMED_WRITE: u32 = 0x80;

impl Direction {
    /// The cache flag saying this direction's bit is still the optimistic initial one.
    #[inline]
    fn assumed_flag(self) -> u32 {
        match self {
            Direction::Read => ASSUMED_READ,
            Direction::Write => ASSUMED_WRITE,
        }
    }

    /// The bit that starts out assumed.
    #[inline]
    fn assumed_bit(self) -> Ready {
        match self {
            Direction::Read => Ready::READABLE,
            Direction::Write => Ready::WRITABLE,
        }
    }

    /// The cached bits this direction reports.
    #[inline]
    pub(crate) fn mask(self) -> Ready {
        match self {
            Direction::Read => Ready::READ_MASK,
            Direction::Write => Ready::WRITE_MASK,
        }
    }

    /// The `poll(2)` events its poll asks for (`POLLERR` and `POLLHUP` are always reported).
    #[inline]
    fn poll_events(self) -> u32 {
        match self {
            Direction::Read => (libc::POLLIN | libc::POLLRDHUP) as u32,
            Direction::Write => libc::POLLOUT as u32,
        }
    }
}

/// Who waits: the dedicated slot of `poll_*_ready`, or a [`Readiness`] future's list entry.
enum Waiter<'a> {
    Dedicated,
    /// Nobody: [`ScheduledIo::try_io`] folds queued events and arms the poll, without waiting.
    Nobody,
    /// The entry's token; 0 until the first registration assigns one.
    List(&'a mut u64),
}

impl Waiter<'_> {
    /// The dedicated slot (`poll_*_ready`, the path under tokio-trait IO) takes the optimistic
    /// initial bits as set: the first syscall is tried at once. A `Readiness` (`ready()`,
    /// `readable()`) waits for what the kernel reports, as tokio does: on a fresh socket it
    /// arms the poll, which reports the current state at once.
    #[inline]
    fn takes_assumed(&self) -> bool {
        matches!(self, Waiter::Dedicated | Waiter::Nobody)
    }
}

/// Tokens of list entries, unique in the process (0 = none).
static NEXT_TOKEN: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
struct WaiterList {
    /// The dedicated slot's waker, with the ring of the task that polled.
    dedicated: Option<(RingId, Waker)>,
    /// `(token, ring, waker)` of each waiting `Readiness`.
    list: Vec<(u64, RingId, Waker)>,
}

/// The wakers of one direction. As a [`Waker`] (it is the op slot's), it wakes them all.
struct Waiters {
    inner: SpinLock<WaiterList>,
}

impl Waiters {
    fn new() -> Self {
        Self {
            inner: SpinLock::new(WaiterList::default()),
        }
    }

    /// Register `waker` for `waiter`, polled on `ring`. `Nobody` registers nothing (and so
    /// never counts in [`waits_on`](Self::waits_on)).
    fn register(&self, waiter: &mut Waiter<'_>, waker: &Waker, ring: RingId) {
        if let Waiter::Nobody = waiter {
            return;
        }
        let mut w = self.inner.lock();
        match waiter {
            Waiter::Nobody => {}
            Waiter::Dedicated => match &mut w.dedicated {
                Some((r, old)) if *r == ring && old.will_wake(waker) => {}
                slot => *slot = Some((ring, waker.clone())),
            },
            Waiter::List(token) => {
                if **token != 0 {
                    if let Some((_, r, old)) = w.list.iter_mut().find(|(t, ..)| *t == **token) {
                        *r = ring;
                        if !old.will_wake(waker) {
                            *old = waker.clone();
                        }
                        return;
                    }
                } else {
                    **token = NEXT_TOKEN.fetch_add(1, Ordering::Relaxed);
                }
                w.list.push((**token, ring, waker.clone()));
            }
        }
    }

    fn remove(&self, token: u64) {
        let mut w = self.inner.lock();
        if let Some(i) = w.list.iter().position(|(t, ..)| *t == token) {
            w.list.swap_remove(i);
        }
    }

    /// Whether a task polled on `ring` waits on this direction.
    fn waits_on(&self, ring: RingId) -> bool {
        let w = self.inner.lock();
        matches!(w.dedicated, Some((r, _)) if r == ring)
            || w.list.iter().any(|(_, r, _)| *r == ring)
    }

    fn take_all(&self) -> (Option<Waker>, Vec<(u64, RingId, Waker)>) {
        let mut w = self.inner.lock();
        (
            w.dedicated.take().map(|(_, w)| w),
            std::mem::take(&mut w.list),
        )
    }
}

impl Wake for Waiters {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // Taken under the lock, woken outside it: a waker may poll readiness again (on this
        // thread, a local wake only queues the task; still, no lock is held across it).
        let (dedicated, mut list) = self.take_all();
        if let Some(w) = dedicated {
            w.wake();
        }
        for (_, _, w) in list.drain(..) {
            w.wake();
        }
        // Give the (now empty) allocation back, so the next wait does not allocate again.
        if list.capacity() != 0 {
            let mut w = self.inner.lock();
            if w.list.capacity() == 0 {
                w.list = list;
            }
        }
    }
}

/// The polls of one direction: at most one per ring (see the module docs, "Threads"). The first
/// is inline: one ring is the common case.
#[derive(Default)]
struct Polls {
    first: Option<DetachedMulti<PollMulti>>,
    more: Vec<DetachedMulti<PollMulti>>,
}

impl Polls {
    fn iter(&self) -> impl Iterator<Item = &DetachedMulti<PollMulti>> {
        self.first.iter().chain(self.more.iter())
    }

    /// The poll armed on `ring`.
    fn get_mut(&mut self, ring: RingId) -> Option<&mut DetachedMulti<PollMulti>> {
        self.first
            .iter_mut()
            .chain(self.more.iter_mut())
            .find(|op| op.ring() == ring)
    }

    /// Take the poll armed on `ring` out.
    fn remove(&mut self, ring: RingId) -> Option<DetachedMulti<PollMulti>> {
        if self.first.as_ref().is_some_and(|op| op.ring() == ring) {
            let op = self.first.take();
            self.first = self.more.pop();
            return op;
        }
        let i = self.more.iter().position(|op| op.ring() == ring)?;
        Some(self.more.swap_remove(i))
    }

    fn push(&mut self, op: DetachedMulti<PollMulti>) {
        debug_assert!(self.iter().all(|o| o.ring() != op.ring()));
        if self.first.is_none() {
            self.first = Some(op);
        } else {
            self.more.push(op);
        }
    }

    /// Move the polls `drop_it` picks to `out`.
    fn take_if(
        &mut self,
        mut drop_it: impl FnMut(&DetachedMulti<PollMulti>) -> bool,
        out: &mut Vec<DetachedMulti<PollMulti>>,
    ) {
        let mut i = 0;
        while i < self.more.len() {
            if drop_it(&self.more[i]) {
                out.push(self.more.swap_remove(i));
            } else {
                i += 1;
            }
        }
        if self.first.as_ref().is_some_and(&mut drop_it) {
            out.extend(self.first.take());
            self.first = self.more.pop();
        }
    }

    fn take_all(&mut self) -> impl Iterator<Item = DetachedMulti<PollMulti>> {
        self.first
            .take()
            .into_iter()
            .chain(std::mem::take(&mut self.more))
    }
}

/// One direction: its polls (armed lazily, one per ring that waits) and its waiters (allocated
/// on the first wait).
struct Dir {
    op: SpinLock<Polls>,
    /// The waiters and the waker made of them, handed to the op slots.
    waiters: OnceLock<(Arc<Waiters>, Waker)>,
}

impl Dir {
    fn new() -> Self {
        Self {
            op: SpinLock::new(Polls::default()),
            waiters: OnceLock::new(),
        }
    }

    #[inline]
    fn waiters(&self) -> &(Arc<Waiters>, Waker) {
        self.waiters.get_or_init(|| {
            let w = Arc::new(Waiters::new());
            let waker = Waker::from(w.clone());
            (w, waker)
        })
    }
}

/// The ring side of [`ScheduledIo::poll_dir_with`]: what its skeleton does with a direction's
/// polls, always under the direction's op lock. The real one ([`RingOps`]) drives the polls of
/// the current ring; the loom model has one without a ring, so both run the same skeleton.
trait PollOps {
    /// The ring the caller runs on (its waiters are registered with it).
    fn ring(&self) -> RingId;

    /// Fold what this ring's poll of `dir` queued, leaving `fan` registered for its next CQE.
    /// Returns whether this ring has a poll of `dir` armed afterwards. The error the kernel
    /// ended it with (other than `ECANCELED`) goes to `error`.
    fn drain(
        &mut self,
        io: &ScheduledIo,
        dir: Direction,
        polls: &mut Polls,
        fan: &mut Context<'_>,
        error: &mut Option<io::Error>,
    ) -> bool;

    /// Arm a poll of `dir` on this ring (it has none). With `prune`, the polls of other rings
    /// on which no task waits for `dir` any more (per `waiters`) are let go: the file moved
    /// here.
    fn arm(
        &mut self,
        dir: Direction,
        polls: &mut Polls,
        waiters: &Waiters,
        prune: bool,
    ) -> io::Result<()>;

    /// Whether bits handed out from the cache (no wait) should come with a poll armed on this
    /// ring, so that the events after them are folded too.
    fn arm_for_cached(&self) -> bool;
}

/// [`PollOps`] on the current ring. Polls let go of are released when it is dropped, after the
/// op lock (a release may post to another thread, which is no work for a spin lock).
struct RingOps {
    fd: FdRef,
    ring: RingId,
    stale: Vec<DetachedMulti<PollMulti>>,
}

impl RingOps {
    fn new(fd: FdRef) -> Self {
        Self {
            fd,
            ring: ring::current_ring(),
            stale: Vec::new(),
        }
    }
}

impl PollOps for RingOps {
    #[inline]
    fn ring(&self) -> RingId {
        self.ring
    }

    fn drain(
        &mut self,
        io: &ScheduledIo,
        dir: Direction,
        polls: &mut Polls,
        fan: &mut Context<'_>,
        error: &mut Option<io::Error>,
    ) -> bool {
        let Some(op) = polls.get_mut(self.ring) else {
            return false;
        };
        // Fold every queued event; ends with `Pending` (the fan-out waker registered) or with
        // the op finished.
        let finished = op.with_current(|op| loop {
            match op.poll_next(fan) {
                Poll::Ready(Some(cqe)) => {
                    let res = cqe.res();
                    if res >= 0 {
                        io.fold(dir, Ready::from_poll_mask(res as u32));
                    } else if res != -libc::ECANCELED {
                        *error = Some(io::Error::from_raw_os_error(-res));
                    }
                }
                Poll::Ready(None) => break true,
                Poll::Pending => break false,
            }
        });
        match finished {
            Some(false) => true,
            // Finished: its slot is free (dropping it does nothing).
            Some(true) => {
                polls.remove(self.ring);
                false
            }
            // Its data was lost to a panic in an earlier drain (the slot was released then).
            None => {
                self.stale.extend(polls.remove(self.ring));
                false
            }
        }
    }

    fn arm(
        &mut self,
        dir: Direction,
        polls: &mut Polls,
        waiters: &Waiters,
        prune: bool,
    ) -> io::Result<()> {
        if prune {
            let ring = self.ring;
            polls.take_if(
                |op| op.ring() != ring && !waiters.waits_on(op.ring()),
                &mut self.stale,
            );
        }
        let mut op = DetachedMulti::submit(PollMulti::new(self.fd, dir.poll_events()))
            .map_err(|(e, _)| e)?;
        op.with_current(|op| op.set_coalesce());
        polls.push(op);
        Ok(())
    }

    #[inline]
    fn arm_for_cached(&self) -> bool {
        // A single-shot poll ends at its first event: arming one per cached hit would cost a
        // POLL_ADD per call. Those kernels re-arm on `WouldBlock` only, as before.
        multishot_poll_supported()
    }
}

/// Readiness state of one file. See the module docs.
pub(crate) struct ScheduledIo {
    /// A packed [`Ready`]: the event bits and the tick of the last fold.
    state: AtomicU32,
    read: Dir,
    write: Dir,
}

impl ScheduledIo {
    pub(crate) fn new() -> Self {
        Self {
            state: AtomicU32::new(
                (Ready::READABLE | Ready::WRITABLE)
                    .with_flags(ASSUMED_READ | ASSUMED_WRITE)
                    .with_tick(1)
                    .to_packed(),
            ),
            read: Dir::new(),
            write: Dir::new(),
        }
    }

    /// A file whose readiness starts empty, as tokio's fresh registration: nothing is assumed,
    /// every wait (`poll_*_ready` too) arms the poll and waits for what the kernel reports.
    pub(crate) fn new_empty() -> Self {
        Self {
            state: AtomicU32::new(Ready::EMPTY.with_tick(1).to_packed()),
            read: Dir::new(),
            write: Dir::new(),
        }
    }

    /// Set the bits of `ready` as real readiness (tokio's `assume_ready`: the first syscall of
    /// a connected socket is tried before the kernel's first event; a wrong guess costs one
    /// `WouldBlock`, which clears it). Bits of a direction still flagged as assumed become
    /// kernel-like: `readable()` sees them too.
    pub(crate) fn assume_ready(&self, ready: Ready) {
        self.update(|cur| {
            let tick = if cur.tick() >= TICK_MAX {
                1
            } else {
                cur.tick() + 1
            };
            let mut new = cur;
            for dir in [Direction::Read, Direction::Write] {
                if !(ready & dir.mask()).is_empty() {
                    new = new.without_flags(dir.assumed_flag());
                }
            }
            Some((new | ready).with_tick(tick))
        });
    }

    #[inline]
    fn dir(&self, dir: Direction) -> &Dir {
        match dir {
            Direction::Read => &self.read,
            Direction::Write => &self.write,
        }
    }

    /// The cached set, with its tick.
    #[inline]
    pub(crate) fn cached(&self) -> Ready {
        Ready::from_packed(self.state.load(Ordering::Acquire))
    }

    /// Replace the cached set by `f(current)` (compare-and-swap loop); `None` leaves it.
    #[inline]
    fn update(&self, f: impl Fn(Ready) -> Option<Ready>) {
        let mut cur = self.state.load(Ordering::Acquire);
        while let Some(new) = f(Ready::from_packed(cur)) {
            match self.state.compare_exchange_weak(
                cur,
                new.to_packed(),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Add the bits of an event of `dir`'s poll and bump the tick. The first event of a
    /// direction replaces its optimistic initial bit: from then on the kernel's word counts.
    fn fold(&self, dir: Direction, event: Ready) {
        self.update(|cur| {
            let tick = if cur.tick() >= TICK_MAX {
                1
            } else {
                cur.tick() + 1
            };
            let mut cur = cur;
            if cur.flags() & dir.assumed_flag() != 0 {
                cur = cur.without_flags(dir.assumed_flag()) - dir.assumed_bit();
            }
            Some((cur | event).with_tick(tick))
        });
    }

    /// The bits of `mask` set in `cur`, as `waiter` sees them (see
    /// [`Waiter::takes_assumed`]).
    #[inline]
    fn observed(cur: Ready, dir: Direction, mask: Ready, waiter: &Waiter<'_>) -> Ready {
        if !waiter.takes_assumed() && cur.flags() & dir.assumed_flag() != 0 {
            cur & (mask - dir.assumed_bit())
        } else {
            cur & mask
        }
    }

    /// `poll_read_ready`/`poll_write_ready`: `Ready` with the bits of `dir` that are set
    /// (never empty), or `Pending` with the task's waker in the direction's dedicated slot
    /// (last poller wins). Takes one unit of the coop budget when it returns `Ready`.
    ///
    /// `Err` if the poll could not be armed (SQ full) or the kernel ended it with an error
    /// other than `ECANCELED`; the next call arms a new one.
    ///
    /// Must be called inside a runtime: the wait is on a poll of the current ring (armed if it
    /// has none; see the module docs, "Threads").
    pub(crate) fn poll_ready(
        &self,
        fd: FdRef,
        dir: Direction,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Ready>> {
        let budget = ready!(coop::poll_budget(cx));
        let res = ready!(self.poll_dir(fd, dir, dir.mask(), Waiter::Dedicated, cx));
        coop::consume(budget);
        Poll::Ready(res)
    }

    /// Wait on one direction for any bit of `mask` (a subset of `dir.mask()`), on the current
    /// ring.
    fn poll_dir(
        &self,
        fd: FdRef,
        dir: Direction,
        mask: Ready,
        waiter: Waiter<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Ready>> {
        // Declared before the call: what it lets go of is released after the op lock.
        let mut ops = RingOps::new(fd);
        self.poll_dir_with(&mut ops, dir, mask, waiter, cx.waker())
    }

    /// The skeleton of every wait on a direction, shared with the loom model (`ops` is the
    /// ring side): [`refresh`](Self::refresh), then [`wait_dir`](Self::wait_dir).
    fn poll_dir_with<O: PollOps>(
        &self,
        ops: &mut O,
        dir: Direction,
        mask: Ready,
        waiter: Waiter<'_>,
        waker: &Waker,
    ) -> Poll<io::Result<Ready>> {
        let ready = self.refresh(ops, dir, mask, &waiter);
        if !ready.is_empty() {
            return Poll::Ready(Ok(ready));
        }
        self.wait_dir(ops, dir, mask, waiter, waker)
    }

    /// The bits of `mask` set now, without registering anything. When some are set and this
    /// direction has polls, the events this ring's poll queued since the last fold are folded
    /// first, so a caller that never sees `WouldBlock` (a loop on `ready()` waiting for
    /// `is_read_closed`) still sees what came after, such as the peer's `HUP` (tokio's reactor
    /// folds every event as it comes). If this ring has no poll armed, one is armed for that
    /// (`PollOps::arm_for_cached`), unless the bits are the optimistic initial ones (the first
    /// syscall is tried before anything is armed).
    fn refresh<O: PollOps>(
        &self,
        ops: &mut O,
        dir: Direction,
        mask: Ready,
        waiter: &Waiter<'_>,
    ) -> Ready {
        let cur = self.cached();
        let ready = Self::observed(cur, dir, mask, waiter);
        if ready.is_empty() {
            return ready;
        }
        // No waiters: no poll was ever armed for this direction, so nothing is queued.
        let Some((waiters, fan_out)) = self.dir(dir).waiters.get() else {
            return ready;
        };
        let mut fan_cx = Context::from_waker(fan_out);
        let mut polls = self.dir(dir).op.lock();
        // An error ends the poll; the bits that are set are still handed out (as in
        // `wait_dir`), and the next wait arms a new one.
        let mut error = None;
        if !ops.drain(self, dir, &mut polls, &mut fan_cx, &mut error)
            && error.is_none()
            && cur.flags() & dir.assumed_flag() == 0
            && ops.arm_for_cached()
            // No pruning: a task of another ring may be in this same path, with no waiter
            // registered either; letting each other's polls go would ping-pong.
            && ops.arm(dir, &mut polls, waiters, false).is_ok()
        {
            // Registers the fan-out waker for its first CQE (which cannot be there yet).
            ops.drain(self, dir, &mut polls, &mut fan_cx, &mut error);
        }
        drop(polls);
        // Still set unless a `WouldBlock` on another thread cleared it meanwhile: then wait.
        Self::observed(self.cached(), dir, mask, waiter)
    }

    /// Nothing was set: register `waiter`, then under the direction's op lock fold what this
    /// ring's poll queued (or arm one) and check again. Any event after the registration
    /// either shows in that check or wakes `waker`.
    fn wait_dir<O: PollOps>(
        &self,
        ops: &mut O,
        dir: Direction,
        mask: Ready,
        mut waiter: Waiter<'_>,
        waker: &Waker,
    ) -> Poll<io::Result<Ready>> {
        let d = self.dir(dir);
        let (waiters, fan_out) = d.waiters();
        // Only an arm for a registered waiter lets other rings' polls go (module docs,
        // "Threads"): `Nobody` (`try_io`) pruning would ping-pong between two rings that only
        // `try_io` (#1338).
        let prune = !matches!(waiter, Waiter::Nobody);
        // Register first: from here on, any event (folded by us below, or by another poller)
        // either shows in the check below or wakes this waker.
        waiters.register(&mut waiter, waker, ops.ring());
        let mut fan_cx = Context::from_waker(fan_out);
        let mut polls = d.op.lock();
        let mut error = None;
        loop {
            let armed = ops.drain(self, dir, &mut polls, &mut fan_cx, &mut error);
            let ready = Self::observed(self.cached(), dir, mask, &waiter);
            if !ready.is_empty() {
                return Poll::Ready(Ok(ready));
            }
            if let Some(e) = error.take() {
                return Poll::Ready(Err(e));
            }
            if armed {
                // Armed on this ring, fan-out waker registered by its drain.
                return Poll::Pending;
            }
            // Arm on this ring, then drain it once to register the fan-out waker (its CQE
            // cannot be there yet). A poll of another ring is kept while a task of that ring
            // waits too: each ring that waits keeps its own (no back and forth per wake).
            ops.arm(dir, &mut polls, waiters, prune)?;
        }
    }

    /// A future that resolves once any bit of `interest` is set; see [`Readiness`].
    pub(crate) fn readiness<'a, S: FdSource + ?Sized>(
        &'a self,
        fd: &'a S,
        interest: Interest,
    ) -> Readiness<'a, S> {
        Readiness {
            io: self,
            fd,
            interest,
            token: 0,
        }
    }

    /// The cached bits of `interest` (with the tick), without waiting or arming anything.
    #[inline]
    pub(crate) fn ready_now(&self, interest: Interest) -> Ready {
        self.cached() & interest.mask()
    }

    /// tokio's `try_io`: `WouldBlock` without calling `f` if no bit of `interest` is cached;
    /// otherwise `f()`, and on its `WouldBlock` clear what was seen.
    ///
    /// tokio's driver sets readiness as events arrive, with an edge-triggered registration
    /// that reports every new edge. Here events are queued in the direction's poll and folded
    /// by the next poll, and the poll is armed lazily, so `try_io` does both itself (issue
    /// #1317): with nothing cached it folds what the armed polls queued, and after a
    /// `WouldBlock` it arms the poll of each direction of `interest` that has none, without a
    /// waiter. A later `try_io` then sees the kernel's next event without any task having
    /// awaited readiness (a datagram `try_send` after the send buffer drained). Both are
    /// skipped outside a runtime (there is no ring to arm on); a failed arm is left to the
    /// next call.
    pub(crate) fn try_io<R, S: FdSource + ?Sized>(
        &self,
        fd: &S,
        interest: Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        let mut ev = self.ready_now(interest);
        if ev.is_empty() {
            self.poll_without_waiter(fd, interest);
            ev = self.ready_now(interest);
            if ev.is_empty() {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        match f() {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.clear(ev);
                self.poll_without_waiter(fd, interest);
                Err(e)
            }
            res => res,
        }
    }

    /// For each direction of `interest`: [`poll_dir`](Self::poll_dir) with `Waiter::Nobody`,
    /// the same skeleton as a wait, so the events this ring's poll queued are folded and, if the
    /// bits are clear and this ring has no poll, one is armed. Nothing is registered, and the
    /// arm keeps other rings' polls (module docs, "Threads"; #1338). A no-op outside a runtime;
    /// errors (SQ full, a poll ended with an error) are dropped: the next wait or `try_io` arms
    /// again.
    #[cold]
    fn poll_without_waiter<S: FdSource + ?Sized>(&self, fd: &S, interest: Interest) {
        if !crate::driver::CURRENT.is_set() {
            return;
        }
        let fd = fd.fd_ref();
        let mut cx = Context::from_waker(Waker::noop());
        for (dir, mask) in [
            (Direction::Read, interest.read_mask()),
            (Direction::Write, interest.write_mask()),
        ] {
            if !mask.is_empty() {
                let _ = self.poll_dir(fd, dir, mask, Waiter::Nobody, &mut cx);
            }
        }
    }

    /// tokio's `async_io`: wait for `interest`, call `f`, on `WouldBlock` clear and wait
    /// again. One unit of coop budget per call of `f` that did not block.
    pub(crate) async fn async_io<R, S: FdSource + ?Sized>(
        &self,
        fd: &S,
        interest: Interest,
        mut f: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        loop {
            let ev = self.readiness(fd, interest).await?;
            let budget = std::future::poll_fn(coop::poll_budget).await;
            match f() {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => self.clear(ev),
                res => {
                    coop::consume(budget);
                    return res;
                }
            }
        }
    }

    /// Clear the bits of `ready`, except the sticky `READ_CLOSED` / `WRITE_CLOSED`. Pass what
    /// [`poll_ready`](Self::poll_ready) returned, after the syscall said `WouldBlock`. Does
    /// nothing if `ready` carries a tick and an event was folded since.
    #[inline]
    pub(crate) fn clear(&self, ready: Ready) {
        let clear = ready - (Ready::READ_CLOSED | Ready::WRITE_CLOSED);
        if clear.is_empty() {
            return;
        }
        let tick = ready.tick();
        self.update(|cur| {
            if tick != 0 && cur.tick() != tick {
                return None;
            }
            Some(cur - clear)
        });
    }

    /// Drop the polls of both directions (each is released on its ring, which pushes an
    /// `AsyncCancel` if it is still armed) and the wakers. Call before the file is closed or its fd handed out. The
    /// cached readiness is kept; a later poll re-arms.
    ///
    /// Returns whether a poll was still armed (its final CQE not seen): its SQE may still be
    /// queued, naming the file's fd or fixed slot.
    pub(crate) fn shutdown(&mut self) -> bool {
        let mut armed = false;
        for d in [&mut self.read, &mut self.write] {
            for op in d.op.get_mut().take_all() {
                armed |= !op.is_finished();
            }
            if let Some((w, _)) = d.waiters.get() {
                drop(w.take_all());
            }
        }
        armed
    }
}

impl Default for ScheduledIo {
    fn default() -> Self {
        Self::new()
    }
}

/// Resolves with the set bits of an [`Interest`] (with the tick, for
/// [`ScheduledIo::clear`]), waiting for the kernel when none is set. Every pending
/// `Readiness` of a direction is woken by its events (not last-poller-wins). Dropping it at
/// any point is fine: it only removes its waker; the polls stay armed for the file.
pub(crate) struct Readiness<'a, S: FdSource + ?Sized> {
    io: &'a ScheduledIo,
    fd: &'a S,
    interest: Interest,
    token: u64,
}

impl<S: FdSource + ?Sized> Readiness<'_, S> {
    fn unregister(&mut self) {
        if self.token == 0 {
            return;
        }
        for d in [&self.io.read, &self.io.write] {
            if let Some((w, _)) = d.waiters.get() {
                w.remove(self.token);
            }
        }
        self.token = 0;
    }
}

impl<S: FdSource + ?Sized> Future for Readiness<'_, S> {
    type Output = io::Result<Ready>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<Ready>> {
        let this = self.get_mut();
        let dirs = [
            (Direction::Read, this.interest.read_mask()),
            (Direction::Write, this.interest.write_mask()),
        ];
        // Declared before the polls below: what they let go of is released after the op locks.
        let mut ops = RingOps::new(this.fd.fd_ref());
        // Already set in any direction (with what this ring's polls queued folded in): done,
        // without registering anything.
        let mut out = Ready::EMPTY;
        for (dir, mask) in dirs {
            if !mask.is_empty() {
                let r = this.io.refresh(&mut ops, dir, mask, &Waiter::List(&mut 0));
                out = if out.is_empty() { r } else { out | r };
            }
        }
        if !out.is_empty() {
            this.unregister();
            return Poll::Ready(Ok(out));
        }
        for (dir, mask) in dirs {
            if mask.is_empty() {
                continue;
            }
            match this.io.wait_dir(
                &mut ops,
                dir,
                mask,
                Waiter::List(&mut this.token),
                cx.waker(),
            ) {
                // The first result's tick: the older one, so a clear may be skipped (a
                // spurious wakeup) but never erases a newer event.
                Poll::Ready(Ok(r)) => out = if out.is_empty() { r } else { out | r },
                // An error of one direction does not hide the other's readiness.
                Poll::Ready(Err(e)) if out.is_empty() => {
                    this.unregister();
                    return Poll::Ready(Err(e));
                }
                Poll::Ready(Err(_)) | Poll::Pending => {}
            }
        }
        if out.is_empty() {
            return Poll::Pending;
        }
        this.unregister();
        Poll::Ready(Ok(out))
    }
}

impl<S: FdSource + ?Sized> Drop for Readiness<'_, S> {
    fn drop(&mut self) {
        self.unregister();
    }
}

#[cfg(all(test, loom))]
mod loom_tests;
