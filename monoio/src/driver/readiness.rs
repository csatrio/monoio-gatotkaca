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
//! - One multishot poll per direction, armed lazily: only when a direction is polled while
//!   its bits are clear, or when [`try_io`](ScheduledIo::try_io) finds them clear or gets a
//!   `WouldBlock` (no waiter then; tokio's edge-triggered registration reports the next edge
//!   to a later `try_io` the same way, issue #1317). It then stays armed for the life of the file; each wakeup of the
//!   socket posts a CQE with the `poll(2)` mask, which the driver queues in the op slot,
//!   merged into one (`MultishotOp::set_coalesce`), and wakes the op's waker.
//! - `poll_ready` folds the queued masks into the cached set and returns the bits of its
//!   direction; [`clear`](ScheduledIo::clear) drops bits after the caller saw `WouldBlock`.
//!   A CQE that arrives between the fold and the clear stays queued and is folded on the next
//!   poll, so no event is lost (at worst one spurious wakeup, as in tokio).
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
//! be polled from two). The cached set is an atomic; each direction's poll is a
//! [`DetachedMulti`] (ring id, slot index, data: no driver `Rc`) behind a small lock, so two
//! threads polling the same direction take turns. A poll is only ever driven on the ring it
//! was armed on. When a direction is polled on another ring, the old poll is released on its
//! own ring (posted there if it is another thread's, see `driver::ring`) and a new one is
//! armed on the polling ring: the kernel reports the current state at once on arming, so no
//! event is lost. Shutdown releases the polls the same way, from whichever thread drops the
//! file.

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
    op::{multishot::DetachedMulti, poll::PollMulti},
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
    dedicated: Option<Waker>,
    list: Vec<(u64, Waker)>,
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

    fn register(&self, waiter: &mut Waiter<'_>, waker: &Waker) {
        let mut w = self.inner.lock();
        match waiter {
            Waiter::Nobody => {}
            Waiter::Dedicated => match &mut w.dedicated {
                Some(old) if old.will_wake(waker) => {}
                slot => *slot = Some(waker.clone()),
            },
            Waiter::List(token) => {
                if **token != 0 {
                    if let Some((_, old)) = w.list.iter_mut().find(|(t, _)| *t == **token) {
                        if !old.will_wake(waker) {
                            *old = waker.clone();
                        }
                        return;
                    }
                } else {
                    **token = NEXT_TOKEN.fetch_add(1, Ordering::Relaxed);
                }
                w.list.push((**token, waker.clone()));
            }
        }
    }

    fn remove(&self, token: u64) {
        let mut w = self.inner.lock();
        if let Some(i) = w.list.iter().position(|(t, _)| *t == token) {
            w.list.swap_remove(i);
        }
    }

    fn take_all(&self) -> (Option<Waker>, Vec<(u64, Waker)>) {
        let mut w = self.inner.lock();
        (w.dedicated.take(), std::mem::take(&mut w.list))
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
        for (_, w) in list.drain(..) {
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

/// One direction: its poll (armed lazily) and its waiters (allocated on the first wait).
struct Dir {
    op: SpinLock<Option<DetachedMulti<PollMulti>>>,
    /// The waiters and the waker made of them, handed to the op slot.
    waiters: OnceLock<(Arc<Waiters>, Waker)>,
}

impl Dir {
    fn new() -> Self {
        Self {
            op: SpinLock::new(None),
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
    /// Must be called inside a runtime: a poll is armed on the current ring (and one armed on
    /// another ring is moved here).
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

    /// Wait on one direction for any bit of `mask` (a subset of `dir.mask()`).
    fn poll_dir(
        &self,
        fd: FdRef,
        dir: Direction,
        mask: Ready,
        mut waiter: Waiter<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Ready>> {
        // Bits already set: nothing to wait for (the queued events are folded by a later poll).
        let ready = Self::observed(self.cached(), dir, mask, &waiter);
        if !ready.is_empty() {
            return Poll::Ready(Ok(ready));
        }

        let d = self.dir(dir);
        let (waiters, fan_out) = d.waiters();
        // Register first: from here on, any event (folded by us below, or by another poller)
        // either shows in the check below or wakes this waker.
        waiters.register(&mut waiter, cx.waker());
        let mut fan_cx = Context::from_waker(fan_out);

        // A poll armed on another ring is released after the lock (declared first, dropped
        // last): its release may post to that ring's thread, which is no work for a spin lock.
        let mut _stale = None;
        let mut slot = d.op.lock();
        let mut error = None;
        loop {
            if let Some(op) = slot.as_mut() {
                // Fold every queued event; ends with `Pending` (the fan-out waker registered)
                // or with the op finished. `None`: the poll is armed on another ring.
                let finished = op.with_current(|op| loop {
                    match op.poll_next(&mut fan_cx) {
                        Poll::Ready(Some(cqe)) => {
                            let res = cqe.res();
                            if res >= 0 {
                                self.fold(dir, Ready::from_poll_mask(res as u32));
                            } else if res != -libc::ECANCELED {
                                error = Some(io::Error::from_raw_os_error(-res));
                            }
                        }
                        Poll::Ready(None) => break true,
                        Poll::Pending => break false,
                    }
                });
                match finished {
                    Some(false) => {}
                    // Finished: the slot is free.
                    Some(true) => *slot = None,
                    // Armed on another ring: released there once this lock is dropped (never
                    // re-entering it), and a new one is armed below.
                    None => _stale = slot.take(),
                }
            }

            let ready = Self::observed(self.cached(), dir, mask, &waiter);
            if !ready.is_empty() {
                return Poll::Ready(Ok(ready));
            }
            if let Some(e) = error {
                return Poll::Ready(Err(e));
            }
            if slot.is_some() {
                // Armed, fan-out waker registered by the `Pending` above.
                return Poll::Pending;
            }
            // Arm, then poll it once to register the waker (its CQE cannot be there yet).
            let mut op =
                DetachedMulti::submit(PollMulti::new(fd, dir.poll_events())).map_err(|(e, _)| e)?;
            op.with_current(|op| op.set_coalesce());
            *slot = Some(op);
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
            self.refresh(fd, interest);
            ev = self.ready_now(interest);
            if ev.is_empty() {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        match f() {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.clear(ev);
                self.refresh(fd, interest);
                Err(e)
            }
            res => res,
        }
    }

    /// For each direction of `interest` whose bits are clear: fold the events its poll
    /// queued, and arm the poll if it has none (or moves it to this ring). No waiter is
    /// registered. A no-op outside a runtime; errors (SQ full, a poll ended with an error)
    /// are dropped: the next wait or `try_io` arms again.
    #[cold]
    fn refresh<S: FdSource + ?Sized>(&self, fd: &S, interest: Interest) {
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

    /// Drop both polls (each is released on its ring, which pushes an `AsyncCancel` if it is
    /// still armed) and the wakers. Call before the file is closed or its fd handed out. The
    /// cached readiness is kept; a later poll re-arms.
    ///
    /// Returns whether a poll was still armed (its final CQE not seen): its SQE may still be
    /// queued, naming the file's fd or fixed slot.
    pub(crate) fn shutdown(&mut self) -> bool {
        let mut armed = false;
        for d in [&mut self.read, &mut self.write] {
            if let Some(op) = d.op.get_mut().take() {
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
        // Already set in any direction: done, without registering or arming anything.
        let cur = this.io.cached();
        let mut out = Ready::EMPTY;
        for (dir, mask) in dirs {
            if !mask.is_empty() {
                let r = ScheduledIo::observed(cur, dir, mask, &Waiter::List(&mut 0));
                out = if out.is_empty() { r } else { out | r };
            }
        }
        if !out.is_empty() {
            this.unregister();
            return Poll::Ready(Ok(out));
        }
        let fd = this.fd.fd_ref();
        for (dir, mask) in [
            (Direction::Read, this.interest.read_mask()),
            (Direction::Write, this.interest.write_mask()),
        ] {
            if mask.is_empty() {
                continue;
            }
            match this
                .io
                .poll_dir(fd, dir, mask, Waiter::List(&mut this.token), cx)
            {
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
