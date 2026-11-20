//! loom models of the readiness cache: the packed state word (`fold`, `clear`, `update`) and
//! the per-direction `Waiters` (register / fan-out wake). Checks that a `WouldBlock` clear
//! never erases an event it did not see, that concurrent folds lose no bit and bump the tick
//! once each, and that a waiter that registered is either told by the cache or woken. The
//! `try_io` path (`Waiter::Nobody`) arms without registering or pruning, and never takes a
//! waiter's wake-up.
//!
//! No ring is involved: the models call the real `fold` / `clear` / `cached` / `observed` and
//! `Waiters` functions, and the waits run the real skeleton of `poll_dir`
//! (`ScheduledIo::poll_dir_with`: check and fold, register, op lock, drain or arm, check again)
//! with a [`PollOps`] that has no ring: its "poll" is a word of queued event bits that another
//! thread fills, as the driver queues a CQE in the op slot before it wakes the fan-out waker.
//!
//! RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
//!     cargo test -p adaptif-gatotkaca-monoio --features sync --lib --release \
//!     driver::readiness::loom_tests

use std::{
    io,
    task::{Context, Poll, Wake, Waker},
};

use loom::{
    sync::{
        atomic::{AtomicBool, AtomicU32, Ordering::SeqCst},
        Arc,
    },
    thread,
};

use super::{Direction, PollOps, Polls, ScheduledIo, Waiter, Waiters, ASSUMED_WRITE};
use crate::{
    driver::ring::RingId,
    io::{Interest, Ready},
};

/// A state whose read direction has had its first event (no assumed bit) and is not ready:
/// what a socket looks like after a `WouldBlock` was cleared. Tick 2.
fn read_not_ready() -> ScheduledIo {
    let io = ScheduledIo::new();
    io.fold(Direction::Read, Ready::EMPTY);
    assert!(!io.cached().is_readable());
    assert_eq!(io.cached().tick(), 2);
    io
}

/// Thread A takes the `WouldBlock` path on `interest` (`seen = ready_now`, the syscall says
/// `WouldBlock`, `clear(seen)`); thread B folds an event `bit` of `dir`. A starts with `bit`
/// cached at an older tick, so its clear always has something to erase. B's fold is the only
/// fold: it produces tick `before + 1`, and its bit must survive unless A saw that tick.
fn fold_vs_clear(io: ScheduledIo, dir: Direction, interest: Interest, bit: Ready) {
    assert!(io.cached().contains(bit), "A must see a stale bit");
    let b_tick = io.cached().tick() + 1;
    let io = Arc::new(io);
    let b = {
        let io = io.clone();
        thread::spawn(move || io.fold(dir, bit))
    };
    let seen = io.ready_now(interest);
    io.clear(seen);
    b.join().unwrap();

    let now = io.cached();
    assert_eq!(now.tick(), b_tick);
    if seen.tick() != b_tick {
        assert!(
            now.contains(bit),
            "a fold A did not see was erased: {now:?}"
        );
    }
}

/// Fold vs clear while an older read event is cached: A may see the old tick and clear
/// after B folded the new event; the tick check must keep B's bit.
#[test]
fn fold_vs_clear_over_older_event() {
    loom::model(|| {
        let io = read_not_ready();
        io.fold(Direction::Read, Ready::READABLE);
        fold_vs_clear(io, Direction::Read, Interest::READABLE, Ready::READABLE);
    });
}

/// Fold vs clear on the write direction of a fresh file: A sees the *assumed* `WRITABLE`
/// (tick 1) while B folds the direction's first event, which replaces the assumed bit by
/// the kernel's `WRITABLE` (tick 2). A's stale clear must not erase the real one.
#[test]
fn fold_vs_clear_over_assumed_write() {
    loom::model(|| {
        fold_vs_clear(
            ScheduledIo::new(),
            Direction::Write,
            Interest::WRITABLE,
            Ready::WRITABLE,
        )
    });
}

/// Two folds on two threads, from the fresh state (both bits assumed). Every bit of both
/// events is set afterwards, the tick moved exactly twice, and only the directions that had
/// an event lost their assumed flag.
fn two_folds(a: (Direction, Ready), b: (Direction, Ready), expect_flags: u32) {
    loom::model(move || {
        let io = Arc::new(ScheduledIo::new());
        let t0 = io.cached().tick();
        let tb = {
            let io = io.clone();
            thread::spawn(move || io.fold(b.0, b.1))
        };
        io.fold(a.0, a.1);
        tb.join().unwrap();

        let now = io.cached();
        assert!(now.contains(a.1 | b.1), "lost a folded bit: {now:?}");
        assert_eq!(now.tick(), t0 + 2, "tick must advance once per fold");
        assert_eq!(now.flags(), expect_flags, "assumed flags: {now:?}");
    });
}

#[test]
fn two_folds_two_directions() {
    two_folds(
        (Direction::Read, Ready::READABLE),
        (Direction::Write, Ready::WRITABLE),
        0,
    );
}

/// Two events of the read direction: the first one to land drops the assumed `READABLE`;
/// the other must not drop the bit the first one reported.
#[test]
fn two_folds_one_direction() {
    two_folds(
        (Direction::Read, Ready::ERROR),
        (Direction::Read, Ready::READABLE),
        ASSUMED_WRITE,
    );
}

/// A waker that records that it was woken.
struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.store(true, SeqCst);
    }
}

/// The "poll" of the model: event bits queued for the waiting side, as the driver queues a
/// poll's CQE in its op slot (only touched under the direction's op lock by the drain, like the
/// slot). `armed` once the skeleton armed it; `pruned` once an arm let other rings' polls go.
#[derive(Default)]
struct Queue {
    bits: AtomicU32,
    armed: AtomicBool,
    pruned: AtomicBool,
}

impl Queue {
    /// What the driver does on a CQE: queue the event, then wake the op slot's waker (the
    /// direction's fan-out).
    fn post(&self, io: &ScheduledIo, dir: Direction, event: Ready) {
        self.bits.fetch_or(event.to_packed(), SeqCst);
        io.dir(dir).waiters().1.wake_by_ref();
    }
}

/// [`PollOps`] without a ring: the drain folds what [`Queue::post`] queued.
struct NoRing<'a>(&'a Queue);

impl PollOps for NoRing<'_> {
    fn ring(&self) -> RingId {
        1
    }

    fn drain(
        &mut self,
        io: &ScheduledIo,
        dir: Direction,
        _polls: &mut Polls,
        _fan: &mut Context<'_>,
        _error: &mut Option<io::Error>,
    ) -> bool {
        if !self.0.armed.load(SeqCst) {
            return false;
        }
        let bits = self.0.bits.swap(0, SeqCst);
        if bits != 0 {
            io.fold(dir, Ready::from_packed(bits));
        }
        true
    }

    fn arm(
        &mut self,
        _dir: Direction,
        _polls: &mut Polls,
        _waiters: &Waiters,
        prune: bool,
    ) -> io::Result<()> {
        if prune {
            self.0.pruned.store(true, SeqCst);
        }
        self.0.armed.store(true, SeqCst);
        Ok(())
    }

    fn arm_for_cached(&self) -> bool {
        false
    }
}

/// `poll_dir` without a ring: the real skeleton (`poll_dir_with`) with [`NoRing`]. `true`:
/// ready.
fn poll_dir_no_ring(
    io: &ScheduledIo,
    q: &Queue,
    dir: Direction,
    waiter: Waiter<'_>,
    w: &Waker,
) -> bool {
    match io.poll_dir_with(&mut NoRing(q), dir, dir.mask(), waiter, w) {
        Poll::Ready(r) => {
            r.unwrap();
            true
        }
        Poll::Pending => false,
    }
}

/// A waiter thread polls the read direction while an event thread folds a read event (under
/// the direction's op lock, as every fold in `poll_dir`) and then wakes the direction's
/// waiters through the fan-out waker (what the op slot does on a CQE). The waiter either
/// sees `READABLE` or is woken.
fn no_lost_wakeup(list: bool) {
    loom::model(move || {
        let io = Arc::new(read_not_ready());
        // Allocate the waiters up front: their lazy init is a std `OnceLock` (no loom
        // operation inside), which loom does not need to interleave.
        let _ = io.read.waiters();

        let ev = {
            let io = io.clone();
            thread::spawn(move || {
                let d = io.dir(Direction::Read);
                {
                    let _slot = d.op.lock();
                    io.fold(Direction::Read, Ready::READABLE);
                }
                d.waiters().1.wake_by_ref();
            })
        };

        let flag = std::sync::Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(flag.clone());
        let mut token = 0;
        let waiter = if list {
            Waiter::List(&mut token)
        } else {
            Waiter::Dedicated
        };
        let saw = poll_dir_no_ring(&io, &Queue::default(), Direction::Read, waiter, &waker);
        ev.join().unwrap();

        assert!(saw || flag.0.load(SeqCst), "lost wake-up");
    });
}

#[test]
fn no_lost_wakeup_dedicated() {
    no_lost_wakeup(false);
}

#[test]
fn no_lost_wakeup_list() {
    no_lost_wakeup(true);
}

/// The event is queued (not folded) by the event thread, as the driver queues a CQE: only a
/// drain under the op lock folds it. The poll is armed first (the waiter already waited once).
/// The waiter either sees `READABLE` from its own drain or is woken by the post.
fn no_lost_queued_event(list: bool) {
    loom::model(move || {
        let io = Arc::new(read_not_ready());
        let _ = io.read.waiters();
        let q = Arc::new(Queue::default());
        q.armed.store(true, SeqCst);

        let ev = {
            let (io, q) = (io.clone(), q.clone());
            thread::spawn(move || q.post(&io, Direction::Read, Ready::READABLE))
        };

        let flag = std::sync::Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(flag.clone());
        let mut token = 0;
        let waiter = if list {
            Waiter::List(&mut token)
        } else {
            Waiter::Dedicated
        };
        let saw = poll_dir_no_ring(&io, &q, Direction::Read, waiter, &waker);
        ev.join().unwrap();

        assert!(saw || flag.0.load(SeqCst), "lost wake-up");
    });
}

#[test]
fn no_lost_queued_event_dedicated() {
    no_lost_queued_event(false);
}

#[test]
fn no_lost_queued_event_list() {
    no_lost_queued_event(true);
}

/// #73: `READABLE` is cached (no `WouldBlock` since), and the peer's close is queued on the
/// armed poll. A poll that finds the cached bit must still fold the queued event, so a loop on
/// `ready()` waiting for `READ_CLOSED` ends: after the post, the next poll sees it.
#[test]
fn cached_bit_still_folds_queued_event() {
    loom::model(|| {
        let io = Arc::new(read_not_ready());
        io.fold(Direction::Read, Ready::READABLE);
        let _ = io.read.waiters();
        let q = Arc::new(Queue::default());
        q.armed.store(true, SeqCst);

        let ev = {
            let (io, q) = (io.clone(), q.clone());
            thread::spawn(move || q.post(&io, Direction::Read, Ready::READ_CLOSED))
        };
        let waker = Waker::noop();
        // Concurrent with the post: sees `READABLE` at least.
        assert!(poll_dir_no_ring(
            &io,
            &q,
            Direction::Read,
            Waiter::Dedicated,
            waker
        ));
        ev.join().unwrap();
        // After it: the cached `READABLE` does not hide the queued close.
        let mut token = 0;
        assert!(poll_dir_no_ring(
            &io,
            &q,
            Direction::Read,
            Waiter::List(&mut token),
            waker
        ));
        assert!(io.cached().is_read_closed(), "{:?}", io.cached());
    });
}

/// `try_io` after a `WouldBlock` (`Waiter::Nobody`), concurrent with the event: it arms this
/// ring's poll without registering anything and without letting other rings' polls go (#1338),
/// and the next `try_io` sees the event (folded by the first, or queued on the poll it armed).
#[test]
fn nobody_arms_without_waiter_or_prune() {
    loom::model(|| {
        let io = Arc::new(read_not_ready());
        let _ = io.read.waiters();
        let q = Arc::new(Queue::default());

        let ev = {
            let (io, q) = (io.clone(), q.clone());
            thread::spawn(move || q.post(&io, Direction::Read, Ready::READABLE))
        };
        let waker = Waker::noop();
        poll_dir_no_ring(&io, &q, Direction::Read, Waiter::Nobody, waker);
        // Joined before asserting: a panic with a loom thread alive aborts the process.
        ev.join().unwrap();
        assert!(
            q.armed.load(SeqCst),
            "try_io's WouldBlock must arm the poll"
        );
        assert!(
            !q.pruned.load(SeqCst),
            "an arm with no waiter let other rings' polls go"
        );
        assert!(
            !io.read.waiters().0.waits_on(1),
            "Nobody counted as a waiter"
        );

        assert!(poll_dir_no_ring(
            &io,
            &q,
            Direction::Read,
            Waiter::Nobody,
            waker
        ));
        assert!(!q.pruned.load(SeqCst));
    });
}

/// A task waits (dedicated slot) while `try_io` (`Waiter::Nobody`) on another thread folds
/// what the poll queued, and the event thread posts. `try_io` may consume the queued event
/// into the cache, but must not take the waiter's place: the waiter either sees `READABLE` or
/// is woken.
#[test]
fn nobody_does_not_steal_a_wakeup() {
    loom::model(|| {
        let io = Arc::new(read_not_ready());
        let _ = io.read.waiters();
        let q = Arc::new(Queue::default());
        q.armed.store(true, SeqCst);

        let ev = {
            let (io, q) = (io.clone(), q.clone());
            thread::spawn(move || q.post(&io, Direction::Read, Ready::READABLE))
        };
        let nobody = {
            let (io, q) = (io.clone(), q.clone());
            thread::spawn(move || {
                poll_dir_no_ring(&io, &q, Direction::Read, Waiter::Nobody, Waker::noop());
            })
        };

        let flag = std::sync::Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(flag.clone());
        let saw = poll_dir_no_ring(&io, &q, Direction::Read, Waiter::Dedicated, &waker);
        ev.join().unwrap();
        nobody.join().unwrap();

        assert!(saw || flag.0.load(SeqCst), "lost wake-up");
    });
}
