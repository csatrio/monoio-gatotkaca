//! loom models of the readiness cache: the packed state word (`fold`, `clear`, `update`) and
//! the per-direction `Waiters` (register / fan-out wake). Checks that a `WouldBlock` clear
//! never erases an event it did not see, that concurrent folds lose no bit and bump the tick
//! once each, and that a waiter that registered is either told by the cache or woken.
//!
//! No ring is involved: the models call the real `fold` / `clear` / `cached` / `observed` and
//! `Waiters` functions; the op-slot drain of `poll_dir` (which needs a ring) is left out.
//!
//! RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
//!     cargo test -p adaptif-gatotkaca-monoio --features sync --lib --release \
//!     driver::readiness::loom_tests

use std::task::{Wake, Waker};

use loom::{
    sync::{
        atomic::{AtomicBool, Ordering::SeqCst},
        Arc,
    },
    thread,
};

use super::{Direction, ScheduledIo, Waiter, ASSUMED_WRITE};
use crate::io::{Interest, Ready};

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

/// `poll_dir` without a ring, step for step: check the cache, register, take the
/// direction's op lock, check the cache again. The real code drains the armed poll's queued
/// events between the lock and the second check (or arms one); with no ring nothing is
/// armed, so the drain finds nothing and `Pending` is returned. `true`: ready.
fn poll_dir_no_ring(io: &ScheduledIo, dir: Direction, mut waiter: Waiter<'_>, w: &Waker) -> bool {
    let mask = dir.mask();
    if !ScheduledIo::observed(io.cached(), dir, mask, &waiter).is_empty() {
        return true;
    }
    let d = io.dir(dir);
    let (waiters, _fan_out) = d.waiters();
    waiters.register(&mut waiter, w);
    let _slot = d.op.lock();
    !ScheduledIo::observed(io.cached(), dir, mask, &waiter).is_empty()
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
        let saw = poll_dir_no_ring(&io, Direction::Read, waiter, &waker);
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
