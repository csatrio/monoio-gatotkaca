//! loom models of the timer entry protocol ("Threads" in `entry.rs`) on the foreign-thread path:
//! the entry's owner runs on a thread without a timer-enabled runtime, so it works on the wheel
//! in place under the wheel's lock while the wheel's thread fires it (`process_at_time`). The
//! entries' state words are loom atomics and their waker and list links loom-checked cells, so
//! an access to them that the lock does not order fails the model.
//!
//! Each model checks the waker's life with a counting waker: never woken or dropped twice (a
//! use of a waker that the entry's drop already dropped shows up as one), no wake lost.
//!
//! RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
//!     cargo test -p adaptif-gatotkaca-monoio --features sync --lib --release time::driver::loom_tests
//!
//! Models 9 to 11 cover `TimerEntry::localize`: the owner's thread acts as runtime B (its wheel
//! is the thread's current timer, `Handle::set_model_current`), so polling an entry registered on
//! wheel A moves it to B (unlink from A under A's lock, register on B) while A's thread fires or
//! sweeps (`Handle::shutdown`). After the move the owner is local to B and works on the entry
//! without a lock, as on a runtime's thread; B is run by the owner's thread itself.
//!
//! Not modelled: the owner on the wheel's own thread without a move (no race by construction: it
//! is the same thread).

use std::{
    mem::ManuallyDrop,
    pin::Pin,
    sync::atomic::Ordering::SeqCst,
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use loom::{
    sync::{atomic::AtomicUsize, Arc},
    thread,
};

use super::{entry::TimerEntry, Handle};
use crate::time::Instant;

/// The ring id of the models' wheels: no thread runs it, so no owner is ever local.
const RING: usize = 0x7157;
/// The ring id of wheel B in the `localize` models: the owner's thread runs it.
const RING_B: usize = 0x7158;
/// The wheel's time when a model starts.
const START: u64 = 100;
/// The tick the entry is registered at.
const DUE: u64 = 105;
/// The tick the wheel's thread advances to: past `DUE`.
const NOW: u64 = 110;

/// Counts the wakers of one task alive (clones minus drops and by-value wakes) and its wakes.
/// The test keeps one waker of its own, so `live` never reaches 0 before the end: an underflow is
/// a waker dropped or woken twice.
#[derive(Default)]
struct Counts {
    live: AtomicUsize,
    wakes: AtomicUsize,
}

impl Counts {
    fn release(&self) {
        let prev = self.live.fetch_sub(1, SeqCst);
        // Not again while a failed check unwinds (the test's own waker is dropped then).
        assert!(
            prev > 1 || std::thread::panicking(),
            "a waker was dropped or woken twice"
        );
    }
}

static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker);

// SAFETY (all four): `data` is the `Counts` of `counting_waker`, which the model keeps alive
// until every thread is joined, after the last use of any of its wakers.
unsafe fn clone(data: *const ()) -> RawWaker {
    let counts = unsafe { &*(data as *const Counts) };
    counts.live.fetch_add(1, SeqCst);
    RawWaker::new(data, &VTABLE)
}

unsafe fn wake(data: *const ()) {
    let counts = unsafe { &*(data as *const Counts) };
    counts.wakes.fetch_add(1, SeqCst);
    counts.release();
}

unsafe fn wake_by_ref(data: *const ()) {
    let counts = unsafe { &*(data as *const Counts) };
    counts.wakes.fetch_add(1, SeqCst);
}

unsafe fn drop_waker(data: *const ()) {
    let counts = unsafe { &*(data as *const Counts) };
    counts.release();
}

/// A waker counted in `counts` (one live instance more).
fn counting_waker(counts: &Arc<Counts>) -> Waker {
    counts.live.fetch_add(1, SeqCst);
    // SAFETY: the vtable's contract, see above; `counts` outlives the waker (the caller keeps the
    // `Arc` until the end of the model).
    unsafe { Waker::from_raw(RawWaker::new(Arc::as_ptr(counts) as *const (), &VTABLE)) }
}

/// The end of a model: the test's own waker is the last one alive (it is forgotten, not
/// dropped: its release would trip the twice-check).
fn check_last_waker(counts: &Counts, own: Waker) {
    std::mem::forget(own);
    assert_eq!(counts.live.load(SeqCst), 1, "a waker leaked");
}

/// A wheel at `START` and an entry registered on it at `DUE`, by its owner on this (foreign)
/// thread.
fn registered_entry() -> (Handle, Pin<Box<TimerEntry>>) {
    let handle = Handle::for_model(RING, START);
    let mut entry = Box::pin(TimerEntry::new(handle.clone()));
    entry.as_mut().set_tick_for_test(DUE);
    assert!(entry.is_registered());
    assert_eq!(handle.get().next_wake.load(SeqCst), DUE);
    (handle, entry)
}

/// The owner's poll (`Sleep::poll`).
fn poll(entry: Pin<&mut TimerEntry>, waker: &Waker) -> Poll<()> {
    entry.poll_elapsed(&mut Context::from_waker(waker), Instant::now())
}

fn wheel_is_empty(handle: &Handle) -> bool {
    handle.lock().poll_at().is_none()
}

/// 1. The owner polls while the wheel's thread fires the entry: it fires exactly once, and the
///    owner either sees `Ready` or its waker is woken (once).
#[test]
fn poll_races_fire() {
    loom::model(|| {
        let (handle, mut entry) = registered_entry();
        let counts = Arc::new(Counts::default());
        let own = counting_waker(&counts);

        let wheel = {
            let handle = handle.clone();
            thread::spawn(move || handle.process_at_time(NOW))
        };
        let first = poll(entry.as_mut(), &own);
        wheel.join().unwrap();

        let wakes = counts.wakes.load(SeqCst);
        match first {
            Poll::Ready(()) => assert_eq!(wakes, 0, "woken although the poll saw the fire"),
            Poll::Pending => assert_eq!(wakes, 1, "the fire's wake was lost"),
        }
        assert!(entry.is_elapsed());
        assert!(!entry.is_registered());
        assert!(poll(entry.as_mut(), &own).is_ready());
        assert!(wheel_is_empty(&handle));
        assert_eq!(handle.get().next_wake.load(SeqCst), 0);
        drop(entry);
        assert_eq!(counts.wakes.load(SeqCst), wakes, "woken again");
        check_last_waker(&counts, own);
    });
}

/// 2. The owner resets the registered entry to a later tick while the wheel's thread passes the
///    old one: either it fired at the old tick and the reset registered it again, or it stayed
///    registered and moved. Either way it ends registered at the new tick (not fired), and fires
///    there once. `next_wake` ends at the new tick, and when the wheel's pass left it at 0 (the
///    driver would park without a timeout), the reset that registered the entry again woke the
///    wheel's runtime (`wake_ring`).
#[test]
fn reset_races_fire() {
    const LATER: u64 = 120;
    loom::model(|| {
        let (handle, mut entry) = registered_entry();
        let counts = Arc::new(Counts::default());
        let own = counting_waker(&counts);
        let ring_wakes = handle.get().ring_wakes.load(SeqCst);

        let wheel = {
            let handle = handle.clone();
            thread::spawn(move || {
                handle.process_at_time(NOW);
                // What the driver parks on after the pass.
                handle.get().next_wake.load(SeqCst) == 0
            })
        };
        entry.as_mut().set_tick_for_test(LATER);
        assert!(poll(entry.as_mut(), &own).is_pending());
        let parked_without_timer = wheel.join().unwrap();

        assert_eq!(handle.get().next_wake.load(SeqCst), LATER);
        if parked_without_timer {
            assert!(
                handle.get().ring_wakes.load(SeqCst) > ring_wakes,
                "the wheel's runtime sleeps with a timer due and was not woken"
            );
        }

        // Never both fired and still linked, never lost from the wheel.
        assert!(!entry.is_elapsed(), "reported fired after the reset");
        assert!(entry.is_registered(), "the reset entry left the wheel");
        assert_eq!(entry.scheduled_tick(), Some(LATER));
        assert_eq!(handle.lock().poll_at(), Some(LATER));
        assert_eq!(counts.wakes.load(SeqCst), 0, "woken before the new tick");

        handle.process_at_time(LATER);
        assert_eq!(counts.wakes.load(SeqCst), 1);
        assert!(poll(entry.as_mut(), &own).is_ready());
        assert!(wheel_is_empty(&handle));
        drop(entry);
        check_last_waker(&counts, own);
    });
}

/// 3. The owner disarms (`Deadline`) the polled entry while the wheel's thread passes its tick:
///    the entry ends not registered and not fired (`STATE_INIT`), off the wheel; a wake happens
///    at most once (only if the fire took the entry before the disarm), and none once the
///    disarm took the wheel's lock first (the wheel deregisters it silently).
#[test]
fn disarm_races_fire() {
    loom::model(|| {
        let (handle, mut entry) = registered_entry();
        let counts = Arc::new(Counts::default());
        let own = counting_waker(&counts);
        assert!(poll(entry.as_mut(), &own).is_pending());

        let wheel = {
            let handle = handle.clone();
            thread::spawn(move || handle.process_at_time(NOW))
        };
        entry.as_mut().disarm();
        // The waker is still there if the disarm got the entry before the fire did.
        let disarmed_first = entry.has_waker();
        wheel.join().unwrap();
        if disarmed_first {
            assert_eq!(
                counts.wakes.load(SeqCst),
                0,
                "a disarmed entry woke its task"
            );
        }

        assert!(
            entry.is_init(),
            "a disarmed entry must end not registered and not fired"
        );
        assert!(!entry.is_armed());
        assert!(wheel_is_empty(&handle));
        assert_eq!(handle.get().next_wake.load(SeqCst), 0);
        assert!(counts.wakes.load(SeqCst) <= 1);
        // Nothing fires any more.
        handle.process_at_time(NOW + 100);
        assert!(counts.wakes.load(SeqCst) <= 1);
        assert!(entry
            .as_mut()
            .poll_fired(&mut Context::from_waker(&own))
            .is_pending());
        drop(entry);
        check_last_waker(&counts, own);
    });
}

/// 4. The owner drops the polled entry on its (foreign) thread while the wheel's thread passes
///    its tick: the wheel never uses the entry after the drop unlinked it (that would take the
///    waker the drop already dropped: a double release of the counting waker), and the wheel is
///    empty afterwards. The entry's memory stays allocated until the end, so such a use is caught
///    by the count instead of being a use after free.
#[test]
fn drop_races_fire() {
    loom::model(|| {
        let handle = Handle::for_model(RING, START);
        let mut slot = Box::new(ManuallyDrop::new(TimerEntry::new(handle.clone())));
        // SAFETY: the entry stays in the box, which is neither moved nor freed before the end
        // of the model, after its drop.
        let mut entry = unsafe { Pin::new_unchecked(&mut **slot) };
        entry.as_mut().set_tick_for_test(DUE);
        let counts = Arc::new(Counts::default());
        let own = counting_waker(&counts);
        assert!(poll(entry.as_mut(), &own).is_pending());

        let wheel = {
            let handle = handle.clone();
            thread::spawn(move || handle.process_at_time(NOW))
        };
        // SAFETY: dropped once; not used again (the box only keeps the memory).
        unsafe { ManuallyDrop::drop(&mut *slot) };
        wheel.join().unwrap();

        assert!(wheel_is_empty(&handle));
        assert!(counts.wakes.load(SeqCst) <= 1);
        drop(slot);
        check_last_waker(&counts, own);
    });
}

/// Two entries due at `DUE`, registered and polled by their owner on this (foreign) thread. The
/// wheel fires one entry per lock: the other waits on its pending list (`STATE_PENDING_FIRE`)
/// between the two.
fn two_polled_entries(
    counts: &[Arc<Counts>; 2],
) -> (Handle, [Pin<Box<TimerEntry>>; 2], [Waker; 2]) {
    let handle = Handle::for_model(RING, START);
    let wakers = [counting_waker(&counts[0]), counting_waker(&counts[1])];
    let entries = [0, 1].map(|i| {
        let mut entry = Box::pin(TimerEntry::new(handle.clone()));
        entry.as_mut().set_tick_for_test(DUE);
        assert!(poll(entry.as_mut(), &wakers[i]).is_pending());
        entry
    });
    (handle, entries, wakers)
}

/// 5. The owner disarms one of two entries due at the same tick while the wheel fires them, also
///    while it sits on the pending list between the wheel's locks (`STATE_PENDING_FIRE` becomes
///    `STATE_PENDING_SILENT`): no wake for it once the disarm got it first, it ends `STATE_INIT`;
///    the other one fires once.
#[test]
fn disarm_while_pending() {
    loom::model(|| {
        let counts = [Arc::new(Counts::default()), Arc::new(Counts::default())];
        let (handle, [mut kept, mut disarmed], [own_kept, own_disarmed]) =
            two_polled_entries(&counts);

        let wheel = {
            let handle = handle.clone();
            thread::spawn(move || handle.process_at_time(NOW))
        };
        disarmed.as_mut().disarm();
        // The waker is still there if the disarm got the entry before its fire did.
        let disarmed_first = disarmed.has_waker();
        wheel.join().unwrap();

        if disarmed_first {
            assert_eq!(
                counts[1].wakes.load(SeqCst),
                0,
                "a disarmed entry woke its task"
            );
        }
        assert!(counts[1].wakes.load(SeqCst) <= 1);
        assert!(
            disarmed.is_init(),
            "a disarmed entry must end not registered and not fired"
        );
        assert!(kept.is_elapsed());
        assert_eq!(counts[0].wakes.load(SeqCst), 1);
        assert!(poll(kept.as_mut(), &own_kept).is_ready());
        assert!(wheel_is_empty(&handle));
        assert_eq!(handle.get().next_wake.load(SeqCst), 0);
        drop((kept, disarmed));
        check_last_waker(&counts[0], own_kept);
        check_last_waker(&counts[1], own_disarmed);
    });
}

/// 6. The owner polls one of two entries due at the same tick with another task's waker while
///    the wheel fires them, also while it is pending between the wheel's locks: it sees `Ready`
///    (the fire woke the old waker), or `Pending` and the fire wakes the new waker, not the old
///    one (replaced).
#[test]
fn poll_while_pending() {
    loom::model(|| {
        let counts = [Arc::new(Counts::default()), Arc::new(Counts::default())];
        let (handle, [mut other, mut polled], [own_other, own_old]) = two_polled_entries(&counts);
        let new_counts = Arc::new(Counts::default());
        let own_new = counting_waker(&new_counts);

        let wheel = {
            let handle = handle.clone();
            thread::spawn(move || handle.process_at_time(NOW))
        };
        let res = poll(polled.as_mut(), &own_new);
        wheel.join().unwrap();

        let (old, new) = (counts[1].wakes.load(SeqCst), new_counts.wakes.load(SeqCst));
        match res {
            Poll::Ready(()) => assert_eq!((old, new), (1, 0), "the fire woke the wrong waker"),
            Poll::Pending => assert_eq!((old, new), (0, 1), "the fire missed the new waker"),
        }
        assert!(polled.is_elapsed() && other.is_elapsed());
        assert_eq!(counts[0].wakes.load(SeqCst), 1);
        assert!(poll(other.as_mut(), &own_other).is_ready());
        assert!(wheel_is_empty(&handle));
        drop((other, polled));
        check_last_waker(&counts[0], own_other);
        check_last_waker(&counts[1], own_old);
        check_last_waker(&new_counts, own_new);
    });
}

/// 7. The wheel's runtime is dropped (`Handle::shutdown`) while the owner drops its polled entry
///    on its (foreign) thread: the sweep never uses the entry after the drop unlinked it (that
///    would take or wake the waker the drop already dropped: a double release), the waker is
///    woken at most once, and the wheel ends empty.
#[test]
fn shutdown_races_drop() {
    loom::model(|| {
        let handle = Handle::for_model(RING, START);
        let mut slot = Box::new(ManuallyDrop::new(TimerEntry::new(handle.clone())));
        // SAFETY: the entry stays in the box, which is neither moved nor freed before the end
        // of the model, after its drop.
        let mut entry = unsafe { Pin::new_unchecked(&mut **slot) };
        entry.as_mut().set_tick_for_test(DUE);
        let counts = Arc::new(Counts::default());
        let own = counting_waker(&counts);
        assert!(poll(entry.as_mut(), &own).is_pending());

        let wheel = {
            let handle = handle.clone();
            thread::spawn(move || handle.shutdown())
        };
        // SAFETY: dropped once; not used again (the box only keeps the memory).
        unsafe { ManuallyDrop::drop(&mut *slot) };
        wheel.join().unwrap();

        assert!(wheel_is_empty(&handle));
        assert!(counts.wakes.load(SeqCst) <= 1);
        drop(slot);
        check_last_waker(&counts, own);
    });
}

/// 8. The wheel's runtime is dropped while the owner polls its registered entry in place on its
///    (foreign) thread: either the poll came first (its waker is stored, and the sweep takes and
///    wakes it, once), or it sees the runtime gone and panics; it never stores a waker that
///    nothing will wake. The entry stays registered at its tick (a later move to another
///    runtime fires it there) and holds no waker.
#[test]
fn shutdown_races_poll() {
    loom::model(|| {
        let (handle, mut entry) = registered_entry();
        let counts = Arc::new(Counts::default());
        let own = counting_waker(&counts);

        let wheel = {
            let handle = handle.clone();
            thread::spawn(move || handle.shutdown())
        };
        let res =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| poll(entry.as_mut(), &own)));
        wheel.join().unwrap();

        let wakes = counts.wakes.load(SeqCst);
        match res {
            Ok(Poll::Pending) => assert_eq!(wakes, 1, "the stored waker was not woken"),
            Ok(Poll::Ready(())) => panic!("fired without a fire"),
            Err(_) => assert_eq!(wakes, 0, "woken although the poll stored no waker"),
        }
        assert!(!entry.has_waker(), "a waker stayed in the gone wheel");
        assert!(entry.is_registered());
        assert_eq!(entry.scheduled_tick(), Some(DUE));
        drop(entry);
        assert!(wheel_is_empty(&handle));
        check_last_waker(&counts, own);
    });
}

/// Runtime B on the model's (owner's) thread: a wheel at `START`, the thread's current timer
/// until dropped, so an owner operation on an entry of another wheel moves it here.
struct RuntimeB(Handle);

impl RuntimeB {
    fn enter() -> Self {
        let handle = Handle::for_model(RING_B, START);
        Handle::set_model_current(Some(handle.clone()));
        RuntimeB(handle)
    }
}

impl Drop for RuntimeB {
    fn drop(&mut self) {
        Handle::set_model_current(None);
    }
}

/// 9. The owner polls its entry, registered and polled on wheel A, on runtime B's thread while
///    A's thread fires it: the poll moves it to B unless A fired it first. Either the poll sees
///    `Ready` (A fired and woke the waker, once) or the entry is on B at its tick, untouched by
///    A, and B's fire wakes it once. Exactly one wake either way; A never uses the entry after
///    the move unlinked it (a waker taken or woken twice), and both wheels end empty.
#[test]
fn localize_races_fire() {
    loom::model(|| {
        let (a, mut entry) = registered_entry();
        let counts = Arc::new(Counts::default());
        let own = counting_waker(&counts);
        assert!(poll(entry.as_mut(), &own).is_pending());
        let b = RuntimeB::enter();

        let wheel = {
            let a = a.clone();
            thread::spawn(move || a.process_at_time(NOW))
        };
        let first = poll(entry.as_mut(), &own);
        wheel.join().unwrap();

        assert_eq!(
            entry.wheel_ring(),
            RING_B,
            "the poll did not move the entry"
        );
        match first {
            Poll::Ready(()) => {
                assert_eq!(counts.wakes.load(SeqCst), 1, "A's fire did not wake");
                assert!(entry.is_elapsed());
                assert!(!entry.is_registered());
            }
            Poll::Pending => {
                assert_eq!(counts.wakes.load(SeqCst), 0, "A woke a moved entry");
                assert!(entry.is_registered(), "the moved entry left the wheels");
                assert_eq!(entry.scheduled_tick(), Some(DUE));
                assert_eq!(b.0.lock().poll_at(), Some(DUE));
            }
        }
        assert!(wheel_is_empty(&a));
        assert_eq!(a.get().next_wake.load(SeqCst), 0);

        b.0.process_at_time(NOW);
        assert_eq!(counts.wakes.load(SeqCst), 1, "not exactly one wake");
        assert!(poll(entry.as_mut(), &own).is_ready());
        assert!(wheel_is_empty(&b.0));
        drop(entry);
        assert_eq!(counts.wakes.load(SeqCst), 1, "woken again");
        drop(b);
        check_last_waker(&counts, own);
    });
}

/// 10. Runtime A is dropped (`Handle::shutdown`) while the owner polls its entry, registered and
///     polled on A, on runtime B's thread: the poll moves it to B (A's sweep leaves entries
///     registered, so it is still due at its tick). The sweep wakes the old waker at most once,
///     only if it came before the move; either way the entry ends on B, with a waker, and B's
///     fire wakes it exactly once. Nothing stays on A, and A never touches the moved entry.
#[test]
fn localize_races_shutdown() {
    loom::model(|| {
        let (a, mut entry) = registered_entry();
        let counts = Arc::new(Counts::default());
        let own = counting_waker(&counts);
        assert!(poll(entry.as_mut(), &own).is_pending());
        let b = RuntimeB::enter();

        let wheel = {
            let a = a.clone();
            thread::spawn(move || a.shutdown())
        };
        assert!(
            poll(entry.as_mut(), &own).is_pending(),
            "fired without a fire"
        );
        wheel.join().unwrap();

        let swept = counts.wakes.load(SeqCst);
        assert!(swept <= 1, "the sweep woke twice");
        assert_eq!(
            entry.wheel_ring(),
            RING_B,
            "the poll did not move the entry"
        );
        assert!(entry.is_registered(), "the moved entry left the wheels");
        assert_eq!(entry.scheduled_tick(), Some(DUE));
        assert!(entry.has_waker(), "the moved entry lost its waker");
        assert!(wheel_is_empty(&a));

        b.0.process_at_time(NOW);
        assert_eq!(
            counts.wakes.load(SeqCst),
            swept + 1,
            "B's fire did not wake once"
        );
        assert!(poll(entry.as_mut(), &own).is_ready());
        assert!(wheel_is_empty(&b.0));
        drop(entry);
        drop(b);
        check_last_waker(&counts, own);
    });
}

/// 11. Runtime A is dropped while the owner moves its polled entry to runtime B (a poll) and
///     drops it there: the sweep never uses the entry after the move unlinked it from A (that
///     would take or wake a waker the drop already dropped: a double release), the waker is
///     woken at most once, and both wheels end empty. The entry's memory stays allocated until
///     the end, so such a use is caught by the count instead of being a use after free.
#[test]
fn localized_drop_races_shutdown() {
    loom::model(|| {
        let a = Handle::for_model(RING, START);
        let mut slot = Box::new(ManuallyDrop::new(TimerEntry::new(a.clone())));
        // SAFETY: the entry stays in the box, which is neither moved nor freed before the end
        // of the model, after its drop.
        let mut entry = unsafe { Pin::new_unchecked(&mut **slot) };
        entry.as_mut().set_tick_for_test(DUE);
        let counts = Arc::new(Counts::default());
        let own = counting_waker(&counts);
        assert!(poll(entry.as_mut(), &own).is_pending());
        let b = RuntimeB::enter();

        let wheel = {
            let a = a.clone();
            thread::spawn(move || a.shutdown())
        };
        assert!(poll(entry.as_mut(), &own).is_pending());
        assert_eq!(entry.wheel_ring(), RING_B);
        // SAFETY: dropped once; not used again (the box only keeps the memory).
        unsafe { ManuallyDrop::drop(&mut *slot) };
        wheel.join().unwrap();

        assert!(wheel_is_empty(&a));
        assert!(wheel_is_empty(&b.0));
        assert!(counts.wakes.load(SeqCst) <= 1);
        drop(slot);
        drop(b);
        check_last_waker(&counts, own);
    });
}
