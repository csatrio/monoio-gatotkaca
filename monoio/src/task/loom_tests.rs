//! loom models of the task state word: an abort from another thread racing the owner's polls,
//! wakes and completion. Checks that an abort is never lost (the task always ends cancelled
//! unless it completed first) and that the future is never polled after it was dropped.
//!
//! RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
//!     cargo test -p adaptif-gatotkaca-monoio --features sync --lib --release task::loom_tests

use loom::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    thread,
};

use super::state::{State, TransitionToIdle, TransitionToNotified};

/// What the owner thread's future did.
#[derive(Default)]
struct Owner {
    /// Polls of the future (not counting the cancelling poll).
    polls: AtomicUsize,
    /// The future was dropped by a cancelling poll.
    cancelled: AtomicBool,
    /// The future completed with its output.
    completed: AtomicBool,
}

/// A task that was polled once and is idle (not notified), as after `spawn` + a `Pending` poll.
fn idle_task() -> State {
    let state = State::new();
    assert!(!state.transition_to_running());
    assert!(matches!(state.transition_to_idle(), TransitionToIdle::Ok));
    state
}

/// `Harness::poll` on the owner thread: run (or cancel) until idle or complete.
/// `ready_after`: the future returns `Ready` on this poll number (`usize::MAX`: never).
fn run(state: &State, owner: &Owner, ready_after: usize) {
    loop {
        if state.transition_to_running() {
            assert!(!owner.completed.load(SeqCst));
            owner.cancelled.store(true, SeqCst);
            state.transition_to_complete();
            return;
        }
        assert!(!owner.cancelled.load(SeqCst), "polled after cancel");
        let n = owner.polls.fetch_add(1, SeqCst) + 1;
        if n >= ready_after {
            owner.completed.store(true, SeqCst);
            state.transition_to_complete();
            return;
        }
        match state.transition_to_idle() {
            TransitionToIdle::Ok => return,
            TransitionToIdle::OkNotified => continue,
        }
    }
}

/// The owner side of a wake (`Harness::wake_by_*` on the owner thread).
fn wake_local(state: &State, owner: &Owner, ready_after: usize) {
    if let TransitionToNotified::Submit = state.transition_to_notified() {
        run(state, owner, ready_after);
    }
}

/// `Harness::abort` from another thread; returns whether a waker was forwarded to the owner.
fn abort_remote(state: &State) -> bool {
    if !state.transition_to_cancelled() {
        return false;
    }
    // `wake_by_ref` on a foreign thread.
    !state.transition_to_notified_without_submit()
}

/// A waker forwarded to the owner (`remote_wake`), handled by the owner thread when it gets to
/// it, between its own steps.
fn take_forwarded(fwd: &AtomicBool, state: &State, owner: &Owner, ready_after: usize) {
    // One writer sets the flag once and only this thread clears it, so load + store is exact.
    // (loom's `AtomicBool::swap` read a stale `false` here after a `join`.)
    if fwd.load(SeqCst) {
        fwd.store(false, SeqCst);
        wake_local(state, owner, ready_after);
    }
}

/// An abort from another thread while the owner wakes and polls the task (I/O completions).
/// The task must end cancelled: the abort is never lost.
#[test]
fn abort_races_owner_wakes() {
    loom::model(|| {
        let state = Arc::new(idle_task());
        let owner = Arc::new(Owner::default());
        let fwd = Arc::new(AtomicBool::new(false));

        let remote = {
            let (state, fwd) = (state.clone(), fwd.clone());
            thread::spawn(move || {
                if abort_remote(&state) {
                    fwd.store(true, SeqCst);
                }
            })
        };

        // Two wakes from the owner's ring; the future never completes on its own.
        wake_local(&state, &owner, usize::MAX);
        take_forwarded(&fwd, &state, &owner, usize::MAX);
        wake_local(&state, &owner, usize::MAX);
        take_forwarded(&fwd, &state, &owner, usize::MAX);

        remote.join().unwrap();
        take_forwarded(&fwd, &state, &owner, usize::MAX);

        let snap = state.load();
        assert!(snap.is_complete(), "abort lost: {snap:?}");
        assert!(owner.cancelled.load(SeqCst));
    });
}

/// An abort racing the poll that completes the task: exactly one of output / cancelled.
#[test]
fn abort_races_completion() {
    loom::model(|| {
        let state = Arc::new(idle_task());
        let owner = Arc::new(Owner::default());

        let remote = {
            let state = state.clone();
            thread::spawn(move || abort_remote(&state))
        };

        // The next poll completes the future.
        wake_local(&state, &owner, 2);

        let forwarded = remote.join().unwrap();
        if forwarded {
            wake_local(&state, &owner, 2);
        }

        assert!(state.load().is_complete());
        let completed = owner.completed.load(SeqCst);
        let cancelled = owner.cancelled.load(SeqCst);
        assert!(
            completed ^ cancelled,
            "completed {completed}, cancelled {cancelled}"
        );
    });
}

/// Two aborts from two threads: at most one of them wakes the task, and it ends cancelled.
#[test]
fn concurrent_aborts() {
    loom::model(|| {
        let state = Arc::new(idle_task());
        let owner = Arc::new(Owner::default());

        let a = {
            let state = state.clone();
            thread::spawn(move || abort_remote(&state))
        };
        let fb = abort_remote(&state);
        let fa = a.join().unwrap();
        assert!(!(fa && fb), "both aborts forwarded a wake");

        if fa || fb {
            wake_local(&state, &owner, usize::MAX);
        }
        assert!(state.load().is_complete());
        assert!(owner.cancelled.load(SeqCst));
    });
}

/// A task placed on another worker (`multi_thread::compat`): created unowned and notified on
/// the spawning thread, adopted by the worker (owner set, then its first run), while its
/// `JoinHandle` aborts it from the spawning thread. The abort reads the owner with a relaxed load,
/// as `Harness::abort` does: unset means no wake (the queued first run sees the bit), set means
/// a forwarded wake. The task must end cancelled, never polled after that, and the abort's wake
/// must never be needed for that.
#[test]
fn abort_races_adoption() {
    use loom::sync::atomic::Ordering::Relaxed;
    const UNOWNED: usize = 0;
    const WORKER: usize = 1;

    loom::model(|| {
        let state = Arc::new(State::new());
        let owner_id = Arc::new(AtomicUsize::new(UNOWNED));
        let owner = Arc::new(Owner::default());
        let fwd = Arc::new(AtomicBool::new(false));

        let joiner = {
            let (state, owner_id, fwd) = (state.clone(), owner_id.clone(), fwd.clone());
            thread::spawn(move || {
                if !state.transition_to_cancelled() {
                    return;
                }
                if owner_id.load(Relaxed) == UNOWNED {
                    return;
                }
                if !state.transition_to_notified_without_submit() {
                    fwd.store(true, SeqCst);
                }
            })
        };

        // The worker adopts it: owner first, then the run its initial notification stands for.
        owner_id.store(WORKER, Relaxed);
        run(&state, &owner, usize::MAX);
        take_forwarded(&fwd, &state, &owner, usize::MAX);

        joiner.join().unwrap();
        take_forwarded(&fwd, &state, &owner, usize::MAX);

        let snap = state.load();
        assert!(snap.is_complete(), "abort lost: {snap:?}");
        assert!(owner.cancelled.load(SeqCst));
    });
}

/// A placed task dropped before adoption (worker gone: `Placed::drop` -> `cancel_unpolled`) while
/// its `JoinHandle` aborts it: it completes exactly once, cancelled, and is never polled.
#[test]
fn abort_races_unadopted_drop() {
    loom::model(|| {
        let state = Arc::new(State::new());
        let owner = Arc::new(Owner::default());

        let joiner = {
            let state = state.clone();
            // Unowned: an abort never forwards a wake.
            thread::spawn(move || state.transition_to_cancelled())
        };

        // `Harness::cancel_unpolled`: take the notification's run, drop the future, complete.
        let _ = state.transition_to_running();
        owner.cancelled.store(true, SeqCst);
        state.transition_to_complete();

        joiner.join().unwrap();
        assert!(state.load().is_complete());
        assert_eq!(owner.polls.load(SeqCst), 0);
    });
}
