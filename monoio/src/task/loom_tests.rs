//! loom models of the task state word.
//!
//! - Abort: an abort from another thread racing the owner's polls, wakes and completion. Checks
//!   that an abort is never lost (the task always ends cancelled unless it completed first) and
//!   that the future is never polled after it was dropped.
//! - JoinHandle (`join_*`): completion racing a `JoinHandle` polled or dropped on another thread.
//!   Checks that the join waker is never lost, the waker and output slots are never accessed
//!   concurrently, the output is dropped exactly once by the task or the `JoinHandle` (never left
//!   to whoever drops the last reference), and the cell is released exactly once.
//! - Runtime drop (`*_shutdown`): the owner shutting a task down (`OwnedTasks`) racing a
//!   `JoinHandle` polled or dropped on another thread, or an abort from another thread: the
//!   same checks, and a notification queued before the shutdown runs nothing.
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

use super::state::{Snapshot, State, TransitionToIdle, TransitionToNotified, TransitionToRunning};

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
    assert_eq!(state.transition_to_running(), TransitionToRunning::Success);
    assert!(matches!(state.transition_to_idle(), TransitionToIdle::Ok));
    state
}

/// `Harness::poll` on the owner thread: run (or cancel) until idle or complete.
/// `ready_after`: the future returns `Ready` on this poll number (`usize::MAX`: never).
fn run(state: &State, owner: &Owner, ready_after: usize) {
    loop {
        let to_running = state.transition_to_running();
        if to_running == TransitionToRunning::Failed {
            // Shut down while this notification was queued: nothing runs.
            assert!(state.load().is_complete());
            return;
        }
        if to_running == TransitionToRunning::Cancelled {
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

// ===== JoinHandle side: output hand-off, join waker, ref count =====
//
// The models below drive the real `State` word with a stand-in for the task cell: the output
// (`Core::stage`) and the join waker (`Trailer::waker`) are loom cells, so loom reports any
// access the state transitions do not order. Each step mirrors one function of `harness.rs`
// (`complete`, `can_read_output` + `set_join_waker`, `try_read_output`, `drop_join_handle_slow`,
// `drop_reference`, `dealloc`) and of `JoinHandle::drop` (`join.rs`); keep them in step.

/// The task cell: state word, output slot, join waker slot.
struct Cell {
    state: State,
    output: loom::cell::UnsafeCell<Option<Output>>,
    waker: loom::cell::UnsafeCell<Option<std::task::Waker>>,
    /// Outputs dropped (by whoever owns them at that point).
    outputs_dropped: Arc<AtomicUsize>,
    /// `dealloc` runs.
    deallocs: AtomicUsize,
}

/// A task output that counts its drops.
struct Output(Arc<AtomicUsize>);

impl Drop for Output {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

impl Cell {
    fn new() -> Arc<Self> {
        Arc::new(Cell {
            state: State::new(),
            output: loom::cell::UnsafeCell::new(None),
            waker: loom::cell::UnsafeCell::new(None),
            outputs_dropped: Arc::new(AtomicUsize::new(0)),
            deallocs: AtomicUsize::new(0),
        })
    }

    /// The task's only poll returns `Ready`: store the output, then `Harness::complete`, then the
    /// scheduler drops the task's reference (`drop_reference`).
    fn run_to_completion(&self) {
        assert_eq!(
            self.state.transition_to_running(),
            TransitionToRunning::Success
        );
        self.store_and_complete();
        self.drop_reference();
    }

    /// The owned-task list's reference (`OwnedTasks::bind`).
    fn bind(&self) {
        self.state.ref_inc();
    }

    /// `Harness::shutdown` (the runtime is dropped, on the owner thread), then the list's
    /// reference goes (`Task::shutdown`).
    fn shutdown(&self) {
        if self.state.transition_to_shutdown() {
            // `cancel_task` stores the cancelled output, then `complete`.
            self.store_and_complete();
        }
        self.drop_reference();
    }

    /// A notification still queued when its task was shut down: the queue drops it, or a poll
    /// of it does nothing (`TransitionToRunning::Failed`), then its reference goes.
    fn stale_notification(&self) {
        assert_eq!(
            self.state.transition_to_running(),
            TransitionToRunning::Failed
        );
        self.drop_reference();
    }

    /// Store the output (RUNNING held), then `Harness::complete`.
    fn store_and_complete(&self) {
        // SAFETY: RUNNING; only the task touches the stage while it runs.
        self.output
            .with_mut(|p| unsafe { *p = Some(Output(self.outputs_dropped.clone())) });
        let snapshot = self.state.transition_to_complete();
        if !snapshot.is_join_interested() {
            // SAFETY: no JoinHandle: the stage is the task's.
            self.output.with_mut(|p| unsafe { *p = None });
        } else if snapshot.has_join_waker() {
            // `Trailer::wake_join`. SAFETY: JOIN_WAKER was set before COMPLETE, so the
            // JoinHandle no longer writes the waker.
            self.waker.with(|p| match unsafe { &*p } {
                Some(w) => w.wake_by_ref(),
                None => panic!("waker missing"),
            });
        }
    }

    /// `can_read_output` + `set_join_waker`.
    fn can_read_output(&self, waker: &std::task::Waker) -> bool {
        let snapshot = self.state.load();
        assert!(snapshot.is_join_interested());
        if snapshot.is_complete() {
            return true;
        }
        let res = if snapshot.has_join_waker() {
            // SAFETY: JOIN_WAKER set and not complete: the JoinHandle may read the waker; the
            // task only reads it too (after COMPLETE).
            if self
                .waker
                .with(|p| unsafe { (*p).as_ref().unwrap().will_wake(waker) })
            {
                return false;
            }
            self.state
                .unset_waker()
                .and_then(|s| self.set_join_waker(waker.clone(), s))
        } else {
            self.set_join_waker(waker.clone(), snapshot)
        };
        match res {
            Ok(_) => false,
            Err(s) => {
                assert!(s.is_complete());
                true
            }
        }
    }

    fn set_join_waker(
        &self,
        waker: std::task::Waker,
        snapshot: Snapshot,
    ) -> Result<Snapshot, Snapshot> {
        assert!(!snapshot.has_join_waker());
        // SAFETY: JOIN_WAKER clear: only the JoinHandle touches the waker.
        self.waker.with_mut(|p| unsafe { *p = Some(waker) });
        let res = self.state.set_join_waker();
        if res.is_err() {
            // SAFETY: as above, the bit was never set.
            self.waker.with_mut(|p| unsafe { *p = None });
        }
        res
    }

    /// `JoinHandle::poll` -> `try_read_output`.
    fn poll_join(&self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Output> {
        if self.can_read_output(cx.waker()) {
            // SAFETY: COMPLETE with JOIN_INTEREST: the output is the JoinHandle's.
            let out = self.output.with_mut(|p| unsafe { (*p).take() });
            std::task::Poll::Ready(out.expect("output taken twice"))
        } else {
            std::task::Poll::Pending
        }
    }

    /// `JoinHandle::drop`: fast path, else `drop_join_handle_slow`.
    fn drop_join_handle(&self) {
        if self.state.drop_join_handle_fast().is_ok() {
            return;
        }
        if self.state.unset_join_interested().is_err() {
            // SAFETY: COMPLETE before JOIN_INTEREST went: the output is ours to drop.
            self.output.with_mut(|p| unsafe { *p = None });
        }
        self.drop_reference();
    }

    fn drop_reference(&self) {
        if self.state.ref_dec() {
            // `dealloc`. SAFETY: the last reference: nothing else touches the cell.
            self.waker.with_mut(|p| unsafe { *p = None });
            // The output always left the cell before: dropped by the task (no JoinHandle) or
            // by the JoinHandle (read or dropped after COMPLETE). Left here, it would be dropped
            // by whichever thread drops the last reference, e.g. a waker on any thread.
            assert!(
                self.output.with(|p| unsafe { (*p).is_none() }),
                "output left for dealloc"
            );
            self.deallocs.fetch_add(1, SeqCst);
        }
    }

    fn assert_released(&self) {
        assert_eq!(self.deallocs.load(SeqCst), 1, "dealloc not exactly once");
        assert_eq!(
            self.outputs_dropped.load(SeqCst),
            1,
            "output not dropped exactly once"
        );
    }
}

/// The task completes on its thread while the JoinHandle polls on another: the JoinHandle gets
/// the output (never a lost wake: `block_on` reports a deadlock if nobody wakes it), the waker
/// and output slots are never accessed concurrently, the cell is released exactly once.
#[test]
fn join_races_completion() {
    loom::model(|| {
        let cell = Cell::new();
        let task = {
            let cell = cell.clone();
            thread::spawn(move || cell.run_to_completion())
        };
        let out = loom::future::block_on(std::future::poll_fn(|cx| cell.poll_join(cx)));
        drop(out);
        cell.drop_join_handle();
        task.join().unwrap();
        cell.assert_released();
    });
}

/// As above, but the JoinHandle first registered a different waker (polled once elsewhere), so
/// the second poll swaps it (`unset_waker` + `set_join_waker`) while the task may complete.
#[test]
fn join_waker_swap_races_completion() {
    loom::model(|| {
        let cell = Cell::new();
        // First poll with a no-op waker, before the task can run: it registers the waker.
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(cell.poll_join(&mut cx).is_pending());
        let task = {
            let cell = cell.clone();
            thread::spawn(move || cell.run_to_completion())
        };
        let out = loom::future::block_on(std::future::poll_fn(|cx| cell.poll_join(cx)));
        drop(out);
        cell.drop_join_handle();
        task.join().unwrap();
        cell.assert_released();
    });
}

/// The JoinHandle is dropped on another thread while the task completes (and before it ran:
/// the fast path): the output is dropped exactly once, by exactly one side, and the cell is
/// released exactly once.
#[test]
fn join_drop_races_completion() {
    loom::model(|| {
        let cell = Cell::new();
        let join = {
            let cell = cell.clone();
            thread::spawn(move || cell.drop_join_handle())
        };
        cell.run_to_completion();
        join.join().unwrap();
        cell.assert_released();
    });
}

/// A JoinHandle that registered its waker and is then dropped while the task completes: the
/// task may wake the stored waker, the drop must not free it under that wake.
#[test]
fn join_drop_after_poll_races_completion() {
    loom::model(|| {
        let cell = Cell::new();
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(cell.poll_join(&mut cx).is_pending());
        let join = {
            let cell = cell.clone();
            thread::spawn(move || cell.drop_join_handle())
        };
        cell.run_to_completion();
        join.join().unwrap();
        cell.assert_released();
    });
}

// ===== Runtime drop: `OwnedTasks` shutdown =====

/// The runtime is dropped while its never-polled task (notification still queued) is awaited by
/// a JoinHandle on another thread: the JoinHandle gets the (cancelled) output, never a lost
/// wake; the queued notification runs nothing; the output is dropped once and the cell released
/// once.
#[test]
fn join_races_shutdown() {
    loom::model(|| {
        let cell = Cell::new();
        cell.bind();
        let owner = {
            let cell = cell.clone();
            thread::spawn(move || {
                cell.shutdown();
                cell.stale_notification();
            })
        };
        let out = loom::future::block_on(std::future::poll_fn(|cx| cell.poll_join(cx)));
        drop(out);
        cell.drop_join_handle();
        owner.join().unwrap();
        cell.assert_released();
    });
}

/// The JoinHandle is dropped on another thread while the runtime shuts the task down.
#[test]
fn join_drop_races_shutdown() {
    loom::model(|| {
        let cell = Cell::new();
        cell.bind();
        let join = {
            let cell = cell.clone();
            thread::spawn(move || cell.drop_join_handle())
        };
        cell.shutdown();
        cell.stale_notification();
        join.join().unwrap();
        cell.assert_released();
    });
}

/// An abort (and the wake it forwards) from another thread races the owner's shutdown of an
/// idle task: the task ends cancelled exactly once, and the forwarded wake, handled after the
/// shutdown, polls nothing.
#[test]
fn shutdown_races_remote_abort() {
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

        // `Harness::shutdown`.
        if state.transition_to_shutdown() {
            assert!(!owner.cancelled.load(SeqCst));
            owner.cancelled.store(true, SeqCst);
            state.transition_to_complete();
        }
        remote.join().unwrap();
        // A wake the abort forwarded, handled after the shutdown, finds the task complete and
        // queues nothing (`transition_to_notified`: DoNothing).
        take_forwarded(&fwd, &state, &owner, usize::MAX);

        let snap = state.load();
        assert!(snap.is_complete() && snap.is_cancelled(), "{snap:?}");
        assert!(owner.cancelled.load(SeqCst));
        assert_eq!(owner.polls.load(SeqCst), 0);
    });
}

/// A wake from another thread (a waker of the task held there) races the owner's shutdown of
/// an idle task: whether the wake was forwarded before the shutdown or found the task shut
/// down, the task ends cancelled once and is never polled.
#[test]
fn shutdown_races_remote_wake() {
    loom::model(|| {
        let state = Arc::new(idle_task());
        let owner = Arc::new(Owner::default());
        let fwd = Arc::new(AtomicBool::new(false));

        let remote = {
            let (state, fwd) = (state.clone(), fwd.clone());
            thread::spawn(move || {
                // `wake_by_ref` on a foreign thread: forward unless already notified/complete.
                if !state.transition_to_notified_without_submit() {
                    fwd.store(true, SeqCst);
                }
            })
        };

        // `Harness::shutdown`.
        if state.transition_to_shutdown() {
            owner.cancelled.store(true, SeqCst);
            state.transition_to_complete();
        }
        remote.join().unwrap();
        // A forwarded wake reaches the owner after the shutdown.
        take_forwarded(&fwd, &state, &owner, usize::MAX);
        // A notification set before the shutdown (NOTIFIED left on the complete task): a poll
        // of it fails and runs nothing.
        if state.load().is_notified() {
            assert_eq!(state.transition_to_running(), TransitionToRunning::Failed);
        }

        let snap = state.load();
        assert!(snap.is_complete() && snap.is_cancelled(), "{snap:?}");
        assert!(owner.cancelled.load(SeqCst));
        assert_eq!(owner.polls.load(SeqCst), 0);
    });
}

/// A task bound to its runtime's list completes normally (`Harness::poll`: complete, then
/// `release` drops the list's reference, then the run's notification reference goes) while its
/// JoinHandle is polled on another thread: the same guarantees as `join_races_completion`, with
/// the extra reference.
#[test]
fn join_races_bound_completion() {
    loom::model(|| {
        let cell = Cell::new();
        cell.bind();
        let task = {
            let cell = cell.clone();
            thread::spawn(move || {
                assert_eq!(
                    cell.state.transition_to_running(),
                    TransitionToRunning::Success
                );
                cell.store_and_complete();
                // `Schedule::release`: the list's reference.
                cell.drop_reference();
                // `Task::run`'s notification.
                cell.drop_reference();
            })
        };
        let out = loom::future::block_on(std::future::poll_fn(|cx| cell.poll_join(cx)));
        drop(out);
        cell.drop_join_handle();
        task.join().unwrap();
        cell.assert_released();
    });
}

/// As above, with the JoinHandle dropped on the other thread instead.
#[test]
fn join_drop_races_bound_completion() {
    loom::model(|| {
        let cell = Cell::new();
        cell.bind();
        let join = {
            let cell = cell.clone();
            thread::spawn(move || cell.drop_join_handle())
        };
        assert_eq!(
            cell.state.transition_to_running(),
            TransitionToRunning::Success
        );
        cell.store_and_complete();
        cell.drop_reference();
        cell.drop_reference();
        join.join().unwrap();
        cell.assert_released();
    });
}
