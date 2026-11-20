use std::{
    future::Future,
    mem, panic,
    ptr::NonNull,
    task::{Context, Poll, Waker},
};

use super::utils::UnsafeCellExt;
use crate::{
    task::{
        core::{Cell, Core, CoreStage, Header, Trailer},
        state::Snapshot,
        waker::waker_ref,
        Id, IdGuard, JoinError, Schedule, Task,
    },
    utils::thread_id::{try_get_current_thread_id, DEFAULT_THREAD_ID},
};

pub(crate) struct Harness<T: Future, S: 'static> {
    cell: NonNull<Cell<T, S>>,
}

impl<T, S> Harness<T, S>
where
    T: Future,
    S: 'static,
{
    pub(crate) unsafe fn from_raw(ptr: NonNull<Header>) -> Harness<T, S> {
        Harness {
            cell: ptr.cast::<Cell<T, S>>(),
        }
    }

    fn header(&self) -> &Header {
        unsafe { &self.cell.as_ref().header }
    }

    fn trailer(&self) -> &Trailer {
        unsafe { &self.cell.as_ref().trailer }
    }

    fn core(&self) -> &Core<T, S> {
        unsafe { &self.cell.as_ref().core }
    }
}

impl<T, S> Harness<T, S>
where
    T: Future,
    S: Schedule,
{
    /// Polls the inner future.
    pub(super) fn poll(self) {
        trace!("MONOIO DEBUG[Harness]:: poll");
        match self.poll_inner() {
            PollFuture::Notified => {
                // We should re-schedule the task.
                self.header().state.ref_inc();
                self.core().scheduler.yield_now(self.get_new_task());
            }
            PollFuture::Complete => {
                metric!(crate::runtime::CURRENT.try_with(|ctx| {
                    if let Some(ctx) = ctx {
                        ctx.stats.with(|s| s.tasks_completed += 1);
                    }
                }));
                self.complete();
                // Out of the runtime's owned-task list. The caller's notification keeps the
                // task alive until `poll` returns, so the list's reference may go here.
                drop(self.core().scheduler.release(&self.get_new_task_ref()));
            }
            PollFuture::Done => (),
        }
    }

    /// Do polland return the status.
    ///
    /// poll_inner does not take a ref-count. We must make sure the task is
    /// alive when call this method
    fn poll_inner(&self) -> PollFuture {
        // notified -> running
        use super::state::TransitionToRunning;
        let cancelled = match self.header().state.transition_to_running() {
            TransitionToRunning::Success => false,
            TransitionToRunning::Cancelled => true,
            // Shut down while this notification was queued: nothing to run.
            TransitionToRunning::Failed => return PollFuture::Done,
        };
        let id = self.header().id;
        let _id = IdGuard::enter(id);

        if cancelled {
            // Aborted: drop the future here, on the owner thread, instead of polling it.
            cancel_task(&self.core().stage, id);
            return PollFuture::Complete;
        }

        // poll the future
        let waker_ref = waker_ref::<T, S>(self.header());
        let cx = Context::from_waker(&waker_ref);
        let res = poll_future(&self.core().stage, id, cx);

        if res == Poll::Ready(()) {
            return PollFuture::Complete;
        }

        use super::state::TransitionToIdle;
        match self.header().state.transition_to_idle() {
            TransitionToIdle::Ok => PollFuture::Done,
            TransitionToIdle::OkNotified => PollFuture::Notified,
        }
    }

    pub(super) fn dealloc(self) {
        trace!("MONOIO DEBUG[Harness]:: dealloc");

        // Release the join waker, if there is one.
        self.trailer().waker.with_mut(drop);

        // Check causality
        self.core().stage.with_mut(drop);

        unsafe {
            drop(Box::from_raw(self.cell.as_ptr()));
        }
    }

    /// Cancel a task that was never polled (a blocking task its pool dropped unrun): drop the
    /// future, store `JoinError::Cancelled` and complete. The caller owns the task's
    /// notification, as `poll` does.
    pub(super) fn cancel_unpolled(self) {
        trace!("MONOIO DEBUG[Harness]:: cancel_unpolled");
        // Never polled and never bound to a runtime, so never shut down: not `Failed`.
        let _ = self.header().state.transition_to_running();
        let id = self.header().id;
        let _id = IdGuard::enter(id);
        cancel_task(&self.core().stage, id);
        self.complete();
    }

    /// Shut the task down: its runtime is dropped (see `OwnedTasks`). On the owner thread, with
    /// no poll of the task running; the caller holds a ref-count. Unless the task is complete,
    /// the future is dropped here (on its own thread, never on another) and the `JoinHandle`
    /// resolves to a cancelled `JoinError`. A notification of the task still queued finds it
    /// complete and does nothing.
    pub(super) fn shutdown(self) {
        trace!("MONOIO DEBUG[Harness]:: shutdown");
        if !self.header().state.transition_to_shutdown() {
            return;
        }
        let id = self.header().id;
        let _id = IdGuard::enter(id);
        cancel_task(&self.core().stage, id);
        self.complete();
    }

    /// Abort the task (`JoinHandle::abort`, `AbortHandle::abort`). The caller holds a
    /// ref-count. The task is cancelled at its next poll, on its owner thread; this wakes it
    /// so that poll comes.
    pub(super) fn abort(&self) {
        trace!("MONOIO DEBUG[Harness]:: abort");
        if !self.header().state.transition_to_cancelled() {
            // Complete, or aborted (and woken) already.
            return;
        }
        let owner_id = self.header().owner_id();
        if owner_id == DEFAULT_THREAD_ID {
            // A blocking task: it is not woken but run by its pool, which sees the bit then.
            return;
        }
        // Not inside the owner runtime's `block_on` (another thread, another runtime, or none:
        // owner ids are per runtime) the wake is forwarded to the owner's remote-waker queue,
        // which needs `sync`. Without it the bit takes effect at the task's next poll.
        #[cfg(not(feature = "sync"))]
        if is_remote_task(owner_id) {
            return;
        }
        self.wake_by_ref();
    }

    // ===== join handle =====
    //
    // `task::loom_tests` (`join_*`) mirrors `complete`, `can_read_output`, `set_join_waker`,
    // `try_read_output`, `drop_join_handle_slow` and `drop_reference` step for step: keep them in
    // step when changing these.

    /// Read the task output into `dst`.
    pub(super) fn try_read_output(
        self,
        dst: &mut Poll<Result<T::Output, JoinError>>,
        waker: &Waker,
    ) {
        trace!("MONOIO DEBUG[Harness]:: try_read_output");
        if can_read_output(self.header(), self.trailer(), waker) {
            *dst = Poll::Ready(self.core().stage.take_output());
        }
    }

    pub(super) fn drop_join_handle_slow(self) {
        trace!("MONOIO DEBUG[Harness]:: drop_join_handle_slow");

        let mut maybe_panic = None;

        // Try to unset `JOIN_INTEREST`. This must be done as a first step in
        // case the task concurrently completed.
        if self.header().state.unset_join_interested().is_err() {
            // It is our responsibility to drop the output. This is critical as
            // the task output may not be `Send` and as such must remain with
            // the scheduler or `JoinHandle`. i.e. if the output remains in the
            // task structure until the task is deallocated, it may be dropped
            // by a Waker on any arbitrary thread.
            let panic = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                self.core().stage.drop_future_or_output();
            }));

            if let Err(panic) = panic {
                maybe_panic = Some(panic);
            }
        }

        // Drop the `JoinHandle` reference, possibly deallocating the task
        self.drop_reference();

        if let Some(panic) = maybe_panic {
            panic::resume_unwind(panic);
        }
    }

    // ===== waker behavior =====

    /// This call consumes a ref-count and notifies the task. This will create a
    /// new Notified and submit it if necessary.
    ///
    /// The caller does not need to hold a ref-count besides the one that was
    /// passed to this call.
    pub(super) fn wake_by_val(self) {
        trace!("MONOIO DEBUG[Harness]:: wake_by_val");
        let owner_id = self.header().owner_id();
        if is_remote_task(owner_id) {
            // The owner's driver is draining (it is being dropped): nobody will run the task.
            // Its reference is dropped later, at a point where no driver state is borrowed (see
            // `drop_wakes_of`): dropping it here could free the task, and the ops its future
            // owns call back into the driver that may be reaping right now.
            if wakes_dropped(owner_id) {
                let waker = super::waker::raw_waker::<T, S>(self.cell.cast::<Header>().as_ptr());
                // SAFETY: the waker takes over the reference this call consumes (as on the
                // remote path below).
                let waker = unsafe { Waker::from_raw(waker) };
                defer_waker_drop(waker);
                return;
            }
            if self.header().state.transition_to_notified_without_submit() {
                self.drop_reference();
                return;
            }
            // send to target thread
            trace!("MONOIO DEBUG[Harness]:: wake_by_val with another thread id");
            #[cfg(feature = "sync")]
            {
                use crate::task::waker::raw_waker;
                let waker = raw_waker::<T, S>(self.cell.cast::<Header>().as_ptr());
                // # Ref Count: self -> waker
                let waker = unsafe { Waker::from_raw(waker) };
                crate::runtime::CURRENT.try_with(|maybe_ctx| match maybe_ctx {
                    Some(ctx) => {
                        ctx.remote_wake(owner_id, waker);
                    }
                    None => {
                        let _ = crate::runtime::DEFAULT_CTX.try_with(|default_ctx| {
                            crate::runtime::CURRENT.set(default_ctx, || {
                                crate::runtime::CURRENT.with(|ctx| {
                                    ctx.remote_wake(owner_id, waker);
                                });
                            });
                        });
                    }
                });
                return;
            }
            #[cfg(not(feature = "sync"))]
            {
                panic!("waker can only be sent across threads when `sync` feature enabled");
            }
        }

        use super::state::TransitionToNotified;
        match self.header().state.transition_to_notified() {
            TransitionToNotified::Submit => {
                // # Ref Count: self -> task
                self.core().scheduler.schedule(self.get_new_task());
            }
            TransitionToNotified::DoNothing => {
                // # Ref Count: self -> -1
                self.drop_reference();
            }
        }
    }

    /// This call notifies the task. It will not consume any ref-counts, but the
    /// caller should hold a ref-count.  This will create a new Notified and
    /// submit it if necessary.
    pub(super) fn wake_by_ref(&self) {
        trace!("MONOIO DEBUG[Harness]:: wake_by_ref");
        let owner_id = self.header().owner_id();
        if is_remote_task(owner_id) {
            if wakes_dropped(owner_id) {
                return;
            }
            if self.header().state.transition_to_notified_without_submit() {
                return;
            }

            // send to target thread
            trace!("MONOIO DEBUG[Harness]:: wake_by_ref with another thread id");
            #[cfg(feature = "sync")]
            {
                use crate::task::waker::raw_waker;
                let waker = raw_waker::<T, S>(self.cell.cast::<Header>().as_ptr());
                // We create a new waker so we need to inc ref count.
                let waker = unsafe { Waker::from_raw(waker) };
                self.header().state.ref_inc();
                crate::runtime::CURRENT.try_with(|maybe_ctx| match maybe_ctx {
                    Some(ctx) => {
                        ctx.remote_wake(owner_id, waker);
                    }
                    None => {
                        let _ = crate::runtime::DEFAULT_CTX.try_with(|default_ctx| {
                            crate::runtime::CURRENT.set(default_ctx, || {
                                crate::runtime::CURRENT.with(|ctx| {
                                    ctx.remote_wake(owner_id, waker);
                                });
                            });
                        });
                    }
                });
                return;
            }
            #[cfg(not(feature = "sync"))]
            {
                panic!("waker can only be sent across threads when `sync` feature enabled");
            }
        }

        use super::state::TransitionToNotified;
        match self.header().state.transition_to_notified() {
            TransitionToNotified::Submit => {
                // # Ref Count: +1 -> task
                self.header().state.ref_inc();
                self.core().scheduler.schedule(self.get_new_task());
            }
            TransitionToNotified::DoNothing => (),
        }
    }

    pub(super) fn drop_reference(self) {
        trace!("MONOIO DEBUG[Harness]:: drop_reference");
        if self.header().state.ref_dec() {
            self.dealloc();
        }
    }

    // ====== internal ======

    /// Complete the task. This method assumes that the state is RUNNING.
    fn complete(&self) {
        // The future has completed and its output has been written to the task
        // stage. We transition from running to complete.

        let snapshot = self.header().state.transition_to_complete();

        // We catch panics here in case dropping the future or waking the
        // JoinHandle panics.
        let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
            if !snapshot.is_join_interested() {
                // The `JoinHandle` is not interested in the output of
                // this task. It is our responsibility to drop the
                // output.
                self.core().stage.drop_future_or_output();
            } else if snapshot.has_join_waker() {
                // Notify the join handle. The previous transition obtains the
                // lock on the waker cell.
                self.trailer().wake_join();
            }
        }));
    }

    /// A `Task` of this task that does not own a reference: only to be borrowed (it must not be
    /// dropped, see `ManuallyDrop`), while the caller holds a reference of its own.
    fn get_new_task_ref(&self) -> mem::ManuallyDrop<Task<S>> {
        // SAFETY: wrapped in `ManuallyDrop`, the `Task` never drops the reference it does not
        // own. The pointer stays valid while it is borrowed because the caller holds a
        // reference for that long (in `poll`: the notification being run, released only after
        // `poll` returns).
        mem::ManuallyDrop::new(unsafe { Task::from_raw(self.cell.cast()) })
    }

    /// Create a new task that holds its own ref-count.
    ///
    /// # Safety
    ///
    /// Any use of `self` after this call must ensure that a ref-count to the
    /// task holds the task alive until after the use of `self`. Passing the
    /// returned Task to any method on `self` is unsound if dropping the Task
    /// could drop `self` before the call on `self` returned.
    fn get_new_task(&self) -> Task<S> {
        // safety: The header is at the beginning of the cell, so this cast is
        // safe.
        unsafe { Task::from_raw(self.cell.cast()) }
    }
}

thread_local! {
    /// The runtime whose tasks' wakes are dropped on this thread (0: none), see
    /// [`drop_wakes_of`].
    static WAKES_DROPPED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Run `f` with every wake of a task of runtime `owner` on this thread dropping its waker
/// instead of scheduling the task (the reference a wake by value consumes is kept in a list and
/// dropped at the end, or earlier by [`flush_dropped_wakes`]). For the shutdown drain of `owner`'s driver: it wakes the
/// wakers it took out of its tables, so that wakers that forward to tasks (a readiness poll's
/// waiter list, ...) let go of the task wakers they hold; there is no runtime to run the tasks,
/// and a waker kept there would keep its task (and the task what it owns) alive forever.
///
/// Such wakes come without a current runtime, so they take the remote path of
/// [`Harness::wake_by_val`]/[`Harness::wake_by_ref`], where this is checked: the local fast
/// path pays nothing. Wakes of other runtimes' tasks behave as usual.
pub(crate) fn drop_wakes_of<R>(owner: usize, f: impl FnOnce() -> R) -> R {
    struct Restore(usize);
    impl Drop for Restore {
        fn drop(&mut self) {
            let _ = WAKES_DROPPED.try_with(|w| w.set(self.0));
        }
    }
    // `try_with`: also called from thread-local destructors (the default context's).
    let _restore = Restore(WAKES_DROPPED.try_with(|w| w.replace(owner)).unwrap_or(0));
    let out = f();
    flush_dropped_wakes();
    out
}

thread_local! {
    /// Task references whose wakes were dropped, see [`drop_wakes_of`].
    static DROPPED_WAKES: std::cell::RefCell<Vec<Waker>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Whether this thread's deferred-wake list is still there (`false` while thread-local storage
/// is destroyed), see `driver::ring::can_enter`.
pub(crate) fn tls_alive() -> bool {
    DROPPED_WAKES.try_with(|_| ()).is_ok()
}

fn defer_waker_drop(waker: Waker) {
    // If thread-local storage is going away (nothing else runs on this thread any more), the
    // closure is not called and the waker is dropped with it.
    let _ = DROPPED_WAKES.try_with(|v| v.borrow_mut().push(waker));
}

/// Drop the task references of the wakes dropped so far (see [`drop_wakes_of`]); call it only
/// where no driver state is borrowed, since dropping a task drops its future. Repeats until
/// none is left (a drop may wake more). Returns whether there were any.
pub(crate) fn flush_dropped_wakes() -> bool {
    let mut any = false;
    loop {
        let batch = DROPPED_WAKES
            .try_with(|v| std::mem::take(&mut *v.borrow_mut()))
            .unwrap_or_default();
        if batch.is_empty() {
            return any;
        }
        any = true;
        drop(batch);
    }
}

#[inline]
fn wakes_dropped(owner_id: usize) -> bool {
    owner_id != 0
        && WAKES_DROPPED
            .try_with(|w| w.get() == owner_id)
            .unwrap_or(false)
}

fn is_remote_task(owner_id: usize) -> bool {
    if owner_id == DEFAULT_THREAD_ID {
        return true;
    }
    match try_get_current_thread_id() {
        Some(tid) => owner_id != tid,
        None => true,
    }
}

fn can_read_output(header: &Header, trailer: &Trailer, waker: &Waker) -> bool {
    // Load a snapshot of the current task state
    let snapshot = header.state.load();

    debug_assert!(snapshot.is_join_interested());

    if !snapshot.is_complete() {
        // The waker must be stored in the task struct.
        let res = if snapshot.has_join_waker() {
            // There already is a waker stored in the struct. If it matches
            // the provided waker, then there is no further work to do.
            // Otherwise, the waker must be swapped.
            let will_wake = unsafe {
                // Safety: when `JOIN_INTEREST` is set, only `JOIN_HANDLE`
                // may mutate the `waker` field.
                trailer.will_wake(waker)
            };

            if will_wake {
                // The task is not complete **and** the waker is up to date,
                // there is nothing further that needs to be done.
                return false;
            }

            // Unset the `JOIN_WAKER` to gain mutable access to the `waker`
            // field then update the field with the new join worker.
            //
            // This requires two atomic operations, unsetting the bit and
            // then resetting it. If the task transitions to complete
            // concurrently to either one of those operations, then setting
            // the join waker fails and we proceed to reading the task
            // output.
            header
                .state
                .unset_waker()
                .and_then(|snapshot| set_join_waker(header, trailer, waker.clone(), snapshot))
        } else {
            set_join_waker(header, trailer, waker.clone(), snapshot)
        };

        match res {
            Ok(_) => return false,
            Err(snapshot) => {
                assert!(snapshot.is_complete());
            }
        }
    }
    true
}

fn set_join_waker(
    header: &Header,
    trailer: &Trailer,
    waker: Waker,
    snapshot: Snapshot,
) -> Result<Snapshot, Snapshot> {
    assert!(snapshot.is_join_interested());
    assert!(!snapshot.has_join_waker());

    // Safety: Only the `JoinHandle` may set the `waker` field. When
    // `JOIN_INTEREST` is **not** set, nothing else will touch the field.
    unsafe {
        trailer.set_waker(Some(waker));
    }

    // Update the `JoinWaker` state accordingly
    let res = header.state.set_join_waker();

    // If the state could not be updated, then clear the join waker
    if res.is_err() {
        unsafe {
            trailer.set_waker(None);
        }
    }

    res
}

enum PollFuture {
    Complete,
    Notified,
    Done,
}

/// Poll the future. If the future completes or panics, the output (or the panic as a
/// `JoinError`) is written to the stage field.
fn poll_future<T: Future>(core: &CoreStage<T>, id: Id, cx: Context<'_>) -> Poll<()> {
    // If the future panics on poll, drop it inside the panic guard.
    struct Guard<'a, T: Future> {
        core: &'a CoreStage<T>,
    }
    impl<T: Future> Drop for Guard<'_, T> {
        fn drop(&mut self) {
            self.core.drop_future_or_output();
        }
    }

    // `catch_unwind` costs nothing on the non-panicking path (a landing pad).
    let output = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        let guard = Guard { core };
        let res = guard.core.poll(cx);
        mem::forget(guard);
        res
    }));

    let output = match output {
        Ok(Poll::Pending) => return Poll::Pending,
        Ok(Poll::Ready(output)) => Ok(output),
        Err(panic) => Err(JoinError::panic(id, panic)),
    };

    // The stage is `Consumed` here: storing drops nothing.
    core.store_output(output);

    Poll::Ready(())
}

/// Drop the future of an aborted task and store the `JoinError`. A panic while dropping the
/// future becomes the task's panic.
fn cancel_task<T: Future>(core: &CoreStage<T>, id: Id) {
    let res = panic::catch_unwind(panic::AssertUnwindSafe(|| core.drop_future_or_output()));
    core.store_output(Err(match res {
        Ok(()) => JoinError::cancelled(id),
        Err(panic) => JoinError::panic(id, panic),
    }));
}
