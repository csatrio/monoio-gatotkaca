//! Cooperative scheduling: [`yield_now`], the per-task budget
//! ([`RuntimeBuilder::coop_budget`](crate::RuntimeBuilder::coop_budget), 128 by default, as
//! tokio), [`consume_budget`], [`poll_proceed`] and [`unconstrained`].
//!
//! The budget is a thread-local counter. The runtime sets it to `n` before it polls a task (and
//! before each poll of the main future). Every I/O future that returns a result (`Op`, raw and
//! named op futures, `MultiOp::next`, `ChainOp`), every `poll_read_ready`/`poll_write_ready` that
//! returns `Ready`, every [`Sleep`](crate::time::Sleep) that completes (and so every
//! [`Interval`](crate::time::Interval) tick) and every [`consume_budget`] spends 1. Once it is 0,
//! the next such poll wakes the task and returns `Pending`, whether or not the result is ready (a
//! ready completion stays in its op slot and is returned on the next poll), so the task goes to
//! the back of the ready queue.
//!
//! With `coop_budget(None)`, or inside [`unconstrained`], the counter stays at "unconstrained"
//! and the check is one thread-local load and a branch per poll.
//!
//! Invariants: a poll that returns `Pending` because of the budget wakes the task first (no lost
//! wakeup) and never consumes a unit; [`RestoreOnPending`] gives its unit back when dropped
//! without [`made_progress`](RestoreOnPending::made_progress).

use std::{
    cell::Cell,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
};

/// Default per-poll budget of [`RuntimeBuilder`](crate::RuntimeBuilder) (tokio's).
pub(crate) const DEFAULT_BUDGET: u32 = 128;

/// Budget value meaning "no budget" (coop off, or inside [`unconstrained`]).
pub(crate) const UNCONSTRAINED: u32 = u32::MAX;

#[cfg(feature = "unstable")]
#[thread_local]
static BUDGET: Cell<u32> = Cell::new(UNCONSTRAINED);

#[cfg(not(feature = "unstable"))]
thread_local! {
    static BUDGET: Cell<u32> = const { Cell::new(UNCONSTRAINED) };
}

/// Set the budget of the task about to be polled (`UNCONSTRAINED` turns it off).
#[inline]
pub(crate) fn set(n: u32) {
    BUDGET.set(n);
}

/// Sets the budget to "unconstrained" when dropped (the runtime leaves its thread's budget so).
pub(crate) struct ResetOnDrop;

impl Drop for ResetOnDrop {
    #[inline]
    fn drop(&mut self) {
        BUDGET.set(UNCONSTRAINED);
    }
}

/// Check the budget before polling a result-producing future. `Pending` (after waking the task)
/// if it is spent; otherwise `Ready` with the budget seen, to pass to [`consume`] if the poll
/// produced a result. The crate's own futures use this pair rather than [`poll_proceed`]: no
/// guard, one store only when a result comes out.
#[inline]
pub(crate) fn poll_budget(cx: &mut Context<'_>) -> Poll<u32> {
    let b = BUDGET.get();
    if b == 0 {
        exhausted(cx);
        return Poll::Pending;
    }
    Poll::Ready(b)
}

/// A poll that was allowed by [`poll_budget`] (which returned `b`) produced a result.
#[inline]
pub(crate) fn consume(b: u32) {
    if b != UNCONSTRAINED {
        BUDGET.set(b - 1);
    }
}

#[cold]
#[inline(never)]
fn exhausted(cx: &mut Context<'_>) {
    metric!(crate::runtime::CURRENT.try_with(|ctx| {
        if let Some(ctx) = ctx {
            ctx.stats.with(|s| s.coop_yields += 1);
        }
    }));
    cx.waker().wake_by_ref();
}

/// Returns `true` if the current task has budget left (always `true` with `coop_budget(None)`,
/// inside [`unconstrained`], or outside a runtime).
///
/// Use it to decide whether to keep going in a loop without an await point that would yield:
///
/// ```no_run
/// #[monoio::main]
/// async fn main() {
///     let mut n = 0u64;
///     while monoio::task::coop::has_budget_remaining() {
///         n += 1;
///         monoio::task::consume_budget().await;
///     }
///     assert_eq!(n, 128);
/// }
/// ```
#[inline]
pub fn has_budget_remaining() -> bool {
    BUDGET.get() != 0
}

/// Spend one unit of the task's budget before doing a unit of work in a custom future (tokio's
/// `poll_proceed`).
///
/// `Pending` (after waking the task, so it is polled again once the others had their turn) if
/// the budget is spent; nothing is consumed then. Otherwise the unit is consumed at once and
/// the returned [`RestoreOnPending`] gives it back when dropped, unless
/// [`made_progress`](RestoreOnPending::made_progress) was called: call it when the poll
/// produced a result, and just drop the guard when the poll ends in `Pending`.
///
/// ```
/// use std::{future::Future, pin::Pin, task::{ready, Context, Poll}};
///
/// struct Ready3(u32);
///
/// impl Future for Ready3 {
///     type Output = u32;
///     fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u32> {
///         let coop = ready!(monoio::task::coop::poll_proceed(cx));
///         self.0 += 1;
///         if self.0 < 3 {
///             cx.waker().wake_by_ref();
///             return Poll::Pending; // the unit goes back
///         }
///         coop.made_progress();
///         Poll::Ready(self.0)
///     }
/// }
/// ```
#[inline]
pub fn poll_proceed(cx: &mut Context<'_>) -> Poll<RestoreOnPending> {
    let b = BUDGET.get();
    if b == 0 {
        exhausted(cx);
        return Poll::Pending;
    }
    if b != UNCONSTRAINED {
        BUDGET.set(b - 1);
    }
    Poll::Ready(RestoreOnPending(Cell::new(b), PhantomData))
}

/// Returned by [`poll_proceed`]: gives the unit back to the task's budget when dropped, unless
/// [`made_progress`](Self::made_progress) was called. Not `Send`: it belongs to the poll that
/// created it, and restores the budget of its thread's current task (`!Send + !Sync`, as tokio's).
#[derive(Debug)]
#[must_use = "dropping it at once gives the budget unit back"]
pub struct RestoreOnPending(Cell<u32>, PhantomData<*const ()>);

impl RestoreOnPending {
    /// The poll produced a result: keep the unit consumed.
    #[inline]
    pub fn made_progress(&self) {
        self.0.set(UNCONSTRAINED);
    }
}

impl Drop for RestoreOnPending {
    #[inline]
    fn drop(&mut self) {
        // `UNCONSTRAINED`: made progress, or there was no budget to restore.
        let b = self.0.get();
        if b != UNCONSTRAINED {
            BUDGET.set(b);
        }
    }
}

/// Yield to the scheduler once: the task is put at the back of the ready queue, so every task
/// already queued runs before it continues.
///
/// The future returns `Pending` on its first poll after waking its own task, and `Ready` on the
/// next. It is not affected by [`RuntimeBuilder::lifo_slot`](crate::RuntimeBuilder::lifo_slot)
/// or the coop budget.
///
/// Note: without the `sync` feature the main future of `block_on` is not a task; when it wakes
/// itself the runtime runs a round (ready tasks, completions, due timers) before polling it
/// again.
///
/// ```no_run
/// #[monoio::main]
/// async fn main() {
///     monoio::spawn(async {
///         for chunk in 0..1000 {
///             // ... CPU work on `chunk` ...
///             let _ = chunk;
///             monoio::task::yield_now().await;
///         }
///     })
///     .await;
/// }
/// ```
pub async fn yield_now() {
    YieldNow { yielded: false }.await
}

struct YieldNow {
    yielded: bool,
}

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            return Poll::Ready(());
        }
        self.yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// Spend one unit of the task's coop budget, for CPU-heavy loops (parsing, sealing) that would
/// otherwise never return to the scheduler.
///
/// With [`RuntimeBuilder::coop_budget`](crate::RuntimeBuilder::coop_budget)`(None)`, or inside
/// [`unconstrained`], this is always ready. When the budget is spent it yields like
/// [`yield_now`]; the task gets a fresh budget on its next poll.
pub async fn consume_budget() {
    std::future::poll_fn(|cx| {
        let b = ready!(poll_budget(cx));
        consume(b);
        Poll::Ready(())
    })
    .await
}

/// Run `fut` without a coop budget: I/O futures inside it never yield because of the budget,
/// and what they consume is not charged to the surrounding task. For an accept loop or a control
/// task that must not be throttled.
pub fn unconstrained<F: Future>(fut: F) -> Unconstrained<F> {
    Unconstrained { inner: fut }
}

pin_project_lite::pin_project! {
    /// Future returned by [`unconstrained`].
    #[must_use = "futures do nothing unless polled"]
    #[derive(Debug)]
    pub struct Unconstrained<F> {
        #[pin]
        inner: F,
    }
}

impl<F: Future> Future for Unconstrained<F> {
    type Output = F::Output;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        with_unconstrained(|| self.project().inner.poll(cx))
    }
}

/// Run `f` without a budget, then put the previous budget back (also if `f` panics).
#[inline]
pub(crate) fn with_unconstrained<R>(f: impl FnOnce() -> R) -> R {
    struct Restore(u32);
    impl Drop for Restore {
        fn drop(&mut self) {
            BUDGET.set(self.0);
        }
    }
    let _restore = Restore(BUDGET.replace(UNCONSTRAINED));
    f()
}
