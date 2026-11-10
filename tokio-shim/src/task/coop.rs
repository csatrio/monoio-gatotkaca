//! Cooperative scheduling: tokio's `task::coop` API.
//!
//! gk: not vendored. The budget is the engine's (`monoio::task::coop`): 128 units per task poll by
//! default, reset by the engine before each task poll, spent by its op futures, readiness polls
//! and timers. This module re-exports it and builds tokio's `poll_budget_available` and
//! `cooperative` on top (as tokio does on its own budget), so the vendored `sync`/`io` code that
//! calls `crate::task::coop::*` charges the same budget as the engine's resources.

use std::{
    future::Future,
    pin::Pin,
    task::{ready, Context, Poll},
};

pub use monoio::task::coop::{
    consume_budget, has_budget_remaining, poll_proceed, unconstrained, RestoreOnPending,
    Unconstrained,
};

/// `Ready` while the task has budget left, without spending any; otherwise wakes the task and
/// returns `Pending` (used by `select!` before it polls its branches).
#[doc(hidden)]
#[inline]
pub fn poll_budget_available(cx: &mut Context<'_>) -> Poll<()> {
    if has_budget_remaining() {
        Poll::Ready(())
    } else {
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

pin_project_lite::pin_project! {
    /// Future wrapper to ensure cooperative scheduling created by [`cooperative`].
    #[must_use = "futures do nothing unless polled"]
    #[derive(Debug)]
    pub struct Coop<F: Future> {
        #[pin]
        fut: F,
    }
}

impl<F: Future> Future for Coop<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let coop = ready!(poll_proceed(cx));
        let me = self.project();
        if let Poll::Ready(ret) = me.fut.poll(cx) {
            coop.made_progress();
            Poll::Ready(ret)
        } else {
            Poll::Pending
        }
    }
}

/// Wraps `fut` so that each poll first spends a unit of the task's budget (yielding when it is
/// spent), and keeps the unit only when `fut` completes.
#[inline]
pub fn cooperative<F: Future>(fut: F) -> Coop<F> {
    Coop { fut }
}
