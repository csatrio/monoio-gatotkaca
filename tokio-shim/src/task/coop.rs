//! Cooperative scheduling hooks.
//!
//! gk: placeholder. The budget is not enforced yet, so every poll makes progress. SH-RT replaces this
//! with the port of tokio's coop (engine `task::coop`, E-TIME) behind the same signatures.

use std::task::{Context, Poll};

/// Value returned by [`poll_proceed`]; restores the budget unit when dropped without progress.
#[derive(Debug)]
pub struct RestoreOnPending(());

impl RestoreOnPending {
    /// Signals that the poll made progress, so the budget unit stays consumed.
    pub fn made_progress(&self) {}
}

/// Returns `Poll::Ready` while the task still has budget left.
#[inline]
pub fn poll_proceed(cx: &mut Context<'_>) -> Poll<RestoreOnPending> {
    let _ = cx;
    Poll::Ready(RestoreOnPending(()))
}

#[doc(hidden)]
#[inline]
pub fn poll_budget_available(_cx: &mut Context<'_>) -> Poll<()> {
    Poll::Ready(())
}

/// Consumes one unit of budget and yields when it is spent.
pub async fn consume_budget() {}

/// Runs `fut` without a budget.
pub fn unconstrained<F>(fut: F) -> F {
    fut
}

#[allow(dead_code)]
pub(crate) fn cooperative<F: std::future::Future>(fut: F) -> F {
    fut
}
