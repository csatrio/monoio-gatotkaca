//! Cooperative scheduling hooks.
//!
//! gk: `poll_proceed` and `RestoreOnPending` are placeholders: the budget the vendored `sync`/`io` code
//! checks is not enforced yet, so every poll makes progress (E8 replaces them with the engine's budget).
//! `consume_budget` and `unconstrained` are the engine's.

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

// gk: the engine's `consume_budget` and `unconstrained` (its per-task budget is opt-in,
// `RuntimeBuilder::coop_budget`; the shim's runtimes leave it off until E8).
pub use monoio::task::{consume_budget, unconstrained, Unconstrained};

#[allow(dead_code)]
pub(crate) fn cooperative<F: std::future::Future>(fut: F) -> F {
    fut
}
