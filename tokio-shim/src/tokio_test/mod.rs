//! Test-only support, vendored from tokio-test 0.4.6 (MIT, see LICENSE-MIT-TOKIO-TEST): the assertion
//! macros and `task::spawn`, which the vendored in-crate unit tests of `sync` use.
//!
//! gk: the real `tokio-test` crate cannot be a dev-dependency: it pulls in `tokio-stream`, which needs
//! the complete `time` module (`Interval::reset`, …) that SH-RT provides. `Stream` comes from `futures`.

#[macro_use]
mod macros;
#[allow(unsafe_op_in_unsafe_fn, unreachable_pub)]
pub(crate) mod task;

#[allow(unused_imports)]
pub(crate) use crate::{
    assert_elapsed, assert_err, assert_ok, assert_pending, assert_ready, assert_ready_eq,
    assert_ready_err, assert_ready_ok,
};
