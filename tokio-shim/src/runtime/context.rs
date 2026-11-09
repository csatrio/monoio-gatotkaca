//! Per-thread runtime state the vendored code reads. gk: only the random number source.

use crate::util::rand::FastRand;
use std::cell::Cell;

thread_local! {
    static RNG: Cell<Option<FastRand>> = const { Cell::new(None) };
}

/// Returns a random number in `0..n` from the per-thread generator (used by `select!` and `watch`).
pub(crate) fn thread_rng_n(n: u32) -> u32 {
    RNG.with(|cell| {
        let mut rng = cell.get().unwrap_or_else(FastRand::new);
        let ret = rng.fastrand_n(n);
        cell.set(Some(rng));
        ret
    })
}
