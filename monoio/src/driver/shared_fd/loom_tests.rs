//! loom models of the shared state of a file: `close()` racing the drop of the last other
//! handle (the `CloseSignal` hand-off and `Inner`'s drop), and the in-flight counters of the
//! `TxFd` / `RxFd` guards on two threads.
//!
//! The handles never reach a ring: `fd = -1` makes `start_close` stop after
//! `ScheduledIo::shutdown` (nothing armed: no ring touched), and the guard model ends with
//! `try_unwrap`, which hands the (never used) fd number out without closing it.
//!
//! RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
//!     cargo test -p adaptif-gatotkaca-monoio --features sync --lib --release \
//!     driver::shared_fd::loom_tests

use loom::{future::block_on, sync::Arc, thread};

use super::{RxFd, SharedFd, TxFd};

/// A handle that owns nothing to close.
fn handle() -> SharedFd {
    SharedFd::new_without_register(-1)
}

/// `close()` on one thread while the other handle is dropped on another. `close()` always
/// returns (a lost `CloseSignal` notify leaves `block_on` parked: loom reports a deadlock),
/// and `Inner` is dropped exactly once (ownership; loom fails the model on a leaked `Arc`).
#[test]
fn close_vs_last_drop() {
    loom::model(|| {
        let a = handle();
        let b = a.clone();
        let t = thread::spawn(move || drop(b));
        block_on(a.close());
        t.join().unwrap();
    });
}

/// Both handles closed on two threads: each `close()` either takes the sole-owner path or
/// pushes its signal; the last drop notifies every pushed one.
#[test]
fn close_vs_close() {
    loom::model(|| {
        let a = handle();
        let b = a.clone();
        let t = thread::spawn(move || block_on(b.close()));
        block_on(a.close());
        t.join().unwrap();
    });
}

/// The other handle was dropped (on another thread) before: `close()` finds itself the sole
/// owner (`Arc::get_mut`) and closes without a signal.
#[test]
fn close_sole_owner() {
    loom::model(|| {
        let mut a = handle();
        let b = a.clone();
        thread::spawn(move || drop(b)).join().unwrap();
        assert!(
            Arc::get_mut(&mut a.inner).is_some(),
            "the join orders the drop"
        );
        block_on(a.close());
    });
}

/// Any fd number: no syscall is made on it, and `try_unwrap` hands it back unclosed.
const FD: i32 = 1 << 20;

/// Send and receive guards made and dropped on two threads. A thread's own live guard is
/// always seen (same atomic, program order); after the join both counters are back to 0 and
/// the direct paths are open again.
///
/// Not claimed: the counters are `Relaxed`, an owner-path heuristic. Without other
/// synchronization a thread may not yet see a guard another thread just made, and the
/// counters order no other memory (see `InFlight`'s docs).
#[test]
fn guards_on_two_threads() {
    loom::model(|| {
        let fd = SharedFd::new_without_register(FD);
        let t = {
            let fd = fd.clone();
            thread::spawn(move || {
                let tx = TxFd::new(fd.clone());
                assert!(!tx.can_send_now());
                let rx = RxFd::new(fd);
                assert!(!rx.can_recv_now() && !rx.can_send_now());
                drop(tx);
                drop(rx);
            })
        };
        let tx = TxFd::new(fd.clone());
        assert!(!fd.can_send_now());
        drop(tx);
        t.join().unwrap();

        assert!(
            fd.can_send_now() && fd.can_recv_now(),
            "a guard is still counted"
        );
        assert_eq!(fd.try_unwrap().ok(), Some(FD));
    });
}
