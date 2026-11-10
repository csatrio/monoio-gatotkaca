//! Shim-only tests for `tokio::signal` (the pump thread instead of tokio's signal driver).
//!
//! Tokio's own signal tests are ported as `signal_*.rs`. Not ported (tokio 1.54.1 tests/):
//! * `signal_no_rt.rs` (`no_runtime_panics_creating_signals`): tokio panics when `signal()` is called
//!   without a runtime that has a signal driver; the shim has no such driver and works from any thread
//!   (strictly more permissive), see `signal_outside_runtime` below.
//! * `signal_panic.rs` (`signal_panic_caller`): it checks the caller location of that same
//!   "no signal driver" panic, which the shim does not raise.
//! * `signal_info.rs` (`siginfo`): `SignalKind::info` and `SIGINFO` exist only on the BSDs/macOS/illumos,
//!   the whole file is cfg'd out on Linux.
#![cfg(unix)]

mod support {
    pub mod signal;
}
use support::signal::send_signal;

use std::time::Duration;
use tokio::runtime::Builder;
use tokio::signal::unix::{signal, Signal, SignalKind};

fn rt() -> tokio::runtime::Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

const WAIT: Duration = Duration::from_secs(10);

#[test]
fn signal_is_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Signal>();
    assert_send_sync::<SignalKind>();
}

/// Registered on a plain thread with no runtime; delivered to a runtime built afterwards.
#[test]
fn signal_outside_runtime() {
    let mut sig = signal(SignalKind::user_defined1()).expect("signal() outside a runtime");
    send_signal(libc::SIGUSR1);
    rt().block_on(async move {
        tokio::time::timeout(WAIT, sig.recv())
            .await
            .expect("signal not delivered in time")
            .expect("recv returned None");
    });
}

/// Two runtimes on two threads each hold a `Signal` for the same kind; one signal reaches both.
#[test]
fn delivery_to_two_runtimes() {
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let ready_tx = ready_tx.clone();
            std::thread::spawn(move || {
                rt().block_on(async move {
                    let mut sig = signal(SignalKind::user_defined2()).unwrap();
                    ready_tx.send(()).unwrap();
                    tokio::time::timeout(WAIT, sig.recv())
                        .await
                        .expect("signal not delivered in time")
                        .expect("recv returned None");
                });
            })
        })
        .collect();
    for _ in 0..2 {
        ready_rx.recv().unwrap();
    }
    send_signal(libc::SIGUSR2);
    for t in threads {
        t.join().unwrap();
    }
}

#[test]
fn forbidden_and_invalid_kinds_error() {
    for sig in [
        libc::SIGILL,
        libc::SIGFPE,
        libc::SIGKILL,
        libc::SIGSEGV,
        libc::SIGSTOP,
        0,
        -1,
    ] {
        let err = signal(SignalKind::from_raw(sig)).expect_err("forbidden signal must error");
        assert_eq!(err.kind(), std::io::ErrorKind::Other, "signal {sig}");
    }
    // too large for the storage
    assert!(signal(SignalKind::from_raw(100_000)).is_err());
}

#[test]
fn signal_kind_api() {
    assert_eq!(SignalKind::interrupt().as_raw_value(), libc::SIGINT);
    assert_eq!(SignalKind::from_raw(libc::SIGTERM), SignalKind::terminate());
    for (k, v) in [
        (SignalKind::alarm(), libc::SIGALRM),
        (SignalKind::child(), libc::SIGCHLD),
        (SignalKind::hangup(), libc::SIGHUP),
        (SignalKind::io(), libc::SIGIO),
        (SignalKind::pipe(), libc::SIGPIPE),
        (SignalKind::quit(), libc::SIGQUIT),
        (SignalKind::user_defined1(), libc::SIGUSR1),
        (SignalKind::user_defined2(), libc::SIGUSR2),
        (SignalKind::window_change(), libc::SIGWINCH),
    ] {
        assert_eq!(k.as_raw_value(), v);
    }
}
