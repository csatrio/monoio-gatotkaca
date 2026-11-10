// adapted from tokio 1.54.1 tests/support/signal.rs (MIT, Copyright (c) Tokio Contributors)
// gk: the `unsafe` block has no SAFETY text upstream: `kill(2)` and `getpid(2)` take no pointers.
pub fn send_signal(signal: libc::c_int) {
    use libc::{getpid, kill};

    // SAFETY: `getpid` and `kill` take plain integers and touch no memory.
    unsafe {
        let pid = getpid();
        assert_eq!(
            kill(pid, signal),
            0,
            "kill(pid = {}, {}) failed with error: {}",
            pid,
            signal,
            std::io::Error::last_os_error(),
        );
    }
}
