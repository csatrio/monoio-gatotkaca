//! The signal pump thread: the shim's replacement for tokio's signal driver (`runtime/signal`).
//!
//! The OS signal handler (`unix::action`) records the signal in the global registry and writes one byte
//! to a socket pair. tokio's runtime reads that pair from its IO driver; the shim has none, so one
//! process-global std thread named `tokio-shim-signal` blocks in `read(2)` on the receiving end, drains
//! it, and calls `globals().broadcast()`, which wakes the `watch` receivers behind every `Signal`.
//!
//! The thread is started by the first successful registration and lives for the rest of the process.
//! It holds no lock the signal handler needs (the handler takes none).

use crate::signal::registry::globals;

use std::io::{self, Read};
use std::sync::OnceLock;

/// Starts the pump thread once; later calls return the first outcome.
pub(super) fn ensure_started() -> io::Result<()> {
    static STARTED: OnceLock<Result<(), Option<i32>>> = OnceLock::new();

    STARTED
        .get_or_init(|| {
            std::thread::Builder::new()
                .name("tokio-shim-signal".into())
                .spawn(run)
                .map(|_| ())
                .map_err(|e| e.raw_os_error())
        })
        .map_err(|e| {
            e.map_or_else(
                || io::Error::other("starting the signal thread failed"),
                io::Error::from_raw_os_error,
            )
        })
}

fn run() {
    let globals = globals();
    let mut receiver = &globals.receiver;
    let mut buf = [0u8; 128];
    loop {
        match receiver.read(&mut buf) {
            // The sender lives in a `static`, so EOF cannot happen.
            Ok(0) => return,
            // Drained what was there; bytes written after this read wake the next one. The handler
            // stores `pending` before it writes, so `broadcast` sees every signal whose byte we read.
            Ok(_) => {
                globals.broadcast();
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return,
        }
    }
}
