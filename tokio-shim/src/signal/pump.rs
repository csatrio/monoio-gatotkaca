//! The signal pump thread: the shim's replacement for tokio's signal driver (`runtime/signal`).
//!
//! The OS signal handler (`unix::action`) records the signal in the global registry and writes one byte
//! to a socket pair. tokio's runtime reads that pair from its IO driver; the shim has none, so one
//! process-global std thread named `tokio-shim-signal` blocks in `read(2)` on the receiving end, drains
//! it, and calls `globals().broadcast()`, which wakes the `watch` receivers behind every `Signal`.
//!
//! The thread is started before the first OS handler is installed (so no handler ever writes to a pipe
//! nobody reads) and lives for the rest of the process.
//! It holds no lock the signal handler needs (the handler takes none).

use crate::signal::registry::globals;

use std::io::{self, Read};
use std::sync::Mutex;

/// Starts the pump thread unless it runs already. A failed start is not remembered: the next
/// registration tries again.
pub(super) fn ensure_started() -> io::Result<()> {
    static STARTED: Mutex<bool> = Mutex::new(false);

    let mut started = STARTED.lock().unwrap_or_else(|e| e.into_inner());
    if !*started {
        std::thread::Builder::new()
            .name("tokio-shim-signal".into())
            .spawn(run)?;
        *started = true;
    }
    Ok(())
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
