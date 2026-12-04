// gk: doc examples return `std::io::Result<()>` instead of a boxed error trait object (no trait objects).
//! Asynchronous signal handling for Tokio.
//!
//! # Differences from tokio (gk)
//!
//! tokio delivers signals through its IO driver and panics (or errors) when `signal()` is called
//! without a runtime that has a signal driver ("there is no signal driver running"). The shim has no
//! IO driver: one process-global *pump thread* (`tokio-shim-signal`, started before the first
//! OS handler is installed, retried if starting it failed, living for the rest of the process) blocks on the self-pipe that the signal handler
//! writes to and wakes the listeners. So `signal()` and `ctrl_c()` work from any thread, inside or
//! outside a runtime (strictly more permissive than tokio), and a `Signal` created in one runtime
//! can be awaited in another. Unix only (the shim has no Windows support).
//!
//! Note that signal handling is in general a very tricky topic and should be
//! used with great care. This crate attempts to implement 'best practice' for
//! signal handling, but it should be evaluated for your own applications' needs
//! to see if it's suitable.
//!
//! There are some fundamental limitations of this crate documented on the OS
//! specific structures, as well.
//!
//! # Examples
//!
//! Print on "ctrl-c" notification.
//!
//! ```rust,no_run
//! use tokio::signal;
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     signal::ctrl_c().await?;
//!     println!("ctrl-c received!");
//!     Ok(())
//! }
//! ```
//!
//! Wait for `SIGHUP` on Unix
//!
//! ```rust,no_run
//! # #[cfg(unix)] {
//! use tokio::signal::unix::{signal, SignalKind};
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     // An infinite stream of hangup signals.
//!     let mut stream = signal(SignalKind::hangup())?;
//!
//!     // Print whenever a HUP signal is received
//!     loop {
//!         stream.recv().await;
//!         println!("got signal HUP");
//!     }
//! }
//! # }
//! ```
use crate::sync::watch::Receiver;
use std::task::{Context, Poll};

#[cfg(feature = "signal")]
mod ctrl_c;
#[cfg(feature = "signal")]
pub use ctrl_c::ctrl_c;

// gk: unix only (the whole module is behind `cfg_signal!` in lib.rs)
pub(crate) mod registry;

pub mod unix;
// gk: no Windows support; the pump thread replaces tokio's signal driver
mod pump;

mod reusable_box;
use self::reusable_box::ReusableBoxFuture;

#[derive(Debug)]
struct RxFuture {
    inner: ReusableBoxFuture<Receiver<()>>,
}

async fn make_future(mut rx: Receiver<()>) -> Receiver<()> {
    rx.changed().await.expect("signal sender went away");
    rx
}

impl RxFuture {
    fn new(rx: Receiver<()>) -> Self {
        Self {
            inner: ReusableBoxFuture::new(make_future(rx)),
        }
    }

    async fn recv(&mut self) {
        use std::future::poll_fn;
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.inner
            .poll(cx)
            .map(|rx| self.inner.set(make_future(rx)))
    }
}
