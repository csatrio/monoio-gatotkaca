//! tokio's `LocalRuntime` and `LocalOptions`: a current-thread runtime that also runs `!Send` tasks.
//!
//! gk: shim-written. A [`LocalRuntime`] is a current-thread compat [`Runtime`] plus a
//! [`LocalSet`](crate::task::LocalSet) whose tasks run on the thread inside [`LocalRuntime::block_on`].
//! [`spawn_local`](crate::task::spawn_local) works inside `block_on` (as tokio's). Differences from tokio:
//! tasks spawned with [`LocalRuntime::spawn_local`] outside `block_on` start at the next `block_on`;
//! once started they are ordinary tasks of that thread's ring (see the engine's `LocalSet` docs);
//! `metrics` and `id` are not provided.

use std::fmt;
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::time::Duration;

use super::{Builder, EnterGuard, Handle, Runtime};
use crate::task::CurrentGuard;
use crate::task::{JoinHandle, LocalSet};

/// Options for [`Builder::build_local`] (none yet, as in tokio 1.54.1).
#[derive(Default, Debug)]
#[non_exhaustive]
pub struct LocalOptions {
    _phantom: PhantomData<*mut u8>,
}

/// A current-thread runtime that can run `!Send` futures (tokio's `runtime::LocalRuntime`); `!Send`.
pub struct LocalRuntime {
    // Dropped first: cancels the local tasks before the runtime goes away.
    local: LocalSet,
    rt: Runtime,
}

/// Guard returned by [`LocalRuntime::enter`]; `!Send`.
#[must_use = "dropping the guard leaves the runtime at once"]
pub struct LocalEnterGuard<'a> {
    // Declared first: dropped first (reverse of the order they were entered).
    _set: CurrentGuard,
    _rt: EnterGuard<'a>,
}

impl fmt::Debug for LocalEnterGuard<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalEnterGuard").finish()
    }
}

impl fmt::Debug for LocalRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalRuntime").field("rt", &self.rt).finish()
    }
}

impl LocalRuntime {
    /// A runtime with IO and timers enabled (`Builder::new_current_thread().enable_all()`).
    pub fn new() -> io::Result<LocalRuntime> {
        Builder::new_current_thread()
            .enable_all()
            .build_local(LocalOptions::default())
    }

    pub(super) fn from_runtime(rt: Runtime) -> LocalRuntime {
        LocalRuntime {
            local: LocalSet::new(),
            rt,
        }
    }

    /// The runtime's handle: `Send` spawns from any thread land on this runtime's `block_on`.
    pub fn handle(&self) -> &Handle {
        self.rt.handle()
    }

    /// Spawns a `!Send` future on this runtime; it runs inside [`block_on`](Self::block_on).
    #[track_caller]
    pub fn spawn_local<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.local.spawn_local(future)
    }

    /// Runs `func` on the blocking pool.
    #[track_caller]
    pub fn spawn_blocking<F, R>(&self, func: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.rt.spawn_blocking(func)
    }

    /// Runs `future` to completion on this thread, together with the runtime's tasks.
    ///
    /// # Panics
    /// Inside another runtime.
    #[track_caller]
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.local.block_on(&self.rt, future)
    }

    /// Makes this runtime current on this thread until the guard is dropped; meanwhile
    /// [`spawn_local`](crate::task::spawn_local) spawns into this runtime's set.
    ///
    /// gk: returns [`LocalEnterGuard`] (the engine's `EnterGuard` plus the set), not
    /// `runtime::EnterGuard`; hold it like tokio's.
    pub fn enter(&self) -> LocalEnterGuard<'_> {
        let rt = self.rt.enter();
        let set = self.local.make_current();
        LocalEnterGuard { _set: set, _rt: rt }
    }

    /// Shuts the runtime down, waiting at most `duration` for its tasks to stop.
    pub fn shutdown_timeout(self, duration: Duration) {
        let LocalRuntime { local, rt } = self;
        drop(local);
        rt.shutdown_timeout(duration)
    }

    /// Shuts the runtime down without waiting.
    pub fn shutdown_background(self) {
        let LocalRuntime { local, rt } = self;
        drop(local);
        rt.shutdown_background()
    }
}

impl std::panic::UnwindSafe for LocalRuntime {}
impl std::panic::RefUnwindSafe for LocalRuntime {}
