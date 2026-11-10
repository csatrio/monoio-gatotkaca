//! `Builder`, `Runtime` and `Handle` over the engine's per-core launcher
//! (`monoio::multi_thread::compat`).
//!
//! * [`Runtime`], [`Handle`], [`EnterGuard`], [`RuntimeFlavor`] and [`TryCurrentError`] are the
//!   engine's types. Their model (spawn-time placement, `block_on` on the caller's thread, shutdown)
//!   is described in the engine's `multi_thread::compat` module docs.
//! * [`Builder`] wraps the engine builder to add the knobs whose meaning lives outside the launcher
//!   (`start_paused`, the virtual clock of `test-util`).
//!
//! Differences from tokio:
//! * tasks are placed on a worker when they are spawned and never migrate (no work stealing);
//! * `enable_io`/`enable_time` are accepted and ignored: IO and timers are always on;
//! * `event_interval`, `global_queue_interval`, `max_io_events_per_tick` are accepted and ignored;
//! * `start_paused(true)` panics in `build` until the engine's virtual clock lands (E5).
//!
//! The thread parker (`blocking_recv`, …) and the per-thread random source (`select!`, `watch`) used
//! by the vendored code are internal modules here as well.

#[cfg(any(feature = "macros", feature = "sync", feature = "rt"))]
pub(crate) mod context;
pub(crate) mod park;

cfg_rt! {
    pub use monoio::multi_thread::compat::{
        EnterGuard, Handle, Runtime, RuntimeFlavor, TryCurrentError,
    };

    use std::fmt;
    use std::io;
    use std::time::Duration;

    use monoio::multi_thread::compat::Builder as Engine;

    mod local_runtime;
    pub use local_runtime::{LocalEnterGuard, LocalOptions, LocalRuntime};

    /// Builds a [`Runtime`] with custom settings (tokio's `runtime::Builder`).
    ///
    /// ```
    /// let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    /// rt.block_on(async { tokio::spawn(async { 1 }).await.unwrap() });
    /// ```
    pub struct Builder {
        inner: Engine,
        multi_thread: bool,
        #[cfg(feature = "test-util")]
        start_paused: bool,
    }

    impl fmt::Debug for Builder {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            let mut d = f.debug_struct("Builder");
            d.field("inner", &self.inner);
            #[cfg(feature = "test-util")]
            d.field("start_paused", &self.start_paused);
            d.finish()
        }
    }

    impl Builder {
        fn from_engine(inner: Engine, multi_thread: bool) -> Builder {
            Builder {
                inner,
                multi_thread,
                #[cfg(feature = "test-util")]
                start_paused: false,
            }
        }

        /// A runtime that runs its tasks on the thread inside `block_on`.
        pub fn new_current_thread() -> Builder {
            Builder::from_engine(Engine::new_current_thread(), false)
        }

        cfg_rt_multi_thread! {
            /// A per-core runtime: `worker_threads` workers, one ring and thread each; spawned tasks
            /// are placed on a worker and stay there.
            pub fn new_multi_thread() -> Builder {
                Builder::from_engine(Engine::new_multi_thread(), true)
            }
        }

        /// Accepted; IO and timers are always on.
        pub fn enable_all(&mut self) -> &mut Self {
            self.inner.enable_all();
            self
        }

        /// Accepted; IO is always on.
        pub fn enable_io(&mut self) -> &mut Self {
            self.inner.enable_io();
            self
        }

        /// Accepted; timers are always on.
        pub fn enable_time(&mut self) -> &mut Self {
            self.inner.enable_time();
            self
        }

        /// Number of workers of a multi-thread runtime (ignored for current-thread). Default: the
        /// CPUs this process may run on.
        ///
        /// # Panics
        /// If `val` is 0.
        #[track_caller]
        pub fn worker_threads(&mut self, val: usize) -> &mut Self {
            self.inner.worker_threads(val);
            self
        }

        /// Most threads of the blocking pool (default 512).
        ///
        /// # Panics
        /// If `val` is 0.
        #[track_caller]
        pub fn max_blocking_threads(&mut self, val: usize) -> &mut Self {
            self.inner.max_blocking_threads(val);
            self
        }

        /// Name of the runtime, returned by [`Handle::name`].
        ///
        /// # Panics
        /// If `val` is empty or only whitespace.
        #[track_caller]
        pub fn name(&mut self, val: impl Into<String>) -> &mut Self {
            self.inner.name(val);
            self
        }

        /// Name of the worker and blocking threads (default `tokio-runtime-worker`).
        pub fn thread_name(&mut self, val: impl Into<String>) -> &mut Self {
            self.inner.thread_name(val);
            self
        }

        /// Names the worker and blocking threads with `f()`.
        pub fn thread_name_fn<F>(&mut self, f: F) -> &mut Self
        where
            F: Fn() -> String + Send + Sync + 'static,
        {
            self.inner.thread_name_fn(f);
            self
        }

        /// Stack size of the worker and blocking threads.
        pub fn thread_stack_size(&mut self, val: usize) -> &mut Self {
            self.inner.thread_stack_size(val);
            self
        }

        /// Runs `f` on every worker and blocking thread when it starts.
        pub fn on_thread_start<F>(&mut self, f: F) -> &mut Self
        where
            F: Fn() + Send + Sync + 'static,
        {
            self.inner.on_thread_start(f);
            self
        }

        /// Runs `f` on every worker and blocking thread before it stops.
        pub fn on_thread_stop<F>(&mut self, f: F) -> &mut Self
        where
            F: Fn() + Send + Sync + 'static,
        {
            self.inner.on_thread_stop(f);
            self
        }

        /// Runs `f` before a ring of the runtime parks.
        pub fn on_thread_park<F>(&mut self, f: F) -> &mut Self
        where
            F: Fn() + Send + Sync + 'static,
        {
            self.inner.on_thread_park(f);
            self
        }

        /// Runs `f` after a ring of the runtime unparks.
        pub fn on_thread_unpark<F>(&mut self, f: F) -> &mut Self
        where
            F: Fn() + Send + Sync + 'static,
        {
            self.inner.on_thread_unpark(f);
            self
        }

        /// How long an idle blocking thread lives (default 10 s).
        pub fn thread_keep_alive(&mut self, duration: Duration) -> &mut Self {
            self.inner.thread_keep_alive(duration);
            self
        }

        /// Accepted and ignored (a worker takes a bounded batch of spawns before its other tasks).
        pub fn event_interval(&mut self, val: u32) -> &mut Self {
            self.inner.event_interval(val);
            self
        }

        /// Accepted and ignored: there is no global queue.
        pub fn global_queue_interval(&mut self, val: u32) -> &mut Self {
            self.inner.global_queue_interval(val);
            self
        }

        /// Accepted and ignored: a ring reaps all its completions per park.
        pub fn max_io_events_per_tick(&mut self, capacity: usize) -> &mut Self {
            self.inner.max_io_events_per_tick(capacity);
            self
        }

        cfg_test_util! {
            /// Start the runtime's clock paused (current-thread only, as tokio).
            ///
            /// gk: the engine's virtual clock (E5) has not landed yet, so `build` panics when this is
            /// `true`; `false` is accepted.
            pub fn start_paused(&mut self, start_paused: bool) -> &mut Self {
                self.start_paused = start_paused;
                self
            }
        }

        /// Creates a [`LocalRuntime`] (current-thread builders only).
        ///
        /// # Panics
        /// On a multi-thread builder, as tokio.
        pub fn build_local(&mut self, options: LocalOptions) -> io::Result<LocalRuntime> {
            let _ = options;
            if self.multi_thread {
                panic!("multi_thread is not supported for LocalRuntime");
            }
            let rt = self.build()?;
            Ok(LocalRuntime::from_runtime(rt))
        }

        /// Creates the runtime (the multi-thread flavor starts its workers here).
        pub fn build(&mut self) -> io::Result<Runtime> {
            #[cfg(feature = "test-util")]
            if self.start_paused {
                panic!(
                    "tokio shim: `start_paused(true)` needs the engine's virtual clock (E5, task \
                     E-TIME), which has not landed yet"
                );
            }
            self.inner.build()
        }
    }
}
