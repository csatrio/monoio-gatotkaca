use std::future::Future;

// gk: tokio checks `runtime::context::try_enter_blocking_region`; the engine knows whether this thread is
// driving a runtime (a worker, or inside any `block_on`), so ask it. Always on: the shim enables
// monoio's `sync` feature unconditionally.
#[track_caller]
pub(crate) fn block_on<F: Future>(f: F) -> F::Output {
    if monoio::multi_thread::compat::is_driving_runtime() {
        panic!(
            "Cannot block the current thread from within a runtime. This happens because a \
             function attempted to block the current thread while the thread is being used to \
             drive asynchronous tasks."
        );
    }
    let mut park = crate::runtime::park::CachedParkThread::new();
    park.block_on(f).unwrap()
}
