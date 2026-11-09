// gk: tokio's `util::trace` holds `SpawnMeta` and the `tracing` instrumentation (`async_op`, `task`,
// `Instrumented`), all of which need the tokio scheduler (`runtime::task`) or `tokio_unstable` +
// `tracing`. The shim has neither, so only the module path the vendored `sync` code imports stays.

cfg_time! {
    #[track_caller]
    pub(crate) fn caller_location() -> Option<&'static std::panic::Location<'static>> {
        #[cfg(all(tokio_unstable, feature = "tracing"))]
        return Some(std::panic::Location::caller());
        #[cfg(not(all(tokio_unstable, feature = "tracing")))]
        None
    }
}
