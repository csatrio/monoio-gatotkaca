use std::future::Future;

// gk: tokio first checks `runtime::context::try_enter_blocking_region` and panics when called from
// inside a runtime. That check arrives with the runtime shim (SH-RT); until then this always parks.
#[track_caller]
pub(crate) fn block_on<F: Future>(f: F) -> F::Output {
    let mut park = crate::runtime::park::CachedParkThread::new();
    park.block_on(f).unwrap()
}
