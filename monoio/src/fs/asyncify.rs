//! Runs a blocking filesystem call that has no io_uring opcode (`ftruncate`, `getdents`,
//! `realpath`, ...).
//!
//! With the `sync` feature the call goes to the runtime's blocking pool
//! ([`spawn_blocking`](crate::spawn_blocking); a runtime without a pool runs it on the current
//! thread, as its blocking strategy says). Without `sync` there is no pool, and the call runs
//! on the current thread: it blocks the ring while it runs.

use std::io;

#[cfg(feature = "sync")]
pub(crate) async fn asyncify<F, T>(f: F) -> io::Result<T>
where
    F: FnOnce() -> io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    match crate::spawn_blocking(f).await {
        Ok(res) => res,
        Err(crate::blocking::JoinError::Panic(payload)) => std::panic::resume_unwind(payload),
        Err(_) => Err(io::Error::other("background task failed")),
    }
}

#[cfg(not(feature = "sync"))]
pub(crate) async fn asyncify<F, T>(f: F) -> io::Result<T>
where
    F: FnOnce() -> io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    f()
}
