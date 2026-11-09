//! TCP, UDP and Unix sockets. Filled in by SH-NET (readiness-mode `AsyncRead`/`AsyncWrite` over the
//! engine's sockets, `poll_write_vectored` = `writev`, `is_write_vectored() = true`).
