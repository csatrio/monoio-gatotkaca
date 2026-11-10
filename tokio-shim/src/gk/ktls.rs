//! Kernel TLS for server connections (feature `gk-ktls`): the engine's `monoio::net::ktls` with
//! tokio's `AsyncRead`/`AsyncWrite` on [`KtlsStream`] and a converter from [`crate::net::TcpStream`].
//!
//! [`into_ktls`] runs the rustls server handshake in userspace and hands the record layer to the
//! kernel; reads and writes are then plain `recvmsg`/`sendmsg` on the socket (no userspace copy of
//! the payload). When kTLS can't start, the untouched tokio stream comes back so the caller can run
//! userspace TLS (tokio-rustls) on it instead.

use std::{
    io,
    os::fd::FromRawFd,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

pub use monoio::net::ktls::{
    probe, CipherSupport, Direction, HandshakeInfo, KtlsCipher, KtlsError, KtlsStream, KtlsSupport,
    KtlsVersion, RecordType,
};
use monoio::tls::rustls::rustls::ServerConfig;

use crate::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Run a TLS server handshake on `stream` with `cfg`, then move the session into the kernel.
///
/// `cfg` must qualify for kTLS (see `monoio::net::TcpStream::into_ktls`):
/// `enable_secret_extraction = true`, no early data, only kernel-runnable AEAD suites and
/// `require_ems = true` when TLS 1.2 is offered.
///
/// On error, the second field is the socket when it is still untouched (kTLS unavailable, `cfg`
/// refused, `TCP_ULP` refused): nothing was read or written on it, so userspace TLS can take over.
/// It is `None` once the handshake started (the socket is closed then).
///
/// The socket moves between the two wrappers by fd, with no copy of state: the shim stream holds
/// no buffered bytes (reads and writes are direct syscalls), `into_std` cancels its readiness
/// polls (the cancel names the poll op, not the fd, so the fd stays valid and may be watched again
/// at once), and the monoio stream starts with fresh readiness. The way back is the same: the
/// engine releases its polls in `try_into_raw_fd` and the shim registers anew in `from_std`. The
/// socket stays non-blocking throughout, as both sides expect.
// The error hands the stream back by value (as tokio's `ReuniteError` does); it is the cold path.
#[allow(clippy::result_large_err)]
pub async fn into_ktls(
    stream: crate::net::TcpStream,
    cfg: Arc<ServerConfig>,
) -> Result<KtlsStream, (io::Error, Option<crate::net::TcpStream>)> {
    let std = stream.into_std().map_err(|e| (e, None))?;
    let stream = monoio::net::TcpStream::from_std(std).map_err(|e| (e, None))?;
    match stream.into_ktls(cfg).await {
        Ok(stream) => Ok(stream),
        Err(e) => {
            let (error, stream) = e.into_parts();
            Err((error, stream.and_then(back_to_tokio)))
        }
    }
}

/// The untouched engine stream as a shim stream again; `None` (the socket is closed) if the engine
/// still holds the fd elsewhere, which an untouched stream never does.
fn back_to_tokio(stream: monoio::net::TcpStream) -> Option<crate::net::TcpStream> {
    let fd = stream.try_into_raw_fd().ok()?;
    // SAFETY: `try_into_raw_fd` gave us sole ownership of this open socket fd (the engine released
    // its polls and will never close or use it again), so the std stream may own and close it.
    let std = unsafe { std::net::TcpStream::from_raw_fd(fd) };
    crate::net::TcpStream::from_std(std).ok()
}

impl AsyncRead for KtlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // SAFETY: `KtlsStream::poll_read` only writes into the slice (the kernel's `recvmsg` and
        // copies of decrypted bytes) and never de-initializes bytes that are already initialized.
        let unfilled = unsafe { buf.unfilled_mut() };
        let n = std::task::ready!(self.get_mut().poll_read(cx, unfilled))?;
        // SAFETY: `KtlsStream::poll_read` returned `Ok(n)`, which means the first `n` bytes of the
        // unfilled part were written with data (and `n <= unfilled.len()`).
        unsafe { buf.assume_init(n) };
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for KtlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_shutdown(cx)
    }
}
