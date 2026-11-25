//! Send a file range to a socket with no copy of the payload (static-file tier T2): page cache →
//! pipe → socket over `IORING_OP_SPLICE`, the engine's `monoio::net::splice_send` for
//! [`tokio::fs::File`](crate::fs::File), [`tokio::net::TcpStream`](crate::net::TcpStream) and,
//! with feature `gk-ktls`, [`KtlsStream`](crate::gk::ktls::KtlsStream) (the kernel encrypts from
//! the page cache).
//!
//! - [`splice_file_to`]: `async`, `Send` when the stream is.
//! - [`splice_file`]: the same as a pollable [`SpliceFileTo`], for callers that only have `poll_*`
//!   hooks (an HTTP/1 external-body write): call [`SpliceFileTo::poll_send`] with the stream until
//!   it is `Ready`.
//!
//! Each thread keeps a bounded [`PipePool`]; a pipe goes back only drained to empty, and a failed
//! or dropped transfer closes its pipe (its content is unknown). The file and socket stay open
//! for a splice still in flight after a drop. A file that ends before `offset + len` fails the
//! transfer with `UnexpectedEof` instead of hanging. See the engine module for the details.
//!
//! The stream must have no write pending: finish (flush) earlier writes first; the spliced bytes
//! follow what the socket already holds. After an error or a dropped transfer the stream's output
//! is cut at an unknown point: close the connection.

use std::future::Future;
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::task::{ready, Context, Poll};

pub use monoio::net::splice_send::{
    probe_writable, PipePool, SpliceFd, SpliceFileTo, SpliceSink, PIPE_SIZE, POOL_MAX_IDLE,
    POOL_MAX_IDLE_TOTAL,
};

use crate::fs::File;
use crate::io::Interest;
use crate::net::TcpStream;

/// Send `len` bytes of `file` from `offset` into `stream` with no copy of the payload.
///
/// `len == 0` sends nothing. Errors: `UnexpectedEof` if the file ends first (truncated),
/// `InvalidInput` if `offset + len` exceeds `i64::MAX`, otherwise the socket's error (e.g.
/// `BrokenPipe` once the peer closed). Dropping the future stops the transfer at an unknown point.
pub fn splice_file_to<'a, S>(
    file: &File,
    offset: u64,
    len: u64,
    stream: &'a mut S,
) -> impl Future<Output = io::Result<()>> + Send + 'a
where
    S: SpliceSink + Send + ?Sized,
{
    let mut t = splice_file(file, offset, len);
    std::future::poll_fn(move |cx| t.poll_send(cx, stream))
}

/// [`splice_file_to`] as a state machine: nothing is submitted before the first
/// [`poll_send`](SpliceFileTo::poll_send). It holds its own handle to the file.
pub fn splice_file(file: &File, offset: u64, len: u64) -> SpliceFileTo {
    SpliceFileTo::new(&file.inner, offset, len)
}

/// The shim's `TcpStream`: the splice writes into a duplicate of its fd (made once per transfer),
/// so a splice still in flight never outlives its socket; readiness is the stream's own.
impl SpliceSink for TcpStream {
    fn splice_target(&mut self) -> io::Result<SpliceFd> {
        Ok(SpliceFd::from_owned(self.as_fd().try_clone_to_owned()?))
    }

    fn poll_splice_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Wait for a zero-copy send (`gk::zc`) still in flight, so that no splice runs next to
        // it. Its bytes are then in the socket; a short one leaves the rest to the caller's
        // retry, which must come before the transfer (finish earlier writes first).
        ready!(self.zc.poll_settled(cx));
        self.poll_write_ready(cx)
    }

    fn splice_would_block(&mut self) {
        let fd = self.as_raw_fd();
        let _ = self.try_io(Interest::WRITABLE, || {
            // SAFETY: `fd` is this stream's socket, open while `self` lives; the borrow ends with
            // the call.
            probe_writable(unsafe { BorrowedFd::borrow_raw(fd) })
        });
    }
}
