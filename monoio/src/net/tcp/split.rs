use std::{io, net::SocketAddr};

use super::TcpStream;
use crate::{
    buf::{IoBuf, IoBufMut, IoVecBuf, IoVecBufMut},
    io::{
        as_fd::{AsReadFd, AsWriteFd, SharedFdWrapper},
        futures::{ReadvFuture, RecvFuture, SendFuture, SendVectoredFuture, WritevFuture},
        OwnedReadHalf, OwnedWriteHalf,
    },
    net::MsgFlags,
    BufResult,
};

/// OwnedReadHalf.
pub type TcpOwnedReadHalf = OwnedReadHalf<TcpStream>;
/// OwnedWriteHalf
pub type TcpOwnedWriteHalf = OwnedWriteHalf<TcpStream>;

impl TcpOwnedReadHalf {
    /// Returns the remote address that this stream is connected to.
    #[inline]
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        unsafe { &*self.0.get() }.peer_addr()
    }

    /// Returns the local address that this stream is bound to.
    #[inline]
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        unsafe { &*self.0.get() }.local_addr()
    }

    /// See [`TcpStream::recv_with_flags`].
    pub async fn recv_with_flags<T: IoBufMut>(
        &mut self,
        buf: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        // Safety: halves of one stream share a thread; the op only clones the fd.
        let stream = unsafe { &*self.0.get() };
        stream.recv_with_flags(buf, flags).await
    }

    /// See [`TcpStream::recv_poll_first`].
    pub async fn recv_poll_first<T: IoBufMut>(
        &mut self,
        buf: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        let stream = unsafe { &*self.0.get() };
        stream.recv_poll_first(buf, flags).await
    }

    /// See [`TcpStream::recv_op`]. The future does not borrow the half.
    #[inline]
    pub fn recv_op<T: IoBufMut>(&self, buf: T) -> RecvFuture<T> {
        // Safety: halves of one stream share a thread; the op only clones the fd.
        unsafe { &*self.0.get() }.recv_op(buf)
    }

    /// See [`TcpStream::recv_with_flags_op`].
    #[inline]
    pub fn recv_with_flags_op<T: IoBufMut>(&self, buf: T, flags: MsgFlags) -> RecvFuture<T> {
        unsafe { &*self.0.get() }.recv_with_flags_op(buf, flags)
    }

    /// See [`TcpStream::recv_poll_first_op`].
    #[inline]
    pub fn recv_poll_first_op<T: IoBufMut>(&self, buf: T, flags: MsgFlags) -> RecvFuture<T> {
        unsafe { &*self.0.get() }.recv_poll_first_op(buf, flags)
    }

    /// See [`TcpStream::readv_op`].
    #[inline]
    pub fn readv_op<T: IoVecBufMut>(&self, buf_vec: T) -> ReadvFuture<T> {
        unsafe { &*self.0.get() }.readv_op(buf_vec)
    }

    /// See [`TcpStream::try_recv`]: one non-blocking `recv(2)`; `WouldBlock` also while a ring
    /// receive of the stream is in flight.
    #[inline]
    pub fn try_recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        // Safety: halves of one stream share a thread; the call only reads the fd handle.
        unsafe { &*self.0.get() }.try_recv(buf)
    }

    /// See [`TcpStream::poll_read_ready`]. Shares the stream's readiness.
    #[inline]
    pub fn poll_read_ready(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<crate::io::Ready>> {
        // Safety: halves of one stream share a thread; the call only reads the fd handle.
        unsafe { &*self.0.get() }.poll_read_ready(cx)
    }

    /// See [`TcpStream::clear_readiness`].
    #[inline]
    pub fn clear_readiness(&self, ready: crate::io::Ready) {
        unsafe { &*self.0.get() }.clear_readiness(ready)
    }

    /// See [`TcpStream::ready`]. Shares the stream's readiness; every waiter is woken.
    #[inline]
    pub async fn ready(&self, interest: crate::io::Interest) -> io::Result<crate::io::Ready> {
        // SAFETY: the `Rc` keeps the stream alive while this half exists, and `Rc` makes both
        // halves `!Send`, so they live on one thread. This `&Stream` is held across the await
        // and may overlap a `&mut Stream` that the other half forms in its `AsyncReadRent` /
        // `AsyncWriteRent` impls (io/util/split.rs). Neither side writes a field through its
        // reference (the IO paths only read `fd`), so nothing observes a mutation, but the
        // overlap is still a Stacked Borrows violation inherited from upstream (issue #114).
        unsafe { &*self.0.get() }.ready(interest).await
    }

    /// See [`TcpStream::readable`].
    #[inline]
    pub async fn readable(&self) -> io::Result<()> {
        // SAFETY: as in `ready` above.
        unsafe { &*self.0.get() }.readable().await
    }

    /// See [`TcpStream::try_io`].
    #[inline]
    pub fn try_io<R>(
        &self,
        interest: crate::io::Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        // SAFETY: as in `ready` above.
        unsafe { &*self.0.get() }.try_io(interest, f)
    }

    /// See [`TcpStream::try_recv_uninit`].
    #[inline]
    pub fn try_recv_uninit(&self, buf: &mut [std::mem::MaybeUninit<u8>]) -> io::Result<usize> {
        unsafe { &*self.0.get() }.try_recv_uninit(buf)
    }
}

impl AsReadFd for TcpOwnedReadHalf {
    #[inline]
    fn as_reader_fd(&mut self) -> &SharedFdWrapper {
        // SAFETY: the `Rc` keeps the stream alive as long as `self`; this only reads `fd`
        // through a shared reference, so it forms no `&mut Stream`.
        SharedFdWrapper::new(&unsafe { &*self.0.get() }.fd)
    }
}

impl TcpOwnedWriteHalf {
    /// Returns the remote address that this stream is connected to.
    #[inline]
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        unsafe { &*self.0.get() }.peer_addr()
    }

    /// Returns the local address that this stream is bound to.
    #[inline]
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        unsafe { &*self.0.get() }.local_addr()
    }

    /// See [`TcpStream::send_with_flags`].
    pub async fn send_with_flags<T: IoBuf>(
        &mut self,
        buf: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        // Safety: halves of one stream share a thread; the op only clones the fd.
        let stream = unsafe { &*self.0.get() };
        stream.send_with_flags(buf, flags).await
    }

    /// See [`TcpStream::send_vectored`].
    pub async fn send_vectored<T: IoVecBuf>(&mut self, buf_vec: T) -> BufResult<usize, T> {
        let stream = unsafe { &*self.0.get() };
        stream.send_vectored(buf_vec).await
    }

    /// See [`TcpStream::send_vectored_with_flags`].
    pub async fn send_vectored_with_flags<T: IoVecBuf>(
        &mut self,
        buf_vec: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        let stream = unsafe { &*self.0.get() };
        stream.send_vectored_with_flags(buf_vec, flags).await
    }

    /// See [`TcpStream::send_op`]. The future does not borrow the half.
    #[inline]
    pub fn send_op<T: IoBuf>(&self, buf: T) -> SendFuture<T> {
        // Safety: halves of one stream share a thread; the op only clones the fd.
        unsafe { &*self.0.get() }.send_op(buf)
    }

    /// See [`TcpStream::send_with_flags_op`].
    #[inline]
    pub fn send_with_flags_op<T: IoBuf>(&self, buf: T, flags: MsgFlags) -> SendFuture<T> {
        unsafe { &*self.0.get() }.send_with_flags_op(buf, flags)
    }

    /// See [`TcpStream::writev_op`].
    #[inline]
    pub fn writev_op<T: IoVecBuf>(&self, buf_vec: T) -> WritevFuture<T> {
        unsafe { &*self.0.get() }.writev_op(buf_vec)
    }

    /// See [`TcpStream::send_vectored_op`]. The future does not borrow the half.
    #[inline]
    pub fn send_vectored_op<T: IoVecBuf>(&self, bufs: T) -> SendVectoredFuture<T> {
        unsafe { &*self.0.get() }.send_vectored_op(bufs)
    }

    /// See [`TcpStream::send_vectored_with_flags_op`].
    #[inline]
    pub fn send_vectored_with_flags_op<T: IoVecBuf>(
        &self,
        bufs: T,
        flags: MsgFlags,
    ) -> SendVectoredFuture<T> {
        unsafe { &*self.0.get() }.send_vectored_with_flags_op(bufs, flags)
    }

    /// See [`TcpStream::try_send`]: one non-blocking `send(2)`; `WouldBlock` also while a ring
    /// send of the stream is in flight.
    #[inline]
    pub fn try_send(&self, buf: &[u8]) -> io::Result<usize> {
        // Safety: halves of one stream share a thread; the call only reads the fd handle.
        unsafe { &*self.0.get() }.try_send(buf)
    }

    /// See [`TcpStream::poll_write_ready`]. Shares the stream's readiness.
    #[inline]
    pub fn poll_write_ready(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<crate::io::Ready>> {
        // Safety: halves of one stream share a thread; the call only reads the fd handle.
        unsafe { &*self.0.get() }.poll_write_ready(cx)
    }

    /// See [`TcpStream::clear_readiness`].
    #[inline]
    pub fn clear_readiness(&self, ready: crate::io::Ready) {
        unsafe { &*self.0.get() }.clear_readiness(ready)
    }

    /// See [`TcpStream::ready`]. Shares the stream's readiness; every waiter is woken.
    #[inline]
    pub async fn ready(&self, interest: crate::io::Interest) -> io::Result<crate::io::Ready> {
        // SAFETY: the `Rc` keeps the stream alive while this half exists, and `Rc` makes both
        // halves `!Send`, so they live on one thread. This `&Stream` is held across the await
        // and may overlap a `&mut Stream` that the other half forms in its `AsyncReadRent` /
        // `AsyncWriteRent` impls (io/util/split.rs). Neither side writes a field through its
        // reference (the IO paths only read `fd`), so nothing observes a mutation, but the
        // overlap is still a Stacked Borrows violation inherited from upstream (issue #114).
        unsafe { &*self.0.get() }.ready(interest).await
    }

    /// See [`TcpStream::writable`].
    #[inline]
    pub async fn writable(&self) -> io::Result<()> {
        // SAFETY: as in `ready` above.
        unsafe { &*self.0.get() }.writable().await
    }

    /// See [`TcpStream::try_io`].
    #[inline]
    pub fn try_io<R>(
        &self,
        interest: crate::io::Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        // SAFETY: as in `ready` above.
        unsafe { &*self.0.get() }.try_io(interest, f)
    }

    /// See [`TcpStream::try_send_vectored`].
    #[inline]
    pub fn try_send_vectored(&self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        unsafe { &*self.0.get() }.try_send_vectored(bufs)
    }

    /// See [`TcpStream::send_eager`]. The future does not borrow the half.
    #[inline]
    pub fn send_eager<T: IoBuf>(&self, buf: T) -> SendFuture<T> {
        unsafe { &*self.0.get() }.send_eager(buf)
    }

    /// See [`TcpStream::send_eager_with_flags`].
    #[inline]
    pub fn send_eager_with_flags<T: IoBuf>(&self, buf: T, flags: MsgFlags) -> SendFuture<T> {
        unsafe { &*self.0.get() }.send_eager_with_flags(buf, flags)
    }

    /// See [`TcpStream::set_eager_send`]. The switch belongs to the socket: `write` and
    /// `write_all` of this half follow it.
    #[inline]
    pub fn set_eager_send(&self, on: bool) {
        unsafe { &*self.0.get() }.set_eager_send(on)
    }

    /// See [`TcpStream::eager_send`].
    #[inline]
    pub fn eager_send(&self) -> bool {
        unsafe { &*self.0.get() }.eager_send()
    }
}

impl AsWriteFd for TcpOwnedWriteHalf {
    #[inline]
    fn as_writer_fd(&mut self) -> &SharedFdWrapper {
        // SAFETY: the `Rc` keeps the stream alive as long as `self`; this only reads `fd`
        // through a shared reference, so it forms no `&mut Stream`.
        SharedFdWrapper::new(&unsafe { &*self.0.get() }.fd)
    }
}
