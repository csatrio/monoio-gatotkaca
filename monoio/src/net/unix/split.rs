use std::io;

use super::{SocketAddr, UnixStream};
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
pub type UnixOwnedReadHalf = OwnedReadHalf<UnixStream>;

/// OwnedWriteHalf.
pub type UnixOwnedWriteHalf = OwnedWriteHalf<UnixStream>;

impl UnixOwnedReadHalf {
    /// Returns the remote address that this stream is connected to.
    #[inline]
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.0.peer_addr()
    }

    /// Returns the local address that this stream is bound to.
    #[inline]
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    /// See [`UnixStream::recv_with_flags`].
    pub async fn recv_with_flags<T: IoBufMut>(
        &mut self,
        buf: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        let stream = &*self.0;
        stream.recv_with_flags(buf, flags).await
    }

    /// See [`UnixStream::recv_poll_first`].
    pub async fn recv_poll_first<T: IoBufMut>(
        &mut self,
        buf: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        let stream = &*self.0;
        stream.recv_poll_first(buf, flags).await
    }

    /// See [`UnixStream::recv_op`]. The future does not borrow the half.
    #[inline]
    pub fn recv_op<T: IoBufMut>(&self, buf: T) -> RecvFuture<T> {
        self.0.recv_op(buf)
    }

    /// See [`UnixStream::recv_with_flags_op`].
    #[inline]
    pub fn recv_with_flags_op<T: IoBufMut>(&self, buf: T, flags: MsgFlags) -> RecvFuture<T> {
        self.0.recv_with_flags_op(buf, flags)
    }

    /// See [`UnixStream::recv_poll_first_op`].
    #[inline]
    pub fn recv_poll_first_op<T: IoBufMut>(&self, buf: T, flags: MsgFlags) -> RecvFuture<T> {
        self.0.recv_poll_first_op(buf, flags)
    }

    /// See [`UnixStream::readv_op`].
    #[inline]
    pub fn readv_op<T: IoVecBufMut>(&self, buf_vec: T) -> ReadvFuture<T> {
        self.0.readv_op(buf_vec)
    }

    /// See [`UnixStream::try_recv`]: one non-blocking `recv(2)`; `WouldBlock` also while a ring
    /// receive of the stream is in flight.
    #[inline]
    pub fn try_recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.try_recv(buf)
    }

    /// See [`UnixStream::poll_read_ready`]. Shares the stream's readiness.
    #[inline]
    pub fn poll_read_ready(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<crate::io::Ready>> {
        self.0.poll_read_ready(cx)
    }

    /// See [`UnixStream::clear_readiness`].
    #[inline]
    pub fn clear_readiness(&self, ready: crate::io::Ready) {
        self.0.clear_readiness(ready)
    }

    /// See [`UnixStream::ready`]. Shares the stream's readiness; every waiter is woken.
    #[inline]
    pub async fn ready(&self, interest: crate::io::Interest) -> io::Result<crate::io::Ready> {
        self.0.ready(interest).await
    }

    /// See [`UnixStream::readable`].
    #[inline]
    pub async fn readable(&self) -> io::Result<()> {
        self.0.readable().await
    }

    /// See [`UnixStream::try_io`].
    #[inline]
    pub fn try_io<R>(
        &self,
        interest: crate::io::Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        self.0.try_io(interest, f)
    }

    /// See [`UnixStream::try_recv_uninit`].
    #[inline]
    pub fn try_recv_uninit(&self, buf: &mut [std::mem::MaybeUninit<u8>]) -> io::Result<usize> {
        self.0.try_recv_uninit(buf)
    }
}

impl UnixOwnedWriteHalf {
    /// See [`UnixStream::send_with_flags`].
    pub async fn send_with_flags<T: IoBuf>(
        &mut self,
        buf: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        let stream = &*self.0;
        stream.send_with_flags(buf, flags).await
    }

    /// See [`UnixStream::send_vectored`].
    pub async fn send_vectored<T: IoVecBuf>(&mut self, buf_vec: T) -> BufResult<usize, T> {
        let stream = &*self.0;
        stream.send_vectored(buf_vec).await
    }

    /// See [`UnixStream::send_vectored_with_flags`].
    pub async fn send_vectored_with_flags<T: IoVecBuf>(
        &mut self,
        buf_vec: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        let stream = &*self.0;
        stream.send_vectored_with_flags(buf_vec, flags).await
    }

    /// See [`UnixStream::send_op`]. The future does not borrow the half.
    #[inline]
    pub fn send_op<T: IoBuf>(&self, buf: T) -> SendFuture<T> {
        self.0.send_op(buf)
    }

    /// See [`UnixStream::send_with_flags_op`].
    #[inline]
    pub fn send_with_flags_op<T: IoBuf>(&self, buf: T, flags: MsgFlags) -> SendFuture<T> {
        self.0.send_with_flags_op(buf, flags)
    }

    /// See [`UnixStream::writev_op`].
    #[inline]
    pub fn writev_op<T: IoVecBuf>(&self, buf_vec: T) -> WritevFuture<T> {
        self.0.writev_op(buf_vec)
    }

    /// See [`UnixStream::send_vectored_op`]. The future does not borrow the half.
    #[inline]
    pub fn send_vectored_op<T: IoVecBuf>(&self, bufs: T) -> SendVectoredFuture<T> {
        self.0.send_vectored_op(bufs)
    }

    /// See [`UnixStream::send_vectored_with_flags_op`].
    #[inline]
    pub fn send_vectored_with_flags_op<T: IoVecBuf>(
        &self,
        bufs: T,
        flags: MsgFlags,
    ) -> SendVectoredFuture<T> {
        self.0.send_vectored_with_flags_op(bufs, flags)
    }

    /// See [`UnixStream::try_send`]: one non-blocking `send(2)`; `WouldBlock` also while a
    /// ring send of the stream is in flight.
    #[inline]
    pub fn try_send(&self, buf: &[u8]) -> io::Result<usize> {
        self.0.try_send(buf)
    }

    /// See [`UnixStream::poll_write_ready`]. Shares the stream's readiness.
    #[inline]
    pub fn poll_write_ready(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<crate::io::Ready>> {
        self.0.poll_write_ready(cx)
    }

    /// See [`UnixStream::clear_readiness`].
    #[inline]
    pub fn clear_readiness(&self, ready: crate::io::Ready) {
        self.0.clear_readiness(ready)
    }

    /// See [`UnixStream::ready`]. Shares the stream's readiness; every waiter is woken.
    #[inline]
    pub async fn ready(&self, interest: crate::io::Interest) -> io::Result<crate::io::Ready> {
        self.0.ready(interest).await
    }

    /// See [`UnixStream::writable`].
    #[inline]
    pub async fn writable(&self) -> io::Result<()> {
        self.0.writable().await
    }

    /// See [`UnixStream::try_io`].
    #[inline]
    pub fn try_io<R>(
        &self,
        interest: crate::io::Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        self.0.try_io(interest, f)
    }

    /// See [`UnixStream::try_send_vectored`].
    #[inline]
    pub fn try_send_vectored(&self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.0.try_send_vectored(bufs)
    }

    /// See [`UnixStream::send_eager`]. The future does not borrow the half.
    #[inline]
    pub fn send_eager<T: IoBuf>(&self, buf: T) -> SendFuture<T> {
        self.0.send_eager(buf)
    }

    /// See [`UnixStream::send_eager_with_flags`].
    #[inline]
    pub fn send_eager_with_flags<T: IoBuf>(&self, buf: T, flags: MsgFlags) -> SendFuture<T> {
        self.0.send_eager_with_flags(buf, flags)
    }

    /// See [`UnixStream::set_eager_send`]. The switch belongs to the socket: `write` and
    /// `write_all` of this half follow it.
    #[inline]
    pub fn set_eager_send(&self, on: bool) {
        self.0.set_eager_send(on)
    }

    /// See [`UnixStream::eager_send`].
    #[inline]
    pub fn eager_send(&self) -> bool {
        self.0.eager_send()
    }
}

impl AsReadFd for UnixOwnedReadHalf {
    #[inline]
    fn as_reader_fd(&mut self) -> &SharedFdWrapper {
        SharedFdWrapper::new(&self.0.fd)
    }
}

impl AsWriteFd for UnixOwnedWriteHalf {
    #[inline]
    fn as_writer_fd(&mut self) -> &SharedFdWrapper {
        SharedFdWrapper::new(&self.0.fd)
    }
}
