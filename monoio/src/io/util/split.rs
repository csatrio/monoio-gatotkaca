use std::{
    error::Error,
    fmt::{self, Debug},
    future::Future,
    mem::ManuallyDrop,
    ptr,
    rc::Rc,
};

use super::CancelHandle;
use crate::{
    buf::{IoBuf, IoBufMut, IoVecBuf, IoVecBufMut},
    io::{AsyncReadRent, AsyncWriteRent, CancelableAsyncReadRent, CancelableAsyncWriteRent},
    BufResult,
};

/// Owned Read Half Part
///
/// The halves share the stream behind an `Rc` and only ever take `&T`: they do IO through the
/// shared-reference methods of [`Split`], so no `&mut T` exists while both halves live. The `Rc`
/// is private to the crate: a half cannot be copied, so there is one read side and one write
/// side ([`AsRef`] gives `&T` for the stream's `&self` methods).
#[derive(Debug)]
pub struct OwnedReadHalf<T>(pub(crate) Rc<T>);
/// Owned Write Half Part (see [`OwnedReadHalf`]).
#[derive(Debug)]
#[repr(transparent)]
pub struct OwnedWriteHalf<T>(pub(crate) Rc<T>)
where
    T: Split;

/// A stream whose read side and write side can be driven at the same time, through shared
/// references, by [`OwnedReadHalf`] and [`OwnedWriteHalf`].
///
/// The read-side methods (`read_shared`, `readv_shared`, and the `cancelable_read*_shared` of
/// [`CancelableSplit`]) and the write-side methods (`write_shared`, `writev_shared`,
/// `flush_shared`, `shutdown_shared`, and the `cancelable_*_shared` writes) behave like the
/// methods of [`AsyncReadRent`] and [`AsyncWriteRent`] with the same name, but take `&self`.
///
/// # Safety
///
/// Implementors guarantee that one read-side future and one write-side future may be alive and
/// polled interleaved (on one thread, or on several if `Self: Sync`) without undefined
/// behavior: state that both sides touch must sit behind interior mutability, and no reference
/// to it that conflicts with the other side may be held across an `.await`. The safe `&self`
/// methods of `Self` (and its `Debug`) must stay sound while such futures are alive and
/// suspended: the halves hand out `&Self` ([`AsRef`]).
///
/// # Safety of the methods (callers)
///
/// While a future returned by a read-side method is alive, the caller starts no other read-side
/// method on the same value; the same holds for the write side. No `&mut Self` exists while any
/// such future is alive. The owned halves uphold this: there is exactly one of each (their `Rc`
/// is private to the crate and `into_split` makes two), their methods take `&mut self` and the
/// returned future borrows the half, and `&mut Self` comes back only from [`reunite`], which
/// consumes both halves.
///
/// [`reunite`]: OwnedReadHalf::reunite
pub unsafe trait Split {
    /// Read side: [`AsyncReadRent::read`] through `&self`.
    ///
    /// # Safety
    ///
    /// See the trait: at most one read-side future at a time, no `&mut Self` meanwhile.
    unsafe fn read_shared<T: IoBufMut>(&self, buf: T) -> impl Future<Output = BufResult<usize, T>>;

    /// Read side: [`AsyncReadRent::readv`] through `&self`.
    ///
    /// # Safety
    ///
    /// See the trait: at most one read-side future at a time, no `&mut Self` meanwhile.
    unsafe fn readv_shared<T: IoVecBufMut>(
        &self,
        buf: T,
    ) -> impl Future<Output = BufResult<usize, T>>;

    /// Write side: [`AsyncWriteRent::write`] through `&self`.
    ///
    /// # Safety
    ///
    /// See the trait: at most one write-side future at a time, no `&mut Self` meanwhile.
    unsafe fn write_shared<T: IoBuf>(&self, buf: T) -> impl Future<Output = BufResult<usize, T>>;

    /// Write side: [`AsyncWriteRent::writev`] through `&self`.
    ///
    /// # Safety
    ///
    /// See the trait: at most one write-side future at a time, no `&mut Self` meanwhile.
    unsafe fn writev_shared<T: IoVecBuf>(
        &self,
        buf_vec: T,
    ) -> impl Future<Output = BufResult<usize, T>>;

    /// Write side: [`AsyncWriteRent::flush`] through `&self`.
    ///
    /// # Safety
    ///
    /// See the trait: at most one write-side future at a time, no `&mut Self` meanwhile.
    unsafe fn flush_shared(&self) -> impl Future<Output = std::io::Result<()>>;

    /// Write side: [`AsyncWriteRent::shutdown`] through `&self`.
    ///
    /// # Safety
    ///
    /// See the trait: at most one write-side future at a time, no `&mut Self` meanwhile.
    unsafe fn shutdown_shared(&self) -> impl Future<Output = std::io::Result<()>>;
}

/// The cancelable methods of a [`Split`] stream, through shared references (see [`Split`]).
///
/// # Safety
///
/// As for [`Split`]: the `cancelable_read*_shared` methods are read side, the others write side.
pub unsafe trait CancelableSplit: Split {
    /// Read side: [`CancelableAsyncReadRent::cancelable_read`] through `&self`.
    ///
    /// # Safety
    ///
    /// See [`Split`].
    unsafe fn cancelable_read_shared<T: IoBufMut>(
        &self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>>;

    /// Read side: [`CancelableAsyncReadRent::cancelable_readv`] through `&self`.
    ///
    /// # Safety
    ///
    /// See [`Split`].
    unsafe fn cancelable_readv_shared<T: IoVecBufMut>(
        &self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>>;

    /// Write side: [`CancelableAsyncWriteRent::cancelable_write`] through `&self`.
    ///
    /// # Safety
    ///
    /// See [`Split`].
    unsafe fn cancelable_write_shared<T: IoBuf>(
        &self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>>;

    /// Write side: [`CancelableAsyncWriteRent::cancelable_writev`] through `&self`.
    ///
    /// # Safety
    ///
    /// See [`Split`].
    unsafe fn cancelable_writev_shared<T: IoVecBuf>(
        &self,
        buf_vec: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>>;

    /// Write side: [`CancelableAsyncWriteRent::cancelable_flush`] through `&self`.
    ///
    /// # Safety
    ///
    /// See [`Split`].
    unsafe fn cancelable_flush_shared(
        &self,
        c: CancelHandle,
    ) -> impl Future<Output = std::io::Result<()>>;

    /// Write side: [`CancelableAsyncWriteRent::cancelable_shutdown`] through `&self`.
    ///
    /// # Safety
    ///
    /// See [`Split`].
    unsafe fn cancelable_shutdown_shared(
        &self,
        c: CancelHandle,
    ) -> impl Future<Output = std::io::Result<()>>;
}

/// Inner split trait
pub trait Splitable {
    /// Owned Read Split
    type OwnedRead;
    /// Owned Write Split
    type OwnedWrite;

    /// Split into owned parts
    fn into_split(self) -> (Self::OwnedRead, Self::OwnedWrite);
}

impl<T> Splitable for T
where
    T: Split + AsyncWriteRent,
{
    type OwnedRead = OwnedReadHalf<T>;
    type OwnedWrite = OwnedWriteHalf<T>;

    #[inline]
    fn into_split(self) -> (Self::OwnedRead, Self::OwnedWrite) {
        let shared = Rc::new(self);
        (OwnedReadHalf(shared.clone()), OwnedWriteHalf(shared))
    }
}

impl<Inner: Split> AsyncReadRent for OwnedReadHalf<Inner> {
    #[inline]
    fn read<T: IoBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: this half is the stream's only read side (the `Rc` is crate-private and
        // `into_split` makes one read half); the future borrows `self` mutably, so no other
        // read-side future can start while it lives. Nothing forms `&mut Inner` while the `Rc`
        // is shared: `reunite` takes both halves by value.
        unsafe { self.0.read_shared(buf) }
    }

    #[inline]
    fn readv<T: IoVecBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: as in `read`.
        unsafe { self.0.readv_shared(buf) }
    }
}

impl<Inner: CancelableSplit> CancelableAsyncReadRent for OwnedReadHalf<Inner> {
    #[inline]
    fn cancelable_read<T: IoBufMut>(
        &mut self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: as in `read`.
        unsafe { self.0.cancelable_read_shared(buf, c) }
    }

    #[inline]
    fn cancelable_readv<T: IoVecBufMut>(
        &mut self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: as in `read`.
        unsafe { self.0.cancelable_readv_shared(buf, c) }
    }
}

impl<Inner: Split> AsyncWriteRent for OwnedWriteHalf<Inner> {
    #[inline]
    fn write<T: IoBuf>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: this half is the stream's only write side (the `Rc` is crate-private and
        // `into_split` makes one write half); the future borrows `self` mutably, so no other
        // write-side future can start while it lives. Nothing forms `&mut Inner` while the `Rc`
        // is shared: `reunite` takes both halves by value.
        unsafe { self.0.write_shared(buf) }
    }

    #[inline]
    fn writev<T: IoVecBuf>(&mut self, buf_vec: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: as in `write`.
        unsafe { self.0.writev_shared(buf_vec) }
    }

    #[inline]
    fn flush(&mut self) -> impl Future<Output = std::io::Result<()>> {
        // SAFETY: as in `write`.
        unsafe { self.0.flush_shared() }
    }

    #[inline]
    fn shutdown(&mut self) -> impl Future<Output = std::io::Result<()>> {
        // SAFETY: as in `write`.
        unsafe { self.0.shutdown_shared() }
    }
}

impl<Inner: CancelableSplit> CancelableAsyncWriteRent for OwnedWriteHalf<Inner> {
    #[inline]
    fn cancelable_write<T: IoBuf>(
        &mut self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: as in `write`.
        unsafe { self.0.cancelable_write_shared(buf, c) }
    }

    #[inline]
    fn cancelable_writev<T: IoVecBuf>(
        &mut self,
        buf_vec: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: as in `write`.
        unsafe { self.0.cancelable_writev_shared(buf_vec, c) }
    }

    #[inline]
    fn cancelable_flush(&mut self, c: CancelHandle) -> impl Future<Output = std::io::Result<()>> {
        // SAFETY: as in `write`.
        unsafe { self.0.cancelable_flush_shared(c) }
    }

    #[inline]
    fn cancelable_shutdown(
        &mut self,
        c: CancelHandle,
    ) -> impl Future<Output = std::io::Result<()>> {
        // SAFETY: as in `write`.
        unsafe { self.0.cancelable_shutdown_shared(c) }
    }
}

impl<T> AsRef<T> for OwnedReadHalf<T> {
    /// The stream, shared with the write half: only its `&self` methods are reachable, which
    /// `Split` implementors keep sound while the halves do IO.
    #[inline]
    fn as_ref(&self) -> &T {
        &self.0
    }
}

impl<T: Split> AsRef<T> for OwnedWriteHalf<T> {
    /// The stream, shared with the read half (see [`OwnedReadHalf::as_ref`]).
    #[inline]
    fn as_ref(&self) -> &T {
        &self.0
    }
}

impl<T> OwnedReadHalf<T>
where
    T: Split,
{
    /// reunite write half
    #[inline]
    pub fn reunite(self, other: OwnedWriteHalf<T>) -> Result<T, ReuniteError<T>> {
        reunite(self, other)
    }
}

impl<T> OwnedWriteHalf<T>
where
    T: Split,
{
    /// reunite read half
    #[inline]
    pub fn reunite(self, other: OwnedReadHalf<T>) -> Result<T, ReuniteError<T>> {
        reunite(other, self)
    }
}

impl<T> Drop for OwnedWriteHalf<T>
where
    T: Split,
{
    #[inline]
    fn drop(&mut self) {
        // Notes:: shutdown is an async function but rust currently does not support async drop
        // this drop will only execute sync part of `shutdown` function.
        #[allow(unused_must_use)]
        {
            // SAFETY: no other write-side future is alive (each borrows this half, which is being
            // dropped) and this one is dropped at once; only `&T` is formed, so the read half may
            // be in the middle of a read.
            unsafe { self.0.shutdown_shared() };
        }
    }
}

pub(crate) fn reunite<T: Split>(
    read: OwnedReadHalf<T>,
    write: OwnedWriteHalf<T>,
) -> Result<T, ReuniteError<T>> {
    if Rc::ptr_eq(&read.0, &write.0) {
        // Skip the write half's `Drop` (it would shut the stream down): take its `Rc` out.
        let write = ManuallyDrop::new(write);
        // SAFETY: `write` is never used or dropped again, so the `Rc` is moved out exactly once.
        drop(unsafe { ptr::read(&write.0) });
        // This cannot fail: the api does not allow creating more than two `Rc`s, and we just
        // dropped the other half's.
        Ok(Rc::try_unwrap(read.0)
            .ok()
            .expect("try_unwrap failed in reunite"))
    } else {
        Err(ReuniteError(read, write))
    }
}

/// Error indicating that two halves were not from the same socket, and thus
/// could not be reunited.
#[derive(Debug)]
pub struct ReuniteError<T: Split>(pub OwnedReadHalf<T>, pub OwnedWriteHalf<T>);

impl<T> fmt::Display for ReuniteError<T>
where
    T: Split,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tried to reunite halves")
    }
}

impl<T> Error for ReuniteError<T> where T: Split + Debug {}

/// Run under miri (`scripts/check/loom-miri.sh`): the halves of one stream drive a read and a
/// write at the same time, each future holding its borrow of the stream across `.await`s.
/// Before issue #114 was fixed, both halves formed `&mut` to the stream and miri reported a
/// Stacked Borrows violation here.
#[cfg(test)]
mod tests {
    use std::{
        cell::{Cell, UnsafeCell},
        future::Future,
        task::{Context, Poll, Waker},
    };

    use super::*;
    use crate::io::{CancelableAsyncReadRent, CancelableAsyncWriteRent, Canceller};

    /// Pending at its first poll, ready at the second.
    struct YieldOnce(bool);

    impl Future for YieldOnce {
        type Output = ();

        fn poll(mut self: std::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            if self.0 {
                Poll::Ready(())
            } else {
                self.0 = true;
                Poll::Pending
            }
        }
    }

    /// A stream shaped like the real ones: side-private state behind `UnsafeCell` (a `&mut` to
    /// it is held across an await), shared state behind `Cell`.
    #[derive(Debug, Default)]
    struct Mock {
        rx: UnsafeCell<Vec<u8>>,
        tx: UnsafeCell<Vec<u8>>,
        ops: Cell<u32>,
        shutdowns: Cell<u32>,
    }

    impl Mock {
        /// # Safety
        ///
        /// Read side only, one future at a time (the `Split` caller contract).
        async unsafe fn do_read<T: IoBufMut>(&self, mut buf: T) -> BufResult<usize, T> {
            // SAFETY: only the read side touches `rx`, and the caller runs one read-side future
            // at a time, so this `&mut` (held across the await below) is the only reference.
            let rx = unsafe { &mut *self.rx.get() };
            YieldOnce(false).await;
            self.ops.set(self.ops.get() + 1);
            let n = rx.len().min(buf.bytes_total());
            // SAFETY: `n` fits in `buf`.
            unsafe {
                std::ptr::copy_nonoverlapping(rx.as_ptr(), buf.write_ptr(), n);
                buf.set_init(n);
            }
            rx.drain(..n);
            (Ok(n), buf)
        }

        /// # Safety
        ///
        /// Write side only, one future at a time (the `Split` caller contract).
        async unsafe fn do_write<T: IoBuf>(&self, buf: T) -> BufResult<usize, T> {
            // SAFETY: as in `do_read`, for `tx` and the write side.
            let tx = unsafe { &mut *self.tx.get() };
            YieldOnce(false).await;
            self.ops.set(self.ops.get() + 1);
            // SAFETY: `buf` holds `bytes_init` initialized bytes.
            tx.extend_from_slice(unsafe {
                std::slice::from_raw_parts(buf.read_ptr(), buf.bytes_init())
            });
            (Ok(buf.bytes_init()), buf)
        }
    }

    // SAFETY: `rx` is used by the read side only, `tx` by the write side only, the rest are
    // `Cell`s; `UnsafeCell` keeps `Mock` `!Sync`.
    unsafe impl Split for Mock {
        async unsafe fn read_shared<T: IoBufMut>(&self, buf: T) -> BufResult<usize, T> {
            // SAFETY: read side, under our caller's contract.
            unsafe { self.do_read(buf) }.await
        }

        async unsafe fn readv_shared<T: IoVecBufMut>(&self, buf: T) -> BufResult<usize, T> {
            (Ok(0), buf)
        }

        async unsafe fn write_shared<T: IoBuf>(&self, buf: T) -> BufResult<usize, T> {
            // SAFETY: write side, under our caller's contract.
            unsafe { self.do_write(buf) }.await
        }

        async unsafe fn writev_shared<T: IoVecBuf>(&self, buf: T) -> BufResult<usize, T> {
            (Ok(0), buf)
        }

        async unsafe fn flush_shared(&self) -> std::io::Result<()> {
            Ok(())
        }

        unsafe fn shutdown_shared(&self) -> impl Future<Output = std::io::Result<()>> {
            // The sync part runs when the future is made, like `TcpStream`'s `shutdown(2)`.
            self.shutdowns.set(self.shutdowns.get() + 1);
            std::future::ready(Ok(()))
        }
    }

    // SAFETY: as for `Split`.
    unsafe impl CancelableSplit for Mock {
        async unsafe fn cancelable_read_shared<T: IoBufMut>(
            &self,
            buf: T,
            _c: CancelHandle,
        ) -> BufResult<usize, T> {
            // SAFETY: read side, under our caller's contract.
            unsafe { self.do_read(buf) }.await
        }

        async unsafe fn cancelable_readv_shared<T: IoVecBufMut>(
            &self,
            buf: T,
            _c: CancelHandle,
        ) -> BufResult<usize, T> {
            (Ok(0), buf)
        }

        async unsafe fn cancelable_write_shared<T: IoBuf>(
            &self,
            buf: T,
            _c: CancelHandle,
        ) -> BufResult<usize, T> {
            // SAFETY: write side, under our caller's contract.
            unsafe { self.do_write(buf) }.await
        }

        async unsafe fn cancelable_writev_shared<T: IoVecBuf>(
            &self,
            buf: T,
            _c: CancelHandle,
        ) -> BufResult<usize, T> {
            (Ok(0), buf)
        }

        async unsafe fn cancelable_flush_shared(&self, _c: CancelHandle) -> std::io::Result<()> {
            Ok(())
        }

        async unsafe fn cancelable_shutdown_shared(&self, _c: CancelHandle) -> std::io::Result<()> {
            Ok(())
        }
    }

    // `Splitable` needs it; never called here.
    impl AsyncWriteRent for Mock {
        async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
            (Ok(0), buf)
        }

        async fn writev<T: IoVecBuf>(&mut self, buf: T) -> BufResult<usize, T> {
            (Ok(0), buf)
        }

        async fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }

        async fn shutdown(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn mock(rx: &[u8]) -> Mock {
        Mock {
            rx: UnsafeCell::new(rx.to_vec()),
            ..Mock::default()
        }
    }

    #[test]
    fn halves_interleaved() {
        let (mut r, mut w) = mock(b"hello world!").into_split();
        let mut cx = Context::from_waker(Waker::noop());
        for round in 0..3u8 {
            let mut rf = std::pin::pin!(r.read(Vec::with_capacity(4)));
            let mut wf = std::pin::pin!(w.write(vec![round; 3]));
            // Both futures now hold their borrow of the stream across a pending await.
            assert!(rf.as_mut().poll(&mut cx).is_pending());
            assert!(wf.as_mut().poll(&mut cx).is_pending());
            let Poll::Ready((res, buf)) = rf.as_mut().poll(&mut cx) else {
                panic!("read not ready")
            };
            assert_eq!(res.unwrap(), 4);
            assert_eq!(buf, &b"hello world!"[4 * round as usize..][..4]);
            assert!(matches!(wf.as_mut().poll(&mut cx), Poll::Ready((Ok(3), _))));
        }
        assert_eq!(r.0.ops.get(), 6);
        let stream = r.reunite(w).expect("same stream");
        assert_eq!(stream.tx.into_inner(), [0, 0, 0, 1, 1, 1, 2, 2, 2]);
        // `reunite` skips the write half's drop: no shutdown.
        assert_eq!(stream.shutdowns.get(), 0);
    }

    #[test]
    fn cancelable_halves_interleaved() {
        let (mut r, mut w) = mock(b"abcdef").into_split();
        let mut cx = Context::from_waker(Waker::noop());
        let canceller = Canceller::new();
        let mut rf = std::pin::pin!(r.cancelable_read(Vec::with_capacity(6), canceller.handle()));
        let mut wf = std::pin::pin!(w.cancelable_write(vec![7u8; 2], canceller.handle()));
        assert!(wf.as_mut().poll(&mut cx).is_pending());
        assert!(rf.as_mut().poll(&mut cx).is_pending());
        assert!(matches!(wf.as_mut().poll(&mut cx), Poll::Ready((Ok(2), _))));
        let Poll::Ready((res, buf)) = rf.as_mut().poll(&mut cx) else {
            panic!("read not ready")
        };
        assert_eq!(res.unwrap(), 6);
        assert_eq!(buf, b"abcdef");
    }

    #[test]
    fn drop_write_half_during_read() {
        let (mut r, w) = mock(b"xy").into_split();
        let mut cx = Context::from_waker(Waker::noop());
        {
            let mut rf = std::pin::pin!(r.read(Vec::with_capacity(2)));
            assert!(rf.as_mut().poll(&mut cx).is_pending());
            // The write half's drop shuts the stream down through `&Mock` while the read
            // future holds its own reference.
            drop(w);
            let Poll::Ready((res, buf)) = rf.as_mut().poll(&mut cx) else {
                panic!("read not ready")
            };
            assert_eq!(res.unwrap(), 2);
            assert_eq!(buf, b"xy");
        }
        assert_eq!(r.0.shutdowns.get(), 1);
    }

    /// `PrefixedReadIo` split: the read side serves the prefix from its cell, then reads the
    /// inner stream and is suspended there while the write side writes through, and a `&self`
    /// method of the stream is called through the other half meanwhile.
    #[test]
    fn prefixed_halves_interleaved() {
        let io = crate::io::PrefixedReadIo::new(mock(b"body"), &b"pre"[..]);
        let (mut r, mut w) = io.into_split();
        let mut cx = Context::from_waker(Waker::noop());
        {
            // The prefix needs no await.
            let mut rf = std::pin::pin!(r.read(Vec::with_capacity(8)));
            let Poll::Ready((res, buf)) = rf.as_mut().poll(&mut cx) else {
                panic!("prefix read pending")
            };
            assert_eq!(res.unwrap(), 3);
            assert_eq!(buf, b"pre");
        }
        assert!(!w.as_ref().prefix_finished());
        {
            let mut rf = std::pin::pin!(r.read(Vec::with_capacity(8)));
            let mut wf = std::pin::pin!(w.write(b"out".to_vec()));
            assert!(rf.as_mut().poll(&mut cx).is_pending());
            assert!(wf.as_mut().poll(&mut cx).is_pending());
            let Poll::Ready((res, buf)) = rf.as_mut().poll(&mut cx) else {
                panic!("read not ready")
            };
            assert_eq!(res.unwrap(), 4);
            assert_eq!(buf, b"body");
            assert!(matches!(wf.as_mut().poll(&mut cx), Poll::Ready((Ok(3), _))));
        }
        {
            // Cancelable read and write, both suspended at once.
            let canceller = Canceller::new();
            let mut rf =
                std::pin::pin!(r.cancelable_read(Vec::with_capacity(8), canceller.handle()));
            assert!(rf.as_mut().poll(&mut cx).is_pending());
            // A `&self` method through the write half while the read future holds its borrow.
            assert!(w.as_ref().prefix_finished());
            let mut wf = std::pin::pin!(w.cancelable_write(b"!".to_vec(), canceller.handle()));
            assert!(wf.as_mut().poll(&mut cx).is_pending());
            assert!(matches!(rf.as_mut().poll(&mut cx), Poll::Ready((Ok(0), _))));
            assert!(matches!(wf.as_mut().poll(&mut cx), Poll::Ready((Ok(1), _))));
        }
        let Ok(io) = r.reunite(w) else {
            panic!("halves of one stream")
        };
        let io = io.into_inner();
        assert_eq!(io.tx.into_inner(), b"out!");
        assert_eq!(io.shutdowns.get(), 0);
    }

    #[test]
    fn reunite_other_stream_fails() {
        let (r1, w1) = mock(b"").into_split();
        let (r2, w2) = mock(b"").into_split();
        let ReuniteError(r1, w2) = r1.reunite(w2).unwrap_err();
        assert!(r1.reunite(w1).is_ok());
        assert!(r2.reunite(w2).is_ok());
    }
}
