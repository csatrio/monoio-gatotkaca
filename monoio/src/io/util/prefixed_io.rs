use std::{
    cell::{Cell, UnsafeCell},
    future::Future,
    io,
};

use super::{
    split::{CancelableSplit, Split},
    CancelHandle,
};
use crate::{
    buf::{IoBuf, IoBufMut, IoVecBuf, IoVecBufMut, IoVecWrapperMut},
    io::{AsyncReadRent, AsyncWriteRent, CancelableAsyncReadRent, CancelableAsyncWriteRent},
    BufResult,
};

/// PrefixedReadIO facilitates the addition of a prefix to an IO stream,
/// enabling stream rewinding and peeking capabilities.
/// Subsequent reads will preserve access to the original stream contents.
/// ```
/// # use monoio::io::PrefixedReadIo;
/// # use monoio::io::{AsyncReadRent, AsyncWriteRent, AsyncReadRentExt};
///
/// async fn demo<T>(mut stream: T)
/// where
///     T: AsyncReadRent + AsyncWriteRent,
/// {
///     // let stream = b"hello world";
///     let buf = vec![0 as u8; 6];
///     let (_, buf) = stream.read_exact(buf).await;
///     assert_eq!(buf, b"hello ");
///
///     let prefix_buf = std::io::Cursor::new(buf);
///     let mut pio = PrefixedReadIo::new(stream, prefix_buf);
///
///     let buf = vec![0 as u8; 11];
///     let (_, buf) = pio.read_exact(buf).await;
///     assert_eq!(buf, b"hello world");
/// }
/// ```
pub struct PrefixedReadIo<I, P> {
    io: I,
    // Read-side state. Behind cells so that the read half of a split stream can use it through
    // `&self` (see `Split`); the write side never touches it.
    prefix: UnsafeCell<P>,
    prefix_finished: Cell<bool>,
}

impl<I, P> PrefixedReadIo<I, P> {
    /// Create a PrefixedIo with given io and read prefix.
    pub const fn new(io: I, prefix: P) -> Self {
        Self {
            io,
            prefix: UnsafeCell::new(prefix),
            prefix_finished: Cell::new(false),
        }
    }

    /// If the prefix has read to eof
    pub const fn prefix_finished(&self) -> bool {
        self.prefix_finished.get()
    }

    /// Into inner
    #[inline]
    pub fn into_inner(self) -> I {
        self.io
    }
}

/// Reads from the prefix into `buf` until the prefix is at EOF. `Some` is the result of this read
/// (an empty `buf`, prefix bytes or an error); `None` means the prefix is finished: read the io.
fn read_prefix<P: io::Read, T: IoBufMut>(
    prefix: &mut P,
    finished: &Cell<bool>,
    buf: &mut T,
) -> Option<io::Result<usize>> {
    if buf.bytes_total() == 0 {
        return Some(Ok(0));
    }
    if finished.get() {
        return None;
    }
    let len = buf.bytes_total();
    let ptr = buf.write_ptr();
    // `io::Read::read` takes `&mut [u8]`, which must not cover uninitialized memory, and
    // `IoBufMut` does not say how many of the `len` bytes are initialized: zero all of them. This
    // runs only until the prefix is drained (it is not a data copy). It overwrites nothing a
    // caller may rely on: `P::read` may already write anywhere in the slice it gets.
    // SAFETY: `buf` owns `len` bytes at `ptr`, valid for writes (the `IoBufMut` contract), and we
    // hold the only reference to it (`&mut T`).
    unsafe { std::ptr::write_bytes(ptr, 0, len) };
    // SAFETY: the `len` bytes at `ptr` are owned by `buf`, valid for reads and writes and now
    // initialized (zeroed above); the slice is the only reference to them while it lives (we
    // hold `&mut T` and use `buf` again only after `P::read` returned).
    let slice = unsafe { &mut *std::ptr::slice_from_raw_parts_mut(ptr, len) };
    match prefix.read(slice) {
        Ok(0) => {
            // prefix finished
            finished.set(true);
            None
        }
        Ok(n) => {
            // `n <= len` is `io::Read`'s contract, but `P::read` is safe code: a broken
            // implementation must not make us mark memory past the buffer as initialized.
            assert!(
                n <= len,
                "io::Read::read of the prefix returned {n}, more than the {len}-byte buffer"
            );
            // SAFETY: `n <= len` (checked above), and all `len` bytes at `write_ptr` are
            // initialized (zeroed, then partly overwritten by `P::read`).
            unsafe { buf.set_init(n) };
            Some(Ok(n))
        }
        Err(e) => Some(Err(e)),
    }
}

impl<I: AsyncReadRent, P: std::io::Read> AsyncReadRent for PrefixedReadIo<I, P> {
    async fn read<T: IoBufMut>(&mut self, mut buf: T) -> BufResult<usize, T> {
        if let Some(res) = read_prefix(self.prefix.get_mut(), &self.prefix_finished, &mut buf) {
            return (res, buf);
        }
        // prefix eof now, read io directly
        self.io.read(buf).await
    }

    async fn readv<T: IoVecBufMut>(&mut self, mut buf: T) -> BufResult<usize, T> {
        let slice = match IoVecWrapperMut::new(buf) {
            Ok(slice) => slice,
            Err(buf) => return (Ok(0), buf),
        };

        let (result, slice) = self.read(slice).await;
        buf = slice.into_inner();
        if let Ok(n) = result {
            // SAFETY: the read initialized `n` bytes of the first iovec, which the wrapper covers.
            unsafe { buf.set_init(n) };
        }
        (result, buf)
    }
}

impl<I: CancelableAsyncReadRent, P: std::io::Read> CancelableAsyncReadRent
    for PrefixedReadIo<I, P>
{
    async fn cancelable_read<T: IoBufMut>(
        &mut self,
        mut buf: T,
        c: CancelHandle,
    ) -> crate::BufResult<usize, T> {
        if let Some(res) = read_prefix(self.prefix.get_mut(), &self.prefix_finished, &mut buf) {
            return (res, buf);
        }
        // prefix eof now, read io directly
        self.io.cancelable_read(buf, c).await
    }

    async fn cancelable_readv<T: IoVecBufMut>(
        &mut self,
        mut buf: T,
        c: CancelHandle,
    ) -> crate::BufResult<usize, T> {
        let slice = match IoVecWrapperMut::new(buf) {
            Ok(slice) => slice,
            Err(buf) => return (Ok(0), buf),
        };

        let (result, slice) = self.cancelable_read(slice, c).await;
        buf = slice.into_inner();
        if let Ok(n) = result {
            // SAFETY: the read initialized `n` bytes of the first iovec, which the wrapper covers.
            unsafe { buf.set_init(n) };
        }
        (result, buf)
    }
}

impl<I: AsyncWriteRent, P> AsyncWriteRent for PrefixedReadIo<I, P> {
    #[inline]
    fn write<T: IoBuf>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        self.io.write(buf)
    }

    #[inline]
    fn writev<T: IoVecBuf>(&mut self, buf_vec: T) -> impl Future<Output = BufResult<usize, T>> {
        self.io.writev(buf_vec)
    }

    #[inline]
    fn flush(&mut self) -> impl Future<Output = std::io::Result<()>> {
        self.io.flush()
    }

    #[inline]
    fn shutdown(&mut self) -> impl Future<Output = std::io::Result<()>> {
        self.io.shutdown()
    }
}

impl<I: CancelableAsyncWriteRent, P> CancelableAsyncWriteRent for PrefixedReadIo<I, P> {
    #[inline]
    fn cancelable_write<T: IoBuf>(
        &mut self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        self.io.cancelable_write(buf, c)
    }

    #[inline]
    fn cancelable_writev<T: IoVecBuf>(
        &mut self,
        buf_vec: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        self.io.cancelable_writev(buf_vec, c)
    }

    #[inline]
    fn cancelable_flush(&mut self, c: CancelHandle) -> impl Future<Output = std::io::Result<()>> {
        self.io.cancelable_flush(c)
    }

    #[inline]
    fn cancelable_shutdown(
        &mut self,
        c: CancelHandle,
    ) -> impl Future<Output = std::io::Result<()>> {
        self.io.cancelable_shutdown(c)
    }
}

// SAFETY: the write side only forwards to `io`'s write side. The read side touches the prefix
// state and `io`'s read side; the `&mut P` it forms lives only inside the synchronous
// `read_prefix` call (the user's `P::read` cannot reach it again: that needs the read half,
// which the running read borrows), and the `Split` caller contract allows one read-side future
// at a time. The only `&self` method, `prefix_finished`, reads a `Cell`. `UnsafeCell` makes the
// type `!Sync`, so both sides stay on one thread.
unsafe impl<I: Split, P: io::Read> Split for PrefixedReadIo<I, P> {
    async unsafe fn read_shared<T: IoBufMut>(&self, mut buf: T) -> BufResult<usize, T> {
        // SAFETY: only the read side uses the prefix, and this read-side future is the only one
        // (the caller contract); the reference ends with the call, before any await.
        let prefix = unsafe { &mut *self.prefix.get() };
        if let Some(res) = read_prefix(prefix, &self.prefix_finished, &mut buf) {
            return (res, buf);
        }
        // SAFETY: forwarded under the same contract (this is the read side).
        unsafe { self.io.read_shared(buf) }.await
    }

    async unsafe fn readv_shared<T: IoVecBufMut>(&self, mut buf: T) -> BufResult<usize, T> {
        let slice = match IoVecWrapperMut::new(buf) {
            Ok(slice) => slice,
            Err(buf) => return (Ok(0), buf),
        };
        // SAFETY: forwarded under the same contract (this is the read side).
        let (result, slice) = unsafe { self.read_shared(slice) }.await;
        buf = slice.into_inner();
        if let Ok(n) = result {
            // SAFETY: the read initialized `n` bytes of the first iovec, which the wrapper covers.
            unsafe { buf.set_init(n) };
        }
        (result, buf)
    }

    #[inline]
    unsafe fn write_shared<T: IoBuf>(&self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: forwarded under the same contract (this is the write side).
        unsafe { self.io.write_shared(buf) }
    }

    #[inline]
    unsafe fn writev_shared<T: IoVecBuf>(
        &self,
        buf_vec: T,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: as in `write_shared`.
        unsafe { self.io.writev_shared(buf_vec) }
    }

    #[inline]
    unsafe fn flush_shared(&self) -> impl Future<Output = std::io::Result<()>> {
        // SAFETY: as in `write_shared`.
        unsafe { self.io.flush_shared() }
    }

    #[inline]
    unsafe fn shutdown_shared(&self) -> impl Future<Output = std::io::Result<()>> {
        // SAFETY: as in `write_shared`.
        unsafe { self.io.shutdown_shared() }
    }
}

// SAFETY: as for `Split` above.
unsafe impl<I: CancelableSplit, P: io::Read> CancelableSplit for PrefixedReadIo<I, P> {
    async unsafe fn cancelable_read_shared<T: IoBufMut>(
        &self,
        mut buf: T,
        c: CancelHandle,
    ) -> BufResult<usize, T> {
        // SAFETY: as in `read_shared`.
        let prefix = unsafe { &mut *self.prefix.get() };
        if let Some(res) = read_prefix(prefix, &self.prefix_finished, &mut buf) {
            return (res, buf);
        }
        // SAFETY: forwarded under the same contract (this is the read side).
        unsafe { self.io.cancelable_read_shared(buf, c) }.await
    }

    async unsafe fn cancelable_readv_shared<T: IoVecBufMut>(
        &self,
        mut buf: T,
        c: CancelHandle,
    ) -> BufResult<usize, T> {
        let slice = match IoVecWrapperMut::new(buf) {
            Ok(slice) => slice,
            Err(buf) => return (Ok(0), buf),
        };
        // SAFETY: forwarded under the same contract (this is the read side).
        let (result, slice) = unsafe { self.cancelable_read_shared(slice, c) }.await;
        buf = slice.into_inner();
        if let Ok(n) = result {
            // SAFETY: as in `readv_shared`.
            unsafe { buf.set_init(n) };
        }
        (result, buf)
    }

    #[inline]
    unsafe fn cancelable_write_shared<T: IoBuf>(
        &self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: forwarded under the same contract (this is the write side).
        unsafe { self.io.cancelable_write_shared(buf, c) }
    }

    #[inline]
    unsafe fn cancelable_writev_shared<T: IoVecBuf>(
        &self,
        buf_vec: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: as in `cancelable_write_shared`.
        unsafe { self.io.cancelable_writev_shared(buf_vec, c) }
    }

    #[inline]
    unsafe fn cancelable_flush_shared(
        &self,
        c: CancelHandle,
    ) -> impl Future<Output = std::io::Result<()>> {
        // SAFETY: as in `cancelable_write_shared`.
        unsafe { self.io.cancelable_flush_shared(c) }
    }

    #[inline]
    unsafe fn cancelable_shutdown_shared(
        &self,
        c: CancelHandle,
    ) -> impl Future<Output = std::io::Result<()>> {
        // SAFETY: as in `cancelable_write_shared`.
        unsafe { self.io.cancelable_shutdown_shared(c) }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        io,
        task::{Context, Poll, Waker},
    };

    use super::PrefixedReadIo;
    use crate::{
        buf::{IoBufMut, IoVecBufMut},
        io::{AsyncReadRent, CancelHandle, CancelableAsyncReadRent, Canceller},
        BufResult,
    };

    /// The inner io: a byte slice, also readable through the cancelable API.
    struct Body(&'static [u8]);

    impl AsyncReadRent for Body {
        fn read<T: IoBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
            self.0.read(buf)
        }

        fn readv<T: IoVecBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
            self.0.readv(buf)
        }
    }

    impl CancelableAsyncReadRent for Body {
        fn cancelable_read<T: IoBufMut>(
            &mut self,
            buf: T,
            _: CancelHandle,
        ) -> impl Future<Output = BufResult<usize, T>> {
            self.0.read(buf)
        }

        fn cancelable_readv<T: IoVecBufMut>(
            &mut self,
            buf: T,
            _: CancelHandle,
        ) -> impl Future<Output = BufResult<usize, T>> {
            self.0.readv(buf)
        }
    }

    /// A prefix that checks the slice it gets is initialized (it reads every byte; miri flags a
    /// read of uninitialized memory) and then reports `extra` bytes more than the slice holds
    /// (`extra == 0`: a well-behaved reader that fills the slice from `data`).
    struct Prefix {
        data: &'static [u8],
        extra: usize,
        lens: Vec<usize>,
    }

    impl io::Read for Prefix {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            assert!(buf.iter().all(|&b| b == 0), "prefix slice not zeroed");
            self.lens.push(buf.len());
            if self.extra > 0 {
                return Ok(buf.len() + self.extra);
            }
            let n = self.data.len().min(buf.len());
            buf[..n].copy_from_slice(&self.data[..n]);
            self.data = &self.data[n..];
            Ok(n)
        }
    }

    fn ready<F: Future>(f: F) -> F::Output {
        let mut cx = Context::from_waker(Waker::noop());
        match std::pin::pin!(f).poll(&mut cx) {
            Poll::Ready(out) => out,
            Poll::Pending => panic!("read pending"),
        }
    }

    fn prefix(data: &'static [u8], extra: usize) -> Prefix {
        Prefix {
            data,
            extra,
            lens: Vec::new(),
        }
    }

    /// The prefix path with a `Vec::with_capacity` buffer (all of it uninitialized): `P::read`
    /// gets the whole capacity, zeroed, and the prefix comes out before the inner io.
    #[test]
    fn prefix_read_uninit_capacity() {
        let mut io = PrefixedReadIo::new(Body(b"body"), prefix(b"prefix", 0));
        let (res, buf) = ready(io.read(Vec::with_capacity(4)));
        assert_eq!(res.unwrap(), 4);
        assert_eq!(buf, b"pref");
        // A buffer that was used before: its stale bytes are zeroed too.
        let mut used = Vec::with_capacity(8);
        used.extend_from_slice(b"stale");
        used.clear();
        let (res, buf) = ready(io.read(used));
        assert_eq!(res.unwrap(), 2);
        assert_eq!(buf, b"ix");
        let canceller = Canceller::new();
        let (res, buf) = ready(io.cancelable_read(Vec::with_capacity(8), canceller.handle()));
        assert_eq!(res.unwrap(), 4);
        assert_eq!(buf, b"body");
        assert!(io.prefix_finished());
        // Two reads of the prefix plus the one that saw its EOF, each over the whole capacity.
        assert_eq!(io.prefix.get_mut().lens, [4, 8, 8]);
    }

    /// A `Read` that reports more bytes than the buffer holds panics instead of marking memory
    /// past the buffer as initialized.
    #[test]
    #[should_panic(expected = "more than the 8-byte buffer")]
    fn prefix_read_overlong_n_panics() {
        let mut io = PrefixedReadIo::new(Body(b""), prefix(b"", 1));
        let _ = ready(io.read(Vec::with_capacity(8)));
    }

    /// The same through the cancelable read.
    #[test]
    #[should_panic(expected = "more than the 8-byte buffer")]
    fn prefix_cancelable_read_overlong_n_panics() {
        let mut io = PrefixedReadIo::new(Body(b""), prefix(b"", 1));
        let canceller = Canceller::new();
        let _ = ready(io.cancelable_read(Vec::with_capacity(8), canceller.handle()));
    }
}
