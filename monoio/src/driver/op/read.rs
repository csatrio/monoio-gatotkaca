use io_uring::opcode;

use super::{super::shared_fd::SharedFd, submit::SubmitResult, Completion, Op, OpAble};
use crate::{
    buf::{IoBufMut, IoVecBufMut},
    driver::shared_fd::{sqe_fd, RxFd},
    io::futures::BufOp,
    BufResult,
};

// Which of these count as a receive in flight (`RxFd`, see `InFlight` in `shared_fd.rs`):
// `Read` and `ReadVec`, the reads without an offset, which is what sockets and pipes use.
// `ReadAt` is the files' op and stays as it was: files have no `try_recv`.

macro_rules! read_result {
    ($($name:ident<$T:ident : $Trait:ident> { $buf:ident }),* $(,)?) => {
        $(
            impl<$T: $Trait> super::Op<$name<$T>> {
                // Unused for the `*At` ops, which only go through the named futures.
                #[allow(dead_code)]
                pub(crate) async fn result(self) -> BufResult<usize, $T> {
                    <$name<$T> as BufOp>::complete(self.await)
                }
            }

            impl<$T: $Trait> BufOp for $name<$T> {
                type Buf = $T;

                fn complete(complete: Completion<Self>) -> BufResult<usize, $T> {
                    // Convert the operation result to `usize`
                    let res = complete.meta.result.map(|v| v.into_inner() as usize);
                    // Recover the buffer
                    let mut buf = complete.data.$buf;

                    if let Ok(read_len) = res {
                        // Safety: the kernel wrote `n` bytes to the buffer
                        unsafe { buf.set_init(read_len) };
                    }

                    (res, buf)
                }
            }
        )*
    }
}

read_result! {
    Read<T: IoBufMut> { buf },
    ReadAt<T: IoBufMut> { buf },
    ReadVec<T: IoVecBufMut> { buf_vec },
}

pub(crate) struct Read<T> {
    /// Holds a strong ref to the FD, preventing the file from being closed
    /// while the operation is in-flight. Counts as a receive in flight.
    fd: RxFd,
    /// Reference to the in-flight buffer.
    pub(crate) buf: T,
}

impl<T: IoBufMut> Op<Read<T>> {
    pub(crate) fn read(fd: SharedFd, buf: T) -> SubmitResult<Op<Read<T>>, T> {
        Op::submit_or_return(Read {
            fd: RxFd::new(fd),
            buf,
        })
        .map_err(|(e, d)| (e, d.buf))
    }
}

impl<T: IoBufMut> OpAble for Read<T> {
    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        // Refers to https://docs.rs/io-uring/latest/io_uring/opcode/struct.Read.html.
        // If `offset` is set to `-1`, the offset will use (and advance) the file position, like
        // the read(2) syscall.
        sqe_fd!(self.fd, |fd| opcode::Read::new(
            fd,
            self.buf.write_ptr(),
            self.buf.bytes_total() as _,
        )
        .offset(-1i64 as u64)
        .build())
    }
}

pub(crate) struct ReadAt<T> {
    /// Holds a strong ref to the FD, preventing the file from being closed
    /// while the operation is in-flight.
    fd: SharedFd,
    /// Reference to the in-flight buffer.
    pub(crate) buf: T,
    offset: u64,
}

impl<T: IoBufMut> Op<ReadAt<T>> {
    pub(crate) fn read_at(fd: SharedFd, buf: T, offset: u64) -> SubmitResult<Op<ReadAt<T>>, T> {
        Op::submit_or_return(ReadAt { fd, offset, buf }).map_err(|(e, d)| (e, d.buf))
    }
}

// Unit tests only: the buffer address of the last `ReadAt` SQE built on this thread, so a test
// can check that a buffer handed back is the one the kernel was given (no copy in between).
#[cfg(test)]
thread_local! {
    pub(crate) static LAST_READ_AT_PTR: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<T: IoBufMut> OpAble for ReadAt<T> {
    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        #[cfg(test)]
        LAST_READ_AT_PTR.with(|p| p.set(self.buf.write_ptr() as usize));
        sqe_fd!(self.fd, |fd| opcode::Read::new(
            fd,
            self.buf.write_ptr(),
            self.buf.bytes_total() as _,
        )
        .offset(self.offset)
        .build())
    }
}

pub(crate) struct ReadVec<T> {
    /// Holds a strong ref to the FD, preventing the file from being closed
    /// while the operation is in-flight. Counts as a receive in flight.
    fd: RxFd,
    /// Reference to the in-flight buffer.
    pub(crate) buf_vec: T,
}

impl<T: IoVecBufMut> Op<ReadVec<T>> {
    pub(crate) fn readv(fd: SharedFd, buf_vec: T) -> SubmitResult<Self, T> {
        Op::submit_or_return(ReadVec {
            fd: RxFd::new(fd),
            buf_vec,
        })
        .map_err(|(e, d)| (e, d.buf_vec))
    }
}

impl<T: IoVecBufMut> OpAble for ReadVec<T> {
    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        let ptr = self.buf_vec.write_iovec_ptr() as _;
        let len = self.buf_vec.write_iovec_len() as _;

        // Refersto https://docs.rs/io-uring/latest/io_uring/opcode/struct.Readv.html.
        // If `offset` is set to `-1`, the offset will use (and advance) the file position, like
        // the readv(2) syscall.
        sqe_fd!(self.fd, |fd| opcode::Readv::new(fd, ptr, len)
            .offset(-1i64 as u64)
            .build())
    }
}
