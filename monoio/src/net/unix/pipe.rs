use std::{
    future::Future,
    io,
    os::{
        fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd},
        unix::prelude::RawFd,
    },
    process::Stdio,
};

use crate::{
    buf::{IoBufMut, IoVecBufMut},
    driver::{op::Op, shared_fd::SharedFd},
    io::{
        as_fd::{AsReadFd, AsWriteFd, SharedFdWrapper},
        AsyncReadRent,
    },
    BufResult,
};

/// One end of a Unix pipe, created with [`new_pipe`]. It reads with [`AsyncReadRent`].
#[cfg_attr(
    feature = "splice",
    doc = "
With the `splice` feature it is also the middle of a zero-copy transfer: fill the write end with
[`File::splice_to_pipe`](crate::fs::File::splice_to_pipe), [`Pipe::splice_from`] or
[`SpliceSource`](crate::io::splice::SpliceSource), and empty the read end with
[`Pipe::splice_to`], [`File::splice_from_pipe`](crate::fs::File::splice_from_pipe) or
[`SpliceDestination`](crate::io::splice::SpliceDestination)."
)]
pub struct Pipe {
    pub(crate) fd: SharedFd,
}

impl Pipe {
    pub(crate) fn from_shared_fd(fd: SharedFd) -> Self {
        Self { fd }
    }

    fn from_raw_fd(fd: RawFd) -> Self {
        Self::from_shared_fd(SharedFd::new_without_register(fd))
    }
}

/// Create a pipe (`pipe2(2)` with `O_CLOEXEC`, blocking mode) and return `(read_end, write_end)`.
///
/// The pipe holds 64 KiB by default (`/proc/sys/fs/pipe-max-size` limits how far
/// `fcntl(F_SETPIPE_SZ)` on [`Pipe::as_raw_fd`](AsRawFd::as_raw_fd) can raise it). io_uring
/// runs a splice that would block on a blocking pipe in an io-wq worker.
///
/// # Examples
///
/// ```no_run
/// let (read_end, write_end) = monoio::net::unix::new_pipe()?;
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn new_pipe() -> io::Result<(Pipe, Pipe)> {
    let mut pipes = [0 as libc::c_int; 2];
    crate::syscall!(pipe2@RAW(pipes.as_mut_ptr() as _, libc::O_CLOEXEC))?;
    Ok((Pipe::from_raw_fd(pipes[0]), Pipe::from_raw_fd(pipes[1])))
}

#[cfg(feature = "splice")]
impl Pipe {
    /// Move up to `len` bytes from this pipe (the read end) to `dst`, e.g. a `TcpStream`
    /// (`IORING_OP_SPLICE`, feature `splice`). Returns the number of bytes moved; `0` means the
    /// write end is closed and the pipe is empty.
    ///
    /// Same as [`SpliceDestination::splice_from_pipe`](crate::io::splice::SpliceDestination),
    /// but called on the pipe and without `&mut` on it. For a regular file destination, use
    /// [`File::splice_from_pipe`](crate::fs::File::splice_from_pipe), which takes an offset.
    pub async fn splice_to<T: AsWriteFd>(&self, dst: &mut T, len: u32) -> io::Result<u32> {
        Op::splice_from_pipe(&self.fd, dst.as_writer_fd().as_ref(), len)?
            .splice()
            .await
    }

    /// Move up to `len` bytes from `src`, e.g. a `TcpStream`, into this pipe (the write end)
    /// (`IORING_OP_SPLICE`, feature `splice`). Returns the number of bytes moved; `0` means `src`
    /// reached end of file.
    ///
    /// Same as [`SpliceSource::splice_to_pipe`](crate::io::splice::SpliceSource), but called on
    /// the pipe. For a regular file source, use
    /// [`File::splice_to_pipe`](crate::fs::File::splice_to_pipe), which takes an offset.
    pub async fn splice_from<T: AsReadFd>(&self, src: &mut T, len: u32) -> io::Result<u32> {
        Op::splice_to_pipe(src.as_reader_fd().as_ref(), &self.fd, len)?
            .splice()
            .await
    }
}

impl AsReadFd for Pipe {
    #[inline]
    fn as_reader_fd(&mut self) -> &SharedFdWrapper {
        SharedFdWrapper::new(&self.fd)
    }
}

impl AsWriteFd for Pipe {
    #[inline]
    fn as_writer_fd(&mut self) -> &SharedFdWrapper {
        SharedFdWrapper::new(&self.fd)
    }
}

impl IntoRawFd for Pipe {
    /// Returns the fd without closing it.
    ///
    /// # Panics
    /// Panics while an op dropped in flight still holds the fd (until the runtime reaped its
    /// final completion), and for a direct-only file (no fd).
    /// [`Pipe::try_into_raw_fd`] gives the pipe back instead.
    #[inline]
    fn into_raw_fd(self) -> RawFd {
        self.try_into_raw_fd()
            .unwrap_or_else(|_| panic!("unexpected multiple reference to rawfd"))
    }
}

impl Pipe {
    /// Takes the fd out without closing it, if nothing else holds it; otherwise gives the pipe
    /// back unchanged. Never panics.
    ///
    /// `Ok(fd)` exactly when [`into_raw_fd`](IntoRawFd::into_raw_fd) would succeed: this is the
    /// last handle (no op dropped in flight still holds the file; such an op lets go of it when
    /// the runtime reaps its final completion, usually within a round or two). The readiness
    /// polls are released and a fixed slot leaves its table first, as in `into_raw_fd`, so the
    /// engine never touches the fd again: the caller owns it and must close it. A direct-only file has no fd: `Err`.
    pub fn try_into_raw_fd(self) -> Result<RawFd, Self> {
        self.fd.try_unwrap().map_err(|fd| Self { fd })
    }
}

impl AsRawFd for Pipe {
    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        self.fd.raw_fd()
    }
}

impl From<Pipe> for Stdio {
    /// Hands the pipe end to a child process.
    ///
    /// The fd moves into the `Stdio` as [`Pipe::try_into_raw_fd`] gives it out. While an op
    /// dropped in flight still holds the fd, the `Stdio` gets a duplicate of it
    /// (`F_DUPFD_CLOEXEC`) instead, and the original is closed once the runtime reaped that op's
    /// final completion; the child sees the same pipe either way. Until then that op may still
    /// take bytes from a read end (a dropped read is cancelled, but may have read first), so
    /// convert a read end with no read in flight when the child must see every byte.
    ///
    /// # Panics
    /// Only if that duplicate cannot be made (the process is out of file descriptors).
    fn from(pipe: Pipe) -> Self {
        let fd = match pipe.try_into_raw_fd() {
            // SAFETY: `try_into_raw_fd` gave out the last handle: the fd is open, nothing else
            // in the engine names it any more (its readiness polls and fixed slot were
            // released), and the caller owns it, so the `OwnedFd` may close it.
            Ok(fd) => unsafe { OwnedFd::from_raw_fd(fd) },
            Err(pipe) => {
                // SAFETY: `pipe` keeps its fd open for this call (it is not direct-only: a `Pipe`
                // always has a raw fd); `fcntl` takes no memory.
                let dup = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
                if dup < 0 {
                    panic!(
                        "could not duplicate the pipe fd for Stdio: {}",
                        io::Error::last_os_error()
                    );
                }
                // SAFETY: `dup` is a new fd that only this `OwnedFd` refers to.
                unsafe { OwnedFd::from_raw_fd(dup) }
            }
        };
        Stdio::from(fd)
    }
}

impl AsyncReadRent for Pipe {
    #[inline]
    fn read<T: IoBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // Submit the read operation
        let op = Op::read(self.fd.clone(), buf);
        async move {
            match op {
                Ok(op) => op.result().await,
                Err((e, buf)) => (Err(e), buf),
            }
        }
    }

    #[inline]
    fn readv<T: IoVecBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // Submit the read operation
        let op = Op::readv(self.fd.clone(), buf);
        async move {
            match op {
                Ok(op) => op.result().await,
                Err((e, buf)) => (Err(e), buf),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;
    use crate::{IoUringDriver, RuntimeBuilder};

    /// #72: a pipe end whose fd an op dropped in flight still holds converts into a `Stdio`
    /// (it used to panic), and the child uses the same pipe.
    #[test]
    fn stdio_from_pipe_with_an_op_in_flight() {
        let mut rt = RuntimeBuilder::<IoUringDriver>::new().build().unwrap();
        let out = rt.block_on(async {
            // A read on an empty pipe never completes by itself: dropped in flight, its op keeps
            // a handle to the read end's fd until the runtime reaps its cancellation.
            let (mut rx, _tx) = new_pipe().unwrap();
            {
                let mut read = std::pin::pin!(rx.read(Vec::with_capacity(8)));
                assert!(futures::poll!(read.as_mut()).is_pending());
            }
            let status = Command::new("true")
                .stdin(Stdio::from(rx))
                .status()
                .unwrap();
            assert!(status.success());

            // The child writes into the write end of a pipe whose fd is still held; the reader
            // sees EOF once the held handle (the last write-end fd) closes too.
            let (mut rx, tx) = new_pipe().unwrap();
            let held = tx.fd.clone();
            let status = Command::new("sh")
                .args(["-c", "printf hello"])
                .stdout(Stdio::from(tx))
                .status()
                .unwrap();
            assert!(status.success());
            // The held fd is closed through the ring: read asynchronously, so the runtime runs.
            drop(held);
            let mut out = Vec::new();
            loop {
                let (res, buf) = rx.read(Vec::with_capacity(64)).await;
                if res.unwrap() == 0 {
                    break;
                }
                out.extend_from_slice(&buf);
            }
            String::from_utf8(out).unwrap()
        });
        assert_eq!(out, "hello");
    }
}

#[cfg(test)]
mod cloexec_tests {
    use std::os::fd::AsRawFd;

    use super::new_pipe;

    /// Both ends carry `FD_CLOEXEC`, so a child spawned later does not inherit them.
    #[test]
    fn new_pipe_sets_cloexec() {
        let (rx, tx) = new_pipe().unwrap();
        for fd in [rx.as_raw_fd(), tx.as_raw_fd()] {
            // SAFETY: F_GETFD takes no pointer; `fd` is open while `rx`/`tx` live.
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
            assert!(flags >= 0);
            assert_ne!(flags & libc::FD_CLOEXEC, 0, "fd {fd} lacks FD_CLOEXEC");
        }
    }

    /// The reader sees EOF once the writer is dropped, even while an unrelated child lives.
    #[test]
    fn child_does_not_hold_pipe_open() {
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let (rx, tx) = new_pipe().unwrap();
        // spawn a second child after creation, as the bug report describes
        let mut child2 = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let rfd = rx.as_raw_fd();
        drop(tx);
        // poll with a timeout: a child holding the write end must fail the test, not hang it
        let mut pfd = libc::pollfd {
            fd: rfd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` is a valid single pollfd; `rfd` is open while `rx` lives.
        let r = unsafe { libc::poll(&mut pfd, 1, 2000) };
        let mut buf = [0u8; 1];
        let n = if r == 1 {
            // SAFETY: `rfd` is open while `rx` lives; `buf` is valid for 1 byte.
            unsafe { libc::read(rfd, buf.as_mut_ptr().cast(), 1) }
        } else {
            -1
        };
        let _ = child.kill();
        let _ = child2.kill();
        let _ = child.wait();
        let _ = child2.wait();
        assert_eq!(r, 1, "reader must see POLLHUP/POLLIN within 2 s");
        assert_ne!(pfd.revents & (libc::POLLIN | libc::POLLHUP), 0);
        assert_eq!(n, 0, "reader must see EOF");
    }

    /// #1321: a write end converted with `Stdio::from` and given to a child as stdout
    /// still delivers the bytes and then EOF (Command clears CLOEXEC when it dup2s onto fd 1).
    #[test]
    fn pipe_as_child_stdout_delivers_bytes_then_eof() {
        use std::io::Read;
        use std::os::fd::FromRawFd;
        use std::process::{Command, Stdio};

        let (rx, tx) = new_pipe().unwrap();
        let mut child = Command::new("echo")
            .arg("hi")
            .stdout(Stdio::from(tx))
            .spawn()
            .unwrap();
        child.wait().unwrap();
        let rfd = rx
            .try_into_raw_fd()
            .unwrap_or_else(|_| panic!("read end still in use"));
        // SAFETY: `rfd` is an open fd whose ownership was just handed over.
        let mut f = unsafe { std::fs::File::from_raw_fd(rfd) };
        let mut out = String::new();
        f.read_to_string(&mut out).unwrap();
        assert_eq!(out, "hi\n");
    }
}
