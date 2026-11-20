//! Zero-copy UDP sends (feature `gk-udp-zc`): the engine's `SENDMSG_ZC` (with `UDP_SEGMENT`
//! for GSO batches) for an owned `Vec<u8>`, next to the readiness-based [`crate::net::UdpSocket`].
//!
//! [`UdpZcSender::send`] hands the buffer to the kernel and returns at once; the kernel reads
//! the pages after that, so the buffer comes back (to a callback) only after the notification
//! that it released them. Over loopback the kernel copies anyway; [`zero_copy_usage`] tells
//! how many sends it copied.

use std::{
    fmt, io,
    net::SocketAddr,
    os::fd::{AsRawFd, FromRawFd},
};

pub use monoio::net::udp::UdpCmsg;
pub use monoio::ZeroCopyUsage;

/// The zero-copy notifications of the process so far, and how many of those sends the kernel
/// copied after all (`IORING_NOTIF_USAGE_ZC_COPIED`). Process-wide and never reset: read it
/// before and after a piece of work and subtract.
pub fn zero_copy_usage() -> ZeroCopyUsage {
    monoio::zero_copy_usage()
}

/// Zero-copy sends on a UDP socket. It holds its own descriptor of the socket (a `dup`), so the
/// sends in flight keep the socket open after the [`crate::net::UdpSocket`] and the sender are
/// dropped.
pub struct UdpZcSender {
    sock: monoio::net::udp::UdpSocket,
}

impl UdpZcSender {
    /// A sender for `socket` (one `fcntl(F_DUPFD_CLOEXEC)`); the datagrams leave from the same
    /// socket, with its options and bound address.
    pub fn new(socket: &crate::net::UdpSocket) -> io::Result<Self> {
        // SAFETY: `fcntl` with `F_DUPFD_CLOEXEC` reads no memory; the fd is open (borrowed from
        // `socket` for the call).
        let fd = unsafe { libc::fcntl(socket.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` was just created by `fcntl` and is owned by nothing else.
        let std = unsafe { std::net::UdpSocket::from_raw_fd(fd) };
        Ok(Self {
            sock: monoio::net::udp::UdpSocket::from_std(std)?,
        })
    }

    /// Send `buf` to `dst` without copying it (`SENDMSG_ZC`; with
    /// [`UdpCmsg::segment_size`] as a GSO batch of datagrams). Call it from a task of a runtime:
    /// the send is submitted to this thread's ring before the method returns (so it leaves
    /// before any later send on the socket), and `on_done` runs later on this thread, with the
    /// result of the send and `buf`, once the kernel no longer reads `buf`.
    ///
    /// `Err` means nothing was sent (not on a runtime thread, full submission queue, ...) and
    /// hands `buf` back; `on_done` is then dropped without running. If the runtime shuts down
    /// before the kernel released `buf`, `on_done` is dropped without running too, and `buf`
    /// is freed once the kernel is done with it.
    pub fn send<F>(
        &self,
        buf: Vec<u8>,
        dst: SocketAddr,
        cmsg: UdpCmsg,
        on_done: F,
    ) -> Result<(), (io::Error, Vec<u8>)>
    where
        F: FnOnce(io::Result<usize>, Vec<u8>) + 'static,
    {
        match self
            .sock
            .send_msg_zc_eager(OwnedIov::new(buf), Some(dst), cmsg)
        {
            Ok(sent) => {
                // Submitted, so this is a runtime thread: the task stays on it (the future
                // holds this ring's driver) and owns the buffer until the notification.
                drop(monoio::spawn(async move {
                    let (res, bufs) = sent.await;
                    on_done(res, bufs.buf);
                }));
                Ok(())
            }
            Err((e, bufs)) => Err((e, bufs.buf)),
        }
    }
}

impl fmt::Debug for UdpZcSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UdpZcSender")
            .field("fd", &self.sock.as_raw_fd())
            .finish()
    }
}

/// One `Vec<u8>` as the iovec array of a send: the `iovec` is boxed, so its address stays put
/// when the value moves.
struct OwnedIov {
    buf: Vec<u8>,
    iov: Box<libc::iovec>,
}

impl OwnedIov {
    fn new(buf: Vec<u8>) -> Self {
        let iov = Box::new(libc::iovec {
            iov_base: buf.as_ptr() as *mut _,
            iov_len: buf.len(),
        });
        Self { buf, iov }
    }
}

// SAFETY: `iov` describes exactly the initialized bytes of `buf`'s heap allocation (or is empty),
// and neither changes while the value exists: the fields are private and never mutated after
// `new`, moving the value moves only the `Vec` header and the `Box` pointer, not the bytes or the
// `iovec`. So the pointer and the length stay valid for as long as the runtime owns the value.
unsafe impl monoio::buf::IoVecBuf for OwnedIov {
    fn read_iovec_ptr(&self) -> *const libc::iovec {
        &*self.iov
    }

    fn read_iovec_len(&self) -> usize {
        1
    }
}
