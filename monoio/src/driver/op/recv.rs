use std::{
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
};

use io_uring::opcode;
use {
    crate::net::unix::SocketAddr as UnixSocketAddr,
    libc::{sockaddr_in, sockaddr_in6, sockaddr_storage, AF_INET, AF_INET6},
};

use super::{super::shared_fd::SharedFd, submit::SubmitResult, Completion, Op, OpAble};
use crate::{
    buf::IoBufMut,
    driver::{
        msghdr_pool::PooledMsgHdr,
        shared_fd::{sqe_fd, RxFd},
    },
    io::futures::BufOp,
    BufResult,
};

pub(crate) struct Recv<T> {
    /// Holds a strong ref to the FD, preventing the file from being closed
    /// while the operation is in-flight. Counts as a receive in flight on the socket.
    fd: RxFd,

    /// Reference to the in-flight buffer.
    pub(crate) buf: T,

    /// `MSG_*` flags.
    flags: libc::c_int,

    /// SQE ioprio, e.g. `IORING_RECVSEND_POLL_FIRST`.
    ioprio: u16,
}

/// `IORING_RECVSEND_POLL_FIRST`: poll before trying the receive.
const RECVSEND_POLL_FIRST: u16 = 1 << 0;

impl<T: IoBufMut> Op<Recv<T>> {
    // Inlined into the caller's future, see `Op::send`.
    #[inline(always)]
    pub(crate) fn recv(fd: SharedFd, buf: T) -> SubmitResult<Self, T> {
        Self::recv_with(fd, buf, 0, false)
    }

    /// Receive with `MSG_*` flags; `poll_first` sets `IORING_RECVSEND_POLL_FIRST`.
    #[inline(always)]
    pub(crate) fn recv_with(
        fd: SharedFd,
        buf: T,
        flags: libc::c_int,
        poll_first: bool,
    ) -> SubmitResult<Self, T> {
        let ioprio = if poll_first { RECVSEND_POLL_FIRST } else { 0 };
        Op::submit_or_return(Recv {
            fd: RxFd::new(fd),
            buf,
            flags,
            ioprio,
        })
        .map_err(|(e, d)| (e, d.buf))
    }

    pub(crate) async fn result(self) -> BufResult<usize, T> {
        <Recv<T> as BufOp>::complete(self.await)
    }
}

impl<T: IoBufMut> BufOp for Recv<T> {
    type Buf = T;

    fn complete(complete: Completion<Self>) -> BufResult<usize, T> {
        let res = complete.meta.result.map(|v| v.into_inner() as _);
        let mut buf = complete.data.buf;

        if let Ok(n) = res {
            // Safety: the kernel wrote `n` bytes to the buffer.
            unsafe {
                buf.set_init(n);
            }
        }
        (res, buf)
    }
}

impl<T: IoBufMut> OpAble for Recv<T> {
    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        sqe_fd!(self.fd, |fd| opcode::Recv::new(
            fd,
            self.buf.write_ptr(),
            self.buf.bytes_total() as _,
        )
        .flags(self.flags)
        .ioprio(self.ioprio)
        .build())
    }
}

/// A pooled `msghdr` for a `recvmsg` into one buffer, with the sender's address: its inline
/// iovec covers the whole buffer (`bytes_total`, like the plain receive), `msg_name` its inline
/// storage. One iovec is enough: `T: IoBufMut` is a single contiguous buffer.
///
/// The kernel reads the `msghdr` and iovec and writes the buffer, the address and
/// `msg_namelen` from the push of the SQE until the CQE (later than `io_uring_enter` on an
/// SQPOLL ring). The node is on the heap and owned by the op data, which the driver drops only
/// after the CQE (or at once if the SQE was never pushed), so those addresses stay valid that
/// long; moving the op only moves the pointer.
#[inline]
fn recv_msghdr<T: IoBufMut>(buf: &mut T) -> PooledMsgHdr {
    let mut msg = PooledMsgHdr::take();
    msg.set_single_iov(buf.write_ptr().cast(), buf.bytes_total());
    msg.set_name_buffer();
    msg
}

/// The address the kernel wrote into `msg`'s storage, as the `T` it is (`sockaddr_in`,
/// `sockaddr_in6`, `sockaddr_un`): a copy, read after the CQE.
///
/// # Safety
/// `T` must fit in a `sockaddr_storage` and be valid for any bytes (a plain C sockaddr).
#[inline]
unsafe fn read_name<T: Copy>(msg: &PooledMsgHdr) -> T {
    const { assert!(std::mem::size_of::<T>() <= std::mem::size_of::<sockaddr_storage>()) };
    // SAFETY: the storage is initialized and aligned for every sockaddr type (that is what
    // `sockaddr_storage` is for), `T` fits in it (checked above) and is valid for any bytes
    // (the caller's contract).
    unsafe { std::ptr::read((msg.name() as *const sockaddr_storage).cast::<T>()) }
}

/// `recvmsg` with the sender's address, for UDP sockets.
///
/// Not counted as a receive in flight (`RxFd`), and neither is [`RecvMsgUnix`]: only datagram
/// and seqpacket sockets use them, and those have no `try_recv`.
pub(crate) struct RecvMsg<T> {
    /// Holds a strong ref to the FD, preventing the file from being closed
    /// while the operation is in-flight.
    fd: SharedFd,

    /// Reference to the in-flight buffer.
    pub(crate) buf: T,
    /// The `msghdr`, its iovec and the address storage (see [`recv_msghdr`]).
    msg: PooledMsgHdr,
}

impl<T: IoBufMut> Op<RecvMsg<T>> {
    pub(crate) fn recv_msg(fd: SharedFd, mut buf: T) -> SubmitResult<Self, T> {
        let msg = recv_msghdr(&mut buf);
        Op::submit_or_return(RecvMsg { fd, buf, msg }).map_err(|(e, d)| (e, d.buf))
    }

    pub(crate) async fn wait(self) -> BufResult<(usize, SocketAddr), T> {
        let complete = self.await;
        let res = complete.meta.result.map(|v| v.into_inner() as _);
        let mut buf = complete.data.buf;
        let msg = complete.data.msg;

        let res = res.and_then(|n| {
            // Safety: the kernel wrote `n` bytes to the buffer.
            unsafe { buf.set_init(n) };

            // No address was written (e.g. not an inet socket): report it, don't read garbage.
            if msg.hdr().msg_namelen == 0 {
                return Err(io::ErrorKind::InvalidInput.into());
            }

            let addr = match msg.name().ss_family as _ {
                AF_INET => {
                    // SAFETY: the family says the kernel wrote a `sockaddr_in`, a plain C
                    // struct that fits the storage.
                    let addr: sockaddr_in = unsafe { read_name(&msg) };
                    let ip = Ipv4Addr::from(addr.sin_addr.s_addr.to_ne_bytes());
                    let port = u16::from_be(addr.sin_port);
                    SocketAddr::V4(SocketAddrV4::new(ip, port))
                }
                AF_INET6 => {
                    // SAFETY: the family says the kernel wrote a `sockaddr_in6`, a plain C
                    // struct that fits the storage.
                    let addr: sockaddr_in6 = unsafe { read_name(&msg) };
                    let ip = Ipv6Addr::from(addr.sin6_addr.s6_addr);
                    let port = u16::from_be(addr.sin6_port);
                    let scope_id = addr.sin6_scope_id;
                    SocketAddr::V6(SocketAddrV6::new(ip, port, addr.sin6_flowinfo, scope_id))
                }
                _ => return Err(io::ErrorKind::InvalidInput.into()),
            };

            Ok((n, addr))
        });
        (res, buf)
    }
}

impl<T: IoBufMut> OpAble for RecvMsg<T> {
    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        // From the node's root pointer, as the sends do: the kernel writes through it until the
        // CQE, and `hdr()`/`name()` read through the same root afterwards.
        let msg = self.msg.as_ptr().cast_mut();
        sqe_fd!(self.fd, |fd| opcode::RecvMsg::new(fd, msg).build())
    }
}

/// `recvmsg` with the sender's address, for Unix datagram and seqpacket sockets.
pub(crate) struct RecvMsgUnix<T> {
    /// Holds a strong ref to the FD, preventing the file from being closed
    /// while the operation is in-flight.
    fd: SharedFd,

    /// Reference to the in-flight buffer.
    pub(crate) buf: T,
    /// The `msghdr`, its iovec and the address storage (see [`recv_msghdr`]).
    msg: PooledMsgHdr,
}

impl<T: IoBufMut> Op<RecvMsgUnix<T>> {
    pub(crate) fn recv_msg_unix(fd: SharedFd, mut buf: T) -> SubmitResult<Self, T> {
        let msg = recv_msghdr(&mut buf);
        Op::submit_or_return(RecvMsgUnix { fd, buf, msg }).map_err(|(e, d)| (e, d.buf))
    }

    pub(crate) async fn wait(self) -> BufResult<(usize, UnixSocketAddr), T> {
        let complete = self.await;
        let res = complete.meta.result.map(|v| v.into_inner() as _);
        let mut buf = complete.data.buf;
        let msg = complete.data.msg;

        let res = res.map(|n| {
            // SAFETY: a `sockaddr_un` is a plain C struct that fits the storage; `from_parts`
            // only looks at the `name_len` bytes the kernel wrote (none: an unnamed sender).
            let addr: libc::sockaddr_un = unsafe { read_name(&msg) };
            let addr = UnixSocketAddr::from_parts(addr, msg.hdr().msg_namelen);

            // Safety: the kernel wrote `n` bytes to the buffer.
            unsafe {
                buf.set_init(n);
            }

            (n, addr)
        });
        (res, buf)
    }
}

impl<T: IoBufMut> OpAble for RecvMsgUnix<T> {
    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        // From the node's root pointer, as the sends do: the kernel writes through it until the
        // CQE, and `hdr()`/`name()` read through the same root afterwards.
        let msg = self.msg.as_ptr().cast_mut();
        sqe_fd!(self.fd, |fd| opcode::RecvMsg::new(fd, msg).build())
    }
}

#[cfg(test)]
mod tests {
    use std::mem::size_of;

    use super::*;

    /// The in-flight guard is free: a dropped in-flight receive still fits the inline storage
    /// of the op slot (48 bytes; `Recv<Vec<u8>>` also fits 40).
    #[test]
    fn recv_data_did_not_grow() {
        assert_eq!(size_of::<RxFd>(), size_of::<SharedFd>());
        assert_eq!(size_of::<Recv<Vec<u8>>>(), 40);
        #[cfg(feature = "bytes")]
        assert_eq!(size_of::<Recv<bytes::BytesMut>>(), 48);
    }

    /// The `recvmsg` data holds one pointer to a pooled node (it held a pointer to a
    /// per-op box before, plus the box's own iovec `Vec`), so it still fits the 48-byte
    /// inline storage of the op slot with a `Vec` buffer.
    #[test]
    fn recv_msg_data_sizes() {
        assert_eq!(size_of::<RecvMsg<Vec<u8>>>(), 40);
        assert_eq!(size_of::<RecvMsgUnix<Vec<u8>>>(), 40);
    }
}
