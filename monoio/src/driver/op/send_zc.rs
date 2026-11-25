//! Zero-copy sends beyond the plain `write_zc` ([`super::send::SendZc`]): a send whose result
//! is handed out before the kernel released the buffer ([`SendZcFuture`], [`ZcPending`]),
//! `SEND_ZC` on a registered buffer, and `SENDMSG_ZC` for vectored sends.
//!
//! A zero-copy send posts two CQEs: the send result (with `IORING_CQE_F_MORE`), then a
//! notification (`IORING_CQE_F_NOTIF`) once the kernel no longer reads the buffer. A failed send
//! posts only the first one, without `F_MORE`.
//!
//! A dropped op, and one whose result [`SendZcFuture`] handed out, keeps its socket only until the
//! send result ([`OpAble::take_fd_guard`]): the bytes are in the socket's send queue then and the
//! kernel is done with the file (a future awaited to its end, which borrows the stream anyway,
//! keeps it until the notification). The buffer stays until
//! the notification, which comes once the peer acknowledged the bytes (or the socket dropped
//! them). Holding the socket longer would let a peer that stops reading keep a socket the
//! application dropped open for ever (no FIN, no orphan timeout), with the buffer (#1464).

use std::{
    fmt,
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
};

use io_uring::opcode;

use super::{
    super::shared_fd::{sqe_fd, SharedFd, TxFd},
    submit::SubmitResult,
    Op, OpAble, OpKind,
};
use crate::{
    buf::{IoBuf, IoVecBuf},
    driver::{
        fixed_buf::{on_current_ring, FixedIoBuf},
        msghdr_pool::PooledMsgHdr,
        uring::UringInner,
    },
    BufResult,
};

#[allow(deprecated)]
const NOSIGNAL: i32 = libc::MSG_NOSIGNAL;

/// Longest single `SEND_ZC`: 4 MiB (Z1-HARDEN, M4). A longer buffer sends at most this many
/// bytes per op and reports the short count, like `write`; the caller's write loop sends the
/// rest. A correctness limit, not tuning: the SQE length is a `u32` (4 GiB would truncate to 0),
/// and io_uring charges a non-registered `SEND_ZC`'s whole length against `RLIMIT_MEMLOCK` at
/// submission (`ENOMEM` beyond it), which 4 MiB stays far below on default limits.
pub const MAX_ZC_LEN: usize = 4 * 1024 * 1024;

/// `IORING_SEND_ZC_REPORT_USAGE` (Linux 6.2): the notification CQE says in its result whether
/// the kernel had to copy the data after all (`IORING_NOTIF_USAGE_ZC_COPIED`, counted by
/// [`zero_copy_usage`](crate::driver::zero_copy_usage)).
const ZC_REPORT_USAGE: u16 = 1 << 3;

/// The zero-copy flags of every SEND_ZC/SENDMSG_ZC: the usage report where the kernel has it
/// (older kernels fail the whole send with `EINVAL` on an unknown flag).
#[inline]
pub(crate) fn zc_flags() -> u16 {
    if crate::driver::kernel::has_zc_report_usage() {
        ZC_REPORT_USAGE
    } else {
        0
    }
}

/// `IORING_OP_SEND_ZC` of one buffer, optionally a registered one (`buf_index`).
pub(crate) struct SendZcBuf<T> {
    /// Holds a strong ref to the FD, preventing the file from being closed while the operation
    /// is in-flight. Counts as a send in flight on the socket. Taken at the send result (see the
    /// module docs): the bytes are queued in the socket then, so the count is never early.
    fd: Option<TxFd>,
    pub(crate) buf: T,
    /// The registered-buffer index (sets `IORING_RECVSEND_FIXED_BUF`), if the buffer is
    /// registered on this ring.
    buf_index: Option<u16>,
}

impl<T: IoBuf> Op<SendZcBuf<T>> {
    /// Zero-copy send of a plain buffer.
    pub(crate) fn send_zc_buf(fd: SharedFd, buf: T) -> SubmitResult<Self, T> {
        Op::submit_or_return(SendZcBuf {
            fd: Some(TxFd::new(fd)),
            buf,
            buf_index: None,
        })
        .map_err(|(e, d)| (e, d.buf))
    }
}

impl<T: FixedIoBuf> Op<SendZcBuf<T>> {
    /// Zero-copy send of a registered buffer. A buffer registered on another ring is sent like
    /// a plain one (its index means nothing to this ring).
    pub(crate) fn send_zc_fixed(fd: SharedFd, buf: T) -> SubmitResult<Self, T> {
        let buf_index = on_current_ring(&buf).then(|| buf.buf_index());
        Op::submit_or_return(SendZcBuf {
            fd: Some(TxFd::new(fd)),
            buf,
            buf_index,
        })
        .map_err(|(e, d)| (e, d.buf))
    }
}

impl<T: IoBuf> Op<SendZcBuf<T>> {
    /// Wait for both CQEs.
    pub(crate) async fn result(self) -> BufResult<usize, T> {
        let complete = self.await;
        (
            complete.meta.result.map(|v| v.into_inner() as _),
            complete.data.buf,
        )
    }
}

impl<T: IoBuf> OpAble for SendZcBuf<T> {
    const KIND: OpKind = OpKind::ZeroCopy;

    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        // At most `MAX_ZC_LEN` per op (the `u32` SQE length, `RLIMIT_MEMLOCK`); a longer
        // buffer reports that short count, like `write`.
        let len = self.buf.bytes_init().min(MAX_ZC_LEN) as u32;
        let ptr = self.buf.read_ptr();
        let fd = self
            .fd
            .as_ref()
            .expect("the socket guard is only taken after the send result");
        sqe_fd!(fd, |fd| opcode::SendZc::new(fd, ptr, len)
            .buf_index(self.buf_index)
            .flags(NOSIGNAL)
            .zc_flags(zc_flags())
            .build())
    }

    #[inline]
    fn take_fd_guard(&mut self) -> Option<TxFd> {
        self.fd.take()
    }
}

/// `IORING_OP_SENDMSG_ZC` with `MSG_NOSIGNAL`: on a connected socket (no address, no cmsgs;
/// `send_msg_zc`), or a UDP send with an optional address and cmsgs (`send_msg_zc_udp`).
pub(crate) struct SendMsgZc<T> {
    /// Holds a strong ref to the FD, preventing the file from being closed while the operation
    /// is in-flight. Counts as a send in flight on the socket (until the send result, see the
    /// module docs); on a UDP socket nothing reads that counter (no `try_send`), it only costs
    /// two atomic updates per send.
    fd: Option<TxFd>,
    /// The in-flight buffers; `msg` points at their iovecs.
    pub(crate) buf_vec: T,
    /// From the thread's free list: on the heap, so the kernel sees a stable address after
    /// the op moves, and owned by the op data, which the driver drops only after the last CQE
    /// (or at once if the SQE was never pushed). The kernel reads it until then.
    msg: PooledMsgHdr,
}

impl<T: IoVecBuf> Op<SendMsgZc<T>> {
    pub(crate) fn send_msg_zc(fd: SharedFd, buf_vec: T) -> SubmitResult<Self, T> {
        // A zeroed msghdr (no name, no control); `uring_op` sets the iovecs.
        let msg = PooledMsgHdr::take();
        Op::submit_or_return(SendMsgZc {
            fd: Some(TxFd::new(fd)),
            buf_vec,
            msg,
        })
        .map_err(|(e, d)| (e, d.buf_vec))
    }

    /// Wait for both CQEs.
    pub(crate) async fn result(self) -> BufResult<usize, T> {
        let complete = self.await;
        (
            complete.meta.result.map(|v| v.into_inner() as _),
            complete.data.buf_vec,
        )
    }
}

/// The control messages of one UDP zero-copy send, already resolved to the socket family (see
/// `UdpSocket::send_msg_zc`).
#[cfg(feature = "udp-zc")]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct UdpCtrl {
    /// `UDP_SEGMENT` (GSO): the kernel splits the payload into datagrams of this size.
    pub(crate) segment_size: Option<u16>,
    /// `IP_PKTINFO` (`ipi_spec_dst`) or `IPV6_PKTINFO` (`ipi6_addr`): the source address.
    pub(crate) src_ip: Option<std::net::IpAddr>,
    /// `IP_TOS` (`Some((true, tos))`) or `IPV6_TCLASS` (`Some((false, tclass))`).
    pub(crate) tos: Option<(bool, u8)>,
}

/// `CMSG_ALIGN`: Linux aligns cmsg headers and data to `sizeof(long)`.
#[cfg(feature = "udp-zc")]
const fn cmsg_align(n: usize) -> usize {
    let a = std::mem::size_of::<libc::c_long>();
    (n + a - 1) & !(a - 1)
}

/// `CMSG_LEN(n)`: header plus `n` data bytes (the value of `cmsg_len`).
#[cfg(feature = "udp-zc")]
const fn cmsg_len(n: usize) -> usize {
    cmsg_align(std::mem::size_of::<libc::cmsghdr>()) + n
}

/// `CMSG_SPACE(n)`: what one cmsg of `n` data bytes takes in the buffer.
#[cfg(feature = "udp-zc")]
const fn cmsg_space(n: usize) -> usize {
    cmsg_align(std::mem::size_of::<libc::cmsghdr>()) + cmsg_align(n)
}

// The largest set `encode_udp_ctrl` writes must fit the pool node's control area.
#[cfg(feature = "udp-zc")]
const _: () = assert!(
    cmsg_space(std::mem::size_of::<u16>())
        + cmsg_space(std::mem::size_of::<libc::in6_pktinfo>())
        + cmsg_space(std::mem::size_of::<libc::c_int>())
        <= crate::driver::msghdr_pool::CTRL_LEN
);

/// Write the cmsgs of `ctrl` into the node's control area and point `msg_control` at them
/// (null when there are none). The payload is not touched.
#[cfg(feature = "udp-zc")]
fn encode_udp_ctrl(msg: &mut PooledMsgHdr, ctrl: &UdpCtrl) {
    use crate::driver::msghdr_pool::CTRL_LEN;

    let base = msg.ctrl_ptr();
    let mut off = 0usize;
    let mut push = |level: libc::c_int, ty: libc::c_int, data: &[u8]| {
        let space = cmsg_space(data.len());
        // Never fails: the const assertion above covers the largest set.
        assert!(
            off + space <= CTRL_LEN,
            "cmsgs longer than the control area"
        );
        // SAFETY: `base` points at the node's `CTRL_LEN`-byte control area, which `msg` owns
        // and nothing else references; `off + space <= CTRL_LEN` (asserted) keeps the header
        // and the data inside it. `off` is a multiple of `CMSG_ALIGN` and the area is made of
        // `u64`s, so the header is aligned. The padding after the data is zeroed so no stale
        // bytes of an earlier op reach the kernel. The header fields are set one by one on the
        // zeroed header (musl's `cmsghdr` has a private padding field, so no struct literal).
        unsafe {
            let at = base.add(off);
            std::ptr::write_bytes(at, 0, space);
            let h = at.cast::<libc::cmsghdr>();
            (*h).cmsg_len = cmsg_len(data.len()) as _;
            (*h).cmsg_level = level;
            (*h).cmsg_type = ty;
            std::ptr::copy_nonoverlapping(data.as_ptr(), at.add(cmsg_len(0)), data.len());
        }
        off += space;
    };
    if let Some(seg) = ctrl.segment_size {
        push(libc::SOL_UDP, libc::UDP_SEGMENT, &seg.to_ne_bytes());
    }
    match ctrl.src_ip {
        Some(std::net::IpAddr::V4(ip)) => {
            let info = libc::in_pktinfo {
                ipi_ifindex: 0,
                ipi_spec_dst: libc::in_addr {
                    s_addr: u32::from_ne_bytes(ip.octets()),
                },
                ipi_addr: libc::in_addr { s_addr: 0 },
            };
            // SAFETY: `in_pktinfo` is plain old data without padding (3 × 4 bytes); viewing
            // it as bytes for the copy is sound.
            let bytes = unsafe {
                std::slice::from_raw_parts(
                    (&raw const info).cast::<u8>(),
                    std::mem::size_of::<libc::in_pktinfo>(),
                )
            };
            push(libc::IPPROTO_IP, libc::IP_PKTINFO, bytes);
        }
        Some(std::net::IpAddr::V6(ip)) => {
            let info = libc::in6_pktinfo {
                ipi6_addr: libc::in6_addr {
                    s6_addr: ip.octets(),
                },
                ipi6_ifindex: 0,
            };
            // SAFETY: `in6_pktinfo` is plain old data without padding (16 + 4 bytes); viewing
            // it as bytes for the copy is sound.
            let bytes = unsafe {
                std::slice::from_raw_parts(
                    (&raw const info).cast::<u8>(),
                    std::mem::size_of::<libc::in6_pktinfo>(),
                )
            };
            push(libc::IPPROTO_IPV6, libc::IPV6_PKTINFO, bytes);
        }
        None => {}
    }
    match ctrl.tos {
        Some((true, tos)) => push(
            libc::IPPROTO_IP,
            libc::IP_TOS,
            &libc::c_int::from(tos).to_ne_bytes(),
        ),
        Some((false, tclass)) => push(
            libc::IPPROTO_IPV6,
            libc::IPV6_TCLASS,
            &libc::c_int::from(tclass).to_ne_bytes(),
        ),
        None => {}
    }
    msg.set_control_len(off);
}

#[cfg(feature = "udp-zc")]
impl<T: IoVecBuf> Op<SendMsgZc<T>> {
    /// `SENDMSG_ZC` of a UDP datagram (or, with `UDP_SEGMENT`, a GSO batch of datagrams) to
    /// `dst` (`None`: the connected peer), with the control messages of `ctrl`.
    ///
    /// The address and the cmsgs are copied into the pooled node (a few dozen bytes, not
    /// payload); the iovecs stay the caller's (`buf_vec`), so the payload is not copied. The
    /// kernel reads the `msghdr`, the iovec array, the address, the cmsgs and the payload
    /// until the notification CQE; the node and `buf_vec` are in the op data, which the
    /// driver drops only after that CQE (`OpKind::ZeroCopy`, also when the future is dropped
    /// in flight), or at once if the SQE was never pushed.
    pub(crate) fn send_msg_zc_udp(
        fd: SharedFd,
        buf_vec: T,
        dst: Option<std::net::SocketAddr>,
        ctrl: &UdpCtrl,
    ) -> SubmitResult<Self, T> {
        let mut msg = PooledMsgHdr::take();
        if let Some(dst) = dst {
            let addr = socket2::SockAddr::from(dst);
            // SAFETY: `as_ptr` of the live `SockAddr` is readable for its `len` bytes;
            // `set_name` copies them before `addr` is dropped.
            unsafe { msg.set_name(addr.as_ptr().cast::<u8>(), addr.len()) };
        }
        encode_udp_ctrl(&mut msg, ctrl);
        Op::submit_or_return(SendMsgZc {
            fd: Some(TxFd::new(fd)),
            buf_vec,
            msg,
        })
        .map_err(|(e, d)| (e, d.buf_vec))
    }
}

impl<T: IoVecBuf> OpAble for SendMsgZc<T> {
    const KIND: OpKind = OpKind::ZeroCopy;

    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        let hdr = self.msg.get_mut();
        hdr.msg_iov = self.buf_vec.read_iovec_ptr() as *mut _;
        hdr.msg_iovlen = self.buf_vec.read_iovec_len() as _;
        let msg = self.msg.as_ptr();
        let fd = self
            .fd
            .as_ref()
            .expect("the socket guard is only taken after the send result");
        sqe_fd!(fd, |fd| opcode::SendMsgZc::new(fd, msg)
            .flags(NOSIGNAL as u32)
            .ioprio(zc_flags())
            .build())
    }

    #[inline]
    fn take_fd_guard(&mut self) -> Option<TxFd> {
        self.fd.take()
    }
}

enum FirstState<T: IoBuf> {
    /// Submitted; the op owns the buffer.
    Running(Op<SendZcBuf<T>>),
    /// Submission failed; returned on the first poll.
    Failed(io::Error, T),
    /// The output was returned.
    Done,
}

/// A zero-copy send that resolves with the send result as soon as the kernel posts it, made
/// by [`TcpStream::send_zc_early`](crate::net::TcpStream::send_zc_early) and
/// [`TcpStream::send_zc_fixed_early`](crate::net::TcpStream::send_zc_fixed_early).
///
/// Resolves to `(io::Result<usize>, ZcPending<T>)`: the bytes sent (or the error), and a
/// [`ZcPending`] that gives the buffer back once the kernel released it. `Unpin` and `'static`;
/// the SQE is pushed when the creating method is called. Dropping it before it resolved cancels
/// the send (with `async-cancel`) and keeps the buffer alive until the kernel is done.
#[must_use = "the op is already submitted; dropping this cancels it and loses the buffer"]
pub struct SendZcFuture<T: IoBuf>(FirstState<T>);

impl<T: IoBuf> SendZcFuture<T> {
    #[inline]
    pub(crate) fn new(submitted: SubmitResult<Op<SendZcBuf<T>>, T>) -> Self {
        Self(match submitted {
            Ok(op) => FirstState::Running(op),
            Err((e, buf)) => FirstState::Failed(e, buf),
        })
    }

    /// Whether the result was returned.
    #[inline]
    pub fn is_terminated(&self) -> bool {
        matches!(self.0, FirstState::Done)
    }

    /// Ask the kernel to cancel the send (best effort). Keep polling: the result is then
    /// `ECANCELED`, or the send if it was already done.
    pub fn cancel(&self) {
        if let FirstState::Running(op) = &self.0 {
            // SAFETY: `op` is alive and unfinished, so its slab slot still belongs to it.
            unsafe { op.op_canceller().cancel() }
        }
    }
}

impl<T: IoBuf> Future for SendZcFuture<T> {
    type Output = (io::Result<usize>, ZcPending<T>);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.0 {
            FirstState::Running(op) => {
                let first = ready!(UringInner::poll_zc_first(&op.driver.0, op.index, cx));
                let FirstState::Running(mut op) = std::mem::replace(&mut this.0, FirstState::Done)
                else {
                    unreachable!()
                };
                let res = first.meta.result.map(|v| v.into_inner() as usize);
                let pending = if first.done {
                    // The slot is free: the kernel holds nothing any more.
                    op.index = usize::MAX;
                    let buf = op
                        .data
                        .take()
                        .expect("op data is present until completion")
                        .buf;
                    PendingState::Ready(buf)
                } else {
                    // The send is done: the socket may close (see the module docs); the buffer
                    // stays in the op until the notification.
                    drop(op.data.as_mut().and_then(OpAble::take_fd_guard));
                    PendingState::Waiting(op)
                };
                Poll::Ready((res, ZcPending(pending)))
            }
            FirstState::Failed(..) => match std::mem::replace(&mut this.0, FirstState::Done) {
                FirstState::Failed(e, buf) => {
                    Poll::Ready((Err(e), ZcPending(PendingState::Ready(buf))))
                }
                _ => unreachable!(),
            },
            FirstState::Done => panic!("SendZcFuture polled after completion"),
        }
    }
}

impl<T: IoBuf> fmt::Debug for SendZcFuture<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match self.0 {
            FirstState::Running(_) => "Running",
            FirstState::Failed(..) => "Failed",
            FirstState::Done => "Done",
        };
        f.debug_struct("SendZcFuture")
            .field("state", &state)
            .finish()
    }
}

enum PendingState<T: IoBuf> {
    /// The kernel may still read the buffer; the op owns it.
    Waiting(Op<SendZcBuf<T>>),
    /// Released; returned on the next poll.
    Ready(T),
    /// The buffer was returned.
    Done,
}

/// The buffer of a [`SendZcFuture`] whose send is done, but which the kernel may still read
/// (zero-copy: the NIC may still be sending from it).
///
/// A future resolving to the buffer once the kernel released it (the notification CQE).
/// `Unpin` and `'static`. Dropping it is fine: the runtime then keeps the buffer until the
/// notification and drops it after, without pushing a cancel.
#[must_use = "dropping this frees the buffer only after the kernel released it"]
pub struct ZcPending<T: IoBuf>(PendingState<T>);

impl<T: IoBuf> ZcPending<T> {
    /// Whether the kernel released the buffer already (polling then resolves at once). After
    /// a `false`, poll (or await) to learn when it is.
    pub fn is_released(&self) -> bool {
        match &self.0 {
            PendingState::Waiting(op) => UringInner::zc_released(&op.driver.0, op.index),
            PendingState::Ready(_) => true,
            PendingState::Done => false,
        }
    }

    /// Whether the buffer was returned.
    #[inline]
    pub fn is_terminated(&self) -> bool {
        matches!(self.0, PendingState::Done)
    }
}

impl<T: IoBuf> Future for ZcPending<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let this = self.get_mut();
        match &mut this.0 {
            PendingState::Waiting(op) => {
                ready!(UringInner::poll_zc_notif(&op.driver.0, op.index, cx));
                let PendingState::Waiting(mut op) =
                    std::mem::replace(&mut this.0, PendingState::Done)
                else {
                    unreachable!()
                };
                op.index = usize::MAX;
                let buf = op
                    .data
                    .take()
                    .expect("op data is present until completion")
                    .buf;
                Poll::Ready(buf)
            }
            PendingState::Ready(_) => match std::mem::replace(&mut this.0, PendingState::Done) {
                PendingState::Ready(buf) => Poll::Ready(buf),
                _ => unreachable!(),
            },
            PendingState::Done => panic!("ZcPending polled after completion"),
        }
    }
}

impl<T: IoBuf> fmt::Debug for ZcPending<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match self.0 {
            PendingState::Waiting(_) => "Waiting",
            PendingState::Ready(_) => "Ready",
            PendingState::Done => "Done",
        };
        f.debug_struct("ZcPending").field("state", &state).finish()
    }
}

#[cfg(all(test, feature = "udp-zc"))]
// `msg_controllen` is `size_t` on glibc but `socklen_t` on musl: the `as usize` casts are
// needed for the latter.
#[allow(clippy::unnecessary_cast)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    use super::{cmsg_len, cmsg_space, encode_udp_ctrl, UdpCtrl};
    use crate::driver::msghdr_pool::{PooledMsgHdr, CTRL_LEN};

    #[test]
    fn cmsg_len_and_space_match_libc() {
        for n in 0..=40usize {
            // SAFETY: `CMSG_LEN`/`CMSG_SPACE` are pure arithmetic on their argument and read no
            // memory (libc declares them `unsafe` only because the C macros are).
            let (len, space) = unsafe { (libc::CMSG_LEN(n as _), libc::CMSG_SPACE(n as _)) };
            assert_eq!(cmsg_len(n), len as usize, "CMSG_LEN({n})");
            assert_eq!(cmsg_space(n), space as usize, "CMSG_SPACE({n})");
        }
    }

    /// One parsed cmsg: level, type and data bytes.
    type Parsed = (libc::c_int, libc::c_int, Vec<u8>);

    /// Walk the cmsgs of `msg` with the libc macros.
    fn parse(msg: &PooledMsgHdr) -> Vec<Parsed> {
        let hdr = msg.hdr();
        let mut out = Vec::new();
        // SAFETY: `hdr` is the live `msghdr` of `msg`; `encode_udp_ctrl` pointed `msg_control`
        // at the node's control area (or left it null with length 0), which `msg` owns and
        // nothing writes while we read. `CMSG_FIRSTHDR`/`CMSG_NXTHDR` only return headers that
        // lie inside `msg_control[..msg_controllen]` (or null); each header's `cmsg_len` was
        // written by `encode_udp_ctrl` and keeps its data inside that area, so reading the
        // header and its `cmsg_len - CMSG_LEN(0)` data bytes stays in bounds.
        unsafe {
            let mut c = libc::CMSG_FIRSTHDR(hdr);
            while !c.is_null() {
                let data_len = (*c).cmsg_len as usize - libc::CMSG_LEN(0) as usize;
                let data = std::slice::from_raw_parts(libc::CMSG_DATA(c), data_len).to_vec();
                out.push(((*c).cmsg_level, (*c).cmsg_type, data));
                c = libc::CMSG_NXTHDR(hdr, c);
            }
        }
        out
    }

    fn int_bytes(v: libc::c_int) -> Vec<u8> {
        v.to_ne_bytes().to_vec()
    }

    #[test]
    fn encode_v4_all_three() {
        let mut msg = PooledMsgHdr::take();
        let ctrl = UdpCtrl {
            segment_size: Some(1200),
            src_ip: Some(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))),
            tos: Some((true, 2)),
        };
        encode_udp_ctrl(&mut msg, &ctrl);
        let expect_len = cmsg_space(size_of::<u16>())
            + cmsg_space(size_of::<libc::in_pktinfo>())
            + cmsg_space(size_of::<libc::c_int>());
        assert!(expect_len <= CTRL_LEN);
        assert!(!msg.hdr().msg_control.is_null());
        assert_eq!(msg.hdr().msg_controllen as usize, expect_len);

        let cmsgs = parse(&msg);
        assert_eq!(cmsgs.len(), 3, "{cmsgs:?}");
        assert_eq!(
            cmsgs[0],
            (
                libc::SOL_UDP,
                libc::UDP_SEGMENT,
                1200u16.to_ne_bytes().to_vec()
            )
        );
        let (level, ty, data) = &cmsgs[1];
        assert_eq!((*level, *ty), (libc::IPPROTO_IP, libc::IP_PKTINFO));
        assert_eq!(data.len(), size_of::<libc::in_pktinfo>());
        // SAFETY: `data` holds exactly `size_of::<in_pktinfo>()` bytes (asserted above);
        // `read_unaligned` copies them into a plain-old-data struct, valid for any bytes.
        let info = unsafe { data.as_ptr().cast::<libc::in_pktinfo>().read_unaligned() };
        assert_eq!(info.ipi_ifindex, 0);
        assert_eq!(info.ipi_spec_dst.s_addr.to_ne_bytes(), [127, 0, 0, 2]);
        assert_eq!(info.ipi_addr.s_addr, 0);
        assert_eq!(cmsgs[2], (libc::IPPROTO_IP, libc::IP_TOS, int_bytes(2)));
    }

    #[test]
    fn encode_v6_all_three() {
        let mut msg = PooledMsgHdr::take();
        let ip = Ipv6Addr::new(0xfd00, 1, 2, 3, 4, 5, 6, 7);
        let ctrl = UdpCtrl {
            segment_size: Some(1400),
            src_ip: Some(IpAddr::V6(ip)),
            tos: Some((false, 3)),
        };
        encode_udp_ctrl(&mut msg, &ctrl);
        let expect_len = cmsg_space(size_of::<u16>())
            + cmsg_space(size_of::<libc::in6_pktinfo>())
            + cmsg_space(size_of::<libc::c_int>());
        assert!(expect_len <= CTRL_LEN);
        assert!(!msg.hdr().msg_control.is_null());
        assert_eq!(msg.hdr().msg_controllen as usize, expect_len);

        let cmsgs = parse(&msg);
        assert_eq!(cmsgs.len(), 3, "{cmsgs:?}");
        assert_eq!(
            cmsgs[0],
            (
                libc::SOL_UDP,
                libc::UDP_SEGMENT,
                1400u16.to_ne_bytes().to_vec()
            )
        );
        let (level, ty, data) = &cmsgs[1];
        assert_eq!((*level, *ty), (libc::IPPROTO_IPV6, libc::IPV6_PKTINFO));
        assert_eq!(data.len(), size_of::<libc::in6_pktinfo>());
        // SAFETY: `data` holds exactly `size_of::<in6_pktinfo>()` bytes (asserted above);
        // `read_unaligned` copies them into a plain-old-data struct, valid for any bytes.
        let info = unsafe { data.as_ptr().cast::<libc::in6_pktinfo>().read_unaligned() };
        assert_eq!(info.ipi6_addr.s6_addr, ip.octets());
        assert_eq!(info.ipi6_ifindex, 0);
        assert_eq!(
            cmsgs[2],
            (libc::IPPROTO_IPV6, libc::IPV6_TCLASS, int_bytes(3))
        );
    }

    /// Each cmsg alone, so no one of them depends on another's position.
    #[test]
    fn encode_single_cmsgs() {
        let cases: [(UdpCtrl, Parsed); 3] = [
            (
                UdpCtrl {
                    segment_size: Some(9),
                    ..Default::default()
                },
                (
                    libc::SOL_UDP,
                    libc::UDP_SEGMENT,
                    9u16.to_ne_bytes().to_vec(),
                ),
            ),
            (
                UdpCtrl {
                    tos: Some((true, 1)),
                    ..Default::default()
                },
                (libc::IPPROTO_IP, libc::IP_TOS, int_bytes(1)),
            ),
            (
                UdpCtrl {
                    tos: Some((false, 2)),
                    ..Default::default()
                },
                (libc::IPPROTO_IPV6, libc::IPV6_TCLASS, int_bytes(2)),
            ),
        ];
        for (ctrl, expect) in cases {
            let mut msg = PooledMsgHdr::take();
            encode_udp_ctrl(&mut msg, &ctrl);
            assert_eq!(
                msg.hdr().msg_controllen as usize,
                cmsg_space(expect.2.len())
            );
            assert_eq!(parse(&msg), vec![expect]);
        }
    }

    /// No cmsgs: `msg_control` stays null, also on a node that carried cmsgs before.
    #[test]
    fn encode_none_leaves_control_null() {
        for _ in 0..2 {
            let mut msg = PooledMsgHdr::take();
            encode_udp_ctrl(&mut msg, &UdpCtrl::default());
            assert!(msg.hdr().msg_control.is_null());
            assert_eq!(msg.hdr().msg_controllen, 0);
            assert!(parse(&msg).is_empty());
            drop(msg);

            // Fill a node with cmsgs and drop it last, so the next round takes it back from
            // the pool (the list is LIFO).
            let mut msg = PooledMsgHdr::take();
            encode_udp_ctrl(
                &mut msg,
                &UdpCtrl {
                    segment_size: Some(1),
                    src_ip: Some(IpAddr::V6(Ipv6Addr::LOCALHOST)),
                    tos: Some((false, 1)),
                },
            );
            assert!(!msg.hdr().msg_control.is_null());
            drop(msg);
        }
    }
}

#[cfg(test)]
mod fixed_sqe_tests {
    //! STIER-FIXED: a registered buffer's `SEND_ZC` names the buffer (`buf_index`) and sends
    //! exactly the view's bytes; only on the ring the buffer is registered on.
    use std::os::fd::IntoRawFd;

    use super::*;
    use crate::{
        driver::IoUringDriver,
        uring::{FixedBufPool, FrozenFixedBuf},
        RuntimeBuilder,
    };

    /// `IORING_RECVSEND_FIXED_BUF`, in the SQE's `ioprio` of a send.
    const FIXED_BUF: u16 = 1 << 2;

    /// (opcode, ioprio, addr, len, buf_index) of the SQE `data` builds.
    fn sqe_of(mut data: impl OpAble) -> (u8, u16, u64, u32, u16) {
        let entry = data.uring_op();
        // SAFETY: `Entry` is `repr(C)` around the 64-byte `io_uring_sqe`; the fields read are at
        // their kernel ABI offsets (opcode 0, ioprio 2, addr 16, len 24, buf_index 40), inside it.
        unsafe {
            let p = (&entry as *const io_uring::squeue::Entry).cast::<u8>();
            (
                *p,
                p.add(2).cast::<u16>().read_unaligned(),
                p.add(16).cast::<u64>().read_unaligned(),
                p.add(24).cast::<u32>().read_unaligned(),
                p.add(40).cast::<u16>().read_unaligned(),
            )
        }
    }

    #[test]
    fn fixed_send_zc_names_the_buffer_on_its_ring() {
        // `SharedFd` closes its fd when dropped.
        let fd = || {
            let devnull = std::fs::File::open("/dev/null").unwrap();
            SharedFd::new_without_register(devnull.into_raw_fd())
        };
        let mut rt = RuntimeBuilder::<IoUringDriver>::new().build().unwrap();
        let Ok(pool) = FixedBufPool::new_in(rt.driver(), 2, 4096) else {
            return;
        };
        let mut buf = pool.get().unwrap();
        buf.extend_from_slice(&[7; 4096]);
        let index = buf.buf_index();
        let view = buf.freeze().slice(100..1100);
        let addr = view.read_ptr() as u64;
        // As `Op::send_zc_fixed` decides it.
        let build = |view: FrozenFixedBuf| SendZcBuf {
            fd: Some(TxFd::new(fd())),
            buf_index: on_current_ring(&view).then(|| view.buf_index()),
            buf: view,
        };
        let (op, ioprio, a, len, i) = rt.block_on(async { sqe_of(build(view.clone())) });
        assert_eq!(op, opcode::SendZc::CODE);
        assert_eq!(ioprio & FIXED_BUF, FIXED_BUF, "registered buffer flag");
        assert_eq!((a, len, i), (addr, 1000, index));
        // Off its ring the index means nothing: a plain SEND_ZC of the same bytes.
        let (op, ioprio, a, len, _) = sqe_of(build(view));
        assert_eq!(op, opcode::SendZc::CODE);
        assert_eq!(ioprio & FIXED_BUF, 0);
        assert_eq!((a, len), (addr, 1000));
    }
}
