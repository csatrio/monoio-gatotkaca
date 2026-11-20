use std::io;

use super::{super::shared_fd::SharedFd, Op, OpAble, OpKind};
use crate::driver::shared_fd::{sqe_fd, FdRef};

pub(crate) struct PollAdd {
    /// Holds a strong ref to the FD, preventing the file from being closed
    /// while the operation is in-flight.
    fd: SharedFd,
    // true: read; false: write
    is_read: bool,
}

impl Op<PollAdd> {
    pub(crate) fn poll_read(fd: &SharedFd) -> io::Result<Op<PollAdd>> {
        Op::submit_with(PollAdd {
            fd: fd.clone(),
            is_read: true,
        })
    }

    pub(crate) fn poll_write(fd: &SharedFd) -> io::Result<Op<PollAdd>> {
        Op::submit_with(PollAdd {
            fd: fd.clone(),
            is_read: false,
        })
    }

    pub(crate) async fn wait(self) -> io::Result<()> {
        let complete = self.await;
        complete.meta.result.map(|_| ())
    }
}

impl OpAble for PollAdd {
    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        use io_uring::opcode;

        sqe_fd!(self.fd, |fd| opcode::PollAdd::new(
            fd,
            if self.is_read {
                libc::POLLIN as _
            } else {
                libc::POLLOUT as _
            },
        )
        .build())
    }
}

/// A readiness poll that stays armed: `IORING_OP_POLL_ADD` with `IORING_POLL_ADD_MULTI`
/// (5.13+), driven by a [`MultishotOp`](super::multishot::MultishotOp). Each wakeup of the
/// socket posts a CQE carrying the `poll(2)` mask; the CQE without `F_MORE` ends it (on a
/// kernel without multishot poll that is the first and only one).
///
/// It names the file by [`FdRef`], not by a [`SharedFd`]: the op is owned by the readiness
/// state inside the `SharedFd` itself (see `driver/readiness.rs`), and a `SharedFd` here would
/// keep its own state alive. The fd outlives the op in the kernel: the readiness state drops
/// (and cancels) its ops before the fd's close is pushed, and the kernel holds its own file
/// reference while the poll is armed.
pub(crate) struct PollMulti {
    fd: FdRef,
    mask: u32,
}

impl PollMulti {
    pub(crate) fn new(fd: FdRef, mask: u32) -> Self {
        Self { fd, mask }
    }
}

impl OpAble for PollMulti {
    const KIND: OpKind = OpKind::Multishot;

    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        use io_uring::{opcode, types};

        let multi = multishot_poll_supported();
        match self.fd {
            FdRef::Raw(fd) => opcode::PollAdd::new(types::Fd(fd), self.mask)
                .multi(multi)
                .build(),
            FdRef::Fixed(slot) => opcode::PollAdd::new(types::Fixed(slot), self.mask)
                .multi(multi)
                .build(),
        }
    }
}

/// `IORING_POLL_ADD_MULTI` exists (Linux 5.13+). Without it the poll is single-shot and the
/// readiness state re-arms it after each event.
#[inline]
pub(crate) fn multishot_poll_supported() -> bool {
    #[cfg(feature = "min-kernel-6-1")]
    {
        true
    }
    #[cfg(not(feature = "min-kernel-6-1"))]
    {
        crate::driver::kernel::kernel_support().version >= (5, 13)
    }
}
