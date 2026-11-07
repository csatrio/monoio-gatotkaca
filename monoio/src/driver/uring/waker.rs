//! Waking a parked driver from another thread.
//!
//! A parked driver sleeps in `io_uring_enter`. The waker posts a CQE straight into its ring
//! with `IORING_REGISTER_SEND_MSG_RING` (Linux 6.13+): one syscall from any thread, no ring of
//! its own needed. The CQE lands directly in the target's CQ; the eventfd path instead wakes a
//! poll on the eventfd, retries the pending read through task work and re-arms the read before
//! the next sleep (`wake_latency`: about 1 µs less per wake, -15%). A `DEFER_TASKRUN` ring
//! gets a remote `MSG_RING` through task work too, which there saved 2-4% of the median and
//! raised the 99.9th percentile four- to sixfold, so such rings and kernels before 6.13 use
//! the eventfd.

use std::{
    os::unix::prelude::{AsRawFd, RawFd},
    sync::{
        atomic::{AtomicBool, AtomicU8, Ordering},
        RwLock,
    },
};

use crate::driver::unpark::Unpark;

/// `user_data` of the wake CQE posted into the driver's ring. The driver ignores it: the CQE
/// only ends the wait.
pub(crate) const REMOTE_WAKE_USERDATA: u64 = u64::MAX - 3;

/// `IORING_REGISTER_SEND_MSG_RING`: run one `MSG_RING` SQE without a source ring.
const REGISTER_SEND_MSG_RING: libc::c_uint = 31;

/// Whether the kernel has `IORING_REGISTER_SEND_MSG_RING`, probed by the first wake.
static SEND_MSG_RING: AtomicU8 = AtomicU8::new(UNKNOWN);
const UNKNOWN: u8 = 0;
const SUPPORTED: u8 = 1;
const UNSUPPORTED: u8 = 2;

pub(crate) struct EventWaker {
    // RawFd
    raw: RawFd,
    // File hold the ownership of fd, only useful when drop
    _file: std::fs::File,
    // Atomic awake status
    pub(crate) awake: AtomicBool,
    /// The driver's ring fd to post wakes to (`None`: always use the eventfd), `-1` once the
    /// driver closes it. A waker holds the read lock while it posts, so the fd number cannot
    /// be closed (and reused) under it.
    ring: Option<RwLock<RawFd>>,
}

impl EventWaker {
    pub(crate) fn new(file: std::fs::File, ring: Option<RawFd>) -> Self {
        Self {
            raw: file.as_raw_fd(),
            _file: file,
            awake: AtomicBool::new(true),
            ring: ring.map(RwLock::new),
        }
    }

    pub(crate) fn wake(&self) -> std::io::Result<()> {
        // Skip wake if already awake
        if self.awake.load(Ordering::Acquire) {
            return Ok(());
        }
        if self.post_to_ring() {
            return Ok(());
        }
        // Write data into EventFd to wake the executor.
        let buf = 0x1u64.to_ne_bytes();
        unsafe {
            // SAFETY: Writing number to eventfd is thread safe.
            libc::write(self.raw, buf.as_ptr().cast(), buf.len());
            Ok(())
        }
    }

    /// Post the wake CQE into the driver's ring. `false`: use the eventfd instead (the kernel
    /// lacks the call, or it failed).
    fn post_to_ring(&self) -> bool {
        let Some(ring) = &self.ring else {
            return false;
        };
        if SEND_MSG_RING.load(Ordering::Relaxed) == UNSUPPORTED {
            return false;
        }
        let ring = ring.read().unwrap_or_else(|e| e.into_inner());
        // The driver is gone: nobody to wake.
        if *ring < 0 {
            return true;
        }
        let sqe = io_uring::opcode::MsgRingData::new(
            io_uring::types::Fd(*ring),
            0,
            REMOTE_WAKE_USERDATA,
            None,
        )
        .build();
        // SAFETY: `sqe` is a valid, initialised SQE (`squeue::Entry` is `repr(C)` around
        // `io_uring_sqe`), read by the kernel during the call; the ring fd is open while the
        // read lock is held.
        let ret = unsafe {
            libc::syscall(
                libc::SYS_io_uring_register,
                -1,
                REGISTER_SEND_MSG_RING,
                &sqe as *const io_uring::squeue::Entry,
                1,
            )
        };
        if ret >= 0 {
            SEND_MSG_RING.store(SUPPORTED, Ordering::Relaxed);
            return true;
        }
        // An old kernel rejects the opcode (`EINVAL`); remember that only before the first
        // success, so a later failure of a working call (target exiting) is just a fallback.
        if SEND_MSG_RING.load(Ordering::Relaxed) == UNKNOWN {
            SEND_MSG_RING.store(UNSUPPORTED, Ordering::Relaxed);
        }
        false
    }

    /// The driver is closing its ring: wakers must not post to the fd any more.
    pub(crate) fn close_ring(&self) {
        if let Some(ring) = &self.ring {
            *ring.write().unwrap_or_else(|e| e.into_inner()) = -1;
        }
    }
}

impl AsRawFd for EventWaker {
    fn as_raw_fd(&self) -> RawFd {
        self.raw
    }
}

#[derive(Clone)]
pub struct UnparkHandle(pub(crate) std::sync::Weak<EventWaker>);

impl Unpark for UnparkHandle {
    fn unpark(&self) -> std::io::Result<()> {
        if let Some(w) = self.0.upgrade() {
            w.wake()
        } else {
            Ok(())
        }
    }
}

/// The waker of a runtime's remote-waker queue (`GkTreiberChannel`): the driver publishes it
/// before it sleeps, and the first thread that queues a waker after that writes the eventfd.
/// A thread that finds it published while the driver is awake again skips the write (the
/// driver drains before it sleeps again).
#[cfg(feature = "sync")]
pub(crate) struct DriverWaker(pub(crate) std::sync::Arc<EventWaker>);

#[cfg(feature = "sync")]
impl adaptif_gatotkaca_utils::GkWaker for DriverWaker {
    #[inline]
    fn prepare(&mut self) {}

    /// Never used: the driver does not block on the channel.
    fn park(&self, timeout: Option<std::time::Duration>) {
        let step = std::time::Duration::from_micros(200);
        std::thread::sleep(timeout.map_or(step, |t| t.min(step)));
    }

    #[inline]
    fn unpark(&self) {
        let _ = self.0.wake();
    }
}

#[cfg(feature = "sync")]
impl adaptif_gatotkaca_utils::GkAsyncWaker for DriverWaker {
    /// Nothing to remember: the driver waits on the eventfd, not on a task.
    #[inline]
    fn register(&mut self, _waker: &std::task::Waker) {}
}
