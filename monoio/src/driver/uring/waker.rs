//! Waking a parked driver from another thread.
//!
//! A parked driver sleeps in `io_uring_enter`. The waker posts a CQE straight into its ring
//! with `IORING_REGISTER_SEND_MSG_RING` (Linux 6.13+): one syscall from any thread, no ring of
//! its own needed. The CQE lands directly in the target's CQ; the eventfd path instead wakes a
//! poll on the eventfd, retries the pending read through task work and re-arms the read before
//! the next sleep (`wake_latency`: about 1 µs less per wake, -15%). A `DEFER_TASKRUN` ring
//! gets a remote `MSG_RING` through task work too, which there saved 2-4% of the median and
//! raised the 99.9th percentile four- to sixfold, so such rings keep an
//! `IORING_OP_FUTEX_WAIT` armed instead (Linux 6.7+; the waker stores to the futex word and
//! calls `FUTEX_WAKE`, which skips the eventfd's read retry), and kernels without either use
//! the eventfd.

use std::{
    os::unix::prelude::{AsRawFd, RawFd},
    sync::{
        atomic::{AtomicBool, AtomicU32, Ordering},
        RwLock,
    },
};

use crate::driver::unpark::Unpark;

/// `user_data` of the wake CQE posted into the driver's ring. The driver ignores it: the CQE
/// only ends the wait.
pub(crate) const REMOTE_WAKE_USERDATA: u64 = u64::MAX - 3;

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
    /// The driver waits on `futex` instead of the eventfd (a `DEFER_TASKRUN` ring on Linux
    /// 6.7+). The driver keeps a `FUTEX_WAIT` armed while the word is 0 and stores 0 when the
    /// wait completes; a waker stores 1 and wakes it.
    pub(crate) use_futex: bool,
    pub(crate) futex: AtomicU32,
}

impl EventWaker {
    pub(crate) fn new(file: std::fs::File, ring: Option<RawFd>, use_futex: bool) -> Self {
        Self {
            raw: file.as_raw_fd(),
            _file: file,
            awake: AtomicBool::new(true),
            ring: ring.map(RwLock::new),
            use_futex,
            futex: AtomicU32::new(0),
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
        if self.use_futex {
            self.futex.store(1, Ordering::Release);
            // SAFETY: a futex wake on a live `u32` of this process.
            unsafe {
                libc::syscall(
                    libc::SYS_futex,
                    self.futex.as_ptr(),
                    libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG,
                    1,
                )
            };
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
        let ring = ring.read().unwrap_or_else(|e| e.into_inner());
        // The driver is gone: nobody to wake.
        if *ring < 0 {
            return true;
        }
        crate::driver::doorbell::send_msg_ring(*ring, REMOTE_WAKE_USERDATA)
    }

    /// The driver is closing its ring: wakers must not post to the fd any more.
    pub(crate) fn close_ring(&self) {
        if let Some(ring) = &self.ring {
            *ring.write().unwrap_or_else(|e| e.into_inner()) = -1;
        }
    }
}

/// The driver as a task: the waker `thread::publish_driver_waker` passes to the waker queue's
/// `poll_recv`.
#[cfg(feature = "sync")]
impl std::task::Wake for EventWaker {
    fn wake(self: std::sync::Arc<Self>) {
        let _ = EventWaker::wake(&self);
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        let _ = EventWaker::wake(self);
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
        let _ = EventWaker::wake(&self.0);
        #[cfg(test)]
        crate::utils::test_pause::after_ring();
    }
}

#[cfg(feature = "sync")]
impl adaptif_gatotkaca_utils::GkAsyncWaker for DriverWaker {
    /// Nothing to remember: the driver waits on the eventfd, not on a task. (The task waker still
    /// has to wake the driver: see `thread::publish_driver_waker`.)
    #[inline]
    fn register(&mut self, _waker: &std::task::Waker) {}
}
