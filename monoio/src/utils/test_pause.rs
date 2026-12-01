//! A forced interleaving for the lost-wakeup tests of the event channel and the remote-waker
//! queue: a sender held inside its `GkWaker::unpark`, right after it rang. In the field that is a
//! sender preempted there. Test builds only; does nothing on a thread that did not set [`PAUSE`].

use std::{
    cell::RefCell,
    os::fd::RawFd,
    sync::mpsc::{Receiver, Sender},
};

thread_local! {
    /// Set by a test on the one thread it wants to stop: it reports on the first channel and
    /// waits for the second.
    pub(crate) static PAUSE: RefCell<Option<(Sender<()>, Receiver<()>)>> =
        const { RefCell::new(None) };
}

/// Called by the `unpark`s under test after they rang.
pub(crate) fn after_ring() {
    let pause = PAUSE.try_with(|p| p.borrow_mut().take()).ok().flatten();
    if let Some((reached, resume)) = pause {
        reached.send(()).unwrap();
        resume.recv().unwrap();
    }
}

/// What a parked receiver does: block until the eventfd `fd` was written. A lost wakeup fails the
/// test: natively after the poll's timeout, under miri (which has no `poll` for this) as a
/// deadlock report from the blocking read.
pub(crate) fn sleep_on(fd: RawFd) {
    #[cfg(not(miri))]
    {
        let mut p = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid `pollfd`.
        let ready = unsafe { libc::poll(&mut p, 1, 10_000) };
        assert_eq!(ready, 1, "lost wakeup: nobody rang the sleeping receiver");
    }
    let mut count = [0u8; 8];
    // SAFETY: reads 8 bytes into an 8-byte buffer.
    let read = unsafe { libc::read(fd, count.as_mut_ptr().cast(), 8) };
    assert_eq!(read, 8);
}
