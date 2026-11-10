//! `mio::unix::pipe` over `std::fs::File` (see the module docs of `net::sys`): `read` is one
//! `read(2)`, `write` one `write(2)`, `write_vectored` one `writev(2)`.

use std::fs::File;
use std::io;
use std::os::fd::{FromRawFd, OwnedFd};

use super::{read_by_ref, std_wrapper, write_by_ref};

std_wrapper!(
    /// The write end of a pipe (mio's `pipe::Sender`).
    Sender,
    File
);
write_by_ref!(Sender);

std_wrapper!(
    /// The read end of a pipe (mio's `pipe::Receiver`).
    Receiver,
    File
);
read_by_ref!(Receiver);

/// `pipe2(2)` with `O_NONBLOCK | O_CLOEXEC` (mio's `pipe::new`).
pub(crate) fn new() -> io::Result<(Sender, Receiver)> {
    let mut fds: [libc::c_int; 2] = [-1, -1];
    // SAFETY: `fds` is a valid array of two ints for the kernel to fill.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `pipe2` succeeded, so both fds are open and owned by nobody else.
    let (r, w) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    Ok((Sender::from_std(w.into()), Receiver::from_std(r.into())))
}
