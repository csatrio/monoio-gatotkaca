//! Readiness bits of a socket, as reported by the readiness API
//! (`TcpStream::poll_read_ready` and friends).

use std::{fmt, ops};

/// A set of readiness events of a socket. Shaped like tokio's `Ready`.
///
/// Readiness is a hint: a set bit means the kernel reported the event since the bit was last
/// cleared, not that the next syscall will succeed. After a `WouldBlock` from a direct
/// syscall, hand the `Ready` you got back to `clear_readiness`, then poll again.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Ready(u8);

const READABLE: u8 = 0b0_0001;
const WRITABLE: u8 = 0b0_0010;
const READ_CLOSED: u8 = 0b0_0100;
const WRITE_CLOSED: u8 = 0b0_1000;
const ERROR: u8 = 0b1_0000;

impl Ready {
    /// No event.
    pub const EMPTY: Ready = Ready(0);
    /// Data can be read (`POLLIN`).
    pub const READABLE: Ready = Ready(READABLE);
    /// Data can be written (`POLLOUT`).
    pub const WRITABLE: Ready = Ready(WRITABLE);
    /// The read side is shut down (`POLLRDHUP` or `POLLHUP`): reads return what is queued,
    /// then EOF. Sticky: `clear_readiness` does not clear it.
    pub const READ_CLOSED: Ready = Ready(READ_CLOSED);
    /// The write side is shut down (`POLLHUP`). Sticky like [`READ_CLOSED`](Self::READ_CLOSED).
    pub const WRITE_CLOSED: Ready = Ready(WRITE_CLOSED);
    /// The socket has a pending error (`POLLERR`); the next syscall returns it.
    pub const ERROR: Ready = Ready(ERROR);
    /// All of the above.
    pub const ALL: Ready = Ready(READABLE | WRITABLE | READ_CLOSED | WRITE_CLOSED | ERROR);

    /// The bits of the read direction: what `poll_read_ready` waits for.
    pub(crate) const READ_MASK: Ready = Ready(READABLE | READ_CLOSED | ERROR);
    /// The bits of the write direction: what `poll_write_ready` waits for.
    pub(crate) const WRITE_MASK: Ready = Ready(WRITABLE | WRITE_CLOSED | ERROR);

    /// The bits, for an atomic cache (`driver/readiness.rs`).
    #[inline]
    pub(crate) const fn as_u8(self) -> u8 {
        self.0
    }

    /// See [`as_u8`](Self::as_u8).
    #[inline]
    pub(crate) const fn from_u8(bits: u8) -> Ready {
        Ready(bits & Ready::ALL.0)
    }

    /// The readiness of a `poll(2)` event mask (as posted by `IORING_OP_POLL_ADD`).
    pub(crate) fn from_poll_mask(mask: u32) -> Ready {
        let mut bits = 0;
        if mask & (libc::POLLIN | libc::POLLPRI) as u32 != 0 {
            bits |= READABLE;
        }
        if mask & libc::POLLOUT as u32 != 0 {
            bits |= WRITABLE;
        }
        if mask & libc::POLLRDHUP as u32 != 0 {
            bits |= READ_CLOSED;
        }
        if mask & libc::POLLHUP as u32 != 0 {
            bits |= READ_CLOSED | WRITE_CLOSED;
        }
        if mask & libc::POLLERR as u32 != 0 {
            bits |= ERROR;
        }
        Ready(bits)
    }

    /// No bit is set.
    #[inline]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// [`READABLE`](Self::READABLE) is set.
    #[inline]
    pub const fn is_readable(self) -> bool {
        self.0 & READABLE != 0
    }

    /// [`WRITABLE`](Self::WRITABLE) is set.
    #[inline]
    pub const fn is_writable(self) -> bool {
        self.0 & WRITABLE != 0
    }

    /// [`READ_CLOSED`](Self::READ_CLOSED) is set.
    #[inline]
    pub const fn is_read_closed(self) -> bool {
        self.0 & READ_CLOSED != 0
    }

    /// [`WRITE_CLOSED`](Self::WRITE_CLOSED) is set.
    #[inline]
    pub const fn is_write_closed(self) -> bool {
        self.0 & WRITE_CLOSED != 0
    }

    /// [`ERROR`](Self::ERROR) is set.
    #[inline]
    pub const fn is_error(self) -> bool {
        self.0 & ERROR != 0
    }

    /// Every bit of `other` is set in `self`.
    #[inline]
    pub const fn contains(self, other: Ready) -> bool {
        self.0 & other.0 == other.0
    }

    /// The bits set in both.
    #[inline]
    pub const fn intersection(self, other: Ready) -> Ready {
        Ready(self.0 & other.0)
    }

    /// The bits set in either.
    #[inline]
    pub const fn union(self, other: Ready) -> Ready {
        Ready(self.0 | other.0)
    }

    /// The bits of `self` that are not in `other`.
    #[inline]
    pub const fn difference(self, other: Ready) -> Ready {
        Ready(self.0 & !other.0)
    }
}

impl ops::BitOr for Ready {
    type Output = Ready;

    #[inline]
    fn bitor(self, other: Ready) -> Ready {
        self.union(other)
    }
}

impl ops::BitOrAssign for Ready {
    #[inline]
    fn bitor_assign(&mut self, other: Ready) {
        *self = self.union(other);
    }
}

impl ops::BitAnd for Ready {
    type Output = Ready;

    #[inline]
    fn bitand(self, other: Ready) -> Ready {
        self.intersection(other)
    }
}

impl ops::Sub for Ready {
    type Output = Ready;

    #[inline]
    fn sub(self, other: Ready) -> Ready {
        self.difference(other)
    }
}

impl fmt::Debug for Ready {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ready")
            .field("is_readable", &self.is_readable())
            .field("is_writable", &self.is_writable())
            .field("is_read_closed", &self.is_read_closed())
            .field("is_write_closed", &self.is_write_closed())
            .field("is_error", &self.is_error())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poll_masks() {
        let r = Ready::from_poll_mask(libc::POLLIN as u32);
        assert_eq!(r, Ready::READABLE);
        let r = Ready::from_poll_mask((libc::POLLIN | libc::POLLRDHUP) as u32);
        assert!(r.is_readable() && r.is_read_closed() && !r.is_write_closed());
        let r = Ready::from_poll_mask(libc::POLLHUP as u32);
        assert!(r.is_read_closed() && r.is_write_closed() && !r.is_readable());
        let r = Ready::from_poll_mask(libc::POLLERR as u32);
        assert!(r.is_error() && !r.is_readable() && !r.is_writable());
        assert_eq!(Ready::from_poll_mask(libc::POLLOUT as u32), Ready::WRITABLE);
        assert!(Ready::from_poll_mask(0).is_empty());
    }

    #[test]
    fn set_ops() {
        let rw = Ready::READABLE | Ready::WRITABLE;
        assert!(rw.contains(Ready::READABLE) && !rw.contains(Ready::ERROR));
        assert_eq!(rw - Ready::READABLE, Ready::WRITABLE);
        assert_eq!(rw & Ready::READ_MASK, Ready::READABLE);
        assert_eq!(Ready::ALL & Ready::WRITE_MASK, Ready::WRITE_MASK);
    }
}
