//! What a readiness wait asks for (`ready(Interest)`, `try_io`, `AsyncFd`).

use std::{fmt, ops};

use super::Ready;

/// The readiness events a caller waits for. Shaped like tokio's `Interest`.
///
/// Each interest maps to the [`Ready`] bits that end the wait: `READABLE` → readable, read
/// closed, error; `WRITABLE` → writable, write closed, error; `ERROR` → error. (tokio leaves
/// `ERROR` out of the first two; here a socket error ends every wait, so the next syscall
/// reports it instead of the task hanging.) tokio's `PRIORITY` has no equivalent: see
/// [`Ready::ALL`].
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Interest(u8);

const READABLE: u8 = 0b0001;
const WRITABLE: u8 = 0b0010;
const ERROR: u8 = 0b0100;

impl Interest {
    /// Readable (`POLLIN`).
    pub const READABLE: Interest = Interest(READABLE);
    /// Writable (`POLLOUT`).
    pub const WRITABLE: Interest = Interest(WRITABLE);
    /// A pending error (`POLLERR`) only.
    pub const ERROR: Interest = Interest(ERROR);

    /// Includes [`READABLE`](Self::READABLE).
    #[inline]
    pub const fn is_readable(self) -> bool {
        self.0 & READABLE != 0
    }

    /// Includes [`WRITABLE`](Self::WRITABLE).
    #[inline]
    pub const fn is_writable(self) -> bool {
        self.0 & WRITABLE != 0
    }

    /// Includes [`ERROR`](Self::ERROR).
    #[inline]
    pub const fn is_error(self) -> bool {
        self.0 & ERROR != 0
    }

    /// Both sets.
    #[inline]
    #[must_use = "this returns the result of the operation, without modifying the original"]
    pub const fn add(self, other: Interest) -> Interest {
        Interest(self.0 | other.0)
    }

    /// `self` without `other`; `None` if nothing is left.
    #[inline]
    #[must_use = "this returns the result of the operation, without modifying the original"]
    pub fn remove(self, other: Interest) -> Option<Interest> {
        let left = self.0 & !other.0;
        (left != 0).then_some(Interest(left))
    }

    /// The bits of the read direction's poll that end this wait (empty: no read interest).
    #[inline]
    pub(crate) fn read_mask(self) -> Ready {
        let mut r = Ready::EMPTY;
        if self.is_readable() {
            r |= Ready::READABLE | Ready::READ_CLOSED | Ready::ERROR;
        }
        if self.is_error() {
            r |= Ready::ERROR;
        }
        r
    }

    /// The bits of the write direction's poll that end this wait (empty: no write interest).
    #[inline]
    pub(crate) fn write_mask(self) -> Ready {
        if self.is_writable() {
            Ready::WRITE_MASK
        } else {
            Ready::EMPTY
        }
    }

    /// Every bit that ends this wait.
    #[inline]
    pub(crate) fn mask(self) -> Ready {
        self.read_mask() | self.write_mask()
    }
}

impl ops::BitOr for Interest {
    type Output = Interest;

    #[inline]
    fn bitor(self, other: Interest) -> Interest {
        self.add(other)
    }
}

impl ops::BitOrAssign for Interest {
    #[inline]
    fn bitor_assign(&mut self, other: Interest) {
        *self = self.add(other);
    }
}

impl fmt::Debug for Interest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut sep = false;
        for (bit, name) in [
            (READABLE, "READABLE"),
            (WRITABLE, "WRITABLE"),
            (ERROR, "ERROR"),
        ] {
            if self.0 & bit != 0 {
                if sep {
                    f.write_str(" | ")?;
                }
                f.write_str(name)?;
                sep = true;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks() {
        let rw = Interest::READABLE | Interest::WRITABLE;
        assert!(rw.is_readable() && rw.is_writable() && !rw.is_error());
        assert_eq!(rw.remove(Interest::READABLE), Some(Interest::WRITABLE));
        assert_eq!(Interest::READABLE.remove(Interest::READABLE), None);
        assert_eq!(Interest::READABLE.read_mask(), Ready::READ_MASK);
        assert!(Interest::READABLE.write_mask().is_empty());
        assert_eq!(Interest::WRITABLE.write_mask(), Ready::WRITE_MASK);
        assert_eq!(Interest::ERROR.mask(), Ready::ERROR);
        assert_eq!(format!("{rw:?}"), "READABLE | WRITABLE");
    }
}
