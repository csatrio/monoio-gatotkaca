//! Readiness bits of a socket, as reported by the readiness API
//! (`TcpStream::poll_read_ready` and friends).

use std::{fmt, ops};

/// A set of readiness events of a socket. Shaped like tokio's `Ready`.
///
/// Readiness is a hint: a set bit means the kernel reported the event since the bit was last
/// cleared, not that the next syscall will succeed. After a `WouldBlock` from a direct
/// syscall, hand the `Ready` you got back to `clear_readiness`, then poll again.
///
/// A `Ready` returned by a readiness poll also remembers *when* it was observed (tokio's
/// "tick", hidden: equality, hashing and `Debug` look at the bits only). `clear_readiness`
/// leaves the bits alone if the kernel reported a newer event since, so a clear after a
/// `WouldBlock` never erases an event that arrived in between (from another thread). A `Ready`
/// built from the constants carries no tick and clears unconditionally.
#[derive(Clone, Copy, Default)]
pub struct Ready(u32);

const READABLE: u32 = 0b00_0001;
const WRITABLE: u32 = 0b00_0010;
const READ_CLOSED: u32 = 0b00_0100;
const WRITE_CLOSED: u32 = 0b00_1000;
const ERROR: u32 = 0b01_0000;
/// The event bits. Bits 5..8 are internal flags of the readiness cache (`driver/readiness.rs`),
/// carried along but ignored by every public method; the tick is in the bits above.
const BITS: u32 = 0x1F;
/// Event bits and internal flags: what [`Ready::with_tick`] keeps.
const LOW: u32 = 0xFF;
const TICK_SHIFT: u32 = 8;
/// Largest tick; ticks run `1..=TICK_MAX` and wrap (0 = no tick).
pub(crate) const TICK_MAX: u32 = u32::MAX >> TICK_SHIFT;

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
    ///
    /// There is no `PRIORITY` (tokio's `POLLPRI` readiness): an io_uring poll reports the
    /// socket's wakeup key, and every data wakeup of a socket carries `POLLPRI`
    /// (`sock_def_readable`), so out-of-band data cannot be told apart from normal data.
    pub const ALL: Ready = Ready(READABLE | WRITABLE | READ_CLOSED | WRITE_CLOSED | ERROR);

    /// The bits of the read direction: what `poll_read_ready` waits for.
    pub(crate) const READ_MASK: Ready = Ready(READABLE | READ_CLOSED | ERROR);
    /// The bits of the write direction: what `poll_write_ready` waits for.
    pub(crate) const WRITE_MASK: Ready = Ready(WRITABLE | WRITE_CLOSED | ERROR);

    /// The packed form (bits and tick), for the atomic cache (`driver/readiness.rs`).
    #[inline]
    pub(crate) const fn to_packed(self) -> u32 {
        self.0
    }

    /// See [`to_packed`](Self::to_packed).
    #[inline]
    pub(crate) const fn from_packed(packed: u32) -> Ready {
        Ready(packed)
    }

    /// The event bits alone.
    #[inline]
    pub(crate) const fn bits(self) -> u32 {
        self.0 & BITS
    }

    /// The tick this readiness was observed at; 0 if none.
    #[inline]
    pub(crate) const fn tick(self) -> u32 {
        self.0 >> TICK_SHIFT
    }

    /// The same bits, observed at `tick` (`1..=TICK_MAX`; 0 = none).
    #[inline]
    pub(crate) const fn with_tick(self, tick: u32) -> Ready {
        Ready((self.0 & LOW) | (tick << TICK_SHIFT))
    }

    /// The bits of `self` plus the internal flag bits `flags` (`0x20..=0x80`).
    #[inline]
    pub(crate) const fn with_flags(self, flags: u32) -> Ready {
        Ready(self.0 | (flags & LOW & !BITS))
    }

    /// The internal flag bits.
    #[inline]
    pub(crate) const fn flags(self) -> u32 {
        self.0 & LOW & !BITS
    }

    /// `self` without the internal flag bits `flags`.
    #[inline]
    pub(crate) const fn without_flags(self, flags: u32) -> Ready {
        Ready(self.0 & !(flags & LOW & !BITS))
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
        self.0 & BITS == 0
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
        self.0 & other.0 & BITS == other.0 & BITS
    }

    /// The bits set in both. Keeps the tick of `self`.
    #[inline]
    pub const fn intersection(self, other: Ready) -> Ready {
        Ready(self.0 & (other.0 | !BITS))
    }

    /// The bits set in either. Keeps the tick of `self`.
    #[inline]
    pub const fn union(self, other: Ready) -> Ready {
        Ready(self.0 | (other.0 & BITS))
    }

    /// The bits of `self` that are not in `other`. Keeps the tick of `self`.
    #[inline]
    pub const fn difference(self, other: Ready) -> Ready {
        Ready(self.0 & !(other.0 & BITS))
    }
}

impl PartialEq for Ready {
    #[inline]
    fn eq(&self, other: &Ready) -> bool {
        self.bits() == other.bits()
    }
}

impl Eq for Ready {}

impl std::hash::Hash for Ready {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.bits().hash(state)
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
        // io_uring reports the wakeup key: data wakeups carry POLLPRI too.
        let r = Ready::from_poll_mask((libc::POLLIN | libc::POLLPRI) as u32);
        assert_eq!(r, Ready::READABLE);
    }

    #[test]
    fn tick_is_hidden() {
        let r = Ready::READABLE.with_tick(7);
        assert_eq!(r, Ready::READABLE);
        assert_eq!(r.tick(), 7);
        assert_eq!((r | Ready::WRITABLE).tick(), 7);
        assert_eq!((r & Ready::READ_MASK).tick(), 7);
        assert_eq!((r - Ready::READABLE).tick(), 7);
        assert!((r - Ready::READABLE).is_empty());
        assert!(r.contains(Ready::READABLE.with_tick(9)));
        assert_eq!(Ready::READABLE.with_tick(TICK_MAX).tick(), TICK_MAX);
        assert_eq!(Ready::ALL.tick(), 0);
        let f = Ready::READABLE.with_flags(0x40).with_tick(3);
        assert_eq!(f, Ready::READABLE);
        assert_eq!(f.flags(), 0x40);
        assert_eq!(f.tick(), 3);
        assert!((f - Ready::READABLE).is_empty());
        assert_eq!((f - Ready::READABLE).flags(), 0x40);
        assert_eq!(f.without_flags(0x40).flags(), 0);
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
