//! Bridges between the vendored tokio IO types and the engine's.
//!
//! The engine's `monoio::io::Ready` (cached readiness of `poll_read_ready`/`poll_write_ready`) has only
//! the five flags every socket reports; tokio's `Ready` also has `PRIORITY` and the AIO flags, and goes
//! with `Interest`. The net shim (SH-NET) converts at the boundary.

use crate::io::ready::Ready;

impl From<monoio::io::Ready> for Ready {
    fn from(r: monoio::io::Ready) -> Ready {
        let mut out = Ready::EMPTY;
        if r.is_readable() {
            out |= Ready::READABLE;
        }
        if r.is_writable() {
            out |= Ready::WRITABLE;
        }
        if r.is_read_closed() {
            out |= Ready::READ_CLOSED;
        }
        if r.is_write_closed() {
            out |= Ready::WRITE_CLOSED;
        }
        if r.is_error() {
            out |= Ready::ERROR;
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn engine_ready_maps_flag_for_flag() {
        let all: Ready = monoio::io::Ready::ALL.into();
        assert!(all.is_readable() && all.is_writable());
        assert!(all.is_read_closed() && all.is_write_closed() && all.is_error());
        let none: Ready = monoio::io::Ready::EMPTY.into();
        assert!(none.is_empty());
        let r: Ready = monoio::io::Ready::READABLE.into();
        assert!(r.is_readable() && !r.is_writable() && !r.is_read_closed());
    }
}
