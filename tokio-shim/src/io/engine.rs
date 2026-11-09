//! Bridges between the vendored tokio IO types and the engine's.
//!
//! The engine's `monoio::io::Ready` (cached readiness of `poll_read_ready`/`poll_write_ready`) has only
//! the five flags every socket reports; tokio's `Ready` also has `PRIORITY` and the AIO flags, and goes
//! with `Interest`. The net shim (SH-NET) and `io::unix::AsyncFd` convert at the boundary.
//!
//! An engine `Ready` returned by a readiness poll also carries when it was observed (a hidden
//! tick, which makes a clear after `WouldBlock` skip an event reported since). Converting it to
//! the shim's `Ready` loses the tick: keep the engine value to clear with, never one rebuilt
//! with [`to_engine_ready`] (that one clears unconditionally).

#![cfg_attr(not(feature = "net"), allow(dead_code))]

use std::io;

use crate::io::{interest::Interest, ready::Ready};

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

/// The engine bits of `r`, without a tick; `PRIORITY` (no engine equivalent) is dropped. For
/// masks (`clear_ready_matching`): intersect the engine `Ready` a poll returned with this, so
/// the result keeps that poll's tick.
pub(crate) fn to_engine_ready(r: Ready) -> monoio::io::Ready {
    // Flag for flag (`contains`: tokio's `is_readable`/`is_writable` also count the closed flags).
    let mut out = monoio::io::Ready::EMPTY;
    for (t, e) in [
        (Ready::READABLE, monoio::io::Ready::READABLE),
        (Ready::WRITABLE, monoio::io::Ready::WRITABLE),
        (Ready::READ_CLOSED, monoio::io::Ready::READ_CLOSED),
        (Ready::WRITE_CLOSED, monoio::io::Ready::WRITE_CLOSED),
        (Ready::ERROR, monoio::io::Ready::ERROR),
    ] {
        if r.contains(t) {
            out |= e;
        }
    }
    out
}

/// The engine interest of `i`. `PRIORITY` is `Unsupported`: io_uring poll completions carry the
/// socket's wakeup key, and every data wakeup has `POLLPRI`, so priority readiness could not be
/// told apart from normal data. (tokio's AIO/LIO interests exist on FreeBSD only.)
pub(crate) fn to_engine_interest(i: Interest) -> io::Result<monoio::io::Interest> {
    if i.is_priority() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Interest::PRIORITY is not supported by this tokio shim (io_uring readiness cannot \
             tell POLLPRI apart from normal data)",
        ));
    }
    let mut out: Option<monoio::io::Interest> = None;
    for (set, e) in [
        (i.is_readable(), monoio::io::Interest::READABLE),
        (i.is_writable(), monoio::io::Interest::WRITABLE),
        (i.is_error(), monoio::io::Interest::ERROR),
    ] {
        if set {
            out = Some(out.map_or(e, |o| o | e));
        }
    }
    // tokio's `Interest` is never empty; on Linux it is a set of the four above.
    out.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "empty Interest"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ready_round_trips_without_priority() {
        let all = to_engine_ready(Ready::ALL);
        assert_eq!(all, monoio::io::Ready::ALL);
        assert_eq!(Ready::from(all), Ready::ALL - Ready::PRIORITY);
        assert!(to_engine_ready(Ready::PRIORITY).is_empty());
        assert!(to_engine_ready(Ready::EMPTY).is_empty());
        for r in [
            Ready::READABLE,
            Ready::WRITABLE,
            Ready::READ_CLOSED,
            Ready::WRITE_CLOSED,
            Ready::ERROR,
        ] {
            assert_eq!(Ready::from(to_engine_ready(r)), r);
        }
    }

    #[test]
    fn interest_maps_and_rejects_priority() {
        use monoio::io::Interest as E;
        assert_eq!(to_engine_interest(Interest::READABLE).unwrap(), E::READABLE);
        assert_eq!(to_engine_interest(Interest::WRITABLE).unwrap(), E::WRITABLE);
        assert_eq!(to_engine_interest(Interest::ERROR).unwrap(), E::ERROR);
        assert_eq!(
            to_engine_interest(Interest::READABLE | Interest::WRITABLE | Interest::ERROR).unwrap(),
            E::READABLE | E::WRITABLE | E::ERROR
        );
        for i in [Interest::PRIORITY, Interest::READABLE | Interest::PRIORITY] {
            let e = to_engine_interest(i).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::Unsupported);
            assert!(e.to_string().contains("PRIORITY"));
        }
    }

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
