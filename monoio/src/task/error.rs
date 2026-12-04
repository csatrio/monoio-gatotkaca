//! `JoinError`: why a task produced no output (tokio's `task::JoinError`).

use std::{fmt, io};

use super::Id;

/// A task failed to run to completion: it was cancelled ([`abort`](super::JoinHandle::abort),
/// a dropped [`JoinSet`](super::JoinSet), a blocking task the pool dropped unrun) or it
/// panicked.
pub struct JoinError {
    repr: Repr,
    id: Id,
}

enum Repr {
    Cancelled,
    Panic(SyncPayload),
}

/// A caught panic's payload: the error of [`std::thread::Result`], which is what
/// `std::panic::catch_unwind` and `std::thread::JoinHandle::join` return (a boxed `Any + Send`).
/// Named through std's own alias, as tokio's `JoinError::into_panic` returns the same type.
pub type PanicPayload = <std::thread::Result<()> as payload::ErrOf>::Err;

mod payload {
    /// The error type of a `Result` (names [`PanicPayload`](super::PanicPayload)).
    pub trait ErrOf {
        type Err;
    }

    impl<T, E> ErrOf for Result<T, E> {
        type Err = E;
    }
}

/// The panic payload, `Sync` because it is only reachable by value or through `&mut`.
struct SyncPayload(PanicPayload);

// SAFETY: `JoinError` gives out the payload only by value (`into_panic`, `try_into_panic`).
// Through `&self` the only access is `as_str`, which reads it only when it is a `String` or a
// `&'static str`, both `Sync`. So no `&` to a non-`Sync` value ever reaches two threads.
unsafe impl Sync for SyncPayload {}

impl SyncPayload {
    fn as_str(&self) -> Option<&str> {
        // Panic payloads are almost always one of these two (`panic!("{x}")` or `panic!("x")`).
        if let Some(s) = self.0.downcast_ref::<String>() {
            Some(s)
        } else {
            self.0.downcast_ref::<&'static str>().copied()
        }
    }
}

impl JoinError {
    pub(crate) fn cancelled(id: Id) -> JoinError {
        JoinError {
            repr: Repr::Cancelled,
            id,
        }
    }

    pub(crate) fn panic(id: Id, payload: PanicPayload) -> JoinError {
        JoinError {
            repr: Repr::Panic(SyncPayload(payload)),
            id,
        }
    }

    /// Whether the task was cancelled.
    pub fn is_cancelled(&self) -> bool {
        matches!(self.repr, Repr::Cancelled)
    }

    /// Whether the task panicked.
    pub fn is_panic(&self) -> bool {
        matches!(self.repr, Repr::Panic(_))
    }

    /// The panic payload. Resume the panic with `std::panic::resume_unwind`.
    ///
    /// # Panics
    /// If the task did not panic.
    #[track_caller]
    pub fn into_panic(self) -> PanicPayload {
        self.try_into_panic()
            .expect("`JoinError` reason is not a panic.")
    }

    /// The panic payload, or `Err(self)` if the task did not panic.
    pub fn try_into_panic(self) -> Result<PanicPayload, JoinError> {
        match self.repr {
            Repr::Panic(p) => Ok(p.0),
            _ => Err(self),
        }
    }

    /// The id of the task that failed.
    pub fn id(&self) -> Id {
        self.id
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.repr {
            Repr::Cancelled => write!(f, "task {} was cancelled", self.id),
            Repr::Panic(p) => match p.as_str() {
                Some(msg) => write!(f, "task {} panicked with message {:?}", self.id, msg),
                None => write!(f, "task {} panicked", self.id),
            },
        }
    }
}

impl fmt::Debug for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.repr {
            Repr::Cancelled => write!(f, "JoinError::Cancelled({:?})", self.id),
            Repr::Panic(p) => match p.as_str() {
                Some(msg) => write!(f, "JoinError::Panic({:?}, {:?}, ...)", self.id, msg),
                None => write!(f, "JoinError::Panic({:?}, ...)", self.id),
            },
        }
    }
}

impl std::error::Error for JoinError {}

impl From<JoinError> for io::Error {
    fn from(e: JoinError) -> io::Error {
        io::Error::other(match e.repr {
            Repr::Cancelled => "task was cancelled",
            Repr::Panic(_) => "task panicked",
        })
    }
}
