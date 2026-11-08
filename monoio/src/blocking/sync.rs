//! std or loom primitives for the blocking pool. Build with `--cfg loom` to run the model tests
//! (`blocking::loom_tests`) against loom's versions.

#[cfg(not(loom))]
mod imp {
    pub(crate) use std::{
        sync::{
            atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize},
            Arc, Mutex, MutexGuard,
        },
        thread,
    };

    /// `std::cell::UnsafeCell` with loom's closure API.
    pub(crate) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);

    impl<T> UnsafeCell<T> {
        pub(crate) fn new(value: T) -> Self {
            Self(std::cell::UnsafeCell::new(value))
        }

        #[inline]
        pub(crate) fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
            f(self.0.get())
        }

        #[inline]
        pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            f(self.0.get())
        }
    }

    /// A busy-wait step (another thread is in the middle of a two-step operation).
    #[inline]
    pub(crate) fn spin_hint() {
        std::hint::spin_loop();
    }

    /// Parks the thread that created it (`std::thread::park`, a futex on Linux).
    pub(crate) struct Parker(thread::Thread);

    /// Wakes a [`Parker`]; a wake before the park is kept (one token).
    #[derive(Clone)]
    pub(crate) struct Unparker(thread::Thread);

    impl Parker {
        pub(crate) fn new() -> Self {
            Self(thread::current())
        }

        pub(crate) fn unparker(&self) -> Unparker {
            Unparker(self.0.clone())
        }

        /// Park for at most `timeout`. May return early.
        pub(crate) fn park(&self, timeout: Option<std::time::Duration>) {
            match timeout {
                Some(d) => thread::park_timeout(d),
                None => thread::park(),
            }
        }
    }

    impl Unparker {
        #[inline]
        pub(crate) fn unpark(&self) {
            self.0.unpark();
        }
    }
}

#[cfg(loom)]
mod imp {
    pub(crate) use loom::{
        cell::UnsafeCell,
        sync::{
            atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize},
            Arc, Mutex, MutexGuard,
        },
        thread,
    };

    pub(crate) fn spin_hint() {
        loom::thread::yield_now();
    }

    // A flag under a mutex and condvar: loom turns an `unpark` of a thread blocked on a mutex
    // into a spurious mutex wake (and fails), where std just keeps the token.
    struct Inner {
        token: Mutex<bool>,
        cond: loom::sync::Condvar,
    }

    pub(crate) struct Parker(Arc<Inner>);

    #[derive(Clone)]
    pub(crate) struct Unparker(Arc<Inner>);

    impl Parker {
        pub(crate) fn new() -> Self {
            Self(Arc::new(Inner {
                token: Mutex::new(false),
                cond: loom::sync::Condvar::new(),
            }))
        }

        pub(crate) fn unparker(&self) -> Unparker {
            Unparker(self.0.clone())
        }

        /// loom has no timed wait here: the model runs without keep-alive.
        pub(crate) fn park(&self, _timeout: Option<std::time::Duration>) {
            let mut token = self.0.token.lock().unwrap();
            while !*token {
                token = self.0.cond.wait(token).unwrap();
            }
            *token = false;
        }
    }

    impl Unparker {
        pub(crate) fn unpark(&self) {
            *self.0.token.lock().unwrap() = true;
            self.0.cond.notify_one();
        }
    }
}

pub(crate) use imp::*;

/// Lock, ignoring poison: every critical section of the pool leaves its data consistent, and jobs
/// run outside of them.
#[inline]
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}
