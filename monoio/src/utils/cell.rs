//! An `UnsafeCell` with loom's closure API: `std::cell::UnsafeCell` in a normal build (the
//! closures compile away), `loom::cell::UnsafeCell` under `--cfg loom`, where every access is
//! checked against the other threads' (a concurrent, unordered access fails the model). For
//! cells that two threads reach under a protocol: the blocking pool's ring slots, a timer's
//! waker and list links.

#[cfg(loom)]
pub(crate) use loom::cell::UnsafeCell;

/// `std::cell::UnsafeCell` with loom's closure API.
#[cfg(not(loom))]
pub(crate) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);

#[cfg(not(loom))]
impl<T> UnsafeCell<T> {
    pub(crate) const fn new(value: T) -> Self {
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
