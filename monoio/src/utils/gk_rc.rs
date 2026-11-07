//! Helpers for `GkRefCounted`, the intrusive `Arc` used for this crate's shared structs.

use std::{
    fmt,
    ops::Deref,
    os::fd::{AsRawFd, OwnedFd, RawFd},
    sync::atomic::AtomicU32,
};

pub(crate) use adaptif_gatotkaca_utils::{GkIntrinsicRefCounted, GkRefCounted};

/// Implements [`GkIntrinsicRefCounted`] for a type with a `ref_count: AtomicU32` field.
macro_rules! impl_gk_rc {
    (<$g:ident> $ty:ty) => {
        $crate::utils::gk_rc::impl_gk_rc!(@body [<$g: Send + 'static>] $ty);
    };
    ($ty:ty) => {
        $crate::utils::gk_rc::impl_gk_rc!(@body [] $ty);
    };
    (@body [$($gen:tt)*] $ty:ty) => {
        impl $($gen)* $crate::utils::gk_rc::GkIntrinsicRefCounted for $ty {
            fn set_ref_count(&self, val: u32, ordering: ::std::sync::atomic::Ordering) {
                self.ref_count.store(val, ordering)
            }
            fn inc_ref_count(&self, ordering: ::std::sync::atomic::Ordering) -> u32 {
                self.ref_count.fetch_add(1, ordering)
            }
            fn dec_ref_count(&self, ordering: ::std::sync::atomic::Ordering) -> u32 {
                self.ref_count.fetch_sub(1, ordering)
            }
            fn get_ref_count(&self, ordering: ::std::sync::atomic::Ordering) -> u32 {
                self.ref_count.load(ordering)
            }
        }
    };
}
pub(crate) use impl_gk_rc;

/// `Arc::new` for a `GkRefCounted`: boxes `value` and starts the count at 1.
pub(crate) fn gk_new<T: GkIntrinsicRefCounted>(value: T) -> GkRefCounted<T> {
    // SAFETY: the pointer comes from `Box::into_raw`, matching the default `release`, and
    // is managed by no other handle.
    unsafe { GkRefCounted::new(Box::into_raw(Box::new(value))) }
}

/// An eventfd or ring fd shared by clones of a handle; closed when the last one drops.
pub(crate) struct GkSharedFd {
    ref_count: AtomicU32,
    fd: OwnedFd,
}

impl_gk_rc!(GkSharedFd);

impl GkSharedFd {
    pub(crate) fn new(fd: OwnedFd) -> GkRefCounted<Self> {
        gk_new(Self {
            ref_count: AtomicU32::new(1),
            fd,
        })
    }
}

impl Deref for GkSharedFd {
    type Target = OwnedFd;
    fn deref(&self) -> &OwnedFd {
        &self.fd
    }
}

impl AsRawFd for GkSharedFd {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

/// Prints like the `OwnedFd` inside, as `Arc<OwnedFd>` did.
impl fmt::Debug for GkSharedFd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fd.fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{os::fd::FromRawFd, sync::atomic::Ordering};

    #[test]
    fn shared_fd_closes_on_last_drop() {
        let raw = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        assert!(raw >= 0);
        let a = GkSharedFd::new(unsafe { OwnedFd::from_raw_fd(raw) });
        let b = a.clone();
        assert_eq!(a.get_ref_count(Ordering::Relaxed), 2);
        drop(a);
        assert!(unsafe { libc::fcntl(raw, libc::F_GETFD) } >= 0);
        drop(b);
        assert!(unsafe { libc::fcntl(raw, libc::F_GETFD) } < 0);
    }
}
