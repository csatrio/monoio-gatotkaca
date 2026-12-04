//! Ring identity, and running code on the ring that owns something.
//!
//! IO and timer types are `Send + Sync` (with the `sync` feature), but what they keep on a
//! ring is not: an armed multishot op lives in one ring's op table, a fixed file in one ring's
//! file table, and both are reached only through that ring's `Rc` driver on its own thread. So
//! a `Send` type keeps such things *detached*: the ring's [`RingId`] plus plain data (a slot
//! index, a fixed slot number), never the `Rc`. To use or release them it runs code on the
//! owning ring with [`run_on`]:
//!
//! - the ring is the current one, or another live ring of this thread (several runtimes on one
//!   thread, or the code runs outside of `block_on`): the code runs at once, with that ring's
//!   driver; on a ring that is not the current one, what it queued is submitted right away
//!   ([`flush_idle`]);
//! - the ring lives on another thread: the code is posted to it ([`post`], needs `sync`) and
//!   runs there in a task of its own, at the next round of that runtime;
//! - the ring is gone: the code runs with `None` (its op and file tables went with it). If it
//!   goes after the code was posted to it, the code is dropped without running.
//!
//! A [`RingId`] is the unique id the runtime got when it was built (`utils::thread_id::gen_id`,
//! at least 16, never reused), so a ring that is gone is never mistaken for a newer one.

use std::{
    cell::{Cell, RefCell, UnsafeCell},
    rc::{Rc, Weak},
};

use super::{uring::UringInner, Inner, CURRENT};

/// The id of a ring (its runtime's id). 0 means "no ring".
pub(crate) type RingId = usize;

/// `Send` with the `sync` feature, anything without it: what [`run_on`] may carry to another
/// thread. Without `sync` nothing reaches another thread's ring, so nothing is ever sent (and
/// the types holding such things are `!Send`).
#[cfg(feature = "sync")]
pub(crate) trait MaybeSend: Send {}
#[cfg(feature = "sync")]
impl<T: Send> MaybeSend for T {}
/// See the `sync` variant.
#[cfg(not(feature = "sync"))]
pub(crate) trait MaybeSend {}
#[cfg(not(feature = "sync"))]
impl<T> MaybeSend for T {}

/// "No ring": outside of a runtime.
pub(crate) const NO_RING: RingId = 0;

thread_local! {
    /// The ring of the driver in [`CURRENT`] (`NO_RING` while none is set).
    static CURRENT_RING: Cell<RingId> = const { Cell::new(NO_RING) };
    /// The rings built on this thread. Entries whose ring is gone are pruned on register.
    static RINGS: RefCell<Vec<(RingId, Weak<UnsafeCell<UringInner>>)>> =
        const { RefCell::new(Vec::new()) };
}

/// The ring of the current thread's running driver, `NO_RING` outside of one.
#[inline]
pub(crate) fn current_ring() -> RingId {
    CURRENT_RING.try_with(Cell::get).unwrap_or(NO_RING)
}

/// Whether this thread's thread-local storage is still usable for a runtime's drop to enter
/// the runtime: `false` once it is being destroyed (a runtime kept in a thread local). The keys
/// [`enter`] sets have no destructor (their `try_with` always succeeds), so this probes keys
/// that do and that the shutdown uses: this module's ring list and the task module's deferred
/// wakes. Best effort: other keys may be gone already.
pub(crate) fn can_enter() -> bool {
    RINGS.try_with(|_| ()).is_ok() && crate::task::tls_alive()
}

/// Run `f` with `inner` as the current driver of ring `id` (`IoUringDriver::with`).
pub(crate) fn enter<R>(id: RingId, inner: &Inner, f: impl FnOnce() -> R) -> R {
    struct Reset(RingId);
    impl Drop for Reset {
        fn drop(&mut self) {
            let _ = CURRENT_RING.try_with(|c| c.set(self.0));
        }
    }
    let _reset = Reset(CURRENT_RING.with(|c| c.replace(id)));
    CURRENT.set(inner, f)
}

/// Remember a new ring of this thread (the driver's constructor).
pub(crate) fn register(id: RingId, inner: &Rc<UnsafeCell<UringInner>>) {
    RINGS.with(|rings| {
        let mut rings = rings.borrow_mut();
        rings.retain(|(_, w)| w.strong_count() > 0);
        rings.push((id, Rc::downgrade(inner)));
    });
}

/// Forget ring `id` (its `IoUringDriver` is dropped: the runtime is gone, even if stray handles
/// keep the ring's memory a little longer).
pub(crate) fn unregister(id: RingId) {
    let _ = RINGS.try_with(|rings| rings.borrow_mut().retain(|(r, _)| *r != id));
}

/// Whether ring `id`'s tables (op slots, fixed files) may be used from here: it is the current
/// ring, or no ring is current and `id` is a live ring of this thread (raw submissions through
/// an `IoUringDriver` outside of `block_on`).
pub(crate) fn usable_here(id: RingId) -> bool {
    let current = current_ring();
    current == id || (current == NO_RING && is_on_this_thread(id))
}

/// Whether ring `id` is alive on this thread.
pub(crate) fn is_on_this_thread(id: RingId) -> bool {
    with_ring(id, |_| ()).is_some()
}

/// Run `f` with the driver of ring `id` if that ring is alive on this thread; `None` otherwise.
pub(crate) fn with_ring<R>(id: RingId, f: impl FnOnce(&Inner) -> R) -> Option<R> {
    if id == NO_RING {
        return None;
    }
    if current_ring() == id {
        return Some(CURRENT.with(f));
    }
    let rc = RINGS
        .try_with(|rings| {
            rings
                .borrow()
                .iter()
                .find(|(r, _)| *r == id)
                .and_then(|(_, w)| w.upgrade())
        })
        .ok()
        .flatten()?;
    Some(f(&Inner(rc)))
}

/// Submit what ring `id` has queued, if that ring is alive on this thread but is not the
/// current one: its runtime is not in `block_on`, so it would enter the kernel only at its next
/// `block_on` (see `UringInner::flush_idle`). The current ring needs nothing: it submits at
/// its next park, as for every op.
pub(crate) fn flush_idle(id: RingId) {
    if current_ring() != id {
        with_ring(id, |inner| UringInner::flush_idle(&inner.0));
    }
}

/// Submit what the current ring has queued now, from task code, instead of at its next park,
/// and let the kernel run the task work that finishes it (`UringInner::flush_idle`: one enter
/// with GETEVENTS, nothing reaped). For an SQE that must have taken effect before the caller
/// goes on: `SharedFd::try_unwrap` hands out an fd whose readiness poll was just cancelled.
/// Nothing outside of a runtime.
///
/// Only from code that does not run inside the driver (a task, or `block_on`'s future), like
/// every op submission: the driver's state is not borrowed there.
pub(crate) fn flush_current() {
    let id = current_ring();
    if id != NO_RING {
        with_ring(id, |inner| UringInner::flush_idle(&inner.0));
    }
}

/// Run `f` on ring `id`: at once if the ring is alive on this thread, else on its own thread
/// (posted, see the module docs), with `None` if the ring is gone. `f` must cope with running
/// later and anywhere; with `None` it runs on any thread, and if the ring goes away after `f`
/// was posted to it, `f` is dropped without running (so what it owns must clean up on drop).
///
/// What `f` pushes into a ring of this thread that is not the current one (e.g. a socket
/// dropped outside of `block_on` cancels its readiness polls) is submitted right after `f`
/// ([`flush_idle`]): nobody else would before that runtime's next `block_on`.
pub(crate) fn run_on<F>(id: RingId, f: F)
where
    F: FnOnce(Option<&Inner>) + MaybeSend + 'static,
{
    let mut f = Some(f);
    let idle = current_ring() != id;
    if with_ring(id, |inner| {
        (f.take().unwrap())(Some(inner));
        if idle {
            UringInner::flush_idle(&inner.0);
        }
    })
    .is_some()
    {
        return;
    }
    let f = f.take().unwrap();
    #[cfg(feature = "sync")]
    if id != NO_RING {
        post(id, move || {
            let mut f = Some(f);
            if with_ring(id, |inner| (f.take().unwrap())(Some(inner))).is_none() {
                (f.take().unwrap())(None);
            }
        });
        return;
    }
    // Without `sync` the types that keep things on a ring are `!Send`: a ring that is not on
    // this thread is gone.
    f(None)
}

/// Run `cmd` on the thread of ring `id`, in a task of its own at that runtime's next round.
/// Dropped without running if that runtime is gone (or goes before it runs).
///
/// It travels as a waker through the runtime's remote-waker queue: the runtime wakes it from
/// its driver, where nothing may touch the driver, so the waker only spawns the task that runs
/// `cmd`. The `Waker` erases `F`, so `cmd` sits inline in the waker's one allocation.
#[cfg(feature = "sync")]
pub(crate) fn post<F: FnOnce() + Send + 'static>(id: RingId, cmd: F) {
    use std::{
        sync::{Arc, Mutex},
        task::{Wake, Waker},
    };

    struct Command<F>(Mutex<Option<F>>);

    impl<F: FnOnce() + Send + 'static> Wake for Command<F> {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            let cmd = self.0.lock().unwrap_or_else(|e| e.into_inner()).take();
            if let Some(cmd) = cmd {
                if crate::runtime::CURRENT.is_set() {
                    drop(crate::spawn(async move { cmd() }));
                } else {
                    // Not inside a runtime (nobody else wakes these), so no driver is busy.
                    cmd();
                }
            }
        }
    }

    let waker = Waker::from(Arc::new(Command(Mutex::new(Some(cmd)))));
    crate::runtime::wake_remote(id, waker);
}
