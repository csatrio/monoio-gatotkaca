use std::{
    future::Future,
    ptr::NonNull,
    task::{Poll, Waker},
};

use crate::task::{Cell, Harness, Header, JoinError, Schedule};

pub(crate) struct RawTask {
    ptr: NonNull<Header>,
}

impl Clone for RawTask {
    fn clone(&self) -> Self {
        *self
    }
}

impl Copy for RawTask {}

pub(crate) struct Vtable {
    /// Poll the future
    pub(crate) poll: unsafe fn(NonNull<Header>),
    /// Deallocate the memory
    pub(crate) dealloc: unsafe fn(NonNull<Header>),

    /// Read the task output, if complete
    pub(crate) try_read_output: unsafe fn(NonNull<Header>, *mut (), &Waker),

    /// The join handle has been dropped
    pub(crate) drop_join_handle_slow: unsafe fn(NonNull<Header>),

    /// Drop one ref-count (an `AbortHandle`), deallocating on the last
    pub(crate) drop_reference: unsafe fn(NonNull<Header>),

    /// Abort the task (the caller holds a ref-count)
    pub(crate) abort: unsafe fn(NonNull<Header>),

    /// Cancel a task that was never polled
    pub(crate) cancel_unpolled: unsafe fn(NonNull<Header>),

    /// Shut the task down (its runtime is dropped)
    pub(crate) shutdown: unsafe fn(NonNull<Header>),
}

/// Get the vtable for the requested `T` and `S` generics.
pub(super) fn vtable<T: Future, S: Schedule>() -> &'static Vtable {
    &Vtable {
        poll: poll::<T, S>,
        dealloc: dealloc::<T, S>,
        try_read_output: try_read_output::<T, S>,
        drop_join_handle_slow: drop_join_handle_slow::<T, S>,
        drop_reference: drop_reference::<T, S>,
        abort: abort::<T, S>,
        cancel_unpolled: cancel_unpolled::<T, S>,
        shutdown: shutdown::<T, S>,
    }
}

impl RawTask {
    pub(crate) fn new<T, S>(owner_id: usize, task: T, scheduler: S) -> RawTask
    where
        T: Future,
        S: Schedule,
    {
        let ptr = Box::into_raw(Cell::new(owner_id, task, scheduler));
        let ptr = unsafe { NonNull::new_unchecked(ptr as *mut Header) };

        RawTask { ptr }
    }

    pub(crate) unsafe fn from_raw(ptr: NonNull<Header>) -> RawTask {
        RawTask { ptr }
    }

    pub(crate) fn header(&self) -> &Header {
        unsafe { self.ptr.as_ref() }
    }

    pub(crate) fn header_ptr(&self) -> NonNull<Header> {
        self.ptr
    }

    /// Safety: mutual exclusion is required to call this function.
    pub(crate) fn poll(self) {
        let vtable = self.header().vtable;
        unsafe { (vtable.poll)(self.ptr) }
    }

    pub(crate) fn dealloc(self) {
        let vtable = self.header().vtable;
        unsafe {
            (vtable.dealloc)(self.ptr);
        }
    }

    /// Safety: `dst` must be a `*mut Poll<Result<T::Output, JoinError>>` where `T`
    /// is the future stored by the task.
    pub(crate) unsafe fn try_read_output(self, dst: *mut (), waker: &Waker) {
        let vtable = self.header().vtable;
        (vtable.try_read_output)(self.ptr, dst, waker);
    }

    pub(crate) fn drop_join_handle_slow(self) {
        let vtable = self.header().vtable;
        unsafe { (vtable.drop_join_handle_slow)(self.ptr) }
    }

    /// Drop one ref-count, deallocating the task on the last one.
    ///
    /// Safety: the caller owns the ref-count it drops.
    pub(crate) unsafe fn drop_reference(self) {
        let vtable = self.header().vtable;
        (vtable.drop_reference)(self.ptr)
    }

    /// Safety: the caller holds a ref-count for the duration of the call.
    pub(crate) unsafe fn abort(self) {
        let vtable = self.header().vtable;
        (vtable.abort)(self.ptr)
    }

    /// Safety: the caller holds a ref-count for the duration of the call, on the task's owner
    /// thread, with no poll of the task running.
    pub(crate) unsafe fn shutdown(self) {
        let vtable = self.header().vtable;
        (vtable.shutdown)(self.ptr)
    }

    /// Safety: the caller owns the task's notification (it would otherwise poll it) and the
    /// task was never polled.
    pub(crate) unsafe fn cancel_unpolled(self) {
        let vtable = self.header().vtable;
        (vtable.cancel_unpolled)(self.ptr)
    }
}

unsafe fn poll<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.poll();
}

unsafe fn dealloc<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.dealloc();
}

unsafe fn cancel_unpolled<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.cancel_unpolled();
}

unsafe fn shutdown<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    // SAFETY: `ptr` is a task of this vtable's `T` and `S`; the caller's contract is
    // `RawTask::shutdown`'s.
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.shutdown();
}

unsafe fn drop_reference<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.drop_reference();
}

unsafe fn abort<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.abort();
}

unsafe fn try_read_output<T: Future, S: Schedule>(
    ptr: NonNull<Header>,
    dst: *mut (),
    waker: &Waker,
) {
    let out = &mut *(dst as *mut Poll<Result<T::Output, JoinError>>);

    let harness = Harness::<T, S>::from_raw(ptr);
    harness.try_read_output(out, waker);
}

unsafe fn drop_join_handle_slow<T: Future, S: Schedule>(ptr: NonNull<Header>) {
    let harness = Harness::<T, S>::from_raw(ptr);
    harness.drop_join_handle_slow()
}
