//! Multishot operations: one SQE, many CQEs, queued per op by the driver.

use std::{
    io,
    mem::ManuallyDrop,
    task::{Context, Poll},
};

use super::{OpAble, OpKind};
use crate::driver::{
    self,
    raw::Cqe,
    ring,
    uring::{PreTake, Taken, UringInner},
};

/// A multishot operation in flight.
///
/// The driver queues its CQEs in the slab entry; [`poll_next`](Self::poll_next) takes them in
/// order. The op ends with the first CQE without `IORING_CQE_F_MORE`, which frees the slot.
///
/// Dropping it before that discards the queued CQEs ([`OpAble::discard_cqe`]), keeps the data
/// alive in the driver until the final CQE (discarding every CQE until then) and pushes an
/// AsyncCancel.
pub(crate) struct MultishotOp<T: OpAble + 'static> {
    driver: driver::Inner,
    // Slab index, `usize::MAX` once the final CQE was taken.
    index: usize,
    // `Some` until `into_data` or drop.
    data: Option<T>,
}

impl<T: OpAble + 'static> MultishotOp<T> {
    /// Submit `data` to the current driver. Hands `data` back if the SQ stayed full.
    ///
    /// # Panics
    /// Panics outside of a monoio runtime.
    pub(crate) fn submit(data: T) -> Result<Self, (io::Error, T)> {
        driver::CURRENT.with(|inner| Self::submit_in(inner, data))
    }

    /// Submit `data` to the given driver.
    pub(crate) fn submit_in(driver: &driver::Inner, mut data: T) -> Result<Self, (io::Error, T)> {
        debug_assert!(T::KIND == OpKind::Multishot);
        match UringInner::submit_index(&driver.0, &mut data) {
            Ok(index) => Ok(Self {
                driver: driver.clone(),
                index,
                data: Some(data),
            }),
            Err(e) => Err((e, data)),
        }
    }

    /// The next CQE; `Ready(None)` after the final one was returned.
    pub(crate) fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Cqe>> {
        if self.index == usize::MAX {
            return Poll::Ready(None);
        }
        let next = ready!(UringInner::poll_multi(&self.driver.0, self.index, cx));
        match next {
            Some(cqe) if cqe.more() => {}
            // The final CQE: the driver freed the slot.
            _ => self.index = usize::MAX,
        }
        Poll::Ready(next)
    }

    /// [`poll_next`](Self::poll_next), with the buffers the driver took when it reaped the CQE
    /// (only after [`set_pretake`](Self::set_pretake)).
    pub(crate) fn poll_next_taken(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<(Cqe, Option<Taken>)>> {
        if self.index == usize::MAX {
            return Poll::Ready(None);
        }
        let next = ready!(UringInner::poll_multi_taken(&self.driver.0, self.index, cx));
        match &next {
            Some((cqe, _)) if cqe.more() => {}
            // The final CQE: the driver freed the slot.
            _ => self.index = usize::MAX,
        }
        Poll::Ready(next)
    }

    /// Let the driver take the provided buffers of each CQE when it reaps it, in CQ order
    /// (see [`PreTake`]). Call it right after the submit.
    pub(crate) fn set_pretake(&self, pre: PreTake) {
        if self.index != usize::MAX {
            UringInner::set_pretake(&self.driver.0, self.index, pre);
        }
    }

    /// Let the driver merge successful CQEs with `F_MORE` while they wait in the queue, by
    /// OR-ing their results (poll masks). Call it right after the submit; not with
    /// [`set_pretake`](Self::set_pretake).
    pub(crate) fn set_coalesce(&self) {
        if self.index != usize::MAX {
            UringInner::set_coalesce(&self.driver.0, self.index);
        }
    }

    /// The final CQE was returned by `poll_next`.
    #[inline]
    pub(crate) fn is_finished(&self) -> bool {
        self.index == usize::MAX
    }

    /// The kernel posted the final CQE (maybe not taken yet).
    pub(crate) fn kernel_done(&self) -> bool {
        self.is_finished() || UringInner::multi_finished(&self.driver.0, self.index)
    }

    /// Ask the kernel to cancel the op (AsyncCancel). Keep polling: the kernel ends it with a
    /// final CQE, usually `-ECANCELED`.
    pub(crate) fn cancel(&self) {
        if !self.kernel_done() {
            // SAFETY: `index` is the slot of this in-flight op.
            unsafe { UringInner::cancel_op(&self.driver.0, self.index) };
        }
    }

    /// The op data.
    #[inline]
    pub(crate) fn data(&self) -> &T {
        // SAFETY: `data` is `Some` until `into_data` or drop, which take `self`.
        unsafe { self.data.as_ref().unwrap_unchecked() }
    }

    /// The data back, once the kernel posted the final CQE. CQEs not taken yet are discarded.
    pub(crate) fn into_data(mut self) -> Result<T, Self> {
        if self.index != usize::MAX {
            // SAFETY: see `data`.
            let data = unsafe { self.data.as_mut().unwrap_unchecked() };
            if !UringInner::finish_multi(&self.driver.0, self.index, data) {
                return Err(self);
            }
            self.index = usize::MAX;
        }
        // SAFETY: see `data`.
        Ok(unsafe { self.data.take().unwrap_unchecked() })
    }
}

impl<T: OpAble + 'static> Drop for MultishotOp<T> {
    fn drop(&mut self) {
        if self.index != usize::MAX {
            UringInner::drop_multi(&self.driver.0, self.index, &mut self.data);
        }
    }
}

/// A [`MultishotOp`] held by a `Send` owner (a socket's readiness state, a listener's batch
/// accept): the op's slot index and its data, without the `Rc` of the driver.
///
/// The slot stays reserved for this handle, exactly as for a `MultishotOp`, until the handle
/// saw the final CQE or is dropped. Everything that touches the slot runs on the op's ring
/// (`driver::ring`): [`with_current`](Self::with_current) only there, and the drop releases the
/// op through [`ring::run_on`] (at once on the ring's thread, posted from any other; the ring's
/// driver then does what dropping a `MultishotOp` does: discard, keep the data until the final
/// CQE, AsyncCancel). So the index can never name another op: nobody else frees the slot.
///
/// `T` must not own memory the kernel reads or writes for the op (buffers): when the ring is
/// gone (its `IoUringDriver` dropped) the data is dropped at once, also if a stray reference
/// keeps the ring itself open with the op still armed. Fds, flags and plain values only, as in
/// `PollMulti` and `AcceptMulti`.
pub(crate) struct DetachedMulti<T: OpAble + ring::MaybeSend + 'static> {
    ring: ring::RingId,
    // Slab index, `usize::MAX` once the final CQE was taken (the slot is free).
    index: usize,
    // `None` only while attached in `with_current` (or after a panic in there, when the
    // attached op released the slot).
    data: Option<T>,
}

impl<T: OpAble + ring::MaybeSend + 'static> DetachedMulti<T> {
    /// Submit `data` to the current ring. Hands `data` back if the SQ stayed full.
    ///
    /// # Panics
    /// Panics outside of a monoio runtime.
    pub(crate) fn submit(data: T) -> Result<Self, (io::Error, T)> {
        let op = MultishotOp::submit(data)?;
        let ring = ring::current_ring();
        let mut op = ManuallyDrop::new(op);
        // SAFETY: each field of the forgotten op is moved out exactly once.
        unsafe { std::ptr::drop_in_place(&mut op.driver) };
        Ok(Self {
            ring,
            index: op.index,
            data: op.data.take(),
        })
    }

    /// The ring the op was submitted to.
    #[inline]
    pub(crate) fn ring(&self) -> ring::RingId {
        self.ring
    }

    /// The final CQE was returned by `poll_next`.
    #[inline]
    pub(crate) fn is_finished(&self) -> bool {
        self.index == usize::MAX
    }

    /// The op data.
    pub(crate) fn data(&self) -> Option<&T> {
        self.data.as_ref()
    }

    /// The data back, once the final CQE was returned (the slot is free).
    pub(crate) fn into_data(mut self) -> Result<T, Self> {
        if self.index != usize::MAX {
            return Err(self);
        }
        self.data.take().ok_or(self)
    }

    /// Ask the kernel to cancel the op (AsyncCancel), if it runs on the current ring and is
    /// not done; keep polling it. On another ring this does nothing (its owner releases it
    /// there).
    pub(crate) fn cancel(&self) {
        if self.index == usize::MAX || self.ring != ring::current_ring() {
            return;
        }
        driver::CURRENT.with(|inner| {
            if !UringInner::multi_finished(&inner.0, self.index) {
                // SAFETY: `index` is the slot of this op, reserved until the handle lets go.
                unsafe { UringInner::cancel_op(&inner.0, self.index) };
            }
        });
    }

    /// Run `f` on the op as a [`MultishotOp`] of the current driver, if the current ring is the
    /// op's (`None` otherwise, without calling `f`).
    pub(crate) fn with_current<R>(
        &mut self,
        f: impl FnOnce(&mut MultishotOp<T>) -> R,
    ) -> Option<R> {
        if self.ring != ring::current_ring() {
            return None;
        }
        let data = self.data.take()?;
        let mut op = MultishotOp {
            driver: driver::CURRENT.with(Clone::clone),
            index: self.index,
            data: Some(data),
        };
        // A panic in `f` drops `op`, which releases the slot; `data` stays `None` then.
        let r = f(&mut op);
        let mut op = ManuallyDrop::new(op);
        self.index = op.index;
        self.data = op.data.take();
        // SAFETY: the forgotten op's driver handle is dropped exactly once.
        unsafe { std::ptr::drop_in_place(&mut op.driver) };
        Some(r)
    }
}

impl<T: OpAble + ring::MaybeSend + 'static> Drop for DetachedMulti<T> {
    fn drop(&mut self) {
        let Some(data) = self.data.take() else {
            return;
        };
        if self.index == usize::MAX {
            // Finished: the slot is free, the data is ours.
            return;
        }
        let index = self.index;
        ring::run_on(self.ring, move |driver| {
            if let Some(driver) = driver {
                drop(MultishotOp {
                    driver: driver.clone(),
                    index,
                    data: Some(data),
                });
            }
            // Else the ring is gone, and its op table with it: only the data is left to drop.
        });
    }
}
