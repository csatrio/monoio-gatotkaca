//! IO traits

mod async_buf_read;
mod async_buf_read_ext;
mod async_read_rent;
mod async_read_rent_ext;
mod async_rent_cancelable;
mod async_rent_cancelable_ext;
mod async_write_rent;
mod async_write_rent_ext;

pub mod sink;
pub mod stream;

pub mod as_fd;
mod async_fd;
pub mod futures;
mod interest;
pub(crate) mod ready;
#[cfg(feature = "splice")]
pub mod splice;

pub use async_buf_read::AsyncBufRead;
pub use async_buf_read_ext::AsyncBufReadExt;
pub use async_fd::{
    AsyncFd, AsyncFdReadyGuard, AsyncFdReadyMutGuard, AsyncFdTryNewError, TryIoError,
};
pub use async_read_rent::{AsyncReadRent, AsyncReadRentAt};
pub use async_read_rent_ext::AsyncReadRentExt;
pub use async_rent_cancelable::{CancelableAsyncReadRent, CancelableAsyncWriteRent};
pub use async_rent_cancelable_ext::{CancelableAsyncReadRentExt, CancelableAsyncWriteRentExt};
pub use async_write_rent::{AsyncWriteRent, AsyncWriteRentAt};
pub use async_write_rent_ext::AsyncWriteRentExt;
pub use interest::Interest;
pub use ready::Ready;

mod util;

pub(crate) use util::operation_canceled;
#[cfg(feature = "splice")]
pub use util::zero_copy;
pub use util::{
    copy, BufReader, BufWriter, CancelHandle, CancelableSplit, Canceller, OwnedReadHalf,
    OwnedWriteHalf, PrefixedReadIo, Split, Splitable,
};
