//! Shim-only extensions (feature `gk`): kTLS, the owned fs mode, zero-copy UDP sends, file-to-socket
//! splice and `bind_per_core`. One import path for salvo's `cfg`'d code; real-tokio builds never see this
//! module. Filled in by their tasks.

#[cfg(feature = "fs")]
pub use self::uring_fs::FileUringExt;

#[cfg(feature = "fs")]
mod uring_fs {
    use crate::fs::File;
    use bytes::{Bytes, BytesMut};
    use std::future::Future;
    use std::io;

    /// Owned-buffer, positional file IO (the engine's owned mode): the kernel reads into or writes
    /// from the `Bytes`/`BytesMut` itself, so there is no copy. None of the methods uses or moves the
    /// file cursor; they wait for cursor IO in flight first. The futures are `Send`.
    ///
    /// A dropped [`write_all_at`](FileUringExt::write_all_at) keeps writing in the background, and
    /// `set_len`, `sync_*` and cursor IO wait for it.
    pub trait FileUringExt {
        /// Reads up to `len` bytes at `pos` into a fresh buffer; keeps reading until `len` bytes or
        /// end of file.
        fn read_bytes_at(
            &self,
            len: usize,
            pos: u64,
        ) -> impl Future<Output = io::Result<Bytes>> + Send;

        /// Reads into `buf` from its start at `pos`; on `Ok(n)` the buffer has `len == n`.
        fn read_at_owned(
            &self,
            buf: BytesMut,
            pos: u64,
        ) -> impl Future<Output = (io::Result<usize>, BytesMut)> + Send;

        /// Writes all of `buf` at `pos`, handing the buffer back.
        fn write_all_at(
            &self,
            buf: Bytes,
            pos: u64,
        ) -> impl Future<Output = (io::Result<()>, Bytes)> + Send;
    }

    impl FileUringExt for File {
        fn read_bytes_at(
            &self,
            len: usize,
            pos: u64,
        ) -> impl Future<Output = io::Result<Bytes>> + Send {
            self.inner.read_bytes_at(len, pos)
        }

        fn read_at_owned(
            &self,
            buf: BytesMut,
            pos: u64,
        ) -> impl Future<Output = (io::Result<usize>, BytesMut)> + Send {
            self.inner.read_at_owned(buf, pos)
        }

        fn write_all_at(
            &self,
            buf: Bytes,
            pos: u64,
        ) -> impl Future<Output = (io::Result<()>, Bytes)> + Send {
            self.inner.write_all_at_owned(buf, pos)
        }
    }
}
pub mod fixed;
#[cfg(feature = "gk-ktls")]
pub mod ktls;
#[cfg(all(feature = "net", not(loom)))]
pub mod splice;
#[cfg(feature = "gk-udp-zc")]
pub mod udp_zc;
#[cfg(all(feature = "net", not(loom)))]
pub mod zc;
// A loom build leaves out `crate::net`: only the lend registry of `zc`, for its model.
#[cfg(all(feature = "net", loom))]
mod zc {
    mod lent;
}
