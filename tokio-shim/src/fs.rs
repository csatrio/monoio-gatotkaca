//! Asynchronous file system operations, with tokio's names, over the engine's `fs`.
//!
//! [`File`] is tokio's borrowed-mode file: `AsyncRead`/`AsyncWrite`/`AsyncSeek` at a cursor, through
//! the engine's staging buffer (one copy per read miss or write; a read of page-cache data goes
//! straight into the caller's buffer through `preadv2(RWF_NOWAIT)`). Reads and writes of
//! caller-owned buffers with no copy are the shim-only `tokio::gk::FileUringExt` (feature `gk`).
//!
//! Whole-file helpers and path operations (`read`, `write`, `rename`, `open`, …) run `std::fs` on the
//! blocking pool, as tokio does: the engine's ring futures hold the thread-local driver and are not
//! `Send`, and handlers need `Send` futures. Cursor IO on a [`File`] and the `FileUringExt` methods
//! use the ring.
//!
//! Operations without an io_uring opcode (`metadata`, `set_permissions`, …) run on the engine's
//! blocking pool, like in tokio. `metadata` and friends return the `std::fs` types, as tokio does.

use crate::io::{AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};

use std::fmt;
use std::io::{self, IoSlice, SeekFrom};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Runs a blocking call on the engine's blocking pool and returns its result.
pub(crate) async fn asyncify<F, T>(f: F) -> io::Result<T>
where
    F: FnOnce() -> io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    match monoio::spawn_blocking(f).await {
        Ok(res) => res,
        Err(e) => match e.try_into_panic() {
            Ok(payload) => std::panic::resume_unwind(payload),
            Err(_) => Err(io::Error::other("background task failed")),
        },
    }
}

/// A reference to an open file on the filesystem (tokio's `fs::File`).
///
/// It is `Send + Sync` and `Unpin`. Dropping it closes the descriptor in the background.
pub struct File {
    pub(crate) inner: monoio::fs::File,
}

impl fmt::Debug for File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("tokio::fs::File").field("std", &self.inner).finish()
    }
}

impl File {
    /// Attempts to open a file in read-only mode.
    pub async fn open(path: impl AsRef<Path>) -> io::Result<File> {
        OpenOptions::new().read(true).open(path).await
    }

    /// Opens a file in write-only mode, creating it or truncating it.
    pub async fn create(path: impl AsRef<Path>) -> io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .await
    }

    /// Opens a file in read-write mode; fails if it already exists.
    pub async fn create_new<P: AsRef<Path>>(path: P) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
            .await
    }

    /// Returns a new [`OpenOptions`] object.
    #[must_use]
    pub fn options() -> OpenOptions {
        OpenOptions::new()
    }

    /// Converts a [`std::fs::File`] to a [`tokio::fs::File`](File).
    ///
    /// # Panics
    ///
    /// Never in practice: the engine's conversion only wraps the descriptor.
    pub fn from_std(std: std::fs::File) -> File {
        File {
            inner: monoio::fs::File::from_std(std).expect("File::from_std"),
        }
    }

    /// Truncates or extends the underlying file to `size` bytes.
    pub async fn set_len(&self, size: u64) -> io::Result<()> {
        self.inner.set_len(size).await
    }

    /// Queries metadata about the underlying file.
    pub async fn metadata(&self) -> io::Result<std::fs::Metadata> {
        let std = self.dup_std()?;
        asyncify(move || std.metadata()).await
    }

    /// Attempts to sync all OS-internal metadata to disk.
    pub async fn sync_all(&self) -> io::Result<()> {
        // gk: the engine's ring fsync future is not `Send`; run it on the blocking pool after the
        // staged op in flight (the future must be `Send` for tus' `#[async_trait]` store).
        self.inner
            .with_exclusive_fd(|fd| with_borrowed_std(fd, |f| f.sync_all()))
            .await
    }

    /// This function is similar to `sync_all`, except that it may not synchronize file metadata.
    pub async fn sync_data(&self) -> io::Result<()> {
        self.inner
            .with_exclusive_fd(|fd| with_borrowed_std(fd, |f| f.sync_data()))
            .await
    }

    /// Creates a new `File` on the same open file (`dup(2)`); the cursor is shared.
    pub async fn try_clone(&self) -> io::Result<File> {
        self.inner.try_clone().await.map(|inner| File { inner })
    }

    /// Destructures `File` into a [`std::fs::File`], after waiting for the operation in flight.
    ///
    /// # Panics
    ///
    /// For a direct-only file (it has no descriptor).
    pub async fn into_std(self) -> std::fs::File {
        self.inner.into_std().await
    }

    /// Tries to immediately destructure into a [`std::fs::File`]; gives the file back while an
    /// operation is in flight.
    pub fn try_into_std(self) -> Result<std::fs::File, Self> {
        self.inner
            .try_into_std()
            .map_err(|inner| File { inner })
    }

    /// Changes the timestamps of the underlying file, after the operation in flight.
    pub async fn set_times(&self, times: FileTimes) -> io::Result<()> {
        let times = times.into_std();
        self.inner
            .with_exclusive_fd(move |fd| with_borrowed_std(fd, |f| f.set_times(times)))
            .await
    }

    /// Changes the modification time of the underlying file.
    pub async fn set_modified(&self, time: std::time::SystemTime) -> io::Result<()> {
        self.set_times(FileTimes::new().set_modified(time)).await
    }

    /// Changes the permissions on the underlying file.
    pub async fn set_permissions(&self, perm: std::fs::Permissions) -> io::Result<()> {
        let std = self.dup_std()?;
        asyncify(move || std.set_permissions(perm)).await
    }

    /// Sets the maximum buffer size for the staging buffer (default 2 MiB).
    pub fn set_max_buf_size(&mut self, max_buf_size: usize) {
        assert!(max_buf_size > 0, "`max_buf_size` must be greater than 0");
        self.inner.set_max_buf_size(max_buf_size);
    }

    /// Returns the maximum buffer size for the staging buffer.
    pub fn max_buf_size(&self) -> usize {
        self.inner.max_buf_size()
    }

    /// A private duplicate of the descriptor, for blocking calls that must not borrow `self`.
    fn dup_std(&self) -> io::Result<std::fs::File> {
        let fd = self.inner.as_raw_fd();
        if fd < 0 {
            return Err(io::Error::from(io::ErrorKind::Unsupported));
        }
        // SAFETY: `self` keeps the descriptor open for the length of this call; the duplicate is
        // ours.
        let borrowed = unsafe { BorrowedFd::borrow_raw(fd) };
        borrowed.try_clone_to_owned().map(std::fs::File::from)
    }
}

/// Runs `f` on a `std::fs::File` that borrows `fd` (never closed here).
fn with_borrowed_std<R>(fd: RawFd, f: impl FnOnce(&std::fs::File) -> io::Result<R>) -> io::Result<R> {
    use std::os::fd::FromRawFd;
    // SAFETY: the engine keeps `fd` open while the closure runs; `ManuallyDrop` never closes it.
    let file = std::mem::ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(fd) });
    f(&file)
}

impl AsyncRead for File {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        // SAFETY: the engine writes the first `n` bytes of the slice and reports `n`.
        let unfilled = unsafe { dst.unfilled_mut() };
        let n = ready!(this.inner.poll_read(cx, unfilled))?;
        // SAFETY: the first `n` unfilled bytes were just written.
        unsafe { dst.assume_init(n) };
        dst.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for File {
    fn start_seek(self: Pin<&mut Self>, pos: SeekFrom) -> io::Result<()> {
        self.get_mut().inner.start_seek(pos)
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        self.get_mut().inner.poll_complete(cx)
    }
}

impl AsyncWrite for File {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        src: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().inner.poll_write(cx, src)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().inner.poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().inner.poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().inner.poll_shutdown(cx)
    }
}

impl std::os::fd::FromRawFd for File {
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        // SAFETY: the caller owns `fd` and hands it over.
        Self::from_std(unsafe { std::os::fd::FromRawFd::from_raw_fd(fd) })
    }
}

impl From<std::fs::File> for File {
    fn from(std: std::fs::File) -> Self {
        Self::from_std(std)
    }
}

impl AsRawFd for File {
    fn as_raw_fd(&self) -> RawFd {
        self.inner.as_raw_fd()
    }
}

impl AsFd for File {
    fn as_fd(&self) -> BorrowedFd<'_> {
        // SAFETY: the descriptor stays open as long as `self` is borrowed.
        unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
    }
}

/// Timestamps to set with [`File::set_times`] (tokio's `fs::FileTimes`, MIT, Tokio Contributors).
#[derive(Debug, Clone, Default)]
#[must_use = "must be applied to a file via `File::set_times` to have any effect"]
pub struct FileTimes {
    accessed: Option<std::time::SystemTime>,
    modified: Option<std::time::SystemTime>,
}

impl FileTimes {
    /// Creates a new `FileTimes` with no times set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the last access time.
    pub fn set_accessed(mut self, t: std::time::SystemTime) -> Self {
        self.accessed = Some(t);
        self
    }

    /// Sets the last modification time.
    pub fn set_modified(mut self, t: std::time::SystemTime) -> Self {
        self.modified = Some(t);
        self
    }

    fn into_std(self) -> std::fs::FileTimes {
        let mut t = std::fs::FileTimes::new();
        if let Some(a) = self.accessed {
            t = t.set_accessed(a);
        }
        if let Some(m) = self.modified {
            t = t.set_modified(m);
        }
        t
    }
}

/// Options and flags which can be used to configure how a file is opened (tokio's
/// `fs::OpenOptions`).
///
/// The `open(2)` runs on the blocking pool, as in tokio: the engine's io_uring open future holds
/// the ring and is not `Send`, and handlers need `Send` futures.
#[derive(Clone, Debug)]
pub struct OpenOptions(std::fs::OpenOptions);

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenOptions {
    /// Creates a blank new set of options.
    #[must_use]
    pub fn new() -> OpenOptions {
        OpenOptions(std::fs::OpenOptions::new())
    }

    /// Sets the option for read access.
    pub fn read(&mut self, read: bool) -> &mut OpenOptions {
        self.0.read(read);
        self
    }

    /// Sets the option for write access.
    pub fn write(&mut self, write: bool) -> &mut OpenOptions {
        self.0.write(write);
        self
    }

    /// Sets the option for the append mode.
    pub fn append(&mut self, append: bool) -> &mut OpenOptions {
        self.0.append(append);
        self
    }

    /// Sets the option for truncating a previous file.
    pub fn truncate(&mut self, truncate: bool) -> &mut OpenOptions {
        self.0.truncate(truncate);
        self
    }

    /// Sets the option to create a new file, or open it if it already exists.
    pub fn create(&mut self, create: bool) -> &mut OpenOptions {
        self.0.create(create);
        self
    }

    /// Sets the option to create a new file, failing if it already exists.
    pub fn create_new(&mut self, create_new: bool) -> &mut OpenOptions {
        self.0.create_new(create_new);
        self
    }

    /// Sets the mode bits that a new file will be created with (default `0o666`).
    pub fn mode(&mut self, mode: u32) -> &mut OpenOptions {
        OpenOptionsExt::mode(&mut self.0, mode);
        self
    }

    /// Passes custom flags to the `flags` argument of `open`.
    pub fn custom_flags(&mut self, flags: i32) -> &mut OpenOptions {
        OpenOptionsExt::custom_flags(&mut self.0, flags);
        self
    }

    /// Opens a file at `path` with the options specified by `self`.
    pub async fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        let opts = self.0.clone();
        let path = path.as_ref().to_owned();
        let std = asyncify(move || opts.open(path)).await?;
        monoio::fs::File::from_std(std).map(|inner| File { inner })
    }
}

impl From<std::fs::OpenOptions> for OpenOptions {
    fn from(options: std::fs::OpenOptions) -> Self {
        OpenOptions(options)
    }
}

/// A builder for creating directories (tokio's `fs::DirBuilder`).
#[derive(Debug, Default)]
pub struct DirBuilder {
    recursive: bool,
    mode: Option<u32>,
}

impl DirBuilder {
    /// Creates a new set of options with default mode/security settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Indicates whether to create directories recursively (including all parent directories).
    pub fn recursive(&mut self, recursive: bool) -> &mut Self {
        self.recursive = recursive;
        self
    }

    /// Sets the mode to create new directories with.
    pub fn mode(&mut self, mode: u32) -> &mut Self {
        self.mode = Some(mode);
        self
    }

    /// Creates the specified directory with the configured options.
    pub async fn create(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let path = path.as_ref().to_owned();
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(self.recursive);
        if let Some(mode) = self.mode {
            builder.mode(mode);
        }
        asyncify(move || builder.create(path)).await
    }
}

/// Reads the entire contents of a file into a bytes vector.
pub async fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::read(path)).await
}

/// Reads the entire contents of a file into a string.
pub async fn read_to_string(path: impl AsRef<Path>) -> io::Result<String> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::read_to_string(path)).await
}

/// Creates a future that will open a file for writing and write the entire contents of `contents`
/// to it. An owned `Vec<u8>`, `String` or `Bytes` is moved to the blocking pool without a copy
/// (as in tokio); any other `contents` is copied once.
pub async fn write(path: impl AsRef<Path>, contents: impl AsRef<[u8]>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    let contents = crate::util::as_ref::upgrade(contents);
    asyncify(move || std::fs::write(path, contents)).await
}

/// Creates a new, empty directory at the provided path.
pub async fn create_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::create_dir(path)).await
}

/// Recursively creates a directory and all of its parent components if they are missing.
pub async fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::create_dir_all(path)).await
}

/// Removes a file from the filesystem.
pub async fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::remove_file(path)).await
}

/// Removes an existing, empty directory.
pub async fn remove_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::remove_dir(path)).await
}

/// Removes a directory at this path, after removing all its contents.
pub async fn remove_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    monoio::fs::remove_dir_all(path).await
}

/// Renames a file or directory to a new name, replacing the original file if `to` already exists.
pub async fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let (from, to) = (from.as_ref().to_owned(), to.as_ref().to_owned());
    asyncify(move || std::fs::rename(from, to)).await
}

/// Copies the contents of one file to another; returns the number of bytes copied.
pub async fn copy(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<u64> {
    monoio::fs::copy(from, to).await
}

/// Creates a new hard link on the filesystem.
pub async fn hard_link(original: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<()> {
    let (a, b) = (original.as_ref().to_owned(), link.as_ref().to_owned());
    asyncify(move || std::fs::hard_link(a, b)).await
}

/// Creates a new symbolic link on the filesystem.
pub async fn symlink(original: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<()> {
    let (a, b) = (original.as_ref().to_owned(), link.as_ref().to_owned());
    asyncify(move || std::os::unix::fs::symlink(a, b)).await
}

/// Reads a symbolic link, returning the file that the link points to.
pub async fn read_link(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::read_link(path)).await
}

/// Returns the canonical, absolute form of a path with all intermediate components normalized.
pub async fn canonicalize(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    monoio::fs::canonicalize(path).await
}

/// Returns `Ok(true)` if the path points at an existing entity.
pub async fn try_exists(path: impl AsRef<Path>) -> io::Result<bool> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::exists(path)).await
}

/// Given a path, queries the file system to get information about a file, directory, etc.
pub async fn metadata(path: impl AsRef<Path>) -> io::Result<std::fs::Metadata> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::metadata(path)).await
}

/// Queries the file system metadata for a path, without following symbolic links.
pub async fn symlink_metadata(path: impl AsRef<Path>) -> io::Result<std::fs::Metadata> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::symlink_metadata(path)).await
}

/// Changes the permissions found on a file or a directory.
pub async fn set_permissions(
    path: impl AsRef<Path>,
    perm: std::fs::Permissions,
) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::set_permissions(path, perm)).await
}

/// Returns a stream over the entries within a directory.
pub async fn read_dir(path: impl AsRef<Path>) -> io::Result<ReadDir> {
    monoio::fs::read_dir(path).await.map(ReadDir)
}

/// Reads the entries in a directory (tokio's `fs::ReadDir`).
#[derive(Debug)]
pub struct ReadDir(monoio::fs::ReadDir);

impl ReadDir {
    /// Returns the next entry in the directory stream.
    pub async fn next_entry(&mut self) -> io::Result<Option<DirEntry>> {
        std::future::poll_fn(|cx| self.poll_next_entry(cx)).await
    }

    /// Polls for the next directory entry in the stream.
    pub fn poll_next_entry(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<DirEntry>>> {
        self.0
            .poll_next_entry(cx)
            .map(|res| res.map(|entry| entry.map(DirEntry)))
    }
}

/// Entries returned by the [`ReadDir`] stream.
#[derive(Debug)]
pub struct DirEntry(monoio::fs::DirEntry);

impl DirEntry {
    /// Returns the full path to the file that this entry represents.
    pub fn path(&self) -> PathBuf {
        self.0.path()
    }

    /// Returns the bare file name of this directory entry without any other leading path component.
    pub fn file_name(&self) -> std::ffi::OsString {
        self.0.file_name()
    }

    /// Returns the underlying `d_ino` field in the contained `dirent` structure.
    pub fn ino(&self) -> u64 {
        self.0.ino()
    }

    /// Returns the metadata for the file that this entry points at (symlinks are not followed).
    pub async fn metadata(&self) -> io::Result<std::fs::Metadata> {
        self.0.metadata().await
    }

    /// Returns the file type for the file that this entry points at.
    pub async fn file_type(&self) -> io::Result<std::fs::FileType> {
        self.0.file_type().await
    }
}
