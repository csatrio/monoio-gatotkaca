//! Path queries: [`canonicalize`], [`read_link`], [`try_exists`].

use std::{
    io,
    path::{Path, PathBuf},
};

use super::asyncify;

/// Returns the canonical, absolute form of a path with all intermediate components normalized
/// and symbolic links resolved.
///
/// This is an async version of [`std::fs::canonicalize`]. There is no io_uring opcode for it: it
/// runs through the blocking pool with the `sync` feature, on the current thread without it.
///
/// # Examples
///
/// ```no_run
/// #[monoio::main]
/// async fn main() -> std::io::Result<()> {
///     let path = monoio::fs::canonicalize("../a/../foo.txt").await?;
///     Ok(())
/// }
/// ```
pub async fn canonicalize(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::canonicalize(path)).await
}

/// Reads a symbolic link, returning the path it points to.
///
/// This is an async version of [`std::fs::read_link`]. There is no io_uring opcode for it: it
/// runs through the blocking pool with the `sync` feature, on the current thread without it.
pub async fn read_link(path: impl AsRef<Path>) -> io::Result<PathBuf> {
    let path = path.as_ref().to_owned();
    asyncify(move || std::fs::read_link(path)).await
}

/// Returns `Ok(true)` if the path points at an existing entity, `Ok(false)` if it does not.
///
/// This function traverses symbolic links: a broken link gives `Ok(false)`. Other errors (no
/// permission to read a parent directory, ...) are returned as `Err`.
///
/// This is an async version of [`Path::try_exists`], built on [`metadata`](super::metadata)
/// (io_uring `statx`).
///
/// # Examples
///
/// ```no_run
/// #[monoio::main]
/// async fn main() -> std::io::Result<()> {
///     let exists = monoio::fs::try_exists("foo.txt").await?;
///     Ok(())
/// }
/// ```
pub async fn try_exists(path: impl AsRef<Path>) -> io::Result<bool> {
    match super::metadata(path).await {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}
