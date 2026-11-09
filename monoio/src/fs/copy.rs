//! [`copy`] and [`hard_link`].

use std::{io, path::Path};

use super::asyncify;

/// Copies the contents of one file to another, and the permission bits of the original file
/// to the destination file. Returns the number of bytes copied.
///
/// This overwrites the destination file if it exists.
///
/// This is an async version of [`std::fs::copy`]. It runs through the blocking pool with the
/// `sync` feature, on the current thread without it.
///
/// # Examples
///
/// ```no_run
/// #[monoio::main]
/// async fn main() -> std::io::Result<()> {
///     monoio::fs::copy("foo.txt", "bar.txt").await?;
///     Ok(())
/// }
/// ```
pub async fn copy(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<u64> {
    let from = from.as_ref().to_owned();
    let to = to.as_ref().to_owned();
    asyncify(move || std::fs::copy(from, to)).await
}

/// Creates a new hard link on the filesystem: `link` becomes a new name for `original`.
///
/// This is an async version of [`std::fs::hard_link`]. It runs through the blocking pool with
/// the `sync` feature, on the current thread without it.
///
/// # Examples
///
/// ```no_run
/// #[monoio::main]
/// async fn main() -> std::io::Result<()> {
///     monoio::fs::hard_link("a.txt", "b.txt").await?; // b.txt now names the same file
///     Ok(())
/// }
/// ```
pub async fn hard_link(original: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<()> {
    let original = original.as_ref().to_owned();
    let link = link.as_ref().to_owned();
    asyncify(move || std::fs::hard_link(original, link)).await
}
