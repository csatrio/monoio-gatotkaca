//! [`create_dir_all`] and [`remove_dir_all`].

use std::{io, path::Path};

/// Recursively creates a directory and all of its missing parents.
///
/// With the `mkdirat` feature each component is created with io_uring `mkdirat`; without it the
/// call is [`std::fs::create_dir_all`], run through the blocking pool with the `sync` feature
/// and on the current thread without it.
///
/// # Errors
///
/// Same as [`std::fs::create_dir_all`]. An existing directory at `path` is not an error.
///
/// # Examples
///
/// ```no_run
/// #[monoio::main]
/// async fn main() -> std::io::Result<()> {
///     monoio::fs::create_dir_all("/some/dir").await?;
///     Ok(())
/// }
/// ```
pub async fn create_dir_all<P: AsRef<Path>>(path: P) -> io::Result<()> {
    #[cfg(feature = "mkdirat")]
    {
        super::DirBuilder::new().recursive(true).create(path).await
    }
    #[cfg(not(feature = "mkdirat"))]
    {
        let path = path.as_ref().to_owned();
        super::asyncify(move || std::fs::create_dir_all(path)).await
    }
}

/// Removes a directory and all of its contents. Use carefully!
///
/// This is an async version of [`std::fs::remove_dir_all`]. It runs through the blocking pool
/// with the `sync` feature, on the current thread without it.
///
/// # Examples
///
/// ```no_run
/// #[monoio::main]
/// async fn main() -> std::io::Result<()> {
///     monoio::fs::remove_dir_all("/some/dir").await?;
///     Ok(())
/// }
/// ```
pub async fn remove_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    super::asyncify(move || std::fs::remove_dir_all(path)).await
}
