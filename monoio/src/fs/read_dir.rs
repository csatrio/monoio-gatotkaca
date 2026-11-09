//! [`read_dir`]: directory entries read in batches (adapted from tokio 1.54.1 `src/fs/read_dir.rs`,
//! MIT).
//!
//! There is no io_uring opcode for `getdents`. With the `sync` feature each batch of
//! [`CHUNK_SIZE`] entries is read on the blocking pool; without it the batch is read on the
//! current thread.

use std::{
    collections::VecDeque,
    ffi::OsString,
    fs::{FileType, Metadata},
    io,
    os::unix::fs::DirEntryExt,
    path::{Path, PathBuf},
    sync::Arc,
    task::{Context, Poll},
};

use super::asyncify;

/// Entries read per batch.
const CHUNK_SIZE: usize = 32;

type Chunk = (VecDeque<io::Result<DirEntry>>, std::fs::ReadDir, bool);

/// Returns a stream over the entries within a directory.
///
/// This is an async version of [`std::fs::read_dir`]. The entries are read in batches of 32,
/// on the blocking pool with the `sync` feature and on the current thread without it.
///
/// # Examples
///
/// ```no_run
/// #[monoio::main]
/// async fn main() -> std::io::Result<()> {
///     let mut entries = monoio::fs::read_dir(".").await?;
///     while let Some(entry) = entries.next_entry().await? {
///         println!("{:?}", entry.path());
///     }
///     Ok(())
/// }
/// ```
pub async fn read_dir(path: impl AsRef<Path>) -> io::Result<ReadDir> {
    let path = path.as_ref().to_owned();
    asyncify(move || {
        let mut std = std::fs::read_dir(path)?;
        let mut buf = VecDeque::with_capacity(CHUNK_SIZE);
        let remain = next_chunk(&mut buf, &mut std);
        Ok(ReadDir(State::Idle(Some((buf, std, remain)))))
    })
    .await
}

/// The entries of a directory, returned by [`read_dir`].
///
/// Each call to [`next_entry`](ReadDir::next_entry) yields one [`DirEntry`]; an `Err` reports
/// an IO error met while reading the directory.
#[must_use = "streams do nothing unless polled"]
pub struct ReadDir(State);

enum State {
    /// `None` once the directory is exhausted or a batch was lost.
    Idle(Option<Chunk>),
    #[cfg(feature = "sync")]
    Pending(crate::task::JoinHandle<Chunk>),
}

impl std::fmt::Debug for ReadDir {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &self.0 {
            State::Idle(Some(_)) => "Idle",
            State::Idle(None) => "Done",
            #[cfg(feature = "sync")]
            State::Pending(_) => "Pending",
        };
        f.debug_tuple("ReadDir").field(&state).finish()
    }
}

impl ReadDir {
    /// Returns the next entry in the directory, or `None` at the end.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe: a batch being read stays in the `ReadDir`.
    pub async fn next_entry(&mut self) -> io::Result<Option<DirEntry>> {
        std::future::poll_fn(|cx| self.poll_next_entry(cx)).await
    }

    /// Polls for the next entry in the directory.
    ///
    /// Returns `Poll::Pending` while a batch is being read (only with the `sync` feature),
    /// `Ready(Ok(Some(entry)))` for an entry, `Ready(Ok(None))` at the end and `Ready(Err(_))`
    /// for an IO error. Only the waker of the most recent call is woken.
    pub fn poll_next_entry(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<DirEntry>>> {
        #[cfg(not(feature = "sync"))]
        let _ = cx;
        loop {
            match self.0 {
                State::Idle(ref mut data) => {
                    let Some((buf, _, remain)) = data.as_mut() else {
                        return Poll::Ready(Ok(None));
                    };
                    if let Some(ent) = buf.pop_front() {
                        return Poll::Ready(ent.map(Some));
                    }
                    if !*remain {
                        *data = None;
                        return Poll::Ready(Ok(None));
                    }
                    let (mut buf, mut std, _) = data.take().expect("checked above");

                    #[cfg(feature = "sync")]
                    {
                        self.0 = State::Pending(crate::spawn_blocking(move || {
                            let remain = next_chunk(&mut buf, &mut std);
                            (buf, std, remain)
                        }));
                    }
                    #[cfg(not(feature = "sync"))]
                    {
                        let remain = next_chunk(&mut buf, &mut std);
                        *data = Some((buf, std, remain));
                    }
                }
                #[cfg(feature = "sync")]
                State::Pending(ref mut handle) => {
                    use std::{future::Future, pin::Pin};

                    let res = std::task::ready!(Pin::new(handle).poll(cx));
                    match res {
                        Ok(chunk) => self.0 = State::Idle(Some(chunk)),
                        Err(e) => {
                            self.0 = State::Idle(None);
                            match e.try_into_panic() {
                                Ok(payload) => std::panic::resume_unwind(payload),
                                Err(_) => {
                                    return Poll::Ready(Err(io::Error::other(
                                        "background task failed",
                                    )))
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Reads up to [`CHUNK_SIZE`] entries into `buf`, stopping after an error. Returns whether the
/// directory may have more entries.
fn next_chunk(buf: &mut VecDeque<io::Result<DirEntry>>, std: &mut std::fs::ReadDir) -> bool {
    for _ in 0..CHUNK_SIZE {
        let Some(ret) = std.next() else {
            return false;
        };
        let success = ret.is_ok();
        buf.push_back(ret.map(|std| DirEntry {
            file_type: std.file_type().ok(),
            std: Arc::new(std),
        }));
        if !success {
            break;
        }
    }
    true
}

/// An entry of a directory, yielded by [`ReadDir`].
///
/// A wrapper of [`std::fs::DirEntry`]; the type and metadata calls return the `std::fs` types.
#[derive(Debug)]
pub struct DirEntry {
    file_type: Option<FileType>,
    std: Arc<std::fs::DirEntry>,
}

impl DirEntry {
    /// Returns the full path of the entry: the path given to [`read_dir`] joined with the
    /// entry's file name.
    pub fn path(&self) -> PathBuf {
        self.std.path()
    }

    /// Returns the bare file name of the entry, without any leading path component.
    pub fn file_name(&self) -> OsString {
        self.std.file_name()
    }

    /// Returns the `d_ino` field of the underlying `dirent`.
    pub fn ino(&self) -> u64 {
        self.std.ino()
    }

    /// Returns the metadata of the entry. Symbolic links are not followed (like
    /// `symlink_metadata`).
    ///
    /// This is an async version of [`std::fs::DirEntry::metadata`]; it runs through the
    /// blocking pool with the `sync` feature, on the current thread without it.
    pub async fn metadata(&self) -> io::Result<Metadata> {
        let std = self.std.clone();
        asyncify(move || std.metadata()).await
    }

    /// Returns the file type of the entry. Symbolic links are not followed.
    ///
    /// The type read with the directory entry is returned when there is one (no system call);
    /// otherwise it is looked up like [`metadata`](DirEntry::metadata).
    pub async fn file_type(&self) -> io::Result<FileType> {
        if let Some(file_type) = self.file_type {
            return Ok(file_type);
        }
        let std = self.std.clone();
        asyncify(move || std.file_type()).await
    }
}
