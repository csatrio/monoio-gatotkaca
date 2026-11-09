//! Directory functions: `create_dir_all`, `DirBuilder`, `remove_dir`, `read_dir`.
//!
//! Adapted from tokio 1.54.1 tests/fs_dir.rs (MIT); the batch, cancel and thread-pool tests
//! are new.

use std::{collections::BTreeSet, future::Future, pin::pin, task::Poll};

use monoio::fs;
use tempfile::tempdir;

#[cfg(feature = "mkdirat")]
#[monoio::test_all]
async fn create_dir() {
    let base_dir = tempdir().unwrap();
    let new_dir = base_dir.path().join("foo");

    fs::create_dir(&new_dir).await.unwrap();
    assert!(new_dir.is_dir());
}

#[monoio::test_all]
async fn create_all() {
    let base_dir = tempdir().unwrap();
    let new_dir = base_dir.path().join("foo").join("bar");

    fs::create_dir_all(&new_dir).await.unwrap();
    assert!(new_dir.is_dir());
    // An existing directory is not an error.
    fs::create_dir_all(&new_dir).await.unwrap();
}

#[monoio::test_all]
async fn create_all_over_file_fails() {
    let base_dir = tempdir().unwrap();
    let file = base_dir.path().join("file");
    std::fs::write(&file, b"x").unwrap();

    assert!(fs::create_dir_all(file.join("sub")).await.is_err());
}

#[cfg(feature = "mkdirat")]
#[monoio::test_all]
async fn build_dir() {
    let base_dir = tempdir().unwrap();
    let new_dir = base_dir.path().join("foo").join("bar");

    fs::DirBuilder::new()
        .recursive(true)
        .create(&new_dir)
        .await
        .unwrap();
    assert!(new_dir.is_dir());
    assert!(fs::DirBuilder::new()
        .recursive(false)
        .create(&new_dir)
        .await
        .is_err());
}

#[cfg(feature = "mkdirat")]
#[monoio::test_all]
async fn build_dir_mode_read_only() {
    use std::os::unix::fs::DirBuilderExt;

    let base_dir = tempdir().unwrap();
    let new_dir = base_dir.path().join("abc");

    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o444)
        .create(&new_dir)
        .await
        .unwrap();
    assert!(std::fs::metadata(&new_dir)
        .unwrap()
        .permissions()
        .readonly());
}

#[cfg(feature = "unlinkat")]
#[monoio::test_all]
async fn remove() {
    let base_dir = tempdir().unwrap();
    let new_dir = base_dir.path().join("foo");
    std::fs::create_dir(&new_dir).unwrap();

    fs::remove_dir(&new_dir).await.unwrap();
    assert!(!new_dir.exists());
}

#[monoio::test_all]
async fn read_inherent() {
    let base_dir = tempdir().unwrap();
    let p = base_dir.path();
    std::fs::create_dir(p.join("aa")).unwrap();
    std::fs::create_dir(p.join("bb")).unwrap();
    std::fs::create_dir(p.join("cc")).unwrap();

    let mut files = Vec::new();
    let mut entries = fs::read_dir(p).await.unwrap();
    while let Some(e) = entries.next_entry().await.unwrap() {
        files.push(e.file_name().to_str().unwrap().to_string());
    }
    // The end is sticky.
    assert!(entries.next_entry().await.unwrap().is_none());

    files.sort(); // the order is not guaranteed
    assert_eq!(files, ["aa", "bb", "cc"]);
}

#[monoio::test_all]
async fn read_dir_entry_info() {
    use std::os::unix::fs::MetadataExt;

    let temp_dir = tempdir().unwrap();
    let file_path = temp_dir.path().join("a.txt");
    std::fs::write(&file_path, b"Hello File!").unwrap();

    let mut dir = fs::read_dir(temp_dir.path()).await.unwrap();
    let first_entry = dir.next_entry().await.unwrap().unwrap();

    assert_eq!(first_entry.path(), file_path);
    assert_eq!(first_entry.file_name(), "a.txt");
    let meta: std::fs::Metadata = first_entry.metadata().await.unwrap();
    assert!(meta.is_file());
    assert_eq!(meta.len(), 11);
    assert_eq!(first_entry.ino(), meta.ino());
    let file_type: std::fs::FileType = first_entry.file_type().await.unwrap();
    assert!(file_type.is_file());
}

#[monoio::test_all]
async fn read_dir_missing_path() {
    let temp_dir = tempdir().unwrap();
    let err = fs::read_dir(temp_dir.path().join("nope"))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
}

/// Creates `n` files named `0..n` in a new temporary directory.
fn dir_with_files(n: usize) -> tempfile::TempDir {
    let dir = tempdir().unwrap();
    for i in 0..n {
        std::fs::write(dir.path().join(i.to_string()), b"").unwrap();
    }
    dir
}

fn expected(n: usize) -> BTreeSet<String> {
    (0..n).map(|i| i.to_string()).collect()
}

/// More entries than one batch (32): every entry is yielded once.
async fn read_many(n: usize) {
    let dir = dir_with_files(n);
    let mut seen = BTreeSet::new();
    let mut entries = fs::read_dir(dir.path()).await.unwrap();
    while let Some(e) = entries.next_entry().await.unwrap() {
        assert!(seen.insert(e.file_name().into_string().unwrap()));
        assert!(e.file_type().await.unwrap().is_file());
    }
    assert_eq!(seen, expected(n));
}

#[monoio::test_all]
async fn read_dir_many_batches() {
    read_many(100).await;
    read_many(32).await;
    read_many(0).await;
}

/// A `next_entry` future dropped after one poll loses no entry.
#[monoio::test_all]
async fn read_dir_next_entry_cancel_safe() {
    let n = 100;
    let dir = dir_with_files(n);
    let mut seen = BTreeSet::new();
    let mut entries = fs::read_dir(dir.path()).await.unwrap();
    loop {
        // Poll once and drop: an entry it returned counts, a pending batch stays in `entries`.
        {
            let mut fut = pin!(entries.next_entry());
            let polled = std::future::poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await;
            if let Poll::Ready(res) = polled {
                match res.unwrap() {
                    Some(e) => assert!(seen.insert(e.file_name().into_string().unwrap())),
                    None => break,
                }
            }
        }
        match entries.next_entry().await.unwrap() {
            Some(e) => assert!(seen.insert(e.file_name().into_string().unwrap())),
            None => break,
        }
    }
    assert_eq!(seen, expected(n));
}

/// `ReadDir`, `DirEntry` and their futures move across threads with `sync`.
#[cfg(feature = "sync")]
#[test]
fn read_dir_types_are_send_sync() {
    fn send_sync<T: Send + Sync>(_: &T) {}
    fn send<T: Send>(_: &T) {}

    let dir = dir_with_files(1);
    let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .build()
        .unwrap();
    rt.block_on(async {
        let fut = fs::read_dir(dir.path());
        send(&fut);
        let mut entries = fut.await.unwrap();
        send_sync(&entries);
        let fut = entries.next_entry();
        send(&fut);
        let entry = fut.await.unwrap().unwrap();
        send_sync(&entry);
        send(&entry.metadata());
        send(&entry.file_type());
    });
}

/// With a real pool attached the batches are read on its threads.
#[cfg(feature = "sync")]
#[test]
fn read_dir_on_thread_pool() {
    let n = 200;
    let dir = dir_with_files(n);
    let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .attach_thread_pool(Box::new(monoio::blocking::DefaultThreadPool::new(2)))
        .build()
        .unwrap();
    rt.block_on(async {
        let mut seen = BTreeSet::new();
        let mut entries = fs::read_dir(dir.path()).await.unwrap();
        while let Some(e) = entries.next_entry().await.unwrap() {
            assert!(e.metadata().await.unwrap().is_file());
            assert!(e.file_type().await.unwrap().is_file());
            seen.insert(e.file_name().into_string().unwrap());
        }
        assert_eq!(seen, expected(n));

        let sub = dir.path().join("a").join("b");
        fs::create_dir_all(&sub).await.unwrap();
        assert!(sub.is_dir());
        fs::remove_dir_all(dir.path().join("a")).await.unwrap();
        assert!(!dir.path().join("a").exists());
    });
}
