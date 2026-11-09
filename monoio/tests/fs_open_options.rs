//! `OpenOptions`: the stored flags and their effect on `open`.
//!
//! Adapted from tokio 1.54.1 tests/fs_open_options.rs (MIT); the behaviour tests (append,
//! truncate, create, create_new) are new.

use std::{io::Write, os::unix::fs::OpenOptionsExt};

use monoio::fs::OpenOptions;
use tempfile::{tempdir, NamedTempFile};

const HELLO: &[u8] = b"hello world...";

#[monoio::test_all]
async fn open_with_open_options_and_read() {
    let mut tempfile = NamedTempFile::new().unwrap();
    tempfile.write_all(HELLO).unwrap();

    let file = OpenOptions::new()
        .read(true)
        .open(tempfile.path())
        .await
        .unwrap();

    let (res, buf) = file.read_at(Vec::with_capacity(1024), 0).await;
    let n = res.unwrap();
    assert_eq!(n, HELLO.len());
    assert_eq!(&buf[..n], HELLO);
}

#[test]
fn open_options_write() {
    // TESTING HACK: use Debug output to check the stored data
    assert!(format!("{:?}", OpenOptions::new().write(true)).contains("write: true"));
}

#[test]
fn open_options_append() {
    // TESTING HACK: use Debug output to check the stored data
    assert!(format!("{:?}", OpenOptions::new().append(true)).contains("append: true"));
}

#[test]
fn open_options_truncate() {
    // TESTING HACK: use Debug output to check the stored data
    assert!(format!("{:?}", OpenOptions::new().truncate(true)).contains("truncate: true"));
}

#[test]
fn open_options_create() {
    // TESTING HACK: use Debug output to check the stored data
    assert!(format!("{:?}", OpenOptions::new().create(true)).contains("create: true"));
}

#[test]
fn open_options_create_new() {
    // TESTING HACK: use Debug output to check the stored data
    assert!(format!("{:?}", OpenOptions::new().create_new(true)).contains("create_new: true"));
}

#[test]
fn open_options_mode() {
    let mode = format!("{:?}", OpenOptions::new().mode(0o644));
    // TESTING HACK: use Debug output to check the stored data
    assert!(
        mode.contains("mode: 420") || mode.contains("mode: 0o000644"),
        "mode is: {mode}"
    );
}

#[test]
fn open_options_custom_flags_linux() {
    // TESTING HACK: use Debug output to check the stored data
    assert!(
        format!("{:?}", OpenOptions::new().custom_flags(libc::O_TRUNC))
            .contains("custom_flags: 512")
    );
}

#[monoio::test_all]
async fn open_options_append_writes_at_end() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("f");
    std::fs::write(&path, b"abc").unwrap();

    let file = OpenOptions::new().append(true).open(&path).await.unwrap();
    // O_APPEND: the write goes to the end whatever the offset.
    let (res, _) = file.write_all_at(&b"def"[..], 0).await;
    res.unwrap();
    file.close().await.unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"abcdef");
}

#[monoio::test_all]
async fn open_options_truncate_empties() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("f");
    std::fs::write(&path, b"abc").unwrap();

    let file = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&path)
        .await
        .unwrap();
    file.close().await.unwrap();
    assert!(std::fs::read(&path).unwrap().is_empty());
}

#[monoio::test_all]
async fn open_options_create_and_create_new() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("f");

    // Without create, a missing file is an error.
    let err = OpenOptions::new()
        .write(true)
        .open(&path)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);

    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .await
        .unwrap();
    file.close().await.unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    // create_new fails on an existing file, create does not.
    let err = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .open(&path)
        .await
        .unwrap();
    file.close().await.unwrap();
}
