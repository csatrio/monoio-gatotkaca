//! `copy`.
//!
//! Adapted from tokio 1.54.1 tests/fs_copy.rs (MIT).

use monoio::fs;
use tempfile::tempdir;

#[monoio::test_all]
async fn copy() {
    let dir = tempdir().unwrap();

    let source_path = dir.path().join("foo.txt");
    let dest_path = dir.path().join("bar.txt");

    let (res, _) = fs::write(&source_path, &b"Hello File!"[..]).await;
    res.unwrap();
    assert_eq!(fs::copy(&source_path, &dest_path).await.unwrap(), 11);

    let from = fs::read(&source_path).await.unwrap();
    let to = fs::read(&dest_path).await.unwrap();

    assert_eq!(from, to);
}

#[monoio::test_all]
async fn copy_permissions() {
    let dir = tempdir().unwrap();
    let from_path = dir.path().join("foo.txt");
    let to_path = dir.path().join("bar.txt");

    std::fs::write(&from_path, b"x").unwrap();
    let mut from_perms = std::fs::metadata(&from_path).unwrap().permissions();
    from_perms.set_readonly(true);
    std::fs::set_permissions(&from_path, from_perms.clone()).unwrap();

    fs::copy(&from_path, &to_path).await.unwrap();

    let to_perms = std::fs::metadata(&to_path).unwrap().permissions();
    assert_eq!(from_perms, to_perms);
}

#[monoio::test_all]
async fn copy_missing_source() {
    let dir = tempdir().unwrap();
    let err = fs::copy(dir.path().join("nope"), dir.path().join("to"))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
}
