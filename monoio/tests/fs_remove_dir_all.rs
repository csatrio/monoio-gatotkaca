//! `remove_dir_all`.
//!
//! Adapted from tokio 1.54.1 tests/fs_remove_dir_all.rs (MIT).

use monoio::fs;
use tempfile::tempdir;

#[monoio::test_all]
async fn remove_dir_all() {
    let temp_dir = tempdir().unwrap();

    let test_dir = temp_dir.path().join("test");
    fs::create_dir_all(&test_dir).await.unwrap();

    let file_path = test_dir.join("a.txt");
    let (res, _) = fs::write(&file_path, &b"Hello File!"[..]).await;
    res.unwrap();

    fs::remove_dir_all(&test_dir).await.unwrap();

    // test dir should no longer exist
    assert!(!fs::try_exists(&test_dir).await.unwrap());
    // contents should no longer exist
    assert!(!fs::try_exists(&file_path).await.unwrap());

    let err = fs::remove_dir_all(&test_dir).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
}
