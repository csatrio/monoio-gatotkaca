//! `try_exists`.
//!
//! Adapted from tokio 1.54.1 tests/fs_try_exists.rs (MIT).

use monoio::fs;
use tempfile::tempdir;

#[monoio::test_all]
async fn try_exists() {
    let dir = tempdir().unwrap();

    let existing_path = dir.path().join("foo.txt");
    std::fs::write(&existing_path, b"Hello File!").unwrap();
    let nonexisting_path = dir.path().join("bar.txt");

    assert!(fs::try_exists(&existing_path).await.unwrap());
    assert!(!fs::try_exists(&nonexisting_path).await.unwrap());

    // A broken symlink does not exist (links are followed).
    let broken = dir.path().join("broken");
    std::os::unix::fs::symlink(&nonexisting_path, &broken).unwrap();
    assert!(!fs::try_exists(&broken).await.unwrap());

    // root may always stat
    if running_as_root() {
        return;
    }
    use std::os::unix::prelude::PermissionsExt;
    let denied_dir = dir.path().join("baz");
    std::fs::create_dir(&denied_dir).unwrap();
    let denied_file = denied_dir.join("baz.txt");
    std::fs::write(&denied_file, b"Hello File!").unwrap();
    std::fs::set_permissions(&denied_dir, std::fs::Permissions::from_mode(0o244)).unwrap();

    let res = fs::try_exists(&denied_file).await;
    std::fs::set_permissions(&denied_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(
        res.err().unwrap().kind(),
        std::io::ErrorKind::PermissionDenied
    );
}

/// Whether the tests run as root (uid 0), read from `/proc/self/status`.
fn running_as_root() -> bool {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix("Uid:"))
        .and_then(|l| l.split_whitespace().nth(1))
        == Some("0")
}
