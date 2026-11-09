//! `canonicalize`.
//!
//! Adapted from tokio 1.54.1 tests/fs_canonicalize_dir.rs (MIT).

use monoio::fs;

#[monoio::test_all]
async fn canonicalize_root_dir_unix() {
    assert_eq!(fs::canonicalize("/.").await.unwrap().to_str().unwrap(), "/");
}

#[monoio::test_all]
async fn canonicalize_resolves_dots_and_links() {
    let dir = tempfile::tempdir().unwrap();
    let real = std::fs::canonicalize(dir.path()).unwrap();
    std::fs::create_dir(real.join("a")).unwrap();
    std::os::unix::fs::symlink(real.join("a"), real.join("link")).unwrap();

    let got = fs::canonicalize(real.join("link").join("..").join("a").join("."))
        .await
        .unwrap();
    assert_eq!(got, real.join("a"));

    let err = fs::canonicalize(real.join("missing")).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
}
