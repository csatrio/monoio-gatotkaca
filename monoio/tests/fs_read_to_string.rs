//! `read_to_string`.

use monoio::fs;
use tempfile::tempdir;

#[monoio::test_all]
async fn read_to_string_utf8() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("a.txt");
    std::fs::write(&path, "héllo wörld").unwrap();
    assert_eq!(fs::read_to_string(&path).await.unwrap(), "héllo wörld");

    let empty = dir.path().join("empty");
    std::fs::write(&empty, b"").unwrap();
    assert_eq!(fs::read_to_string(&empty).await.unwrap(), "");
}

#[monoio::test_all]
async fn read_to_string_invalid_utf8() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("bad");
    std::fs::write(&path, [0x66, 0xff, 0x6f]).unwrap();
    let err = fs::read_to_string(&path).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[monoio::test_all]
async fn read_to_string_missing() {
    let dir = tempdir().unwrap();
    let err = fs::read_to_string(dir.path().join("nope"))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
}
