//! The shim's own `tokio::fs` and `tokio::gk::FileUringExt` tests (not from tokio): auto traits,
//! the `into_std` hand-over salvo's `ChunkedFile` relies on, the owned positional IO and a few
//! `std` return types. Same runtime and helpers as the ported tests (`tests/support/mod.rs`).
#![warn(rust_2018_idioms)]
#![cfg(all(
    feature = "fs",
    feature = "gk",
    feature = "macros",
    feature = "io-util",
    feature = "time"
))]

#[macro_use]
mod support;

use bytes::{Bytes, BytesMut};
use std::io::{Read, Seek, SeekFrom, Write};
use support::{run, task};
use tokio::fs::{self, File};
use tokio::gk::FileUringExt;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

fn assert_send<T: Send>(_: &T) {}

fn assert_traits<T: Send + Sync + Unpin>() {}

#[test]
fn file_is_send_sync_unpin() {
    assert_traits::<File>();
}

#[test]
fn futures_are_send() {
    run(async {
        let dir = support::tempdir().unwrap();
        let path = dir.path().join("f");
        std::fs::write(&path, b"abc").unwrap();

        let open = File::open(&path);
        assert_send(&open);
        let file = open.await.unwrap();
        assert_send(&tokio::fs::File::create(&path));
        assert_send(&tokio::fs::read(&path));
        assert_send(&tokio::fs::read_to_string(&path));
        assert_send(&tokio::fs::write(&path, b"abc"));
        assert_send(&tokio::fs::copy(&path, &path));
        assert_send(&tokio::fs::canonicalize(&path));
        assert_send(&tokio::fs::read_dir(&path));
        assert_send(&tokio::fs::metadata(&path));
        assert_send(&tokio::fs::remove_file(&path));
        assert_send(&tokio::fs::create_dir_all(&path));
        assert_send(&tokio::fs::rename(&path, &path));
        assert_send(&tokio::fs::try_exists(&path));
        assert_send(&tokio::fs::OpenOptions::new().open(&path));

        let meta = file.metadata();
        assert_send(&meta);
        meta.await.unwrap();

        let a = file.read_bytes_at(1, 0);
        assert_send(&a);
        a.await.unwrap();
        let b = file.read_at_owned(BytesMut::zeroed(1), 0);
        assert_send(&b);
        b.await.0.unwrap();
        let c = file.write_all_at(Bytes::new(), 0);
        assert_send(&c);
        drop(c);
    });
}

#[test]
fn into_std_continues_at_logical_position() {
    run(async {
        let t = support::tempfile();
        std::fs::write(t.path(), b"0123456789").unwrap();

        // After a read.
        let mut file = File::open(t.path()).await.unwrap();
        let mut buf = [0u8; 4];
        file.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"0123");
        let mut std_file = file.into_std().await;
        let mut rest = Vec::new();
        std_file.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, b"456789");

        // After a seek.
        let mut file = File::open(t.path()).await.unwrap();
        assert_eq!(file.seek(SeekFrom::Start(7)).await.unwrap(), 7);
        let mut std_file = file.into_std().await;
        assert_eq!(std_file.stream_position().unwrap(), 7);
        let mut rest = Vec::new();
        std_file.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, b"789");

        // After a read then a seek relative to the current position.
        let mut file = File::open(t.path()).await.unwrap();
        file.read_exact(&mut buf).await.unwrap();
        file.seek(SeekFrom::Current(2)).await.unwrap();
        let mut std_file = file.into_std().await;
        let mut rest = Vec::new();
        std_file.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, b"6789");
    });
}

#[test]
fn async_read_write_seek_round_trip() {
    run(async {
        let dir = support::tempdir().unwrap();
        let path = dir.path().join("rw");
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .await
            .unwrap();
        file.write_all(b"hello ").await.unwrap();
        file.write_all(b"world").await.unwrap();
        file.flush().await.unwrap();
        assert_eq!(file.stream_position().await.unwrap(), 11);

        file.seek(SeekFrom::Start(0)).await.unwrap();
        let mut s = String::new();
        file.read_to_string(&mut s).await.unwrap();
        assert_eq!(s, "hello world");

        file.seek(SeekFrom::Start(6)).await.unwrap();
        file.write_all(b"WORLD").await.unwrap();
        file.flush().await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"hello WORLD");
    });
}

#[test]
fn uring_ext_positional_round_trip() {
    run(async {
        let dir = support::tempdir().unwrap();
        let path = dir.path().join("pos");
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .await
            .unwrap();
        file.write_all(b"0123456789").await.unwrap();
        file.flush().await.unwrap();
        file.seek(SeekFrom::Start(3)).await.unwrap();

        let (res, back) = file.write_all_at(Bytes::from_static(b"ABC"), 5).await;
        res.unwrap();
        assert_eq!(&back[..], b"ABC");
        assert_eq!(std::fs::read(&path).unwrap(), b"01234ABC89");

        let got = file.read_bytes_at(4, 4).await.unwrap();
        assert_eq!(&got[..], b"4ABC");
        // Short read at end of file.
        let got = file.read_bytes_at(100, 8).await.unwrap();
        assert_eq!(&got[..], b"89");

        let (res, buf) = file.read_at_owned(BytesMut::zeroed(3), 1).await;
        assert_eq!(res.unwrap(), 3);
        assert_eq!(&buf[..], b"123");

        // The cursor is where the seek left it.
        assert_eq!(file.stream_position().await.unwrap(), 3);
        let mut b = [0u8; 2];
        file.read_exact(&mut b).await.unwrap();
        assert_eq!(&b, b"34");
    });
}

#[test]
fn dropped_write_all_at_is_ordered_before_set_len() {
    run(async {
        let dir = support::tempdir().unwrap();
        let path = dir.path().join("drop");
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .await
            .unwrap();
        let data = Bytes::from(vec![7u8; 1 << 20]);
        {
            let mut w = task::spawn(file.write_all_at(data, 0));
            let _ = w.poll(); // submitted, maybe not complete
        } // dropped mid-way
        file.set_len(10).await.unwrap();
        assert_eq!(file.metadata().await.unwrap().len(), 10);
        assert_eq!(std::fs::read(&path).unwrap(), vec![7u8; 10]);
    });
}

#[test]
fn metadata_is_std_metadata() {
    run(async {
        let dir = support::tempdir().unwrap();
        let path = dir.path().join("m");
        fs::write(&path, b"12345").await.unwrap();
        let m: std::fs::Metadata = fs::metadata(&path).await.unwrap();
        assert_eq!(m.len(), 5);
        assert!(m.is_file());
        let m: std::fs::Metadata = File::open(&path).await.unwrap().metadata().await.unwrap();
        assert_eq!(m.len(), 5);
        assert!(fs::metadata(dir.path()).await.unwrap().is_dir());
    });
}

#[test]
fn read_dir_lists_entries() {
    run(async {
        let dir = support::tempdir().unwrap();
        fs::write(dir.path().join("a"), b"1").await.unwrap();
        fs::write(dir.path().join("b"), b"22").await.unwrap();
        fs::create_dir(dir.path().join("c")).await.unwrap();
        let mut rd = fs::read_dir(dir.path()).await.unwrap();
        let mut seen = Vec::new();
        while let Some(e) = assert_ok!(rd.next_entry().await) {
            seen.push((
                e.file_name().to_str().unwrap().to_string(),
                e.file_type().await.unwrap().is_dir(),
                e.metadata().await.unwrap().len(),
            ));
        }
        seen.sort();
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[0], ("a".to_string(), false, 1));
        assert_eq!(seen[1], ("b".to_string(), false, 2));
        assert!(seen[2].0 == "c" && seen[2].1);
    });
}

#[test]
fn file_from_std() {
    run(async {
        let t = support::tempfile();
        std::fs::write(t.path(), b"from std").unwrap();
        let mut file = File::from_std(std::fs::File::open(t.path()).unwrap());
        let mut s = String::new();
        file.read_to_string(&mut s).await.unwrap();
        assert_eq!(s, "from std");

        let mut w = File::from_std(
            std::fs::OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(t.path())
                .unwrap(),
        );
        w.write_all(b"back").await.unwrap();
        w.flush().await.unwrap();
        let mut std_w = w.into_std().await;
        std_w.write_all(b"!").unwrap();
        assert_eq!(std::fs::read(t.path()).unwrap(), b"back!");
    });
}
