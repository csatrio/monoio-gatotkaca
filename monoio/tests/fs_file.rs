use std::io::{prelude::*, SeekFrom};
use std::os::unix::io::{AsRawFd, FromRawFd, RawFd};

use monoio::{
    buf::VecBuf,
    fs::File,
    io::{AsyncReadRent, AsyncWriteRent},
};
use tempfile::NamedTempFile;

const HELLO: &[u8] = b"hello world...";

async fn read_hello(file: &File, offset: u64) {
    let buf = Vec::with_capacity(1024);
    let (res, buf) = file.read_at(buf, offset).await;
    let n = res.unwrap();

    assert!(n <= HELLO.len() - offset as usize);
    assert_eq!(&buf, &HELLO[offset as usize..n + offset as usize]);
}

fn tempfile() -> NamedTempFile {
    NamedTempFile::new().expect("unable to create tempfile")
}

#[monoio::test_all]
async fn basic_read() {
    let mut tempfile = tempfile();
    tempfile.write_all(HELLO).unwrap();
    tempfile.as_file_mut().sync_data().unwrap();

    let mut file = File::open(tempfile.path()).await.unwrap();

    let (res, buf) = file.read(Vec::with_capacity(HELLO.len() / 2)).await;
    assert!(matches!(res, Ok(len) if len == HELLO.len() / 2));
    assert_eq!(buf, HELLO[..res.unwrap()]);

    let (res, buf) = file.read(Vec::with_capacity(HELLO.len() / 2)).await;
    assert!(matches!(res, Ok(len) if len == HELLO.len() / 2));
    assert_eq!(buf, HELLO[res.unwrap()..]);
}

#[monoio::test_all]
async fn basic_read_vectored() {
    let mut tempfile = tempfile();
    tempfile.write_all(HELLO).unwrap();
    tempfile.as_file_mut().sync_data().unwrap();

    let mut file = File::open(tempfile.path()).await.unwrap();

    let (res, buf) = file
        .readv(VecBuf::from(vec![vec![0; HELLO.len() / 7]; 2]))
        .await;

    assert!(matches!(res, Ok(len) if len == HELLO.len() / 7 * 2));
    let buf: Vec<_> = Into::<Vec<_>>::into(buf).into_iter().flatten().collect();
    assert_eq!(buf, HELLO[..4]);

    let (res, buf) = file
        .readv(VecBuf::from(vec![vec![0; HELLO.len() / 7]; 5]))
        .await;

    assert!(matches!(res, Ok(len) if len == HELLO.len() / 7 * 5));
    let buf: Vec<_> = Into::<Vec<_>>::into(buf).into_iter().flatten().collect();
    assert_eq!(buf, HELLO[4..]);
}

#[monoio::test_all]
async fn basic_read_at() {
    let mut tempfile = tempfile();
    tempfile.write_all(HELLO).unwrap();
    tempfile.as_file_mut().sync_data().unwrap();

    let file = File::open(tempfile.path()).await.unwrap();

    for offset in 0..=HELLO.len() {
        read_hello(&file, offset as u64).await;
    }
}

#[monoio::test_all]
async fn basic_read_exact_at() {
    let mut tempfile = tempfile();
    tempfile.write_all(HELLO).unwrap();
    tempfile.as_file_mut().sync_data().unwrap();

    let file = File::open(tempfile.path()).await.unwrap();
    let buf = Vec::with_capacity(HELLO.len());
    let (res, buf) = file.read_exact_at(buf, 0).await;
    res.unwrap();
    assert_eq!(&buf[..], HELLO);

    let buf = Vec::with_capacity(HELLO.len() * 2);
    let (res, _) = file.read_exact_at(buf, 0).await;
    assert_eq!(res.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
}

#[monoio::test_all]
async fn read_file_all() {
    use std::io::Write;

    let mut tempfile = tempfile();
    tempfile.write_all(HELLO).unwrap();
    tempfile.as_file_mut().sync_data().unwrap();

    let res = monoio::fs::read(tempfile.path()).await.unwrap();
    assert_eq!(res, HELLO);
}

#[monoio::test_all]
async fn basic_write() {
    let tempfile = tempfile();
    let mut file = File::create(tempfile.path()).await.unwrap();

    let (res, _) = file.write(HELLO).await;
    assert!(matches!(res, Ok(14)));
    let result = monoio::fs::read(tempfile.path()).await.unwrap();
    assert_eq!(result, HELLO);

    let (res, _) = file.write(HELLO).await;
    assert!(matches!(res, Ok(14)));
    let result = monoio::fs::read(tempfile.path()).await.unwrap();
    assert_eq!(result, [HELLO, HELLO].concat());
}

#[monoio::test_all]
async fn basic_write_vectored() {
    let tempfile = tempfile();
    let mut file = File::create(tempfile.path()).await.unwrap();

    let (res, _) = file.writev(VecBuf::from(vec![HELLO.to_vec(); 2])).await;
    assert!(matches!(res, Ok(len) if len == HELLO.len() * 2));
    let result = monoio::fs::read(tempfile.path()).await.unwrap();
    assert_eq!(result, [HELLO, HELLO].concat());

    let (res, _) = file.writev(VecBuf::from(vec![HELLO.to_vec(); 2])).await;
    assert!(matches!(res, Ok(len) if len == HELLO.len() * 2));
    let result = monoio::fs::read(tempfile.path()).await.unwrap();
    assert_eq!(result, [HELLO, HELLO, HELLO, HELLO].concat());
}

#[monoio::test_all]
async fn basic_write_at() {
    let tempfile = tempfile();

    let file = File::create(tempfile.path()).await.unwrap();
    file.write_at(HELLO, 0).await.0.unwrap();
    file.sync_all().await.unwrap();

    let result = monoio::fs::read(tempfile.path()).await.unwrap();
    assert_eq!(result, HELLO);

    // Modify the file pointer.
    let mut std_file = std::fs::File::open(tempfile.path()).unwrap();
    std_file.seek(SeekFrom::Start(8)).unwrap();

    file.write_at(b"monoio...", 6).await.0.unwrap();
    file.sync_all().await.unwrap();

    assert_eq!(
        monoio::fs::read(tempfile.path()).await.unwrap(),
        b"hello monoio..."
    )
}

#[monoio::test_all]
async fn basic_write_all_at() {
    let tempfile = tempfile();

    let file = File::create(tempfile.path()).await.unwrap();
    file.write_all_at(HELLO, 0).await.0.unwrap();
    file.sync_all().await.unwrap();

    let file = std::fs::read(tempfile.path()).unwrap();
    assert_eq!(file, HELLO);
}

#[monoio::test]
async fn cancel_read_at() {
    let mut tempfile = tempfile();
    tempfile.write_all(HELLO).unwrap();
    tempfile.as_file_mut().sync_data().unwrap();

    let file = File::open(tempfile.path()).await.unwrap();

    // Poll the future once, then cancel it
    poll_once(async { read_hello(&file, 0).await }).await;

    read_hello(&file, 0).await;
}

#[monoio::test_all]
async fn explicit_close() {
    let mut tempfile = tempfile();
    tempfile.write_all(HELLO).unwrap();
    tempfile.as_file_mut().sync_data().unwrap();

    let file = File::open(tempfile.path()).await.unwrap();
    let fd = file.as_raw_fd();

    file.close().await.unwrap();

    assert_invalid_fd(fd, tempfile.as_file().metadata().unwrap());
}

#[monoio::test_all]
async fn drop_open() {
    let tempfile = tempfile();

    // Do something else
    let file_w = File::create(tempfile.path()).await.unwrap();
    file_w.write_at(HELLO, 0).await.0.unwrap();
    file_w.sync_all().await.unwrap();

    let file = std::fs::read(tempfile.path()).unwrap();
    assert_eq!(file, HELLO);
    drop(file_w);
}

#[test]
fn drop_off_runtime() {
    let tempfile = tempfile();
    let file = monoio::start::<monoio::IoUringDriver, _>(async {
        File::open(tempfile.path()).await.unwrap()
    });

    let fd = file.as_raw_fd();
    drop(file);

    assert_invalid_fd(fd, tempfile.as_file().metadata().unwrap());
}

#[monoio::test_all]
async fn sync_doesnt_kill_anything() {
    let tempfile = tempfile();

    let file = File::create(tempfile.path()).await.unwrap();
    file.sync_all().await.unwrap();
    file.sync_data().await.unwrap();
    file.write_at(&b"foo"[..], 0).await.0.unwrap();
    file.sync_all().await.unwrap();
    file.sync_data().await.unwrap();
}

async fn poll_once(future: impl std::future::Future) {
    use std::{pin::pin, task::Poll};

    use futures::future::poll_fn;

    let mut future = pin!(future);
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[allow(clippy::needless_return)]
fn assert_invalid_fd(fd: RawFd, base: std::fs::Metadata) {
    use std::fs::File;
    let f = unsafe { File::from_raw_fd(fd) };

    let meta = f.metadata();
    std::mem::forget(f);

    if let Ok(meta) = meta {
        if !meta.is_file() {
            return;
        }

        {
            use std::os::unix::fs::MetadataExt;
            let inode = meta.ino();
            let actual = base.ino();
            if inode == actual {
                panic!();
            }
        }
    }
}

#[monoio::test_all]
async fn file_from_std() {
    let tempfile = tempfile();
    let std_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(tempfile.path())
        .unwrap();
    let file = File::from_std(std_file).unwrap();
    file.write_at(HELLO, 0).await.0.unwrap();
    file.sync_all().await.unwrap();
    read_hello(&file, 0).await;
}

#[monoio::test_all]
async fn flush_and_shutdown() {
    let tempfile = tempfile();
    let mut file = File::create(tempfile.path()).await.unwrap();

    let res = file.flush().await;
    assert!(matches!(res, Ok(())));

    let res = file.shutdown().await;
    assert!(matches!(res, Ok(())));
}

/// Borrowed mode (`poll_read`, `poll_write`, `start_seek`, ...).
///
/// Adapted from tokio 1.54.1 tests/fs_file.rs (MIT).
///
/// Not ported (they need tokio-only machinery or API this `File` does not have):
/// - `coop`: tokio's coop budget driven through `tokio_test::task`;
/// - `set_times`: no `File::set_times`;
/// - `set_max_buf_size_panics_on_zero`: this `set_max_buf_size` does not panic on 0;
/// - `windows_handle`, the windows `file_debug_fmt`: unix only.
///
/// `buf_reader_seek_after_write` is ported without `BufReader` (write, seek, read to end).
mod borrowed {
    use std::{
        future::poll_fn,
        io::{IoSlice, SeekFrom, Write},
        mem::MaybeUninit,
        os::unix::io::{AsRawFd, FromRawFd, IntoRawFd},
        task::Poll,
    };

    use monoio::fs::File;
    use tempfile::NamedTempFile;

    const HELLO: &[u8] = b"hello world...";

    fn tempfile() -> NamedTempFile {
        NamedTempFile::new().unwrap()
    }

    /// One `poll_read` into a fresh `n`-byte buffer; returns the bytes read.
    async fn read(file: &mut File, n: usize) -> std::io::Result<Vec<u8>> {
        let mut dst = vec![MaybeUninit::<u8>::uninit(); n];
        let got = poll_fn(|cx| file.poll_read(cx, &mut dst)).await?;
        // SAFETY: `poll_read` initialized `dst[..got]`.
        Ok(dst[..got]
            .iter()
            .map(|b| unsafe { b.assume_init() })
            .collect())
    }

    async fn read_to_end(file: &mut File) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        loop {
            let chunk = read(file, 1024).await?;
            if chunk.is_empty() {
                return Ok(out);
            }
            out.extend_from_slice(&chunk);
        }
    }

    async fn write(file: &mut File, src: &[u8]) -> std::io::Result<usize> {
        poll_fn(|cx| file.poll_write(cx, src)).await
    }

    async fn write_all(file: &mut File, mut src: &[u8]) -> std::io::Result<()> {
        while !src.is_empty() {
            let n = write(file, src).await?;
            assert_ne!(n, 0);
            src = &src[n..];
        }
        Ok(())
    }

    async fn flush(file: &mut File) -> std::io::Result<()> {
        poll_fn(|cx| file.poll_flush(cx)).await
    }

    async fn shutdown(file: &mut File) -> std::io::Result<()> {
        poll_fn(|cx| file.poll_shutdown(cx)).await
    }

    #[monoio::test]
    async fn basic_read() {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();

        let mut file = File::open(tempfile.path()).await.unwrap();

        let buf = read(&mut file, 1024).await.unwrap();
        assert_eq!(buf, HELLO);
    }

    #[monoio::test]
    async fn basic_write() {
        let tempfile = tempfile();

        let mut file = File::create(tempfile.path()).await.unwrap();

        write_all(&mut file, HELLO).await.unwrap();
        flush(&mut file).await.unwrap();

        let file = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(file, HELLO);
    }

    #[monoio::test]
    async fn basic_write_and_shutdown() {
        let tempfile = tempfile();

        let mut file = File::create(tempfile.path()).await.unwrap();

        write_all(&mut file, HELLO).await.unwrap();
        shutdown(&mut file).await.unwrap();

        let file = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(file, HELLO);
    }

    #[monoio::test]
    async fn write_vectored() {
        let tempfile = tempfile();

        let mut file = File::create(tempfile.path()).await.unwrap();
        assert!(file.is_write_vectored());

        let bufs = [IoSlice::new(HELLO), IoSlice::new(HELLO)];
        let ret = poll_fn(|cx| file.poll_write_vectored(cx, &bufs))
            .await
            .unwrap();
        assert_eq!(ret, HELLO.len() * 2);
        flush(&mut file).await.unwrap();

        let file = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(file, [HELLO, HELLO].concat());
    }

    #[monoio::test]
    async fn write_vectored_and_shutdown() {
        let tempfile = tempfile();

        let mut file = File::create(tempfile.path()).await.unwrap();

        let bufs = [IoSlice::new(HELLO), IoSlice::new(HELLO)];
        let ret = poll_fn(|cx| file.poll_write_vectored(cx, &bufs))
            .await
            .unwrap();
        assert_eq!(ret, HELLO.len() * 2);
        shutdown(&mut file).await.unwrap();

        let file = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(file, [HELLO, HELLO].concat());
    }

    #[monoio::test]
    async fn rewind_seek_position() {
        let tempfile = tempfile();

        let mut file = File::create(tempfile.path()).await.unwrap();

        file.seek(SeekFrom::Current(10)).await.unwrap();

        file.seek(SeekFrom::Start(0)).await.unwrap();

        assert_eq!(file.seek(SeekFrom::Current(0)).await.unwrap(), 0);
    }

    #[monoio::test]
    async fn seek_after_write() {
        for (seek, expected) in [
            (SeekFrom::Start(0), 0),
            (SeekFrom::End(-2), HELLO.len() - 2),
            (SeekFrom::Current(-2), HELLO.len() - 2),
        ] {
            let mut file = File::from_std(tempfile().into_file()).unwrap();

            write_all(&mut file, HELLO).await.unwrap();
            assert_eq!(file.seek(seek).await.unwrap(), expected as u64);

            let contents = read_to_end(&mut file).await.unwrap();
            assert_eq!(contents, &HELLO[expected..]);
        }
    }

    #[monoio::test]
    async fn write_to_clone() {
        let tempfile = tempfile();

        let file = File::create(tempfile.path()).await.unwrap();
        let mut clone = file.try_clone().await.unwrap();

        write_all(&mut clone, HELLO).await.unwrap();
        flush(&mut clone).await.unwrap();

        let contents = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(contents, HELLO);
    }

    #[monoio::test]
    async fn write_into_std() {
        let tempfile = tempfile();

        let file = File::create(tempfile.path()).await.unwrap();
        let mut std_file = file.into_std().await;

        std_file.write_all(HELLO).unwrap();

        let contents = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(contents, HELLO);
    }

    #[monoio::test]
    async fn write_into_std_immediate() {
        let tempfile = tempfile();

        let file = File::create(tempfile.path()).await.unwrap();
        let mut std_file = file.try_into_std().unwrap();

        std_file.write_all(HELLO).unwrap();

        let contents = std::fs::read(tempfile.path()).unwrap();
        assert_eq!(contents, HELLO);
    }

    #[monoio::test]
    async fn read_file_from_std() {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();

        let std_file = std::fs::File::open(tempfile.path()).unwrap();
        let mut file = File::from_std(std_file).unwrap();

        let buf = read(&mut file, 1024).await.unwrap();
        assert_eq!(buf, HELLO);
    }

    #[monoio::test]
    async fn empty_read() {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();

        let mut file = File::open(tempfile.path()).await.unwrap();

        // Perform an empty read and get a length of zero, without waiting.
        poll_fn(|cx| {
            assert!(matches!(file.poll_read(cx, &mut []), Poll::Ready(Ok(0))));
            Poll::Ready(())
        })
        .await;

        // Check that we don't get EOF on the next read.
        let buf = read(&mut file, 1024).await.unwrap();
        assert_eq!(buf, HELLO);
    }

    #[monoio::test]
    async fn set_max_buf_size_read() {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();
        let mut file = File::open(tempfile.path()).await.unwrap();
        file.set_max_buf_size(1);
        assert_eq!(file.max_buf_size(), 1);

        // A single read operation reads a maximum of 1 byte.
        assert_eq!(read(&mut file, 1024).await.unwrap().len(), 1);
    }

    #[monoio::test]
    async fn set_max_buf_size_write() {
        let tempfile = tempfile();
        let mut file = File::create(tempfile.path()).await.unwrap();
        file.set_max_buf_size(1);

        // A single write operation writes a maximum of 1 byte.
        assert_eq!(write(&mut file, HELLO).await.unwrap(), 1);
    }

    #[monoio::test]
    async fn default_max_buf_size() {
        let tempfile = tempfile();
        let file = File::create(tempfile.path()).await.unwrap();
        assert_eq!(file.max_buf_size(), 2 * 1024 * 1024);
    }

    #[monoio::test]
    async fn file_debug_fmt() {
        let tempfile = tempfile();

        let file = File::open(tempfile.path()).await.unwrap();

        let s = format!("{file:?}");
        assert!(s.starts_with("File { fd:"), "{s}");
    }

    #[monoio::test]
    async fn unix_fd_is_valid() {
        let tempfile = tempfile();

        let file = File::create(tempfile.path()).await.unwrap();
        assert!(file.as_raw_fd() as u64 > 0);
    }

    #[monoio::test]
    async fn read_file_from_unix_fd() {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();

        let file1 = File::open(tempfile.path()).await.unwrap();
        let raw_fd = file1.into_std().await.into_raw_fd();
        assert!(raw_fd > 0);

        // SAFETY: `raw_fd` was just released by `into_raw_fd`; we own it.
        let std_file = unsafe { std::fs::File::from_raw_fd(raw_fd) };
        let mut file2 = File::from_std(std_file).unwrap();

        let buf = read(&mut file2, 1024).await.unwrap();
        assert_eq!(buf, HELLO);
    }

    #[monoio::test]
    async fn create_new_and_options() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");

        let mut file = File::create_new(&path).await.unwrap();
        write_all(&mut file, HELLO).await.unwrap();
        file.seek(SeekFrom::Start(0)).await.unwrap();
        assert_eq!(read_to_end(&mut file).await.unwrap(), HELLO);
        assert!(File::create_new(&path).await.is_err());

        let mut file = File::options().read(true).open(&path).await.unwrap();
        assert_eq!(read_to_end(&mut file).await.unwrap(), HELLO);
    }

    /// From tokio's mocked `partial_read_set_len_ok` (src/fs/file/tests.rs), on a real file: a
    /// read that returns part of what was staged, then `set_len`, then the next read continues
    /// at the logical position.
    #[monoio::test]
    async fn partial_read_set_len_ok() {
        let mut tempfile = tempfile();
        tempfile.write_all(HELLO).unwrap();
        let mut file = File::options()
            .read(true)
            .write(true)
            .open(tempfile.path())
            .await
            .unwrap();

        // Stage a read of the whole file, hand out only 4 bytes (the `RWF_NOWAIT` fast path
        // would read the hot file inline, without staging).
        file.set_read_nowait(false);
        let mut big = vec![MaybeUninit::<u8>::uninit(); 1024];
        let mut small = [MaybeUninit::<u8>::uninit(); 4];
        let mut first = true;
        let n = poll_fn(|cx| {
            if first {
                first = false;
                assert!(file.poll_read(cx, &mut big).is_pending());
                Poll::Pending
            } else {
                file.poll_read(cx, &mut small)
            }
        })
        .await
        .unwrap();
        assert_eq!(n, 4);

        file.set_len(123).await.unwrap();
        let rest = read_to_end(&mut file).await.unwrap();
        let mut expected = HELLO[4..].to_vec();
        expected.resize(123 - 4, 0);
        assert_eq!(rest, expected);
    }
}
