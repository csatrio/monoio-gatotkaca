//! `fs::File` borrowed mode (`staged.rs`): the invariants its module doc claims.
//!
//! - I1 the kernel only sees the owned staging buffer, never caller memory;
//! - I2 one staged op at a time, and every cursor user waits for it (call order);
//! - I3 logical position = kernel position - unread staged bytes;
//! - I4 dropping the file with a staged op in flight frees no buffer the kernel uses, and a
//!   staged write still lands;
//! - I5 every waiter is woken, also when the op's task is dropped with its runtime;
//! - I7 (`sync`) a file with a staged write in flight can move to another runtime's thread.

use std::{
    future::poll_fn,
    io::{self, IoSlice, Read, Seek, SeekFrom, Write},
    mem::MaybeUninit,
    path::Path,
    task::Poll,
    time::{Duration, Instant},
};

use monoio::{
    fs::File,
    io::{AsyncReadRent, AsyncWriteRent},
    time::{sleep, timeout},
    IoUringDriver, RuntimeBuilder,
};
use tempfile::NamedTempFile;

const T5: Duration = Duration::from_secs(5);
const DIGITS: &[u8] = b"0123456789";

fn build() -> monoio::Runtime<monoio::time::TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
}

fn tempfile_with(content: &[u8]) -> NamedTempFile {
    let mut t = NamedTempFile::new().unwrap();
    t.write_all(content).unwrap();
    t
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 7 + i / 251) as u8).collect()
}

async fn open_rw(path: &Path) -> File {
    File::options()
        .read(true)
        .write(true)
        .open(path)
        .await
        .unwrap()
}

/// One `poll_read` into a fresh `n`-byte buffer; returns the bytes read.
async fn read(file: &mut File, n: usize) -> io::Result<Vec<u8>> {
    let mut dst = vec![MaybeUninit::<u8>::uninit(); n];
    let got = poll_fn(|cx| file.poll_read(cx, &mut dst)).await?;
    Ok(init(&dst[..got]))
}

fn init(b: &[MaybeUninit<u8>]) -> Vec<u8> {
    // SAFETY: callers pass only the prefix `poll_read` initialized.
    b.iter().map(|b| unsafe { b.assume_init() }).collect()
}

async fn read_exact(file: &mut File, n: usize) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    while out.len() < n {
        let chunk = read(file, n - out.len()).await?;
        if chunk.is_empty() {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

async fn read_to_end(file: &mut File) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let chunk = read(file, 4096).await?;
        if chunk.is_empty() {
            return Ok(out);
        }
        out.extend_from_slice(&chunk);
    }
}

async fn write(file: &mut File, src: &[u8]) -> io::Result<usize> {
    poll_fn(|cx| file.poll_write(cx, src)).await
}

async fn write_all(file: &mut File, mut src: &[u8]) -> io::Result<()> {
    while !src.is_empty() {
        let n = write(file, src).await?;
        assert_ne!(n, 0);
        src = &src[n..];
    }
    Ok(())
}

async fn flush(file: &mut File) -> io::Result<()> {
    poll_fn(|cx| file.poll_flush(cx)).await
}

/// Polls `poll_read` once with `dst`, which must stay pending (a staged read is now in flight).
async fn start_staged_read(file: &mut File, dst: &mut [MaybeUninit<u8>]) {
    // A hot file would be read inline by the `RWF_NOWAIT` fast path.
    file.set_read_nowait(false);
    poll_fn(|cx| {
        assert!(
            file.poll_read(cx, dst).is_pending(),
            "staged read finished inline"
        );
        Poll::Ready(())
    })
    .await
}

/// Stages a read of up to `big` bytes, hands out only `small`: leaves `staged - small` unread
/// bytes in the staging buffer. Returns the handed-out bytes.
async fn partial_read(file: &mut File, big: usize, small: usize) -> Vec<u8> {
    let mut big = vec![MaybeUninit::<u8>::uninit(); big];
    start_staged_read(file, &mut big).await;
    read(file, small).await.unwrap()
}

/// Polls `f` until it is true, driving the runtime, for at most 5 s.
async fn eventually(mut f: impl FnMut() -> bool) {
    let start = Instant::now();
    while !f() {
        assert!(start.elapsed() < T5, "condition not reached in 5 s");
        sleep(Duration::from_millis(1)).await;
    }
}

// ---- I2: one op in flight, cursor moves in call order ----

#[monoio::test]
async fn write_then_read_without_flush_is_at_eof() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    assert_eq!(write(&mut file, b"hello").await.unwrap(), 5);
    // The read waits for the write; the cursor is behind it.
    assert_eq!(read(&mut file, 64).await.unwrap(), b"");
    assert_eq!(file.seek(SeekFrom::Current(0)).await.unwrap(), 5);
}

#[monoio::test]
async fn write_seek_read_sees_data() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    write(&mut file, b"hello").await.unwrap();
    assert_eq!(file.seek(SeekFrom::Start(0)).await.unwrap(), 0);
    assert_eq!(read_to_end(&mut file).await.unwrap(), b"hello");
}

#[monoio::test]
async fn writes_in_call_order() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    let data = pattern(100_000);
    file.set_max_buf_size(997);
    write_all(&mut file, &data).await.unwrap();
    flush(&mut file).await.unwrap();
    assert_eq!(std::fs::read(t.path()).unwrap(), data);
}

#[monoio::test]
async fn start_seek_while_write_in_flight_errors() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    write(&mut file, b"hello").await.unwrap();
    assert!(file.start_seek(SeekFrom::Start(0)).is_err());
    // poll_complete waits for the write; then start_seek works.
    poll_fn(|cx| file.poll_complete(cx)).await.unwrap();
    file.start_seek(SeekFrom::Start(1)).unwrap();
    assert_eq!(poll_fn(|cx| file.poll_complete(cx)).await.unwrap(), 1);
    assert_eq!(read_to_end(&mut file).await.unwrap(), b"ello");
}

#[monoio::test]
async fn start_seek_while_read_in_flight_errors() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    let mut dst = vec![MaybeUninit::<u8>::uninit(); 64];
    start_staged_read(&mut file, &mut dst).await;
    assert!(file.start_seek(SeekFrom::Start(0)).is_err());
    poll_fn(|cx| file.poll_complete(cx)).await.unwrap();
    // The whole staged read was unread: the logical position is still 0.
    file.start_seek(SeekFrom::Current(0)).unwrap();
    assert_eq!(poll_fn(|cx| file.poll_complete(cx)).await.unwrap(), 0);
    assert_eq!(read_to_end(&mut file).await.unwrap(), DIGITS);
}

#[monoio::test]
async fn start_seek_then_read_without_poll_complete() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    file.start_seek(SeekFrom::Start(7)).unwrap();
    assert_eq!(read_to_end(&mut file).await.unwrap(), b"789");
}

#[monoio::test]
async fn seek_waits_for_write() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    write(&mut file, b"hello").await.unwrap();
    assert_eq!(file.seek(SeekFrom::Current(0)).await.unwrap(), 5);
}

#[monoio::test]
async fn rent_read_waits_for_write() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    write(&mut file, b"hello").await.unwrap();
    let (res, _) = AsyncReadRent::read(&mut file, Vec::with_capacity(64)).await;
    assert_eq!(res.unwrap(), 0);
}

#[monoio::test]
async fn rent_write_after_staged_write() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    write(&mut file, b"hello").await.unwrap();
    let (res, _) = AsyncWriteRent::write(&mut file, b" world".to_vec()).await;
    assert_eq!(res.unwrap(), 6);
    assert_eq!(std::fs::read(t.path()).unwrap(), b"hello world");
}

#[monoio::test]
async fn set_len_waits_for_write() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    write(&mut file, b"hello world").await.unwrap();
    // If the truncate overtook the write, the file would end up 11 bytes long.
    file.set_len(5).await.unwrap();
    assert_eq!(std::fs::read(t.path()).unwrap(), b"hello");
    // The cursor is not moved by set_len.
    assert_eq!(file.seek(SeekFrom::Current(0)).await.unwrap(), 11);
}

#[monoio::test]
async fn sync_all_and_close_wait_for_write() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    let data = pattern(300_000);
    write(&mut file, &data).await.unwrap();
    file.sync_all().await.unwrap();
    assert_eq!(std::fs::read(t.path()).unwrap(), data);

    write(&mut file, b"tail").await.unwrap();
    file.sync_data().await.unwrap();
    assert_eq!(std::fs::read(t.path()).unwrap().len(), data.len() + 4);

    write(&mut file, b"more").await.unwrap();
    file.close().await.unwrap();
    assert_eq!(std::fs::read(t.path()).unwrap().len(), data.len() + 8);
}

#[monoio::test]
async fn try_clone_waits_for_write() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    write(&mut file, b"hello").await.unwrap();
    let mut clone = file.try_clone().await.unwrap();
    write(&mut clone, b" world").await.unwrap();
    flush(&mut clone).await.unwrap();
    assert_eq!(std::fs::read(t.path()).unwrap(), b"hello world");
}

#[monoio::test]
async fn into_std_waits_for_write() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    write(&mut file, &pattern(200_000)).await.unwrap();
    let mut std = file.into_std().await;
    assert_eq!(std.stream_position().unwrap(), 200_000);
    assert_eq!(std::fs::read(t.path()).unwrap(), pattern(200_000));
}

#[monoio::test]
async fn try_into_std_busy_gives_file_back() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    write(&mut file, b"hello").await.unwrap();
    let mut file = file.try_into_std().unwrap_err();
    flush(&mut file).await.unwrap();
    let mut std = file.try_into_std().unwrap();
    assert_eq!(std.stream_position().unwrap(), 5);
}

#[monoio::test]
async fn try_into_std_hands_over_same_fd() {
    use std::os::fd::AsRawFd;
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    let fd = file.as_raw_fd();
    let mut std = file.try_into_std().unwrap();
    assert_eq!(std.as_raw_fd(), fd);
    let mut rest = Vec::new();
    std.read_to_end(&mut rest).unwrap();
    assert_eq!(rest, b"456789");
}

#[monoio::test]
async fn into_std_hands_over_same_fd() {
    use std::os::fd::AsRawFd;
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    write(&mut file, b"ab").await.unwrap();
    let fd = file.as_raw_fd();
    let std = file.into_std().await;
    assert_eq!(std.as_raw_fd(), fd);
}

#[monoio::test]
async fn max_buf_size_caps_read() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    file.set_max_buf_size(4);
    assert_eq!(read(&mut file, 100).await.unwrap(), b"0123");
    assert_eq!(read(&mut file, 100).await.unwrap(), b"4567");
    assert_eq!(read(&mut file, 100).await.unwrap(), b"89");
    assert_eq!(read(&mut file, 100).await.unwrap(), b"");
}

#[monoio::test]
async fn vectored_write_gathers_and_caps() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    file.set_max_buf_size(5);
    let bufs = [
        IoSlice::new(b"abc"),
        IoSlice::new(b""),
        IoSlice::new(b"defg"),
    ];
    let n = poll_fn(|cx| file.poll_write_vectored(cx, &bufs))
        .await
        .unwrap();
    assert_eq!(n, 5);
    let empty: [IoSlice<'_>; 0] = [];
    assert_eq!(
        poll_fn(|cx| file.poll_write_vectored(cx, &empty))
            .await
            .unwrap(),
        0
    );
    flush(&mut file).await.unwrap();
    assert_eq!(std::fs::read(t.path()).unwrap(), b"abcde");
}

// ---- I3: logical position = kernel position - unread staged bytes ----

#[monoio::test]
async fn partial_read_then_reads_continue() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    assert_eq!(partial_read(&mut file, 64, 4).await, b"0123");
    assert_eq!(read_exact(&mut file, 2).await.unwrap(), b"45");
    assert_eq!(read_to_end(&mut file).await.unwrap(), b"6789");
    assert_eq!(
        read_exact(&mut file, 1).await.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[monoio::test]
async fn partial_read_then_write_lands_at_logical_offset() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    assert_eq!(partial_read(&mut file, 64, 4).await, b"0123");
    write(&mut file, b"ab").await.unwrap();
    flush(&mut file).await.unwrap();
    assert_eq!(std::fs::read(t.path()).unwrap(), b"0123ab6789");
    assert_eq!(read_to_end(&mut file).await.unwrap(), b"6789");
}

#[monoio::test]
async fn partial_read_then_vectored_write_lands_at_logical_offset() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 3).await;
    let bufs = [IoSlice::new(b"a"), IoSlice::new(b"b")];
    poll_fn(|cx| file.poll_write_vectored(cx, &bufs))
        .await
        .unwrap();
    flush(&mut file).await.unwrap();
    assert_eq!(std::fs::read(t.path()).unwrap(), b"012ab56789");
}

#[monoio::test]
async fn partial_read_then_seek_current() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    assert_eq!(file.seek(SeekFrom::Current(0)).await.unwrap(), 4);
    partial_read(&mut file, 64, 2).await;
    assert_eq!(file.seek(SeekFrom::Current(-3)).await.unwrap(), 3);
    assert_eq!(read_to_end(&mut file).await.unwrap(), b"3456789");
    partial_read_seek_end(&mut file).await;
}

async fn partial_read_seek_end(file: &mut File) {
    file.seek(SeekFrom::Start(0)).await.unwrap();
    partial_read(file, 64, 1).await;
    assert_eq!(file.seek(SeekFrom::End(-2)).await.unwrap(), 8);
    assert_eq!(read_to_end(file).await.unwrap(), b"89");
}

#[monoio::test]
async fn partial_read_then_try_clone_continues() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    let mut clone = file.try_clone().await.unwrap();
    assert_eq!(read_to_end(&mut clone).await.unwrap(), b"456789");
}

#[monoio::test]
async fn staged_read_in_flight_then_try_clone_starts_at_zero() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    let mut dst = vec![MaybeUninit::<u8>::uninit(); 64];
    start_staged_read(&mut file, &mut dst).await;
    let mut clone = file.try_clone().await.unwrap();
    assert_eq!(read_to_end(&mut clone).await.unwrap(), DIGITS);
}

#[monoio::test]
async fn partial_read_then_into_std_continues() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    let mut std = file.into_std().await;
    let mut rest = Vec::new();
    std.read_to_end(&mut rest).unwrap();
    assert_eq!(rest, b"456789");
}

#[monoio::test]
async fn staged_read_in_flight_then_into_std_starts_at_zero() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    let mut dst = vec![MaybeUninit::<u8>::uninit(); 64];
    start_staged_read(&mut file, &mut dst).await;
    let mut std = file.into_std().await;
    let mut rest = Vec::new();
    std.read_to_end(&mut rest).unwrap();
    assert_eq!(rest, DIGITS);
}

#[monoio::test]
async fn partial_read_then_try_into_std_continues() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    let mut std = file.try_into_std().unwrap();
    let mut rest = Vec::new();
    std.read_to_end(&mut rest).unwrap();
    assert_eq!(rest, b"456789");
}

#[monoio::test]
async fn partial_read_then_rent_read_continues() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    let (res, buf) = AsyncReadRent::read(&mut file, Vec::with_capacity(64)).await;
    assert_eq!(res.unwrap(), 6);
    assert_eq!(buf, b"456789");
}

#[monoio::test]
async fn partial_read_then_rent_write_lands_at_logical_offset() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    let (res, _) = AsyncWriteRent::write(&mut file, b"xy".to_vec()).await;
    assert_eq!(res.unwrap(), 2);
    assert_eq!(std::fs::read(t.path()).unwrap(), b"0123xy6789");
}

#[monoio::test]
async fn partial_read_then_set_len_keeps_cursor() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    file.set_len(8).await.unwrap();
    assert_eq!(read_to_end(&mut file).await.unwrap(), b"4567");
}

#[monoio::test]
async fn partial_read_then_failed_set_len_keeps_cursor() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    assert_eq!(
        file.set_len(u64::MAX).await.unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    // The failed set_len must not move the cursor.
    assert_eq!(file.seek(SeekFrom::Current(0)).await.unwrap(), 4);
    assert_eq!(read_to_end(&mut file).await.unwrap(), b"456789");
}

#[monoio::test]
async fn partial_read_then_failed_seek_keeps_cursor() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    // 4 - 5 < 0: EINVAL, and the cursor must stay at 4 (as `lseek(2)` leaves it).
    assert!(file.seek(SeekFrom::Current(-5)).await.is_err());
    assert_eq!(file.seek(SeekFrom::Current(0)).await.unwrap(), 4);
    assert_eq!(read_to_end(&mut file).await.unwrap(), b"456789");
}

#[monoio::test]
async fn partial_read_then_flush_keeps_cursor() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    partial_read(&mut file, 64, 4).await;
    flush(&mut file).await.unwrap();
    file.sync_all().await.unwrap();
    assert_eq!(read_to_end(&mut file).await.unwrap(), b"456789");
}

// ---- I1: the kernel never sees caller memory ----

#[monoio::test(timer_enabled = true)]
async fn staged_read_never_writes_into_dst() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    let mut dst = vec![MaybeUninit::new(0xAAu8); 64];
    start_staged_read(&mut file, &mut dst).await;
    // Let the ring read complete into the staging buffer.
    sleep(Duration::from_millis(20)).await;
    assert!(init(&dst).iter().all(|&b| b == 0xAA));
    let n = poll_fn(|cx| file.poll_read(cx, &mut dst)).await.unwrap();
    assert_eq!(init(&dst[..n]), DIGITS);
}

#[monoio::test]
async fn staged_write_copies_src() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    let mut src = pattern(1 << 20);
    let expected = src.clone();
    assert_eq!(write(&mut file, &src).await.unwrap(), src.len());
    // The write is still in flight; overwriting `src` must not change what lands.
    src.fill(b'X');
    drop(src);
    flush(&mut file).await.unwrap();
    assert_eq!(std::fs::read(t.path()).unwrap(), expected);
}

// ---- I4: dropping with a staged op in flight ----

#[monoio::test(timer_enabled = true)]
async fn dropped_file_staged_write_lands() {
    let t = tempfile_with(b"");
    let data = pattern(1 << 20);
    let mut file = open_rw(t.path()).await;
    write(&mut file, &data).await.unwrap();
    drop(file);
    eventually(|| std::fs::read(t.path()).unwrap() == data).await;
}

#[monoio::test(timer_enabled = true)]
async fn dropped_file_staged_read_in_flight() {
    let t = tempfile_with(&pattern(1 << 20));
    for _ in 0..16 {
        let mut file = open_rw(t.path()).await;
        let mut dst = vec![MaybeUninit::<u8>::uninit(); 1 << 20];
        start_staged_read(&mut file, &mut dst).await;
        drop(file);
        drop(dst);
        // Allocate over the freed memory while the read completes.
        let junk = vec![0x55u8; 1 << 20];
        sleep(Duration::from_millis(2)).await;
        assert!(junk.iter().all(|&b| b == 0x55));
    }
    let mut file = open_rw(t.path()).await;
    assert_eq!(read_to_end(&mut file).await.unwrap(), pattern(1 << 20));
}

#[monoio::test(timer_enabled = true)]
async fn dropped_read_future_then_file_reused() {
    let t = tempfile_with(DIGITS);
    let mut file = open_rw(t.path()).await;
    {
        let mut dst = vec![MaybeUninit::<u8>::uninit(); 64];
        // A read future that is dropped while pending (timeout 0 fires first or not at all).
        let _ = timeout(
            Duration::from_nanos(1),
            poll_fn(|cx| file.poll_read(cx, &mut dst)),
        )
        .await;
    }
    // Whether it finished or not, the data is not lost: logical position is 0 or after the read.
    let pos = file.seek(SeekFrom::Current(0)).await.unwrap();
    assert!(pos == 0 || pos == 10, "pos {pos}");
}

// ---- write errors surface on the next write or flush ----

async fn read_only(t: &NamedTempFile) -> File {
    File::open(t.path()).await.unwrap()
}

#[monoio::test]
async fn write_error_on_flush() {
    let t = tempfile_with(b"");
    let mut file = read_only(&t).await;
    assert_eq!(write(&mut file, b"abc").await.unwrap(), 3);
    assert!(flush(&mut file).await.is_err());
    // Reported once.
    flush(&mut file).await.unwrap();
}

#[monoio::test]
async fn write_error_on_next_write() {
    let t = tempfile_with(b"");
    let mut file = read_only(&t).await;
    write(&mut file, b"abc").await.unwrap();
    assert!(write(&mut file, b"def").await.is_err());
}

#[monoio::test]
async fn write_error_kept_across_read_and_seek() {
    let t = tempfile_with(DIGITS);
    let mut file = read_only(&t).await;
    write(&mut file, b"abc").await.unwrap();
    assert_eq!(read(&mut file, 4).await.unwrap(), b"0123");
    assert!(flush(&mut file).await.is_err());

    write(&mut file, b"abc").await.unwrap();
    assert_eq!(file.seek(SeekFrom::Start(1)).await.unwrap(), 1);
    assert!(flush(&mut file).await.is_err());

    write(&mut file, b"abc").await.unwrap();
    file.sync_all().await.unwrap();
    assert!(write(&mut file, b"abc").await.is_err());
}

#[monoio::test]
async fn write_error_on_close() {
    let t = tempfile_with(b"");
    let mut file = read_only(&t).await;
    write(&mut file, b"abc").await.unwrap();
    assert!(file.close().await.is_err());
}

#[monoio::test]
async fn write_error_on_rent_write() {
    let t = tempfile_with(b"");
    let mut file = read_only(&t).await;
    write(&mut file, b"abc").await.unwrap();
    let (res, _) = AsyncWriteRent::write(&mut file, b"x".to_vec()).await;
    assert!(res.is_err());
}

// ---- model test: random op sequences against std::fs::File ----

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn std_read(std: &mut std::fs::File, n: usize) -> Vec<u8> {
    let mut out = vec![0; n];
    std.read_exact(&mut out).unwrap();
    out
}

fn std_at_eof(std: &mut std::fs::File) -> bool {
    std.stream_position().unwrap() >= std.metadata().unwrap().len()
}

#[monoio::test]
async fn model_random_ops() {
    for seed in 1..=24u64 {
        let ta = tempfile_with(&pattern(3000));
        let tb = tempfile_with(&pattern(3000));
        let mut file = open_rw(ta.path()).await;
        let mut std = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(tb.path())
            .unwrap();
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        for step in 0..150 {
            let ctx = format!("seed {seed} step {step}");
            match rng.below(11) {
                0 => {
                    let data = pattern(rng.below(600) as usize + 1);
                    write_all(&mut file, &data).await.unwrap();
                    std.write_all(&data).unwrap();
                }
                1 | 2 => {
                    let n = rng.below(700) as usize + 1;
                    let got = read(&mut file, n).await.unwrap();
                    if got.is_empty() {
                        assert!(std_at_eof(&mut std), "{ctx}: early EOF");
                    }
                    assert_eq!(got, std_read(&mut std, got.len()), "{ctx}");
                }
                3 => {
                    let small = rng.below(50) as usize + 1;
                    let mut big = vec![MaybeUninit::<u8>::uninit(); 800];
                    // Pending when nothing is staged; served from staging otherwise.
                    let first = poll_fn(|cx| Poll::Ready(file.poll_read(cx, &mut big))).await;
                    let got = match first {
                        Poll::Ready(r) => init(&big[..r.unwrap()]),
                        Poll::Pending => read(&mut file, small).await.unwrap(),
                    };
                    if got.is_empty() {
                        assert!(std_at_eof(&mut std), "{ctx}: early EOF");
                    }
                    assert_eq!(got, std_read(&mut std, got.len()), "{ctx}");
                }
                4 => {
                    let pos = match rng.below(3) {
                        0 => SeekFrom::Start(rng.below(4000)),
                        // May land before the start: both must fail and keep the cursor.
                        1 => SeekFrom::Current(rng.below(1000) as i64 - 500),
                        _ => SeekFrom::End(-(rng.below(500) as i64)),
                    };
                    let a = file.seek(pos).await;
                    let b = std.seek(pos);
                    assert_eq!(a.is_ok(), b.is_ok(), "{ctx}: {pos:?}");
                    if let (Ok(a), Ok(b)) = (a, b) {
                        assert_eq!(a, b, "{ctx}: {pos:?}");
                    }
                }
                5 => {
                    let len = rng.below(4000);
                    file.set_len(len).await.unwrap();
                    std.set_len(len).unwrap();
                }
                6 => {
                    let n = rng.below(500) as usize + 1;
                    let (res, buf) = AsyncReadRent::read(&mut file, Vec::with_capacity(n)).await;
                    let got = res.unwrap();
                    assert_eq!(buf, std_read(&mut std, got), "{ctx}");
                }
                7 => {
                    let data = pattern(rng.below(300) as usize + 1);
                    let (res, _) = AsyncWriteRent::write(&mut file, data.clone()).await;
                    let n = res.unwrap();
                    std.write_all(&data[..n]).unwrap();
                }
                8 => flush(&mut file).await.unwrap(),
                9 => {
                    let clone = file.try_clone().await.unwrap();
                    file = clone;
                }
                _ => {
                    if rng.below(2) == 0 {
                        file = File::from_std(file.into_std().await).unwrap();
                    } else {
                        file = match file.try_into_std() {
                            Ok(std) => File::from_std(std).unwrap(),
                            Err(file) => file,
                        };
                    }
                }
            }
        }
        flush(&mut file).await.unwrap();
        assert_eq!(
            file.seek(SeekFrom::Current(0)).await.unwrap(),
            std.stream_position().unwrap(),
            "seed {seed}"
        );
        assert_eq!(
            std::fs::read(ta.path()).unwrap(),
            std::fs::read(tb.path()).unwrap(),
            "seed {seed}"
        );
    }
}

// ---- I5: runtime dropped with a staged op in flight ----

/// A FIFO opened read+write: a read on it never completes (nobody writes).
fn fifo(dir: &tempfile::TempDir) -> std::fs::File {
    use std::os::unix::ffi::OsStrExt;
    let path = dir.path().join("fifo");
    let c = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: `c` is a valid NUL-terminated path.
    assert_eq!(unsafe { monoio::uring::libc::mkfifo(c.as_ptr(), 0o600) }, 0);
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap()
}

fn assert_dropped(res: io::Result<()>) {
    let e = res.unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::Other, "{e}");
    assert!(e.to_string().contains("dropped before it completed"), "{e}");
}

/// Starts a staged read that never completes, then drops the runtime.
fn file_with_orphaned_read(std: std::fs::File) -> File {
    let mut rt = build();
    let file = rt.block_on(async move {
        let mut file = File::from_std(std).unwrap();
        let mut dst = vec![MaybeUninit::<u8>::uninit(); 64];
        start_staged_read(&mut file, &mut dst).await;
        file
    });
    drop(rt);
    file
}

#[test]
fn runtime_dropped_with_staged_read_same_thread() {
    let dir = tempfile::tempdir().unwrap();
    let mut file = file_with_orphaned_read(fifo(&dir));
    let res = build().block_on(async move { timeout(T5, read(&mut file, 64)).await });
    let res = res.expect("poll_read hung after its runtime was dropped");
    assert_dropped(res.map(drop));
}

/// Two runtimes one after another on one thread (no `sync` needed): the orphaned read errors,
/// then the file works on the second runtime.
#[test]
fn runtime_dropped_then_file_reused_same_thread() {
    let t = tempfile_with(DIGITS);
    let std = std::fs::File::open(t.path()).unwrap();
    let mut file = {
        let mut rt = build();
        let file = rt.block_on(async move {
            let mut file = File::from_std(std).unwrap();
            let mut dst = vec![MaybeUninit::<u8>::uninit(); 64];
            start_staged_read(&mut file, &mut dst).await;
            file
        });
        drop(rt);
        file
    };
    build().block_on(async move {
        // The read may have completed before the runtime went away; either way no hang.
        match timeout(T5, read(&mut file, 64)).await.expect("hung") {
            Ok(got) => assert_eq!(got, DIGITS),
            Err(e) => {
                assert_dropped(Err(e));
                // The dropped read's bytes are not handed out; the cursor is where the kernel
                // left it (0 if the read never ran, 10 if it did).
                let pos = file.seek(SeekFrom::Current(0)).await.unwrap();
                assert!(pos == 0 || pos == 10, "pos {pos}");
                file.seek(SeekFrom::Start(0)).await.unwrap();
                assert_eq!(read_to_end(&mut file).await.unwrap(), DIGITS);
            }
        }
    });
}

#[test]
fn runtime_dropped_with_staged_write_same_thread() {
    let t = tempfile_with(b"");
    let std = std::fs::OpenOptions::new()
        .write(true)
        .open(t.path())
        .unwrap();
    let mut rt = build();
    let mut file = rt.block_on(async move {
        let mut file = File::from_std(std).unwrap();
        write(&mut file, &pattern(1 << 16)).await.unwrap();
        file
    });
    drop(rt);
    // Ok (it landed) or the "dropped" error; never a hang.
    let res = build().block_on(async move { timeout(T5, flush(&mut file)).await });
    let res = res.expect("poll_flush hung after its runtime was dropped");
    let len = std::fs::read(t.path()).unwrap().len();
    // A staged write in flight when its runtime is dropped may not land (or land in part).
    if res.is_ok() {
        assert_eq!(len, 1 << 16);
    }
    assert!(len <= 1 << 16);
}

#[cfg(feature = "sync")]
mod sync {
    use std::{
        sync::{
            atomic::{AtomicBool, Ordering},
            mpsc, Arc,
        },
        thread,
    };

    use super::*;

    #[test]
    fn file_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<File>();
    }

    #[test]
    fn runtime_dropped_with_staged_read_other_thread() {
        let dir = tempfile::tempdir().unwrap();
        let mut file = file_with_orphaned_read(fifo(&dir));
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let res = build().block_on(async move { timeout(T5, read(&mut file, 64)).await });
            let _ = tx.send(res.map(|r| r.map(drop)));
        });
        let res = rx
            .recv_timeout(T5 * 2)
            .expect("poll_read hung on another thread after its runtime was dropped");
        let res = res.expect("poll_read hung after its runtime was dropped");
        assert_dropped(res);
    }

    #[test]
    fn staged_write_flushed_on_another_runtime() {
        let t = tempfile_with(b"");
        let path = t.path().to_owned();
        let data = pattern(1 << 20);
        let (tx, rx) = mpsc::channel::<File>();
        let done = Arc::new(AtomicBool::new(false));
        let a = {
            let done = done.clone();
            let data = data.clone();
            thread::spawn(move || {
                build().block_on(async move {
                    let mut file = open_rw(&path).await;
                    assert_eq!(write(&mut file, &data).await.unwrap(), data.len());
                    tx.send(file).unwrap();
                    // Keep runtime A (which owns the write's task) running.
                    eventually(|| done.load(Ordering::Acquire)).await;
                })
            })
        };
        let mut file = rx.recv_timeout(T5).unwrap();
        build().block_on(async {
            timeout(T5, flush(&mut file)).await.unwrap().unwrap();
            // The file works on runtime B too.
            write(&mut file, b"tail").await.unwrap();
            flush(&mut file).await.unwrap();
        });
        done.store(true, Ordering::Release);
        a.join().unwrap();
        let mut expected = data;
        expected.extend_from_slice(b"tail");
        assert_eq!(std::fs::read(t.path()).unwrap(), expected);
    }

    #[test]
    fn staged_write_flushed_after_origin_runtime_exits() {
        let t = tempfile_with(b"");
        let path = t.path().to_owned();
        let file = thread::spawn(move || {
            build().block_on(async move {
                let mut file = open_rw(&path).await;
                write(&mut file, &pattern(1 << 16)).await.unwrap();
                file
            })
        })
        .join()
        .unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let mut file = file;
            let res = build().block_on(async move { timeout(T5, flush(&mut file)).await });
            let _ = tx.send(res);
        });
        let res = rx.recv_timeout(T5 * 2).expect("flush hung");
        let res = res.expect("flush hung after the origin runtime exited");
        let len = std::fs::read(t.path()).unwrap().len();
        // A staged write in flight when its runtime is gone may not land (or land in part).
        if res.is_ok() {
            assert_eq!(len, 1 << 16);
        }
        assert!(len <= 1 << 16);
    }

    #[test]
    fn set_len_from_another_thread_waits_for_write() {
        let t = tempfile_with(b"");
        let path = t.path().to_owned();
        let (tx, rx) = mpsc::channel::<Arc<File>>();
        let done = Arc::new(AtomicBool::new(false));
        let a = {
            let done = done.clone();
            thread::spawn(move || {
                build().block_on(async move {
                    let mut file = open_rw(&path).await;
                    write(&mut file, &pattern(1 << 20)).await.unwrap();
                    tx.send(Arc::new(file)).unwrap();
                    eventually(|| done.load(Ordering::Acquire)).await;
                })
            })
        };
        let file = rx.recv_timeout(T5).unwrap();
        build().block_on(async {
            timeout(T5, file.set_len(10)).await.unwrap().unwrap();
        });
        done.store(true, Ordering::Release);
        a.join().unwrap();
        assert_eq!(std::fs::read(t.path()).unwrap(), pattern(10));
    }
}
