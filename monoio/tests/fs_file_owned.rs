//! `fs::File` owned mode (`owned.rs`: `read_at_owned`, `read_bytes_at`, `write_all_at_owned`),
//! its orphaned-write tracking, and the `RWF_NOWAIT` fast path of borrowed `poll_read`
//! (`staged.rs`).
//!
//! - O1 owned methods never move the logical cursor (also with unread staged bytes);
//! - O2 they wait for staged cursor IO first;
//! - O3 `write_all_at_owned` gives unread staged bytes back to the cursor;
//! - O4 zero copy: the caller's allocation goes to the kernel and comes back;
//! - O5 a write future dropped mid-chunk is an orphan that `set_len`, `sync_all`, `close`,
//!   `poll_flush` and `poll_read` wait for (the tus rollback pattern);
//! - O6 a dropped read future does not hang later ops;
//! - O7 errors and end of file;
//! - O8 (`sync`) the futures are `Send` and the ops run on another runtime's thread;
//! - O9 `RWF_NOWAIT` hits and misses return the right data; strace shows both.
#![cfg(feature = "bytes")]

use std::{
    future::poll_fn,
    io::{self, SeekFrom, Write},
    mem::MaybeUninit,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    pin::pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    task::Poll,
    time::Duration,
};

use bytes::{Bytes, BytesMut};
use monoio::{fs::File, time::timeout, IoUringDriver, RuntimeBuilder};
use tempfile::{NamedTempFile, TempDir};

const T5: Duration = Duration::from_secs(5);
const DIGITS: &[u8] = b"0123456789";
/// Set (to a directory on a disk filesystem) when this binary runs as the strace child.
const CHILD_ENV: &str = "GK_NOWAIT_CHILD";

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

/// A directory on a real disk filesystem (the target dir), not tmpfs: there the page cache can
/// be dropped, so reads miss.
fn disk_dir() -> TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap()
}

/// Writes `content` to `path`, syncs it and drops its pages from the page cache.
fn write_cold(path: &Path, content: &[u8]) {
    std::fs::write(path, content).unwrap();
    drop_cache(path);
}

fn drop_cache(path: &Path) {
    let f = std::fs::File::open(path).unwrap();
    f.sync_all().unwrap();
    // SAFETY: plain syscall on an open fd; no memory is passed.
    let r = unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    assert_eq!(r, 0, "posix_fadvise(DONTNEED) failed: {r}");
}

/// A file with `content` whose pages are not cached, so the first borrowed read stages.
fn cold_file(content: &[u8]) -> (TempDir, PathBuf) {
    let dir = disk_dir();
    let path = dir.path().join("cold");
    write_cold(&path, content);
    (dir, path)
}

/// The kernel file position (not the logical one: unread staged bytes are not subtracted).
fn kernel_pos(file: &File) -> u64 {
    // SAFETY: plain syscall on the file's open fd; no memory is passed.
    let r = unsafe { libc::lseek64(file.as_raw_fd(), 0, libc::SEEK_CUR) };
    assert!(r >= 0, "lseek: {}", io::Error::last_os_error());
    r as u64
}

/// The logical position (drops unread staged bytes, so check it last).
async fn logical_pos(file: &mut File) -> u64 {
    file.seek(SeekFrom::Current(0)).await.unwrap()
}

/// One borrowed `poll_read` into a fresh `n`-byte buffer; returns the bytes read.
async fn read(file: &mut File, n: usize) -> io::Result<Vec<u8>> {
    let mut dst = vec![MaybeUninit::<u8>::uninit(); n];
    let got = poll_fn(|cx| file.poll_read(cx, &mut dst)).await?;
    Ok(init(&dst[..got]))
}

fn init(b: &[MaybeUninit<u8>]) -> Vec<u8> {
    // SAFETY: callers pass only the prefix `poll_read` initialized.
    b.iter().map(|b| unsafe { b.assume_init() }).collect()
}

async fn write(file: &mut File, src: &[u8]) -> io::Result<usize> {
    poll_fn(|cx| file.poll_write(cx, src)).await
}

async fn flush(file: &mut File) -> io::Result<()> {
    poll_fn(|cx| file.poll_flush(cx)).await
}

/// Stages a read of up to `big` bytes and hands out only `small`, leaving unread staged bytes.
/// The `RWF_NOWAIT` fast path is turned off for it, so the ring read stages even on a hot file.
async fn partial_read(file: &mut File, big: usize, small: usize) -> Vec<u8> {
    file.set_read_nowait(false);
    let mut big = vec![MaybeUninit::<u8>::uninit(); big];
    poll_fn(|cx| {
        assert!(
            file.poll_read(cx, &mut big).is_pending(),
            "the read finished inline: the file is not cold, nothing was staged"
        );
        Poll::Ready(())
    })
    .await;
    let got = read(file, small).await.unwrap();
    assert_eq!(got.len(), small);
    got
}

// ---- O1: the cursor is never moved ----

#[monoio::test]
async fn owned_ops_do_not_move_cursor() {
    let data = pattern(64 * 1024);
    let t = tempfile_with(&data);
    let mut file = open_rw(t.path()).await;
    assert_eq!(file.seek(SeekFrom::Start(5)).await.unwrap(), 5);

    let (res, buf) = file.read_at_owned(BytesMut::with_capacity(100), 1000).await;
    assert_eq!(res.unwrap(), 100);
    assert_eq!(&buf[..], &data[1000..1100]);
    assert_eq!(logical_pos(&mut file).await, 5);

    let bytes = file.read_bytes_at(4096, 7).await.unwrap();
    assert_eq!(&bytes[..], &data[7..7 + 4096]);
    assert_eq!(logical_pos(&mut file).await, 5);

    let (res, _) = file
        .write_all_at_owned(Bytes::from_static(b"OWNED"), 2000)
        .await;
    res.unwrap();
    assert_eq!(logical_pos(&mut file).await, 5);

    // The cursor still reads from 5.
    assert_eq!(read(&mut file, 5).await.unwrap(), &data[5..10]);
    assert_eq!(&std::fs::read(t.path()).unwrap()[2000..2005], b"OWNED");
}

#[monoio::test]
async fn owned_ops_keep_cursor_with_unread_staged_bytes() {
    let data = pattern(256 * 1024);
    let (_dir, path) = cold_file(&data);
    let mut file = open_rw(&path).await;
    assert_eq!(partial_read(&mut file, 64 * 1024, 10).await, &data[..10]);
    let staged_kernel_pos = kernel_pos(&file);
    assert!(
        staged_kernel_pos > 10,
        "nothing left unread in the staging buffer"
    );

    // Owned reads neither consume nor give back the staged bytes.
    let (res, buf) = file
        .read_at_owned(BytesMut::with_capacity(512), 100_000)
        .await;
    assert_eq!(res.unwrap(), 512);
    assert_eq!(&buf[..], &data[100_000..100_512]);
    let bytes = file.read_bytes_at(3000, 20).await.unwrap();
    assert_eq!(&bytes[..], &data[20..3020]);
    assert_eq!(kernel_pos(&file), staged_kernel_pos);
    // The cursor continues at 10, served from the staging buffer.
    assert_eq!(read(&mut file, 10).await.unwrap(), &data[10..20]);

    // An owned write gives the staged bytes back: the kernel cursor is the logical one.
    let (res, _) = file
        .write_all_at_owned(Bytes::from_static(b"far away"), 200_000)
        .await;
    res.unwrap();
    assert_eq!(kernel_pos(&file), 20);
    assert_eq!(read(&mut file, 10).await.unwrap(), &data[20..30]);
    assert_eq!(logical_pos(&mut file).await, 30);
}

// ---- O2: owned ops wait for staged cursor IO ----

#[monoio::test]
async fn owned_reads_see_unflushed_staged_write() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    let data = pattern(1 << 20);
    // One staged write of the whole MiB (default max_buf_size is 2 MiB), not flushed.
    assert_eq!(write(&mut file, &data).await.unwrap(), data.len());
    let bytes = file.read_bytes_at(data.len(), 0).await.unwrap();
    assert_eq!(bytes.len(), data.len());
    assert!(
        bytes[..] == data[..],
        "read_bytes_at overtook the staged write"
    );

    assert_eq!(write(&mut file, b"tail").await.unwrap(), 4);
    let (res, buf) = file
        .read_at_owned(BytesMut::with_capacity(64), data.len() as u64)
        .await;
    assert_eq!(res.unwrap(), 4);
    assert_eq!(&buf[..], b"tail");
    assert_eq!(logical_pos(&mut file).await, data.len() as u64 + 4);
}

#[monoio::test]
async fn owned_write_lands_after_staged_write() {
    let t = tempfile_with(b"");
    let mut file = open_rw(t.path()).await;
    let data = pattern(1 << 20);
    write(&mut file, &data).await.unwrap();
    // If it overtook the staged write, the staged write would overwrite it.
    let (res, _) = file
        .write_all_at_owned(Bytes::from(vec![0xEE; 4096]), 0)
        .await;
    res.unwrap();
    // The generic write_all_at waits too.
    write(&mut file, &data[..8192]).await.unwrap();
    let (res, _) = file.write_all_at(vec![0xDD; 100], 4096).await;
    res.unwrap();
    flush(&mut file).await.unwrap();
    let got = std::fs::read(t.path()).unwrap();
    assert_eq!(got.len(), data.len() + 8192);
    assert!(got[..4096].iter().all(|&b| b == 0xEE));
    assert!(got[4096..4196].iter().all(|&b| b == 0xDD));
    assert_eq!(&got[4196..data.len()], &data[4196..]);
}

// ---- O3: write_all_at_owned gives unread staged bytes back ----

#[monoio::test]
async fn owned_write_over_staged_bytes_is_seen_by_cursor_read() {
    let data = pattern(64 * 1024);
    let (_dir, path) = cold_file(&data);
    let mut file = open_rw(&path).await;
    assert_eq!(partial_read(&mut file, 64 * 1024, 4).await, &data[..4]);
    assert!(
        kernel_pos(&file) > 12,
        "staging holds fewer bytes than overwritten"
    );

    let (res, _) = file
        .write_all_at_owned(Bytes::from_static(b"NEWBYTES"), 4)
        .await;
    res.unwrap();
    // The stale staged copy of 4..12 is gone; the cursor is still at 4.
    assert_eq!(kernel_pos(&file), 4);
    assert_eq!(read(&mut file, 8).await.unwrap(), b"NEWBYTES");
    assert_eq!(read(&mut file, 4).await.unwrap(), &data[12..16]);
    assert_eq!(logical_pos(&mut file).await, 16);
}

// ---- O4: zero copy ----

#[monoio::test]
async fn owned_ops_return_the_same_allocation() {
    let data = pattern(256 * 1024);
    let t = tempfile_with(&data);
    let file = open_rw(t.path()).await;

    let buf = BytesMut::with_capacity(128 * 1024);
    let ptr = buf.as_ptr();
    let (res, buf) = file.read_at_owned(buf, 4096).await;
    assert_eq!(res.unwrap(), 128 * 1024);
    assert_eq!(
        buf.as_ptr(),
        ptr,
        "read_at_owned returned another allocation"
    );
    assert_eq!(&buf[..], &data[4096..4096 + 128 * 1024]);

    let chunk = Bytes::from(vec![0x42; 200 * 1024]);
    let (ptr, len) = (chunk.as_ptr(), chunk.len());
    let (res, chunk) = file.write_all_at_owned(chunk, 1000).await;
    res.unwrap();
    assert_eq!((chunk.as_ptr(), chunk.len()), (ptr, len));

    // Also a `Bytes` that owns foreign memory.
    let dropped = Arc::new(AtomicBool::new(false));
    let chunk = owner_bytes(vec![0x43; 70_000], &dropped);
    let ptr = chunk.as_ptr();
    let (res, chunk) = file.write_all_at_owned(chunk, 0).await;
    res.unwrap();
    assert_eq!(chunk.as_ptr(), ptr);
    assert!(!dropped.load(Ordering::SeqCst));
    drop(chunk);
    assert!(dropped.load(Ordering::SeqCst));
    let got = std::fs::read(t.path()).unwrap();
    assert!(got[..70_000].iter().all(|&b| b == 0x43));
    assert!(got[70_000..1000 + 200 * 1024].iter().all(|&b| b == 0x42));
}

// ---- O5: cancel mid-chunk, then roll back (tus) ----

/// The memory of a chunk; records when the last `Bytes` view of it is dropped.
struct Owner {
    data: Vec<u8>,
    dropped: Arc<AtomicBool>,
}

impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

fn owner_bytes(data: Vec<u8>, dropped: &Arc<AtomicBool>) -> Bytes {
    Bytes::from_owner(Owner {
        data,
        dropped: dropped.clone(),
    })
}

/// Starts `write_all_at_owned(chunk, at)`, polls it exactly once, and drops it. With
/// `run_op_task`, the op's task runs before the drop (it builds and pushes the write SQE), but
/// the runtime does not reap completions in between, so the write is still in flight. Returns
/// the chunk's drop flag; the chunk must not be freed yet.
async fn cancel_write(file: &File, chunk: Vec<u8>, at: u64, run_op_task: bool) -> Arc<AtomicBool> {
    let dropped = Arc::new(AtomicBool::new(false));
    {
        let mut fut = pin!(file.write_all_at_owned(owner_bytes(chunk, &dropped), at));
        assert!(futures::poll!(fut.as_mut()).is_pending());
        if run_op_task {
            monoio::task::yield_now().await;
        }
    }
    assert!(
        !dropped.load(Ordering::SeqCst),
        "the chunk was freed when its write future was dropped (the op must own it)"
    );
    dropped
}

/// Sizes 4 KiB .. 4 MiB.
fn chunk_size(i: usize) -> usize {
    4096 << (i % 11)
}

fn chunk_for(i: usize) -> Vec<u8> {
    vec![(i as u8) ^ 0x5A; chunk_size(i)]
}

#[derive(Clone, Copy, Debug)]
enum After {
    SetLen,
    SyncAll,
    SyncData,
    Close,
    Flush,
    Read,
}

async fn cancel_then(after: After, iterations: usize) {
    for i in 0..iterations {
        let prefix = pattern(1000 + i * 37);
        let orig = prefix.len() as u64;
        let t = tempfile_with(&prefix);
        let mut file = open_rw(t.path()).await;
        let chunk = chunk_for(i);
        let run_op_task = i % 2 == 1;
        let dropped = cancel_write(&file, chunk.clone(), orig, run_op_task).await;
        let ctx = format!("{after:?}, iteration {i}, chunk {} B", chunk.len());

        match after {
            After::SetLen => file.set_len(orig).await.unwrap(),
            After::SyncAll => file.sync_all().await.unwrap(),
            After::SyncData => file.sync_data().await.unwrap(),
            After::Flush => flush(&mut file).await.unwrap(),
            After::Read => {
                assert_eq!(
                    read(&mut file, prefix.len()).await.unwrap(),
                    prefix,
                    "{ctx}"
                );
            }
            After::Close => {
                timeout(T5, file.close())
                    .await
                    .expect("close hung")
                    .unwrap();
                file = open_rw(t.path()).await;
            }
        }
        assert!(
            dropped.load(Ordering::SeqCst),
            "{ctx}: returned before the orphaned write ended (chunk still owned)"
        );
        if !matches!(after, After::SetLen) {
            // The cancelled write was not lost: it landed before this op returned.
            let got = std::fs::read(t.path()).unwrap();
            assert_eq!(got.len(), prefix.len() + chunk.len(), "{ctx}");
            assert_eq!(&got[..prefix.len()], &prefix[..], "{ctx}");
            assert!(got[prefix.len()..] == chunk[..], "{ctx}: chunk content");
            // Roll back.
            file.set_len(orig).await.unwrap();
        }
        let len = std::fs::metadata(t.path()).unwrap().len();
        assert_eq!(
            len, orig,
            "{ctx}: rollback overtaken by the cancelled write"
        );
        assert_eq!(std::fs::read(t.path()).unwrap(), prefix, "{ctx}: prefix");
        file.close().await.unwrap();
    }
}

#[monoio::test(timer_enabled = true)]
async fn cancel_mid_chunk_then_set_len_rollback() {
    cancel_then(After::SetLen, 100).await;
}

#[monoio::test(timer_enabled = true)]
async fn cancel_mid_chunk_then_sync_all() {
    cancel_then(After::SyncAll, 22).await;
}

#[monoio::test(timer_enabled = true)]
async fn cancel_mid_chunk_then_sync_data() {
    cancel_then(After::SyncData, 22).await;
}

#[monoio::test(timer_enabled = true)]
async fn cancel_mid_chunk_then_close() {
    cancel_then(After::Close, 22).await;
}

#[monoio::test(timer_enabled = true)]
async fn cancel_mid_chunk_then_poll_flush() {
    cancel_then(After::Flush, 22).await;
}

#[monoio::test(timer_enabled = true)]
async fn cancel_mid_chunk_then_poll_read() {
    cancel_then(After::Read, 22).await;
}

/// Several orphans at once (writes started side by side, then all dropped), then an owned op:
/// it waits for all of them.
#[monoio::test(timer_enabled = true)]
async fn several_orphans_then_owned_read() {
    let t = tempfile_with(b"");
    let file = open_rw(t.path()).await;
    let mut flags = Vec::new();
    let mut expect = Vec::new();
    let mut futs = Vec::new();
    for i in 0..6u8 {
        let chunk = vec![i + 1; 300_000];
        let dropped = Arc::new(AtomicBool::new(false));
        let at = expect.len() as u64;
        let mut fut = Box::pin(file.write_all_at_owned(owner_bytes(chunk.clone(), &dropped), at));
        assert!(futures::poll!(fut.as_mut()).is_pending());
        futs.push(fut);
        flags.push(dropped);
        expect.extend_from_slice(&chunk);
    }
    monoio::task::yield_now().await;
    drop(futs);
    assert!(flags.iter().all(|f| !f.load(Ordering::SeqCst)));
    let bytes = timeout(T5, file.read_bytes_at(expect.len(), 0))
        .await
        .expect("read_bytes_at hung on orphans")
        .unwrap();
    assert!(flags.iter().all(|f| f.load(Ordering::SeqCst)));
    assert!(bytes[..] == expect[..]);
}

/// A write started while an orphan is still in flight waits for it before taking its buffer:
/// dropped while waiting, it never reached the kernel and its chunk is freed at once.
#[monoio::test(timer_enabled = true)]
async fn write_dropped_while_waiting_for_orphan_never_starts() {
    let t = tempfile_with(b"");
    let file = open_rw(t.path()).await;
    let first = cancel_write(&file, vec![1; 1 << 20], 0, true).await;
    let second = Arc::new(AtomicBool::new(false));
    {
        let mut fut = pin!(file.write_all_at_owned(owner_bytes(vec![2; 4096], &second), 1 << 20));
        assert!(futures::poll!(fut.as_mut()).is_pending());
    }
    assert!(
        second.load(Ordering::SeqCst),
        "the waiting write kept its chunk"
    );
    timeout(T5, file.sync_all())
        .await
        .expect("sync_all hung")
        .unwrap();
    assert!(first.load(Ordering::SeqCst));
    let got = std::fs::read(t.path()).unwrap();
    assert_eq!(
        got.len(),
        1 << 20,
        "the dropped waiting write reached the file"
    );
    assert!(got.iter().all(|&b| b == 1));
}

// ---- O6: dropped reads do not hang later ops ----

#[monoio::test(timer_enabled = true)]
async fn dropped_owned_reads_do_not_hang() {
    let data = pattern(1 << 20);
    let (_dir, path) = cold_file(&data);
    let mut file = open_rw(&path).await;
    for run_op_task in [false, true] {
        {
            let mut fut = pin!(file.read_at_owned(BytesMut::with_capacity(512 * 1024), 0));
            assert!(futures::poll!(fut.as_mut()).is_pending());
            if run_op_task {
                monoio::task::yield_now().await;
            }
        }
        {
            let mut fut = pin!(file.read_bytes_at(512 * 1024, 4096));
            assert!(futures::poll!(fut.as_mut()).is_pending());
            if run_op_task {
                monoio::task::yield_now().await;
            }
        }
    }
    let bytes = timeout(T5, file.read_bytes_at(100, 1000))
        .await
        .expect("read_bytes_at hung")
        .unwrap();
    assert_eq!(&bytes[..], &data[1000..1100]);
    let (res, _) = timeout(T5, file.write_all_at_owned(Bytes::from_static(b"x"), 0))
        .await
        .expect("write_all_at_owned hung");
    res.unwrap();
    timeout(T5, file.set_len(data.len() as u64))
        .await
        .expect("set_len hung")
        .unwrap();
    timeout(T5, file.sync_all())
        .await
        .expect("sync_all hung")
        .unwrap();
    let got = timeout(T5, read(&mut file, 4))
        .await
        .expect("poll_read hung")
        .unwrap();
    assert_eq!(got, [b'x', data[1], data[2], data[3]]);
    timeout(T5, file.close())
        .await
        .expect("close hung")
        .unwrap();
}

/// A read that never completes (an empty FIFO) is not waited for by later ops.
#[monoio::test(timer_enabled = true)]
async fn dropped_owned_read_that_never_completes_is_not_waited_for() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fifo");
    let c = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
    // SAFETY: `c` is a valid NUL-terminated path.
    assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
    let std = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let file = File::from_std(std).unwrap();
    // Owned ops work on a FIFO at all (so the reads below really park, rather than fail).
    let (res, _) = file
        .write_all_at_owned(Bytes::from_static(b"ping"), 0)
        .await;
    res.unwrap();
    let (res, buf) = file.read_at_owned(BytesMut::with_capacity(64), 0).await;
    assert_eq!(res.unwrap(), 4);
    assert_eq!(&buf[..], b"ping");
    {
        let mut fut = pin!(file.read_at_owned(BytesMut::with_capacity(64), 0));
        assert!(futures::poll!(fut.as_mut()).is_pending());
        monoio::task::yield_now().await;
    }
    {
        let mut fut = pin!(file.read_bytes_at(64, 0));
        assert!(futures::poll!(fut.as_mut()).is_pending());
        monoio::task::yield_now().await;
    }
    // Both reads are parked in the kernel; these must not wait for them.
    let _ = timeout(T5, file.sync_all()).await.expect("sync_all hung");
    let _ = timeout(T5, file.set_len(0)).await.expect("set_len hung");
    let (res, _) = timeout(T5, file.write_all_at_owned(Bytes::from(vec![7u8; 128]), 0))
        .await
        .expect("write_all_at_owned hung");
    res.unwrap();
    // (The written bytes complete the parked reads, so the fd can be closed.)
    timeout(T5, file.close())
        .await
        .expect("close hung")
        .unwrap();
}

// ---- O7: errors and end of file ----

#[monoio::test]
async fn read_bytes_at_on_write_only_file_is_ebadf() {
    let dir = tempfile::tempdir().unwrap();
    let file = File::create(dir.path().join("w")).await.unwrap();
    let (res, _) = file.write_all_at_owned(Bytes::from_static(DIGITS), 0).await;
    res.unwrap();
    let e = file.read_bytes_at(4, 0).await.unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::EBADF), "{e}");
    let (res, _) = file.read_at_owned(BytesMut::with_capacity(4), 0).await;
    assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::EBADF));
}

#[monoio::test]
async fn write_all_at_owned_on_read_only_file_gives_buffer_back() {
    let t = tempfile_with(DIGITS);
    let file = File::open(t.path()).await.unwrap();
    let chunk = Bytes::from(vec![1u8; 5000]);
    let (ptr, len) = (chunk.as_ptr(), chunk.len());
    let (res, chunk) = file.write_all_at_owned(chunk, 0).await;
    assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::EBADF));
    assert_eq!((chunk.as_ptr(), chunk.len()), (ptr, len));
    assert_eq!(std::fs::read(t.path()).unwrap(), DIGITS);
}

#[monoio::test]
async fn read_bytes_at_lengths_and_eof() {
    let t = tempfile_with(DIGITS);
    let file = File::open(t.path()).await.unwrap();
    assert!(file.read_bytes_at(0, 0).await.unwrap().is_empty());
    assert!(file.read_bytes_at(0, 1 << 40).await.unwrap().is_empty());
    assert_eq!(&file.read_bytes_at(100, 3).await.unwrap()[..], b"3456789");
    assert_eq!(&file.read_bytes_at(10, 0).await.unwrap()[..], DIGITS);
    assert!(file.read_bytes_at(5, 10).await.unwrap().is_empty());
    assert!(file.read_bytes_at(5, 1000).await.unwrap().is_empty());

    let (res, buf) = file.read_at_owned(BytesMut::with_capacity(64), 10).await;
    assert_eq!(res.unwrap(), 0);
    assert!(buf.is_empty());
    let (res, buf) = file.read_at_owned(BytesMut::new(), 0).await;
    assert_eq!(res.unwrap(), 0);
    assert!(buf.is_empty());
    let (res, buf) = file.read_at_owned(BytesMut::with_capacity(64), 6).await;
    assert_eq!(res.unwrap(), 4);
    assert_eq!(&buf[..], b"6789");
}

/// A long `read_bytes_at` over a cold file continues short reads up to `len`.
#[monoio::test]
async fn read_bytes_at_large_cold_range() {
    let data = pattern(9 << 20);
    let (_dir, path) = cold_file(&data);
    let file = File::open(&path).await.unwrap();
    let bytes = file.read_bytes_at(data.len() - 12345, 12345).await.unwrap();
    assert_eq!(bytes.len(), data.len() - 12345);
    assert!(bytes[..] == data[12345..]);
}

// ---- O8: Send, and the ops on another runtime's thread ----

#[cfg(feature = "sync")]
mod sync {
    use std::{sync::mpsc, thread};

    use super::*;

    fn assert_send<T: Send>(_: &T) {}

    #[monoio::test]
    async fn owned_futures_are_send() {
        let t = tempfile_with(DIGITS);
        let file = open_rw(t.path()).await;
        let read_at = file.read_at_owned(BytesMut::with_capacity(4), 0);
        assert_send(&read_at);
        let read_bytes = file.read_bytes_at(4, 0);
        assert_send(&read_bytes);
        let write_all = file.write_all_at_owned(Bytes::from_static(b"x"), 0);
        assert_send(&write_all);
        drop((read_at, read_bytes, write_all));
    }

    #[test]
    fn owned_ops_on_another_runtime_thread() {
        let data = pattern(3 << 20);
        let t = tempfile_with(&data);
        let path = t.path().to_owned();
        let (tx, rx) = mpsc::channel::<File>();
        let opener = thread::spawn(move || {
            build().block_on(async move {
                let mut file = open_rw(&path).await;
                // Leave the cursor somewhere the other thread can check.
                file.seek(SeekFrom::Start(77)).await.unwrap();
                tx.send(file).unwrap();
            })
        });
        let file = rx.recv_timeout(T5).expect("no file from the opener thread");
        opener.join().unwrap();

        let expect = data.clone();
        let (done_tx, done_rx) = mpsc::channel();
        thread::spawn(move || {
            build().block_on(async move {
                let mut file = file;
                let bytes = file.read_bytes_at(expect.len(), 0).await.unwrap();
                assert!(bytes[..] == expect[..]);
                let (res, buf) = file
                    .read_at_owned(BytesMut::with_capacity(1000), 5000)
                    .await;
                assert_eq!(res.unwrap(), 1000);
                assert_eq!(&buf[..], &expect[5000..6000]);
                let (res, _) = file
                    .write_all_at_owned(Bytes::from(vec![0xAA; 1 << 20]), 1 << 20)
                    .await;
                res.unwrap();
                // A cancelled write and a rollback on this thread too.
                let dropped = cancel_write(&file, vec![0xBB; 1 << 20], 3 << 20, true).await;
                file.set_len(3 << 20).await.unwrap();
                assert!(dropped.load(Ordering::SeqCst));
                assert_eq!(logical_pos(&mut file).await, 77);
                file.sync_all().await.unwrap();
                file.close().await.unwrap();
            });
            done_tx.send(()).unwrap();
        });
        done_rx
            .recv_timeout(T5 * 4)
            .expect("owned ops on the second runtime failed or hung");
        let got = std::fs::read(t.path()).unwrap();
        assert_eq!(got.len(), 3 << 20);
        assert!(got[..1 << 20] == data[..1 << 20]);
        assert!(got[1 << 20..2 << 20].iter().all(|&b| b == 0xAA));
        assert!(got[2 << 20..] == data[2 << 20..]);
    }
}

// ---- O9: RWF_NOWAIT hits and misses ----

/// Reads the rest of the file with borrowed `poll_read`s, cycling through `sizes`.
async fn read_rest(file: &mut File, sizes: &[usize]) -> Vec<u8> {
    let mut out = Vec::new();
    for i in 0.. {
        let chunk = read(file, sizes[i % sizes.len()]).await.unwrap();
        if chunk.is_empty() {
            break;
        }
        out.extend_from_slice(&chunk);
    }
    out
}

const ODD_SIZES: &[usize] = &[1, 4095, 4097, 65_537, 333_333, (1 << 20) + 3, 7, 12_289];

#[monoio::test]
async fn nowait_cold_then_warm_reads_match() {
    let data = pattern(7 << 20 | 1234);
    let (_dir, path) = cold_file(&data);
    let mut file = File::open(&path).await.unwrap();
    // Cold: misses fall back to the staged ring read (readahead turns later ones into hits).
    let got = read_rest(&mut file, ODD_SIZES).await;
    assert_eq!(got.len(), data.len());
    assert!(got == data, "cold read data mismatch");
    assert!(read(&mut file, 4096).await.unwrap().is_empty());
    assert!(read(&mut file, 4096).await.unwrap().is_empty());

    // Warm: the page cache is hot now.
    file.seek(SeekFrom::Start(0)).await.unwrap();
    let got = read_rest(&mut file, &ODD_SIZES[1..]).await;
    assert!(got == data, "warm read data mismatch");
    assert!(read(&mut file, 1).await.unwrap().is_empty());
    assert_eq!(logical_pos(&mut file).await, data.len() as u64);
}

/// Partly cached: some reads straddle cached and uncached pages (a short NOWAIT read).
#[monoio::test]
async fn nowait_partly_cached_reads_match() {
    let data = pattern(4 << 20);
    let (_dir, path) = cold_file(&data);
    {
        use std::os::unix::fs::FileExt;
        let std = std::fs::File::open(&path).unwrap();
        let mut b = vec![0u8; 3 * 4096 + 5];
        for off in [0u64, 100_000, 1 << 20, 3 << 20] {
            std.read_exact_at(&mut b, off).unwrap();
        }
    }
    let mut file = File::open(&path).await.unwrap();
    let got = read_rest(&mut file, &[30_000, 4096, 777_777]).await;
    assert!(got == data, "partly cached read data mismatch");
}

#[monoio::test]
async fn nowait_procfs_reads_fall_back() {
    let mut file = File::open("/proc/self/stat").await.unwrap();
    let got = read_rest(&mut file, &[4096]).await;
    let s = String::from_utf8(got).unwrap();
    assert!(
        s.starts_with(&format!("{} (", std::process::id())),
        "unexpected /proc/self/stat: {s:?}"
    );
    assert!(s.ends_with('\n'));

    let mut file = File::open("/proc/self/status").await.unwrap();
    let got = read_rest(&mut file, &[7, 13]).await;
    let s = String::from_utf8(got).unwrap();
    assert!(
        s.starts_with("Name:"),
        "unexpected /proc/self/status: {s:?}"
    );
    assert!(s.contains(&format!("\nPid:\t{}\n", std::process::id())));
}

/// The body traced by `nowait_strace_proof`; returns at once in a normal test run.
#[test]
fn nowait_strace_child() {
    let Some(dir) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    let path = Path::new(&dir).join("nowait_child");
    let data = pattern(4 << 20);
    write_cold(&path, &data);
    let mut rt = build();
    rt.block_on(async {
        let mut file = File::open(&path).await.unwrap();
        // Cold: the first NOWAIT read misses (EAGAIN), the ring read fetches it.
        let first = read(&mut file, 4096).await.unwrap();
        assert_eq!(first, &data[..4096]);
        // Then read on; readahead makes the next NOWAIT reads hit.
        let rest = read_rest(&mut file, &[4096]).await;
        assert!(rest[..] == data[4096..], "child: data mismatch");
    });
    std::fs::remove_file(&path).unwrap();
    println!("nowait child: read {} bytes ok", data.len());
}

/// Proof under strace that borrowed reads use `preadv2(RWF_NOWAIT)`: a miss (`EAGAIN`) on the
/// cold file, then hits (positive returns).
#[test]
fn nowait_strace_proof() {
    if std::env::var_os(CHILD_ENV).is_some() {
        return;
    }
    let strace = Path::new("/usr/bin/strace");
    assert!(
        strace.exists(),
        "/usr/bin/strace is missing: install strace (this proof must not be skipped)"
    );
    let dir = disk_dir();
    let trace = dir.path().join("preadv2.trace");
    let exe = std::env::current_exe().unwrap();
    let out = std::process::Command::new(strace)
        .args(["-f", "-qq", "-e", "trace=preadv2", "-o"])
        .arg(&trace)
        .arg(&exe)
        .args([
            "--exact",
            "nowait_strace_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_ENV, dir.path())
        .output()
        .expect("failed to run strace");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "child failed under strace ({}):\n{stdout}\n{stderr}",
        out.status
    );
    assert!(
        stdout.contains("nowait child: read") && stdout.contains("1 passed"),
        "the child body did not run:\n{stdout}"
    );

    let text = std::fs::read_to_string(&trace).unwrap();
    let lines: Vec<&str> = text.lines().filter(|l| l.contains("preadv2")).collect();
    let short = |l: &str| -> String {
        // Drop the iov contents strace prints.
        match (l.find("[{"), l.find("}]")) {
            (Some(a), Some(b)) if a < b => format!("{}[..]{}", &l[..a], &l[b + 2..]),
            _ => l.to_owned(),
        }
    };
    let ret = |l: &str| -> Option<i64> { l.rsplit(" = ").next()?.split(' ').next()?.parse().ok() };
    let nowait = lines.iter().filter(|l| l.contains("RWF_NOWAIT")).count();
    let eagain: Vec<&&str> = lines.iter().filter(|l| l.contains("= -1 EAGAIN")).collect();
    let hits: Vec<&&str> = lines
        .iter()
        .filter(|l| ret(l).is_some_and(|n| n > 0))
        .collect();
    println!(
        "strace: {} preadv2 calls, {nowait} with RWF_NOWAIT, {} EAGAIN, {} hits",
        lines.len(),
        eagain.len(),
        hits.len()
    );
    for l in lines.iter().take(3) {
        println!("strace first: {}", short(l));
    }
    if let Some(l) = eagain.first() {
        println!("strace miss:  {}", short(l));
    }
    if let Some(l) = hits.first() {
        println!("strace hit:   {}", short(l));
    }
    assert!(
        nowait > 0,
        "no preadv2 with RWF_NOWAIT in the trace:\n{text}"
    );
    assert!(!eagain.is_empty(), "no EAGAIN miss in the trace:\n{text}");
    assert!(!hits.is_empty(), "no preadv2 hit in the trace:\n{text}");
}

/// `read_at_owned` overwrites the buffer from its start and leaves `len == n`, also when the
/// buffer held more bytes before (no stale tail after a short read).
#[monoio::test(timer_enabled = true)]
async fn read_at_owned_len_is_bytes_read() {
    let t = tempfile_with(b"abc");
    let file = open_rw(t.path()).await;
    let mut buf = BytesMut::with_capacity(64);
    buf.extend_from_slice(&[b'x'; 10]);
    let (res, buf) = file.read_at_owned(buf, 0).await;
    assert_eq!(res.unwrap(), 3);
    assert_eq!(&buf[..], b"abc");
    let (res, buf) = file.read_at_owned(buf, 3).await;
    assert_eq!(res.unwrap(), 0);
    assert!(buf.is_empty());
}

/// The generic `write_all_at` also waits for an orphaned owned write before it starts.
#[monoio::test(timer_enabled = true)]
async fn generic_write_all_at_waits_for_orphan() {
    let t = tempfile_with(b"");
    let file = open_rw(t.path()).await;
    let dropped = cancel_write(&file, vec![1; 1 << 20], 0, true).await;
    let (res, _) = timeout(T5, file.write_all_at(vec![2u8; 4096], 0))
        .await
        .expect("write_all_at hung on the orphan");
    res.unwrap();
    assert!(
        dropped.load(Ordering::SeqCst),
        "did not wait for the orphan"
    );
    let got = std::fs::read(t.path()).unwrap();
    assert_eq!(got.len(), 1 << 20);
    assert!(
        got[..4096].iter().all(|&b| b == 2),
        "orphan overwrote the later write"
    );
    assert!(got[4096..].iter().all(|&b| b == 1));
}
