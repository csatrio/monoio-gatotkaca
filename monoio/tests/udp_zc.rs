//! `UdpSocket::send_msg_zc` (feature `udp-zc`): `SENDMSG_ZC` with an optional destination and
//! `UDP_SEGMENT` (GSO), `IP(V6)_PKTINFO` and `IP_TOS`/`IPV6_TCLASS` cmsgs.
//!
//! Checked here: the future resolves only after the notification CQE and a future dropped in
//! flight keeps its buffers (and pooled `msghdr`) until then; GSO splits the payload as asked;
//! both address families with and without a destination; the cmsgs reach the kernel (the
//! receiver sees the chosen source address and the ECN bits); errors give the buffers back;
//! the steady state allocates nothing. Over loopback the kernel copies anyway, so these check
//! correctness and lifetimes, not speed. A counting allocator (per thread, as in
//! `msghdr_pool.rs`) checks the allocations.
#![cfg(feature = "udp-zc")]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    os::fd::AsRawFd,
    rc::Rc,
    task::Poll,
    time::Duration,
};

use monoio::{
    buf::{IoVecBuf, VecBuf},
    net::udp::{UdpCmsg, UdpSocket},
    IoUringDriver, RuntimeBuilder,
};

// ---------------------------------------------------------------------------------------------
// Allocation counting (as in `msghdr_pool.rs`).

struct Counting;

thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
}

// SAFETY: every method forwards to `System` with the caller's arguments unchanged, so the
// `GlobalAlloc` contract holds as it does for `System`; the counter is a thread-local `Cell`
// (`try_with`: no panic during thread teardown) and never allocates.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
        // SAFETY: forwarded unchanged; the caller upholds `alloc`'s contract.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
        // SAFETY: forwarded unchanged; the caller upholds `alloc_zeroed`'s contract.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
        // SAFETY: forwarded unchanged; `ptr` came from this allocator, i.e. from `System`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarded unchanged; `ptr` came from this allocator, i.e. from `System`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn allocs() -> u64 {
    ALLOCS.with(|c| c.get())
}

fn idle() -> usize {
    monoio::__vectored::idle_msghdrs()
}

// ---------------------------------------------------------------------------------------------
// Helpers.

/// Run `f` in a new runtime (with the timer) on a new thread, whose msghdr pool starts empty.
fn on_fresh_thread<F, Fut>(f: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = ()>,
{
    std::thread::spawn(move || {
        assert_eq!(idle(), 0, "a new thread starts with an empty pool");
        let mut rt = RuntimeBuilder::<IoUringDriver>::new()
            .enable_timer()
            .build()
            .unwrap();
        rt.block_on(f());
    })
    .join()
    .unwrap();
}

/// Run the driver a few times so that pending CQEs are processed.
async fn settle() {
    for _ in 0..8 {
        monoio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn payload(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8 ^ seed).collect()
}

/// Bind a monoio socket, or `None` (with a note) if the family is unavailable (no IPv6).
fn bind(addr: &str) -> Option<UdpSocket> {
    match UdpSocket::bind(addr) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!("skipping {addr}: {e}");
            None
        }
    }
}

/// Several buffers that count their drops (all at once: one drop of the whole value).
struct TrackedVecs {
    _bufs: Vec<Vec<u8>>,
    iov: Vec<libc::iovec>,
    drops: Rc<Cell<usize>>,
}

impl TrackedVecs {
    fn new(bufs: Vec<Vec<u8>>, drops: Rc<Cell<usize>>) -> Self {
        let iov = bufs
            .iter()
            .map(|b| libc::iovec {
                iov_base: b.as_ptr() as *mut _,
                iov_len: b.len(),
            })
            .collect();
        Self {
            _bufs: bufs,
            iov,
            drops,
        }
    }
}

// SAFETY: `iov` points into the heap allocations of `_bufs`, which `self` owns and never
// changes, so the iovecs stay valid and at the same address while the runtime owns the value
// (moving `self` moves only the `Vec` headers, not their heap data).
unsafe impl IoVecBuf for TrackedVecs {
    fn read_iovec_ptr(&self) -> *const libc::iovec {
        self.iov.as_ptr()
    }

    fn read_iovec_len(&self) -> usize {
        self.iov.len()
    }
}

impl Drop for TrackedVecs {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

fn set_int_opt(fd: libc::c_int, level: libc::c_int, name: libc::c_int, val: libc::c_int) {
    // SAFETY: `val` is a live `c_int` and the length passed is its size; `fd` is an open
    // socket owned by the caller.
    let r = unsafe {
        libc::setsockopt(
            fd,
            level,
            name,
            (&raw const val).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    assert_eq!(r, 0, "setsockopt: {}", io::Error::last_os_error());
}

/// A blocking std receiver that reports the TOS (`IP_RECVTOS`) or traffic class
/// (`IPV6_RECVTCLASS`) of each datagram.
fn tos_receiver(addr: &str) -> Option<std::net::UdpSocket> {
    let sock = match std::net::UdpSocket::bind(addr) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("skipping {addr}: {e}");
            return None;
        }
    };
    sock.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let fd = sock.as_raw_fd();
    if sock.local_addr().unwrap().is_ipv4() {
        set_int_opt(fd, libc::IPPROTO_IP, libc::IP_RECVTOS, 1);
    } else {
        set_int_opt(fd, libc::IPPROTO_IPV6, libc::IPV6_RECVTCLASS, 1);
    }
    Some(sock)
}

/// One datagram from a [`tos_receiver`]: its bytes and the TOS / traffic class it carried.
fn recv_tos(sock: &std::net::UdpSocket) -> (Vec<u8>, Option<u8>) {
    let mut buf = vec![0u8; 2048];
    let mut ctrl = [0u64; 16];
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    // SAFETY: all zero is a valid `msghdr` (no name, iovecs or control).
    let mut hdr: libc::msghdr = unsafe { std::mem::zeroed() };
    hdr.msg_iov = &raw mut iov;
    hdr.msg_iovlen = 1;
    hdr.msg_control = ctrl.as_mut_ptr().cast();
    hdr.msg_controllen = size_of_val(&ctrl) as _;
    // SAFETY: `hdr` points at `iov` (into `buf`, `buf.len()` bytes) and at `ctrl`
    // (`msg_controllen` bytes), all live and writable for the duration of the call.
    let n = unsafe { libc::recvmsg(sock.as_raw_fd(), &raw mut hdr, 0) };
    assert!(n >= 0, "recvmsg: {}", io::Error::last_os_error());
    buf.truncate(n as usize);

    let mut tos = None;
    // SAFETY: `hdr` is the `msghdr` the kernel just filled: `msg_controllen` is the length of
    // the cmsgs it wrote into `ctrl`, so `CMSG_FIRSTHDR`/`CMSG_NXTHDR` return headers inside
    // `ctrl` (or null) and each one's data lies inside `ctrl`. The data is read unaligned.
    unsafe {
        let mut c = libc::CMSG_FIRSTHDR(&raw const hdr);
        while !c.is_null() {
            let data = libc::CMSG_DATA(c);
            match ((*c).cmsg_level, (*c).cmsg_type) {
                // IPv4 delivers the TOS as one byte.
                (libc::IPPROTO_IP, libc::IP_TOS) => tos = Some(*data),
                (libc::IPPROTO_IPV6, libc::IPV6_TCLASS) => {
                    tos = Some(data.cast::<libc::c_int>().read_unaligned() as u8)
                }
                _ => {}
            }
            c = libc::CMSG_NXTHDR(&raw const hdr, c);
        }
    }
    (buf, tos)
}

fn ecn_cmsg(ecn: u8) -> UdpCmsg {
    UdpCmsg {
        ecn,
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------------------------
// I7: static properties.

#[test]
fn udp_cmsg_is_send_sync_copy_default() {
    fn assert_traits<T: Send + Sync + Copy + Default + 'static>() {}
    assert_traits::<UdpCmsg>();
    let d = UdpCmsg::default();
    assert_eq!(
        d,
        UdpCmsg {
            segment_size: None,
            src_ip: None,
            ecn: 0
        }
    );
    // The `send_msg_zc` future is not checked for `Send`: like every other `UdpSocket`
    // future (`send_to` included) it holds the thread's driver handle (`Rc`) and is `!Send`.
}

// ---------------------------------------------------------------------------------------------
// I1: buffers and the msghdr node live until the notification CQE.

/// After the future resolves, the notification CQE has been seen (`zc_notifs == zc_sends`),
/// the buffers come back undropped and the node is back in the pool.
/// The ordering check needs the `metrics` feature (`scripts/check.sh` enables it).
#[test]
fn resolves_after_the_notification() {
    on_fresh_thread(|| async {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b_addr = b.local_addr().unwrap();

        for i in 0..20u8 {
            #[cfg(feature = "metrics")]
            monoio::reset_driver_stats();
            let drops = Rc::new(Cell::new(0));
            let bufs = TrackedVecs::new(vec![vec![i; 100], vec![!i; 50]], drops.clone());
            let (r, bufs) = a.send_msg_zc(bufs, Some(b_addr), UdpCmsg::default()).await;
            assert_eq!(r.unwrap(), 150);
            #[cfg(feature = "metrics")]
            {
                let s = monoio::driver_stats();
                assert_eq!(s.zc_sends, 1, "{s:?}");
                assert_eq!(s.zc_notifs, s.zc_sends, "resolved before the notification");
                assert_eq!(
                    s.ops_by_opcode[monoio::uring::opcode::SendMsgZc::CODE as usize],
                    1
                );
            }
            assert_eq!(idle(), 1, "the node went back with the notification");
            assert_eq!(drops.get(), 0, "the buffers come back to the caller");
            drop(bufs);
            assert_eq!(drops.get(), 1);

            let (r, got) = b.recv_from(vec![0u8; 256]).await;
            let (n, from) = r.unwrap();
            assert_eq!(n, 150);
            assert_eq!(from, a.local_addr().unwrap());
            assert_eq!(&got[..100], &[i; 100][..]);
            assert_eq!(&got[100..150], &[!i; 50][..]);
        }
    });
}

/// A future dropped after its first poll (the SQE is queued, nothing completed) keeps the
/// buffers and the node until the kernel is done, then drops the buffers exactly once and
/// returns the node. A future dropped before its first poll never started an op: an `async fn`
/// has not run yet, so the buffers go at once.
///
/// Over loopback the kernel posts the notification together with the result, so this cannot
/// drop a future between the result CQE (`F_MORE`) and the notification; that window is
/// covered by the driver's lifecycle unit tests
/// (`multi_cqe_drop_before_notification_from_completed_more`, `driver/uring/lifecycle.rs`).
#[test]
fn dropped_in_flight_keeps_buffers_until_the_notification() {
    on_fresh_thread(|| async {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b_addr = b.local_addr().unwrap();
        // Warm up so the pool holds one node.
        a.send_msg_zc(
            VecBuf::from(vec![vec![0u8; 8]]),
            Some(b_addr),
            UdpCmsg::default(),
        )
        .await
        .0
        .unwrap();
        let base = idle();
        assert_eq!(base, 1);

        for round in 0..5 {
            #[cfg(feature = "metrics")]
            monoio::reset_driver_stats();
            let drops = Rc::new(Cell::new(0));
            let bufs = TrackedVecs::new(
                vec![payload(1000, round), payload(200, !round)],
                drops.clone(),
            );
            let cmsg = UdpCmsg {
                segment_size: Some(500),
                ecn: 2,
                ..Default::default()
            };
            let mut fut = Box::pin(a.send_msg_zc(bufs, Some(b_addr), cmsg));
            std::future::poll_fn(|cx| {
                assert!(fut.as_mut().poll(cx).is_pending(), "nothing completed yet");
                Poll::Ready(())
            })
            .await;
            assert_eq!(idle(), base - 1, "the op holds the node");
            drop(fut);
            assert_eq!(
                drops.get(),
                0,
                "dropped while the kernel may read the buffers"
            );
            assert_eq!(idle(), base - 1, "the node stays with the dropped op");
            settle().await;
            assert_eq!(
                drops.get(),
                1,
                "dropped exactly once after the notification"
            );
            assert_eq!(idle(), base, "the node is back");
            #[cfg(feature = "metrics")]
            {
                let s = monoio::driver_stats();
                assert_eq!(s.zc_sends, 1, "{s:?}");
                assert_eq!(s.zc_notifs, 1, "{s:?}");
            }
        }

        // Dropped before the first poll: no op, the buffers go at once.
        let drops = Rc::new(Cell::new(0));
        let fut = a.send_msg_zc(
            TrackedVecs::new(vec![vec![1; 10]], drops.clone()),
            Some(b_addr),
            UdpCmsg::default(),
        );
        drop(fut);
        assert_eq!(drops.get(), 1);
        assert_eq!(idle(), base);
    });
}

// ---------------------------------------------------------------------------------------------
// I2: GSO.

/// One send of 10 × 1200 + 500 bytes in three uneven buffers with `segment_size` 1200 arrives
/// as 11 datagrams (10 of 1200 bytes, one of 500) whose concatenation is the input.
async fn gso_splits(local: &str) {
    let Some(a) = bind(local) else { return };
    let b = UdpSocket::bind(local).unwrap();
    let a_addr = a.local_addr().unwrap();
    let b_addr = b.local_addr().unwrap();

    let parts = vec![payload(5000, 1), payload(4100, 2), payload(3400, 3)];
    let total: usize = parts.iter().map(Vec::len).sum();
    assert_eq!(total, 10 * 1200 + 500);
    let expected = parts.concat();

    let cmsg = UdpCmsg {
        segment_size: Some(1200),
        ..Default::default()
    };
    let (r, back) = a
        .send_msg_zc(VecBuf::from(parts.clone()), Some(b_addr), cmsg)
        .await;
    assert_eq!(r.unwrap(), total, "{local}: the whole payload in one send");
    assert_eq!(
        Vec::<Vec<u8>>::from(back),
        parts,
        "the buffers come back intact"
    );

    let mut got = Vec::new();
    let mut lens = Vec::new();
    for _ in 0..11 {
        let (r, buf) = b.recv_from(Vec::with_capacity(2048)).await;
        let (n, from) = r.unwrap();
        assert_eq!(from, a_addr);
        lens.push(n);
        got.extend_from_slice(&buf[..n]);
    }
    let mut want = vec![1200; 10];
    want.push(500);
    assert_eq!(lens, want, "{local}: datagram sizes");
    assert_eq!(got, expected, "{local}: the bytes in order");
}

#[monoio::test(timer_enabled = true)]
async fn gso_splits_v4() {
    gso_splits("127.0.0.1:0").await;
}

#[monoio::test(timer_enabled = true)]
async fn gso_splits_v6() {
    gso_splits("[::1]:0").await;
}

// ---------------------------------------------------------------------------------------------
// I3: destination.

/// `dst: Some` on an unconnected socket and `dst: None` on a connected one.
async fn destinations(local: &str) {
    let Some(a) = bind(local) else { return };
    let b = UdpSocket::bind(local).unwrap();
    let a_addr = a.local_addr().unwrap();
    let b_addr = b.local_addr().unwrap();

    let (r, _) = a
        .send_msg_zc(
            VecBuf::from(vec![b"to ".to_vec(), b"addr".to_vec()]),
            Some(b_addr),
            UdpCmsg::default(),
        )
        .await;
    assert_eq!(r.unwrap(), 7);
    let (r, buf) = b.recv_from(vec![0u8; 64]).await;
    let (n, from) = r.unwrap();
    assert_eq!((&buf[..n], from), (&b"to addr"[..], a_addr));

    // Unconnected and no destination: the kernel refuses, the buffers come back.
    let (r, back) = a
        .send_msg_zc(
            VecBuf::from(vec![b"lost".to_vec()]),
            None,
            UdpCmsg::default(),
        )
        .await;
    let e = r.unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::EDESTADDRREQ), "{e}");
    assert_eq!(Vec::<Vec<u8>>::from(back), vec![b"lost".to_vec()]);

    a.connect(b_addr).await.unwrap();
    let (r, _) = a
        .send_msg_zc(
            VecBuf::from(vec![b"conn".to_vec(), b"ected".to_vec()]),
            None,
            UdpCmsg::default(),
        )
        .await;
    assert_eq!(r.unwrap(), 9);
    let (r, buf) = b.recv_from(vec![0u8; 64]).await;
    let (n, from) = r.unwrap();
    assert_eq!((&buf[..n], from), (&b"connected"[..], a_addr));
}

#[monoio::test(timer_enabled = true)]
async fn destinations_v4() {
    destinations("127.0.0.1:0").await;
}

#[monoio::test(timer_enabled = true)]
async fn destinations_v6() {
    destinations("[::1]:0").await;
}

// ---------------------------------------------------------------------------------------------
// I4: the cmsgs reach the kernel.

/// The receiver sees `src_ip` as the source of a socket bound to the wildcard address.
async fn source_address(wildcard: &str, receiver: &str, src: IpAddr) {
    let Some(a) = bind(wildcard) else { return };
    let b = UdpSocket::bind(receiver).unwrap();
    let a_port = a.local_addr().unwrap().port();
    let cmsg = UdpCmsg {
        src_ip: Some(src),
        ..Default::default()
    };
    let (r, _) = a
        .send_msg_zc(
            VecBuf::from(vec![b"pktinfo".to_vec()]),
            Some(b.local_addr().unwrap()),
            cmsg,
        )
        .await;
    assert_eq!(r.unwrap(), 7);
    let (r, buf) = b.recv_from(vec![0u8; 64]).await;
    let (n, from) = r.unwrap();
    assert_eq!(&buf[..n], b"pktinfo");
    assert_eq!(
        from,
        SocketAddr::new(src, a_port),
        "the source is the pktinfo address"
    );
}

#[monoio::test(timer_enabled = true)]
async fn source_address_v4() {
    source_address("0.0.0.0:0", "127.0.0.1:0", Ipv4Addr::LOCALHOST.into()).await;
    // Another loopback address: the kernel would pick 127.0.0.1 on its own, so seeing
    // 127.0.0.2 proves the cmsg was applied.
    source_address(
        "0.0.0.0:0",
        "127.0.0.1:0",
        Ipv4Addr::new(127, 0, 0, 2).into(),
    )
    .await;
}

#[monoio::test(timer_enabled = true)]
async fn source_address_v6() {
    source_address("[::]:0", "[::1]:0", Ipv6Addr::LOCALHOST.into()).await;
}

/// A source address that is not local is refused by the kernel (so the cmsg was read), and
/// the buffers come back.
#[monoio::test(timer_enabled = true)]
async fn foreign_source_address_fails() {
    let a = UdpSocket::bind("0.0.0.0:0").unwrap();
    let b = UdpSocket::bind("127.0.0.1:0").unwrap();
    let cmsg = UdpCmsg {
        src_ip: Some(Ipv4Addr::new(192, 0, 2, 1).into()),
        ..Default::default()
    };
    let (r, back) = a
        .send_msg_zc(
            VecBuf::from(vec![b"spoof".to_vec()]),
            Some(b.local_addr().unwrap()),
            cmsg,
        )
        .await;
    assert!(r.is_err(), "a non-local source must be refused: {r:?}");
    assert_eq!(Vec::<Vec<u8>>::from(back), vec![b"spoof".to_vec()]);
}

/// ECN (`IP_TOS` / `IPV6_TCLASS`) on an unconnected socket with a destination: the receiver
/// reads the low two bits back. `ecn` 0 sends no cmsg (the socket's TOS, 0, applies), and only
/// the low two bits of `ecn` are used.
async fn ecn_to_destination(local: &str) {
    let Some(rx) = tos_receiver(local) else {
        return;
    };
    let rx_addr = rx.local_addr().unwrap();
    let a = UdpSocket::bind(local).unwrap();
    for (ecn, want) in [(2u8, 2u8), (0, 0), (1, 1), (0b1110, 2)] {
        let (r, _) = a
            .send_msg_zc(
                VecBuf::from(vec![vec![ecn; 32]]),
                Some(rx_addr),
                ecn_cmsg(ecn),
            )
            .await;
        assert_eq!(r.unwrap(), 32);
        let (data, tos) = recv_tos(&rx);
        assert_eq!(data, vec![ecn; 32]);
        let tos = tos.expect("the receiver asked for the TOS / traffic class");
        assert_eq!(tos & 0b11, want, "{local}: ecn {ecn}");
    }
}

#[monoio::test(timer_enabled = true)]
async fn ecn_v4() {
    ecn_to_destination("127.0.0.1:0").await;
}

#[monoio::test(timer_enabled = true)]
async fn ecn_v6() {
    ecn_to_destination("[::1]:0").await;
}

/// ECN on a connected socket without a destination or source (the family comes from
/// `getpeername`), together with GSO.
async fn ecn_connected(local: &str) {
    let Some(rx) = tos_receiver(local) else {
        return;
    };
    let a = UdpSocket::bind(local).unwrap();
    a.connect(rx.local_addr().unwrap()).await.unwrap();
    let cmsg = UdpCmsg {
        segment_size: Some(100),
        ecn: 2,
        ..Default::default()
    };
    let (r, _) = a
        .send_msg_zc(
            VecBuf::from(vec![payload(150, 7), payload(100, 8)]),
            None,
            cmsg,
        )
        .await;
    assert_eq!(r.unwrap(), 250);
    let mut got = Vec::new();
    for want_len in [100, 100, 50] {
        let (data, tos) = recv_tos(&rx);
        assert_eq!(data.len(), want_len);
        assert_eq!(
            tos.map(|t| t & 0b11),
            Some(2),
            "{local}: every segment carries ECT(0)"
        );
        got.extend(data);
    }
    assert_eq!(got, [payload(150, 7), payload(100, 8)].concat());
}

#[monoio::test(timer_enabled = true)]
async fn ecn_connected_v4() {
    ecn_connected("127.0.0.1:0").await;
}

#[monoio::test(timer_enabled = true)]
async fn ecn_connected_v6() {
    ecn_connected("[::1]:0").await;
}

/// A dual-stack IPv6 socket sending to an IPv4-mapped address goes out as IPv4, so the ECN
/// bits must travel as `IP_TOS`: the IPv4 receiver reads them back.
#[monoio::test(timer_enabled = true)]
async fn ecn_v4_mapped() {
    let Some(rx) = tos_receiver("127.0.0.1:0") else {
        return;
    };
    let Some(a) = bind("[::]:0") else { return };
    let port = rx.local_addr().unwrap().port();
    let dst = SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), port);
    let (r, _) = a
        .send_msg_zc(
            VecBuf::from(vec![b"mapped".to_vec()]),
            Some(dst),
            ecn_cmsg(2),
        )
        .await;
    if let Err(e) = &r {
        // An IPv6-only host (`bindv6only`) cannot reach a mapped address. Any other error
        // is a failure.
        let skip = [libc::ENETUNREACH, libc::EAFNOSUPPORT, libc::EADDRNOTAVAIL];
        if e.raw_os_error().is_some_and(|c| skip.contains(&c)) {
            eprintln!("skipping the v4-mapped case: {e}");
            return;
        }
        panic!("v4-mapped send failed: {e}");
    }
    assert_eq!(r.unwrap(), 6);
    let (data, tos) = recv_tos(&rx);
    assert_eq!(data, b"mapped");
    assert_eq!(tos.map(|t| t & 0b11), Some(2));
}

// ---------------------------------------------------------------------------------------------
// I5: errors give the buffers back.

/// More segments than the kernel takes in one GSO send (64, or 128 on newer kernels; 500
/// here) fail with `EINVAL`, and the buffers come back intact.
#[monoio::test(timer_enabled = true)]
async fn too_many_segments_is_einval() {
    let a = UdpSocket::bind("127.0.0.1:0").unwrap();
    let b = UdpSocket::bind("127.0.0.1:0").unwrap();
    let parts = vec![payload(3000, 4), payload(2000, 5)];
    let cmsg = UdpCmsg {
        segment_size: Some(10),
        ..Default::default()
    };
    let (r, back) = a
        .send_msg_zc(
            VecBuf::from(parts.clone()),
            Some(b.local_addr().unwrap()),
            cmsg,
        )
        .await;
    let e = r.unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::EINVAL), "{e}");
    assert_eq!(Vec::<Vec<u8>>::from(back), parts);

    // The socket still works afterwards.
    let (r, _) = a
        .send_msg_zc(
            VecBuf::from(vec![b"ok".to_vec()]),
            Some(b.local_addr().unwrap()),
            UdpCmsg::default(),
        )
        .await;
    assert_eq!(r.unwrap(), 2);
    let (r, buf) = b.recv(vec![0u8; 8]).await;
    assert_eq!(&buf[..r.unwrap()], b"ok");
}

// ---------------------------------------------------------------------------------------------
// I6: no allocation in steady state.

/// `N` sends with GSO, a source address and ECN: one node serves them all (the idle count
/// stays at its baseline) and nothing is allocated. The receiver is a nonblocking std socket
/// drained with `recv` into a stack buffer (allocates nothing either).
#[test]
fn steady_state_allocates_nothing() {
    const N: usize = 1000;
    on_fresh_thread(|| async {
        let a = UdpSocket::bind("0.0.0.0:0").unwrap();
        let rx = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        rx.set_nonblocking(true).unwrap();
        let rx_addr = rx.local_addr().unwrap();
        let cmsg = UdpCmsg {
            segment_size: Some(1200),
            src_ip: Some(Ipv4Addr::LOCALHOST.into()),
            ecn: 2,
        };
        let mut received = 0usize;
        let drain = |received: &mut usize| {
            let mut buf = [0u8; 2048];
            loop {
                match rx.recv(&mut buf) {
                    Ok(_) => *received += 1,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("{e}"),
                }
            }
        };

        // Warm up: the node, the op slab.
        let mut bufs = VecBuf::from(vec![payload(1200, 1), payload(1200, 2), payload(600, 3)]);
        let (r, b) = a.send_msg_zc(bufs, Some(rx_addr), cmsg).await;
        assert_eq!(r.unwrap(), 3000);
        bufs = b;
        drain(&mut received);
        let base = idle();
        assert_eq!(base, 1, "one send at a time needs one node");
        #[cfg(feature = "metrics")]
        monoio::reset_driver_stats();

        let before = allocs();
        for i in 0..N {
            let (r, b) = a.send_msg_zc(bufs, Some(rx_addr), cmsg).await;
            assert_eq!(r.unwrap(), 3000);
            bufs = b;
            assert_eq!(idle(), base, "the node went back after send {i}");
            drain(&mut received);
        }
        let made = allocs() - before;
        assert_eq!(made, 0, "no allocation per send_msg_zc");
        #[cfg(feature = "metrics")]
        {
            let s = monoio::driver_stats();
            assert_eq!(s.zc_sends, N as u64, "{s:?}");
            assert_eq!(s.zc_notifs, N as u64, "{s:?}");
        }

        settle().await;
        drain(&mut received);
        assert_eq!(received, 3 * (N + 1), "three datagrams per send");
    });
}

// ---------------------------------------------------------------------------------------------
// I4: usage report (`IORING_SEND_ZC_REPORT_USAGE`) and the eager send.

/// Every zero-copy send asks for the usage report, and the driver counts the notifications and
/// those whose data the kernel copied. Over loopback the kernel always copies, so each send
/// shows up in both counters (the counters are process-wide and other tests run in parallel:
/// at least, not exactly). Before the driver cleared the report bit, a copied notification
/// (result `1 << 31`) read as a negative errno and overflowed in debug builds.
#[test]
fn usage_report_counts_copied_sends_on_loopback() {
    const N: u64 = 8;
    on_fresh_thread(|| async {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let rx = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        rx.set_nonblocking(true).unwrap();
        let rx_addr = rx.local_addr().unwrap();
        let cmsg = UdpCmsg {
            segment_size: Some(1200),
            ..Default::default()
        };
        let before = monoio::zero_copy_usage();
        let mut bufs = VecBuf::from(vec![payload(16 * 1200, 7)]);
        let mut got = 0;
        let mut buf = [0u8; 2048];
        for _ in 0..N {
            let (r, b) = a.send_msg_zc(bufs, Some(rx_addr), cmsg).await;
            assert_eq!(
                r.unwrap(),
                16 * 1200,
                "the usage report does not change the result"
            );
            bufs = b;
            // Drain each batch: all 128 datagrams at once overflow the default receive buffer.
            while let Ok(n) = rx.recv(&mut buf) {
                assert_eq!(n, 1200);
                got += 1;
            }
        }
        let after = monoio::zero_copy_usage();
        assert!(
            after.notifications - before.notifications >= N,
            "one notification per send: {before:?} -> {after:?}"
        );
        assert!(
            after.copied - before.copied >= N,
            "loopback copies every send: {before:?} -> {after:?}"
        );
        assert!(after.copied <= after.notifications, "{after:?}");
        assert_eq!(got, 16 * N, "16 datagrams per send");
    });
}

/// `send_msg_zc_eager` submits before it returns: a datagram sent right after it with a direct
/// `sendto(2)` on the same socket, before the future is polled, arrives after the GSO batch.
/// (With the SQE only pushed, the ring would submit it at the next park, after the `sendto`.)
#[test]
fn eager_send_leaves_before_a_later_direct_send() {
    on_fresh_thread(|| async {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let rx = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        rx.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let rx_addr = rx.local_addr().unwrap();
        let cmsg = UdpCmsg {
            segment_size: Some(1000),
            ..Default::default()
        };
        for round in 0..20u8 {
            let bufs = VecBuf::from(vec![payload(3000, round)]);
            let Ok(fut) = a.send_msg_zc_eager(bufs, Some(rx_addr), cmsg) else {
                panic!("not submitted");
            };
            let small = [0xEEu8; 10];
            let sa = socket2::SockAddr::from(rx_addr);
            // SAFETY: `small` and `sa` are live for the call; the fd is `a`'s open socket.
            let n = unsafe {
                libc::sendto(
                    a.as_raw_fd(),
                    small.as_ptr().cast(),
                    small.len(),
                    0,
                    sa.as_ptr().cast(),
                    sa.len(),
                )
            };
            assert_eq!(n, 10, "{}", io::Error::last_os_error());
            let mut lens = Vec::new();
            let mut buf = [0u8; 2048];
            for _ in 0..4 {
                lens.push(rx.recv(&mut buf).unwrap());
            }
            assert_eq!(
                lens,
                [1000, 1000, 1000, 10],
                "round {round}: the batch first"
            );
            let (r, back) = fut.await;
            assert_eq!(r.unwrap(), 3000);
            assert_eq!(Vec::<Vec<u8>>::from(back), vec![payload(3000, round)]);
        }
    });
}

/// The eager future borrows nothing: the socket may be dropped before it is awaited. The op
/// holds the fd, so the send completes and the buffers come back after the notification.
#[test]
fn eager_send_outlives_its_socket() {
    on_fresh_thread(|| async {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b_addr = b.local_addr().unwrap();
        let drops = Rc::new(Cell::new(0));
        let bufs = TrackedVecs::new(vec![payload(20_000, 3)], drops.clone());
        let cmsg = UdpCmsg {
            segment_size: Some(1250),
            ..Default::default()
        };
        let Ok(fut) = a.send_msg_zc_eager(bufs, Some(b_addr), cmsg) else {
            panic!("not submitted");
        };
        drop(a);
        let (r, bufs) = fut.await;
        assert_eq!(r.unwrap(), 20_000);
        assert_eq!(drops.get(), 0, "the buffers come back to the caller");
        drop(bufs);
        assert_eq!(drops.get(), 1);
        let (r, got) = b.recv_from(vec![0u8; 2048]).await;
        assert_eq!(r.unwrap().0, 1250);
        assert_eq!(&got[..1250], &payload(20_000, 3)[..1250]);
    });
}

/// Outside of a runtime nothing is submitted: the buffers come straight back with the error.
#[test]
fn eager_send_outside_a_runtime_hands_the_buffers_back() {
    let a = UdpSocket::from_std(std::net::UdpSocket::bind("127.0.0.1:0").unwrap()).unwrap();
    let drops = Rc::new(Cell::new(0));
    let bufs = TrackedVecs::new(vec![payload(100, 1)], drops.clone());
    let Err((e, bufs)) =
        a.send_msg_zc_eager(bufs, Some(a.local_addr().unwrap()), UdpCmsg::default())
    else {
        panic!("submitted outside of a runtime");
    };
    assert_eq!(e.kind(), io::ErrorKind::Other, "{e}");
    assert_eq!(drops.get(), 0);
    drop(bufs);
    assert_eq!(drops.get(), 1);
}
