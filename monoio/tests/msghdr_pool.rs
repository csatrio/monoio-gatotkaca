//! The datagram `recvmsg`/`sendmsg` ops (`UdpSocket` and `UnixDatagram` `send_to`/
//! `recv_from`) and `send_vectored_zc` take their `msghdr` (with its iovec and address) from
//! the per-thread pool: the addresses come out right, a node is never lost (the idle count
//! returns to its baseline, also for a receive dropped in flight), and the steady state
//! allocates nothing. A counting allocator (per thread) checks the allocations; every test
//! runs on a fresh thread so the pool starts empty.

#[cfg(feature = "async-cancel")]
use std::time::Duration;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    net::SocketAddr,
};

use monoio::{
    buf::VecBuf,
    io::AsyncReadRentExt,
    net::{udp::UdpSocket, unix::UnixDatagram, TcpListener, TcpStream},
    IoUringDriver, RuntimeBuilder,
};

struct Counting;

thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
        System.alloc_zeroed(layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
        System.realloc(ptr, layout, new_size)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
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

const N: usize = 1000;

/// Run `f` in a new runtime (with the timer) on a new thread, whose pool starts empty.
fn on_fresh_thread<F, Fut>(f: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()>,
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

#[cfg(feature = "async-cancel")]
/// Run the driver a few times so that pending CQEs are processed.
async fn settle() {
    for _ in 0..8 {
        monoio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// `N` round trips `a` → `b` with `send_to`/`recv_from`: the sender's address and the payload
/// come out right, one node serves every op (the idle count stays at its baseline), and
/// nothing is allocated.
async fn udp_round_trips(local: &str) {
    let a = match UdpSocket::bind(local) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("skipping {local}: {e}");
            return;
        }
    };
    let b = UdpSocket::bind(local).unwrap();
    let a_addr: SocketAddr = a.local_addr().unwrap();
    let b_addr: SocketAddr = b.local_addr().unwrap();

    let mut out = vec![0u8; 32];
    let mut inb = Vec::with_capacity(64);
    let round = |i: usize, out: Vec<u8>, inb: Vec<u8>| {
        let (a, b) = (&a, &b);
        async move {
            let mut out = out;
            out[0] = i as u8;
            let (r, out) = a.send_to(out, b_addr).await;
            assert_eq!(r.unwrap(), 32);
            let (r, mut inb) = b.recv_from(inb).await;
            let (n, from) = r.unwrap();
            assert_eq!(n, 32);
            assert_eq!(from, a_addr, "the sender's address");
            assert_eq!(inb[0], i as u8);
            inb.clear();
            (out, inb)
        }
    };

    // Warm up: the first op allocates the node (and the op slab grows).
    (out, inb) = round(0, out, inb).await;
    let base = idle();
    assert_eq!(base, 1, "one op at a time needs one node");

    let before = allocs();
    for i in 1..=N {
        (out, inb) = round(i, out, inb).await;
        assert_eq!(idle(), base, "the node went back after round {i}");
    }
    assert_eq!(
        allocs() - before,
        0,
        "{local}: no allocation per send_to/recv_from"
    );

    // Both directions, with the receive posted first: two nodes in flight, both come back.
    let (r1, r2) = monoio::join!(a.recv_from(vec![0u8; 8]), b.send_to(vec![1u8; 8], a_addr));
    assert_eq!(r1.0.unwrap(), (8, b_addr));
    assert_eq!(r2.0.unwrap(), 8);
    assert_eq!(idle(), 2);
}

#[test]
fn udp_v4_round_trips_reuse_one_node() {
    on_fresh_thread(|| udp_round_trips("127.0.0.1:0"));
}

#[test]
fn udp_v6_round_trips_reuse_one_node() {
    on_fresh_thread(|| udp_round_trips("[::1]:0"));
}

/// Unix datagrams: named and unnamed senders come out right, and the pool behaves as for UDP.
#[test]
fn unix_datagram_round_trips_reuse_one_node() {
    on_fresh_thread(|| async {
        let dir = tempfile::Builder::new()
            .prefix("monoio-msghdr-pool")
            .tempdir()
            .unwrap();
        let path_a = dir.path().join("a.sock");
        let path_b = dir.path().join("b.sock");
        let a = UnixDatagram::bind(&path_a).unwrap();
        let b = UnixDatagram::bind(&path_b).unwrap();

        let mut out = vec![0u8; 16];
        let mut inb = Vec::with_capacity(64);
        let mut base = None;
        let mut before = 0;
        for i in 0..=N {
            if i == 1 {
                // After the warm-up round.
                base = Some(idle());
                assert_eq!(base, Some(1));
                before = allocs();
            }
            out[0] = i as u8;
            let (r, o) = a.send_to(out, &path_b).await;
            assert_eq!(r.unwrap(), 16);
            out = o;
            let (r, mut i_buf) = b.recv_from(inb).await;
            let (n, from) = r.unwrap();
            assert_eq!(n, 16);
            assert_eq!(from.as_pathname(), Some(path_a.as_path()));
            assert_eq!(i_buf[0], i as u8);
            i_buf.clear();
            inb = i_buf;
            if let Some(base) = base {
                assert_eq!(idle(), base, "the node went back after round {i}");
            }
        }
        // `send_to` takes the path as `AsRef<Path>` and builds its address on each call; the
        // ops themselves allocate nothing, so at most that remains.
        let made = allocs() - before;
        assert!(
            made <= N as u64,
            "{made} allocations for {N} unix round trips"
        );

        // An unnamed sender: the kernel writes no address.
        let c = UnixDatagram::unbound().unwrap();
        c.send_to(b"x".to_vec(), &path_b).await.0.unwrap();
        let (r, _) = b.recv_from(vec![0u8; 8]).await;
        let (n, from) = r.unwrap();
        assert_eq!(n, 1);
        assert!(from.is_unnamed());
        // An unnamed receive right after a named one: the stale address in the node is not
        // reported.
        a.send_to(b"y".to_vec(), &path_b).await.0.unwrap();
        let (r, _) = b.recv_from(vec![0u8; 8]).await;
        assert_eq!(r.unwrap().1.as_pathname(), Some(path_a.as_path()));
        c.send_to(b"z".to_vec(), &path_b).await.0.unwrap();
        let (r, _) = b.recv_from(vec![0u8; 8]).await;
        assert!(r.unwrap().1.is_unnamed());
        assert_eq!(idle(), base.unwrap());
    });
}

/// A `recv_from` dropped while in flight keeps its node until the cancel's CQE (the kernel
/// may write the address into it until then), then the node goes back.
#[cfg(feature = "async-cancel")]
#[test]
fn dropped_recv_from_returns_its_node_after_the_cqe() {
    on_fresh_thread(|| async {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").unwrap();
        // Warm up so the baseline holds one node.
        a.send_to(vec![0u8; 4], b.local_addr().unwrap())
            .await
            .0
            .unwrap();
        b.recv_from(vec![0u8; 4]).await.0.unwrap();
        let base = idle();
        assert_eq!(base, 1);

        for _ in 0..10 {
            monoio::select! {
                _ = b.recv_from(vec![0u8; 64]) => panic!("nothing was sent"),
                _ = monoio::time::sleep(Duration::from_millis(2)) => {}
            }
            // Dropped, but the kernel still owns the op: its node is not back yet.
            assert_eq!(
                idle(),
                base - 1,
                "the node must outlive the dropped op until its CQE"
            );
            settle().await;
            assert_eq!(idle(), base, "the node is back after the cancel's CQE");
        }

        // A dropped unix receive, the same.
        let (u1, _u2) = UnixDatagram::pair().unwrap();
        monoio::select! {
            _ = u1.recv_from(vec![0u8; 64]) => panic!("nothing was sent"),
            _ = monoio::time::sleep(Duration::from_millis(2)) => {}
        }
        assert_eq!(idle(), base - 1);
        settle().await;
        assert_eq!(idle(), base);
    });
}

/// `send_vectored_zc` (`SENDMSG_ZC`) holds its node until the notification CQE and gives it
/// back.
#[test]
fn send_vectored_zc_returns_its_node() {
    on_fresh_thread(|| async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, accepted) = monoio::join!(TcpStream::connect(addr), listener.accept());
        let client = client.unwrap();
        let mut server = accepted.unwrap().0;

        let mut base = None;
        for i in 0..200usize {
            let parts = vec![vec![i as u8; 100], vec![!(i as u8); 200]];
            let (r, _) = client.send_vectored_zc(VecBuf::from(parts)).await;
            assert_eq!(r.unwrap(), 300);
            let (r, got) = server.read_exact(vec![0u8; 300]).await;
            r.unwrap();
            assert_eq!(got[0], i as u8);
            assert_eq!(got[100], !(i as u8));
            match base {
                None => base = Some(idle()),
                Some(base) => assert_eq!(idle(), base, "the node went back after send {i}"),
            }
        }
        assert_eq!(base, Some(1));
    });
}
