//! `RuntimeBuilder::kernel_defaults`: the ring setup `build()` picks from the running kernel.

use monoio::{uring, IoUringDriver, RuntimeBuilder};

type Builder = RuntimeBuilder<IoUringDriver>;

/// (single issuer + defer taskrun, ring fd registered) of a built runtime.
fn setup(b: Builder) -> (bool, bool) {
    let rt = b.build().unwrap();
    // SAFETY: only reads the ring parameters.
    let single = unsafe {
        rt.driver()
            .with_ring(|r| r.params().is_setup_single_issuer())
    };
    (single, rt.driver().is_ring_fd_registered())
}

#[test]
fn defaults_follow_the_kernel() {
    let k = uring::kernel_support();
    println!("{k}");
    // `new()`: defer_taskrun where the kernel has it, ring fd registered (5.18+).
    let (defer, reg) = setup(Builder::new());
    assert_eq!(defer, k.defer_taskrun);
    if k.msg_ring {
        assert!(reg, "ring fd registration is 5.18+, like MSG_RING");
    }
    // Opted out: a plain ring, as before.
    assert_eq!(setup(Builder::new().kernel_defaults(false)), (false, false));
    // A ring flag set by hand keeps its flags; the fd is still registered.
    let (defer, reg) = setup(Builder::new().coop_taskrun());
    assert!(!defer);
    assert_eq!(reg, k.msg_ring);
    // The timer runtime gets the same.
    let rt = Builder::new().enable_timer().build().unwrap();
    // SAFETY: only reads the ring parameters.
    let single = unsafe {
        rt.driver()
            .inner()
            .with_ring(|r| r.params().is_setup_single_issuer())
    };
    assert_eq!(single, k.defer_taskrun);
}

/// A default (defer_taskrun on new kernels) runtime does ordinary IO and timers.
#[monoio::test(timer_enabled = true)]
async fn default_runtime_works() {
    use monoio::io::{AsyncReadRentExt, AsyncWriteRentExt};
    let l = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let srv = monoio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let (r, buf) = s.read_exact(vec![0u8; 5]).await;
        r.unwrap();
        s.write_all(buf).await.0.unwrap();
    });
    let mut c = monoio::net::TcpStream::connect(addr).await.unwrap();
    c.write_all(b"hello".to_vec()).await.0.unwrap();
    monoio::time::sleep(std::time::Duration::from_millis(5)).await;
    let (r, buf) = c.read_exact(vec![0u8; 5]).await;
    r.unwrap();
    assert_eq!(&buf, b"hello");
    srv.await.unwrap();
}

/// The default CQ: twice the SQ, at least 8192; `cq_size` and `uring_builder` keep theirs.
#[test]
fn default_cq_size() {
    let cq = |what: &str, b: Builder| {
        let rt = b
            .build()
            .unwrap_or_else(|e| panic!("{what}: build failed: {e}"));
        // SAFETY: only reads the ring parameters.
        unsafe { rt.driver().with_ring(|r| r.params().cq_entries()) }
    };
    assert_eq!(cq("default", Builder::new()), 8192);
    assert_eq!(cq("8192 entries", Builder::new().with_entries(8192)), 16384);
    assert_eq!(
        cq("cq_size 512", Builder::new().with_entries(256).cq_size(512)),
        512
    );
    assert_eq!(cq("plain", Builder::new().kernel_defaults(false)), 8192);
    // A builder of its own: the kernel's default, twice the SQ.
    assert_eq!(
        cq(
            "uring_builder",
            Builder::new().uring_builder(monoio::io_uring::IoUring::builder())
        ),
        2048
    );
}
