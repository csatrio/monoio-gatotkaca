//! `ListenerOpts::incoming_cpu` (`SO_INCOMING_CPU`) on TCP listeners.

use std::{os::unix::io::AsRawFd, time::Duration};

use monoio::{
    net::{ListenerOpts, TcpListener},
    uring::libc,
};

fn incoming_cpu(fd: i32) -> i32 {
    let mut val: libc::c_int = -1;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    let ret = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_INCOMING_CPU,
            &mut val as *mut libc::c_int as *mut libc::c_void,
            &mut len,
        )
    };
    assert_eq!(ret, 0, "getsockopt: {}", std::io::Error::last_os_error());
    val
}

#[monoio::test]
async fn incoming_cpu_reads_back() {
    let l =
        TcpListener::bind_with_config("127.0.0.1:0", &ListenerOpts::new().incoming_cpu(Some(0)))
            .unwrap();
    assert_eq!(incoming_cpu(l.as_raw_fd()), 0);

    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    if cpus >= 2 {
        let l = TcpListener::bind_with_config(
            "127.0.0.1:0",
            &ListenerOpts::new().incoming_cpu(Some(1)),
        )
        .unwrap();
        assert_eq!(incoming_cpu(l.as_raw_fd()), 1);
    }
}

#[monoio::test]
async fn incoming_cpu_unset_by_default() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    // The kernel's default is -1 (no CPU).
    assert_eq!(incoming_cpu(l.as_raw_fd()), -1);
}

#[monoio::test(timer_enabled = true)]
async fn reuseport_group_with_incoming_cpu() {
    const CLIENTS: usize = 32;
    let opts0 = ListenerOpts::new().reuse_port(true).incoming_cpu(Some(0));
    let a = TcpListener::bind_with_config("127.0.0.1:0", &opts0).unwrap();
    let addr = a.local_addr().unwrap();
    let opts1 = ListenerOpts::new().reuse_port(true).incoming_cpu(Some(1));
    let b = TcpListener::bind_with_config(addr, &opts1).unwrap();
    assert_eq!(b.local_addr().unwrap(), addr);

    // Clients connect from a plain thread and keep their sockets until the accepts are done.
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let clients = std::thread::spawn(move || {
        let conns: Vec<_> = (0..CLIENTS)
            .map(|_| std::net::TcpStream::connect(addr).unwrap())
            .collect();
        let _ = done_rx.recv_timeout(Duration::from_secs(10));
        drop(conns);
    });

    // Accept on both listeners until all clients are in.
    let count = std::rc::Rc::new(std::cell::Cell::new(0usize));
    let accept_loop = |l: TcpListener, count: std::rc::Rc<std::cell::Cell<usize>>| async move {
        loop {
            let _ = l.accept().await.unwrap();
            count.set(count.get() + 1);
        }
    };
    let ha = monoio::spawn(accept_loop(a, count.clone()));
    let hb = monoio::spawn(accept_loop(b, count.clone()));

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while count.get() < CLIENTS {
        assert!(
            std::time::Instant::now() < deadline,
            "accepted {} of {CLIENTS}",
            count.get()
        );
        monoio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(count.get(), CLIENTS);
    let _ = done_tx.send(());
    clients.join().unwrap();
    drop((ha, hb));
}
