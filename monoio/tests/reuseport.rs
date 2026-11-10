//! SO_REUSEPORT helpers: per-core TCP listeners, UDP, CPU steering.

use std::{
    net::UdpSocket as StdUdp,
    sync::{Arc, Barrier},
    time::Duration,
};

use monoio::{
    net::udp::UdpSocket,
    net::{attach_reuseport_cbpf_cpu, bind_per_core, ListenerOpts, TcpListener},
    uring::libc,
};

fn set_affinity(cpu: usize) {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        assert_eq!(
            libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set),
            0
        );
    }
}

fn allowed_cpus() -> Vec<usize> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        assert_eq!(
            libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set),
            0
        );
        (0..libc::CPU_SETSIZE as usize)
            .filter(|c| libc::CPU_ISSET(*c, &set))
            .collect()
    }
}

/// Run `n` rings, each binding its own listener on one port; count accepts per ring.
fn spread(n: usize, conns: usize) -> Vec<usize> {
    let first = bind_per_core("127.0.0.1:0", ListenerOpts::new()).unwrap();
    let addr = first.local_addr().unwrap();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ready = Arc::new(Barrier::new(n + 1));
    let handles: Vec<_> = (0..n)
        .map(|_| {
            let (stop, ready) = (stop.clone(), ready.clone());
            std::thread::spawn(move || {
                let l = bind_per_core(addr, ListenerOpts::new()).unwrap();
                let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                    .enable_timer()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    ready.wait();
                    let mut got = 0usize;
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        if monoio::time::timeout(Duration::from_millis(50), l.accept())
                            .await
                            .is_ok_and(|r| r.is_ok())
                        {
                            got += 1;
                        }
                    }
                    got
                })
            })
        })
        .collect();
    ready.wait();
    // The workers have all joined the port; the placeholder that held it leaves.
    drop(first);
    for _ in 0..conns {
        // Distinct source ports hash to different members.
        let _ = std::net::TcpStream::connect(addr).unwrap();
    }
    std::thread::sleep(Duration::from_millis(200));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    handles.into_iter().map(|h| h.join().unwrap()).collect()
}

#[test]
fn tcp_accepts_spread_over_all_listeners() {
    let counts = spread(4, 200);
    assert_eq!(counts.iter().sum::<usize>(), 200, "{counts:?}");
    assert!(
        counts.iter().all(|c| *c > 0),
        "every listener accepts: {counts:?}"
    );
}

#[test]
fn plain_bind_into_reuseport_group_fails() {
    let first = bind_per_core("127.0.0.1:0", ListenerOpts::new()).unwrap();
    let addr = first.local_addr().unwrap();
    match TcpListener::bind_with_config(addr, &ListenerOpts::new().reuse_port(false)) {
        Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::AddrInUse),
        Ok(_) => panic!("plain bind into a reuseport group must fail"),
    }
    // bind_per_core forces the option even if the caller turned it off.
    bind_per_core(addr, ListenerOpts::new().reuse_port(false)).unwrap();
}

#[test]
fn cbpf_cpu_steers_by_cpu() {
    let cpus = allowed_cpus();
    if cpus.len() < 2 {
        eprintln!("skip: needs 2 CPUs");
        return;
    }
    // Members in bind order 0, 1: a connection made from CPU cpus[i] must land on member i
    // only when cpu id == index, so use CPU ids 0 and 1 if available.
    if !(cpus.contains(&0) && cpus.contains(&1)) {
        eprintln!("skip: needs CPUs 0 and 1");
        return;
    }
    let a = bind_per_core("127.0.0.1:0", ListenerOpts::new()).unwrap();
    let addr = a.local_addr().unwrap();
    let b = bind_per_core(addr, ListenerOpts::new()).unwrap();
    attach_reuseport_cbpf_cpu(&a).unwrap();
    for (cpu, want) in [(0usize, 0usize), (1, 1), (1, 1), (0, 0)] {
        let t = std::thread::spawn(move || {
            set_affinity(cpu);
            std::net::TcpStream::connect(addr).unwrap()
        });
        let _c = t.join().unwrap();
        let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
            .enable_timer()
            .build()
            .unwrap();
        let got = rt.block_on(async {
            let to = Duration::from_millis(300);
            if monoio::time::timeout(to, a.accept()).await.is_ok() {
                0
            } else {
                monoio::time::timeout(to, b.accept())
                    .await
                    .unwrap()
                    .unwrap();
                1
            }
        });
        assert_eq!(got, want, "client on cpu {cpu}");
    }
}

#[test]
fn udp_reuseport_group() {
    let a = UdpSocket::bind_reuseport("127.0.0.1:0").unwrap();
    let addr = a.local_addr().unwrap();
    let _b = UdpSocket::bind_reuseport(addr).unwrap();
    // A plain bind into the group fails.
    assert!(UdpSocket::bind(addr).is_err());
    attach_reuseport_cbpf_cpu(&a).unwrap();
    let c = StdUdp::bind("127.0.0.1:0").unwrap();
    c.send_to(b"x", addr).unwrap();
}
