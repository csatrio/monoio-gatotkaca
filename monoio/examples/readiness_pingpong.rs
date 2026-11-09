//! Cost of the readiness path under tokio-trait IO (`poll_read_ready` + `try_recv_uninit` +
//! `try_send`): `--conns N` connections of a blocking client on other threads do closed-loop
//! ping-pong of `--size` bytes against a one-thread runtime that serves every connection in
//! readiness mode. Prints round trips/s and the server thread's CPU time per round trip.
//!
//! `cargo run --release -p adaptif-gatotkaca-monoio --example readiness_pingpong -- --conns 8
//! --rounds 200000 --size 64 --cpu 2 --client-cpu 4`

use std::{
    future::poll_fn,
    io::{Read, Write},
    mem::MaybeUninit,
    net::TcpStream as StdStream,
    time::Instant,
};

use monoio::net::{TcpListener, TcpStream};

fn arg(name: &str, default: usize) -> usize {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .map(|v| v.parse().expect("number"))
        .unwrap_or(default)
}

fn pin(cpu: usize) {
    if cpu == usize::MAX {
        return;
    }
    // SAFETY: a zeroed cpu_set_t is valid; CPU_SET writes inside it.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set);
    }
}

fn thread_cpu_ns() -> u128 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid out pointer.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    ts.tv_sec as u128 * 1_000_000_000 + ts.tv_nsec as u128
}

/// Echo `size`-byte frames in readiness mode until EOF.
async fn serve(s: TcpStream, size: usize) {
    let mut buf = vec![MaybeUninit::<u8>::uninit(); size];
    let mut have = 0;
    loop {
        let ready = poll_fn(|cx| s.poll_read_ready(cx)).await.unwrap();
        match s.try_recv_uninit(&mut buf[have..]) {
            Ok(0) => return,
            Ok(n) => {
                have += n;
                if have < size {
                    continue;
                }
                have = 0;
                // SAFETY: all `size` bytes were written by `recv`.
                let data: &[u8] = unsafe { std::slice::from_raw_parts(buf.as_ptr().cast(), size) };
                let mut sent = 0;
                while sent < size {
                    match s.try_send(&data[sent..]) {
                        Ok(n) => sent += n,
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            let w = poll_fn(|cx| s.poll_write_ready(cx)).await.unwrap();
                            s.clear_readiness(w);
                        }
                        Err(e) => panic!("{e}"),
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => s.clear_readiness(ready),
            Err(e) => panic!("{e}"),
        }
    }
}

fn main() {
    let conns = arg("--conns", 8);
    let rounds = arg("--rounds", 200_000);
    let size = arg("--size", 64);
    let cpu = arg("--cpu", usize::MAX);
    let client_cpu = arg("--client-cpu", usize::MAX);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let per_conn = rounds / conns;

    let server = std::thread::spawn(move || {
        pin(cpu);
        let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
            .build()
            .unwrap();
        rt.block_on(async move {
            #[cfg(feature = "metrics")]
            monoio::reset_driver_stats();
            let listener = TcpListener::from_std(listener).unwrap();
            let mut tasks = Vec::new();
            for _ in 0..conns {
                let (s, _) = listener.accept().await.unwrap();
                s.set_nodelay(true).unwrap();
                tasks.push(monoio::spawn(serve(s, size)));
            }
            let cpu0 = thread_cpu_ns();
            for t in tasks {
                let _ = t.await;
            }
            let ns = thread_cpu_ns() - cpu0;
            #[cfg(feature = "metrics")]
            {
                let s = monoio::driver_stats();
                let op = monoio::io_uring::opcode::PollAdd::CODE as usize;
                println!(
                    "POLL_ADD SQEs: {} for {conns} connections, {} round trips",
                    s.ops_by_opcode[op],
                    per_conn * conns
                );
            }
            ns
        })
    });

    let clients: Vec<_> = (0..conns)
        .map(|_| {
            let c = StdStream::connect(addr).unwrap();
            c.set_nodelay(true).unwrap();
            c
        })
        .collect();
    let start = Instant::now();
    let workers: Vec<_> = clients
        .into_iter()
        .map(|mut c| {
            std::thread::spawn(move || {
                pin(client_cpu);
                let out = vec![7u8; size];
                let mut back = vec![0u8; size];
                for _ in 0..per_conn {
                    c.write_all(&out).unwrap();
                    c.read_exact(&mut back).unwrap();
                }
            })
        })
        .collect();
    for w in workers {
        w.join().unwrap();
    }
    let secs = start.elapsed().as_secs_f64();
    let server_ns = server.join().unwrap();
    let total = per_conn * conns;
    println!(
        "conns={conns} size={size} round_trips={total} rtt/s={:.0} server_cpu_ns/rtt={:.0}",
        total as f64 / secs,
        server_ns as f64 / total as f64
    );
}
