//! Portable request/response server (compiles against upstream monoio 0.2.4 and the fork).
//! One ring per `--cpus` entry, each pinned, each with a SO_REUSEPORT listener on `--port`.
//! Per connection: read a frame (4-byte LE total length + payload), reply 70 bytes.
//! Runs for `--for` seconds, then prints the process CPU time and exits.
use std::time::Duration;

use monoio::{
    buf::{IoBufMut, SliceMut},
    io::{AsyncReadRentExt, AsyncWriteRentExt},
    net::{TcpListener, TcpStream},
    IoUringDriver, RuntimeBuilder,
};

fn arg(name: &str, default: &str) -> String {
    let mut it = std::env::args();
    while let Some(a) = it.next() {
        if a == name {
            return it.next().unwrap();
        }
    }
    default.to_string()
}

fn main() {
    let cpus: Vec<usize> = arg("--cpus", "2").split(',').map(|c| c.parse().unwrap()).collect();
    let port: u16 = arg("--port", "7000").parse().unwrap();
    let secs: u64 = arg("--for", "10").parse().unwrap();
    let entries: u32 = arg("--entries", "4096").parse().unwrap();
    for cpu in cpus {
        std::thread::spawn(move || {
            let _ = monoio::utils::bind_to_cpu_set([cpu]);
            let mut rt = RuntimeBuilder::<IoUringDriver>::new()
                .with_entries(entries)
                .build()
                .unwrap();
            rt.block_on(serve(port));
        });
    }
    std::thread::sleep(Duration::from_secs(secs));
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    let t = |tv: libc::timeval| tv.tv_sec as f64 + tv.tv_usec as f64 / 1e6;
    println!("SERVER cpu_s={:.2}", t(ru.ru_utime) + t(ru.ru_stime));
    std::process::exit(0);
}

async fn serve(port: u16) {
    let l = TcpListener::bind(format!("127.0.0.1:{port}")).unwrap();
    loop {
        if let Ok((s, _)) = l.accept().await {
            monoio::spawn(conn(s));
        }
    }
}

async fn conn(mut s: TcpStream) {
    let _ = s.set_nodelay(true);
    let mut hdr = vec![0u8; 4];
    let mut body: Vec<u8> = Vec::with_capacity(128 * 1024);
    let mut reply = vec![0u8; 70];
    loop {
        let (r, h) = s.read_exact(hdr).await;
        hdr = h;
        if r.is_err() {
            return;
        }
        let len = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize - 4;
        if body.capacity() < len {
            body.reserve(len);
        }
        let slice: SliceMut<Vec<u8>> = body.slice_mut(0..len);
        let (r, b) = s.read_exact(slice).await;
        body = b.into_inner();
        if r.is_err() {
            return;
        }
        let (r, rep) = s.write_all(reply).await;
        reply = rep;
        if r.is_err() {
            return;
        }
    }
}
