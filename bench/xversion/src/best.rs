//! The fork's recommended request/response server (fork only; same protocol as `server.rs`):
//! the recommended ring (`defer_taskrun`, `drain_taskrun(2)`, `skip_empty_enter`,
//! `register_ring_fd`), batch accept (`accept_batch_into`), and `reqresp --path eager`'s loop:
//! the reply through `send_eager`, the next receive queued in the same poll
//! (`recv_poll_first_op`), one receive buffer per connection that keeps its capacity.
use std::{io, time::Duration};

use monoio::{
    buf::{IoBufMut, SliceMut},
    io::futures::RecvFuture,
    net::{AcceptFlags, MsgFlags, TcpListener, TcpStream},
    IoUringDriver, RuntimeBuilder,
};

const REPLY: [u8; 70] = [0u8; 70];
const MAX_FRAME: usize = 64 * 1024;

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
                .defer_taskrun()
                .drain_taskrun(2)
                .skip_empty_enter()
                .register_ring_fd()
                .build()
                .unwrap();
            rt.block_on(serve(port));
        });
    }
    std::thread::sleep(Duration::from_secs(secs));
    std::process::exit(0);
}

async fn serve(port: u16) {
    let l = TcpListener::bind(format!("127.0.0.1:{port}")).unwrap();
    let mut batch = Vec::new();
    loop {
        if l.accept_batch_into(&mut batch, 256, AcceptFlags::EMPTY).await.is_err() {
            continue;
        }
        for (s, _) in batch.drain(..) {
            let _ = s.set_nodelay(true);
            monoio::spawn(async move {
                let _ = conn(s).await;
            });
        }
    }
}

fn frame_len(buf: &[u8]) -> Option<usize> {
    let h = buf.first_chunk::<4>()?;
    let total = u32::from_le_bytes(*h) as usize;
    (buf.len() >= total).then_some(total)
}

fn consume(buf: &mut Vec<u8>, n: usize) {
    if buf.len() == n {
        buf.clear();
    } else {
        buf.copy_within(n.., 0);
        buf.truncate(buf.len() - n);
    }
}

async fn conn(s: TcpStream) -> io::Result<()> {
    let mut buf: Vec<u8> = Vec::with_capacity(MAX_FRAME + 4096);
    let mut recv: Option<RecvFuture<SliceMut<Vec<u8>>>> = None;
    loop {
        let total = loop {
            if recv.is_none() {
                if let Some(t) = frame_len(&buf) {
                    break t;
                }
                let len = buf.len();
                recv = Some(s.recv_op(std::mem::take(&mut buf).slice_mut(len..)));
            }
            let (res, b) = recv.as_mut().unwrap().await;
            recv = None;
            buf = b.into_inner();
            if res? == 0 {
                return Ok(());
            }
        };
        consume(&mut buf, total);
        let send = s.send_eager(&REPLY[..]);
        if frame_len(&buf).is_none() {
            let len = buf.len();
            recv = Some(s.recv_poll_first_op(
                std::mem::take(&mut buf).slice_mut(len..),
                MsgFlags::EMPTY,
            ));
        }
        let (res, _) = send.await;
        let mut sent = res?;
        while sent < REPLY.len() {
            let (res, _) = s.send_eager(&REPLY[sent..]).await;
            match res? {
                0 => return Err(io::ErrorKind::WriteZero.into()),
                n => sent += n,
            }
        }
    }
}
