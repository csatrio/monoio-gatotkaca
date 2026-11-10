//! `SO_REUSEPORT` helpers for one listening socket per core.
//!
//! Every core (ring) binds the same address with [`bind_per_core`]; the kernel then spreads
//! incoming connections over the group (by a hash of the 4-tuple, or by CPU with
//! [`ListenerOpts::incoming_cpu`] / [`attach_reuseport_cbpf_cpu`]). UDP: see
//! [`UdpSocket::bind_reuseport`](super::udp::UdpSocket::bind_reuseport).

use std::{io, net::ToSocketAddrs, os::unix::io::AsRawFd};

use super::{ListenerOpts, TcpListener};

/// Bind a TCP listener that joins the `SO_REUSEPORT` group of `addr`. Call it once on each core
/// with the same address.
///
/// `SO_REUSEPORT` is forced on whatever `opts.reuse_port` says. `opts.incoming_cpu` (optional)
/// sets `SO_INCOMING_CPU`. All members of a group must be created by the same user and every one
/// must have the option set: binding the address with a plain socket (`reuse_port(false)`) while
/// the group exists fails with `AddrInUse`. With port 0 each call gets a different port: bind
/// the first, then pass its [`local_addr`](TcpListener::local_addr) to the others.
pub fn bind_per_core<A: ToSocketAddrs>(addr: A, opts: ListenerOpts) -> io::Result<TcpListener> {
    let opts = opts.reuse_port(true);
    TcpListener::bind_with_config(addr, &opts)
}

// Classic BPF: `A = cpu id; return A`.
const BPF_LD_W_ABS: u16 = 0x20; // BPF_LD | BPF_W | BPF_ABS
const BPF_RET_A: u16 = 0x16; // BPF_RET | BPF_A
const SKF_AD_OFF: i32 = -0x1000;
const SKF_AD_CPU: i32 = 36;

/// Attach a classic-BPF program (`SO_ATTACH_REUSEPORT_CBPF`) to the reuseport group of `socket`
/// (a listener or UDP socket) that selects the member by the CPU that processed the packet:
/// the member at index `cpu` in bind order. One attach on any member applies to the whole group.
///
/// Bind the members in CPU order (member `i` serves CPU `i`). A CPU number beyond the group
/// size falls back to the kernel's hash. Over loopback packets are processed on the sender's
/// CPU. Linux 4.5+.
pub fn attach_reuseport_cbpf_cpu<S: AsRawFd>(socket: &S) -> io::Result<()> {
    let mut prog = [
        libc::sock_filter {
            code: BPF_LD_W_ABS,
            jt: 0,
            jf: 0,
            k: (SKF_AD_OFF + SKF_AD_CPU) as u32,
        },
        libc::sock_filter {
            code: BPF_RET_A,
            jt: 0,
            jf: 0,
            k: 0,
        },
    ];
    let fprog = libc::sock_fprog {
        len: prog.len() as u16,
        filter: prog.as_mut_ptr(),
    };
    // SAFETY: `fprog` points at `prog` (alive for the call); the kernel copies it.
    let r = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_ATTACH_REUSEPORT_CBPF,
            &fprog as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::sock_fprog>() as libc::socklen_t,
        )
    };
    if r < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
