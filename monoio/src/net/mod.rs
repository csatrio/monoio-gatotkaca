//! Network related
//! Currently, TCP/UnixStream/UnixDatagram are implemented.

mod flags;
mod listener_config;
pub mod reuseport;
#[cfg(feature = "splice")]
pub mod splice_send;
#[cfg(feature = "ktls")]
pub use tcp::ktls;
pub mod tcp;
pub mod udp;
pub mod unix;

pub use flags::{AcceptFlags, MsgFlags};
pub use listener_config::ListenerOpts;
#[deprecated(since = "0.2.0", note = "use ListenerOpts")]
pub use listener_config::ListenerOpts as ListenerConfig;
pub use reuseport::{attach_reuseport_cbpf_cpu, bind_per_core};
pub use tcp::{
    zc_worthwhile, PairResult, SendThenRecv, SendThenRecvFixed, TcpConnectOpts, TcpListener,
    TcpStream, MAX_ZC_LEN, ZC_MIN_LEN,
};
pub use unix::{Pipe, UnixDatagram, UnixListener, UnixStream};

pub(crate) fn new_socket(
    domain: libc::c_int,
    socket_type: libc::c_int,
) -> std::io::Result<libc::c_int> {
    crate::syscall!(socket@RAW(domain, socket_type | libc::SOCK_CLOEXEC, 0))
}
