#![allow(unreachable_pub)]
//! TCP related.

#[cfg(feature = "bytes")]
mod bytes_zc;
mod cancel;
mod deadline;
mod eager;
mod fixed;
#[cfg(feature = "ktls")]
pub mod ktls;
mod listener;
mod multishot;
mod pair;
mod sockctl;
mod split;
mod stream;
mod tfo;
mod vectored;
mod zero_copy;

pub use crate::driver::op::{
    recv_multi::RecvBundleStream,
    send_recv::{PairResult, SendThenRecv, SendThenRecvFixed},
    send_zc::{SendZcFuture, ZcPending, MAX_ZC_LEN},
};
#[cfg(feature = "bytes")]
pub use bytes_zc::WriteBytesZc;
pub use listener::TcpListener;

pub(crate) use listener::bind_std;
pub use multishot::{AcceptStream, DirectAcceptStream, MultiRecvReader, RecvStream};
pub use split::{TcpOwnedReadHalf, TcpOwnedWriteHalf};
pub use stream::{TcpConnectOpts, TcpStream};
pub use zero_copy::{zc_worthwhile, ZC_MIN_LEN};
