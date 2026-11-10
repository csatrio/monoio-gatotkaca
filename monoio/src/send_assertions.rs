//! Compile-time checks of which public types may cross threads.
//!
//! With the `sync` feature the IO and timer types are `Send + Sync`, as tokio's are: a socket,
//! file or timer may move to another runtime thread and be used there (see `driver::ring` for
//! what stays on the ring that armed it). Without `sync` nothing can reach another thread's
//! ring, and the IO types stay `!Send`.
//!
//! Stay `!Send` in every build: op futures and ring-local resources (`Op`-holding futures,
//! `BufRing`, `SelectedBuf`, `FixedBuf`, `RecvStream`, the rent-IO split halves, the
//! `Canceller`): they hold the ring's `Rc` driver and are used only where they were made.

#![allow(dead_code)]

const fn send_sync<T: Send + Sync>() {}
const fn send<T: Send>() {}

// kTLS stream: the socket plus rustls' `KernelConnection` (whose state is `Send + Sync`).
#[cfg(all(feature = "sync", feature = "ktls"))]
const _: () = {
    send_sync::<crate::net::ktls::KtlsStream>();
    send_sync::<crate::net::ktls::KtlsError>();
    send_sync::<crate::net::ktls::HandshakeInfo>();
};

#[cfg(feature = "sync")]
const _: () = {
    use crate::{fs, net, task, time};

    // Sockets and files.
    send_sync::<net::TcpStream>();
    send_sync::<net::TcpListener>();
    send_sync::<net::udp::UdpSocket>();
    send_sync::<net::UnixStream>();
    send_sync::<net::UnixListener>();
    send_sync::<net::UnixDatagram>();
    send_sync::<net::unix::UnixSeqpacket>();
    send_sync::<net::unix::UnixSeqpacketListener>();
    send_sync::<net::unix::Pipe>();
    send_sync::<fs::File>();
    send_sync::<fs::ReadDir>();
    send_sync::<fs::DirEntry>();
    // Multishot accept streams: one owner polls them (`&mut`), so `Send` only.
    send::<net::tcp::AcceptStream>();
    send::<net::tcp::DirectAcceptStream>();
    send::<net::unix::UnixAcceptStream>();

    // Timers.
    send_sync::<time::Sleep>();
    send_sync::<time::Interval>();
    send_sync::<time::Deadline>();
    send_sync::<time::Timeout<std::future::Ready<()>>>();

    // Tasks.
    send_sync::<task::JoinHandle<()>>();
    send_sync::<task::AbortHandle>();
    send_sync::<task::JoinError>();
    send_sync::<task::JoinSet<()>>();
    send_sync::<task::Id>();

    // The shared state behind them (crate-internal): one file used from several threads.
    send_sync::<crate::driver::shared_fd::SharedFd>();
    send_sync::<crate::driver::readiness::ScheduledIo>();

    // `AsyncFd<T>` follows `T`.
    send_sync::<crate::io::AsyncFd<std::os::fd::OwnedFd>>();
    send_sync::<crate::io::AsyncFdReadyGuard<'static, std::os::fd::OwnedFd>>();
    send::<crate::io::AsyncFdReadyMutGuard<'static, std::os::fd::OwnedFd>>();
    let () = <crate::io::AsyncFd<LocalFd> as NotSend<_>>::OK;
    let () = <crate::io::AsyncFd<UnsyncFd> as NotSync<_>>::OK;

    // The tokio-shaped runtime (`multi_thread::compat`); `EnterGuard` stays on its thread (it
    // restores that thread's context), as tokio's.
    send_sync::<crate::multi_thread::compat::Runtime>();
    send_sync::<crate::multi_thread::compat::Handle>();
    send_sync::<crate::multi_thread::compat::Builder>();
    send_sync::<crate::multi_thread::compat::TryCurrentError>();
    send::<crate::multi_thread::compat::Placed>();
    let () = <crate::multi_thread::compat::EnterGuard<'static> as NotSend<_>>::OK;
};

/// `<T as NotSend<_>>::OK` is ambiguous (a compile error) exactly when `T` is `Send`: the
/// trait has a second impl for `T: Send`. `NotSync` likewise.
trait NotSend<A> {
    const OK: () = ();
}
impl<T: ?Sized> NotSend<()> for T {}
struct IsSend;
impl<T: ?Sized + Send> NotSend<IsSend> for T {}

#[cfg(feature = "sync")]
trait NotSync<A> {
    const OK: () = ();
}
#[cfg(feature = "sync")]
impl<T: ?Sized> NotSync<()> for T {}
#[cfg(feature = "sync")]
struct IsSync;
#[cfg(feature = "sync")]
impl<T: ?Sized + Sync> NotSync<IsSync> for T {}

/// An fd owner that is `!Send` (and `!Sync`).
#[cfg(feature = "sync")]
struct LocalFd(std::marker::PhantomData<*const ()>);
#[cfg(feature = "sync")]
impl std::os::fd::AsRawFd for LocalFd {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        -1
    }
}

/// An fd owner that is `Send` but `!Sync`.
#[cfg(feature = "sync")]
struct UnsyncFd(std::marker::PhantomData<std::cell::Cell<()>>);
#[cfg(feature = "sync")]
impl std::os::fd::AsRawFd for UnsyncFd {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        -1
    }
}

/// Without `sync` the IO types are `!Send` (see [`NotSend`]).
#[cfg(not(feature = "sync"))]
const _: () = {
    let () = <crate::net::TcpStream as NotSend<_>>::OK;
    let () = <crate::io::AsyncFd<std::os::fd::OwnedFd> as NotSend<_>>::OK;
    let () = <crate::fs::File as NotSend<_>>::OK;
    let () = <crate::time::Sleep as NotSend<_>>::OK;
};
