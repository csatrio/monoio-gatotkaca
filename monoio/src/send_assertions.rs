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
};

/// Without `sync` the IO types are `!Send`: this trait has two impls for `T: Send`, so naming
/// `<T as NotSend<_>>::OK` is ambiguous (a compile error) exactly when `T` is `Send`.
#[cfg(not(feature = "sync"))]
const _: () = {
    trait NotSend<A> {
        const OK: () = ();
    }
    impl<T: ?Sized> NotSend<()> for T {}
    struct IsSend;
    impl<T: ?Sized + Send> NotSend<IsSend> for T {}

    let () = <crate::net::TcpStream as NotSend<_>>::OK;
    let () = <crate::fs::File as NotSend<_>>::OK;
    let () = <crate::time::Sleep as NotSend<_>>::OK;
};
