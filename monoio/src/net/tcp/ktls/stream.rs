//! [`KtlsStream`]: plaintext reads and writes on a socket whose TLS record layer runs in the
//! kernel.
//!
//! Data path: `recvmsg` straight into the caller's buffer (the kernel decrypts there) and
//! `send`/`sendmsg` straight from the caller's slices (the kernel encrypts from them). Nothing is
//! copied in userspace except the few bytes of control records. (The handshake stops reading at
//! the client Finished, so application data never passes through userspace; the prefix below
//! stays empty unless rustls ever hands back plaintext during the handshake.)
//!
//! Control records (`TLS_GET_RECORD_TYPE` cmsg) on the plain read path:
//! - alert close_notify → end of stream (reads return 0 from then on);
//! - user_canceled, and in TLS 1.2 any warning alert → ignored; every other alert →
//!   `ConnectionAborted` (sticky: later reads fail the same way);
//! - handshake messages: TLS 1.3 KeyUpdate → error until KTLS-KEYS adds the rekey; TLS 1.2
//!   renegotiation (HelloRequest/ClientHello) → we send a fatal `unexpected_message` alert and
//!   fail; anything else → `InvalidData`;
//! - change_cipher_spec or an unknown type → `InvalidData`.
//!
//! [`poll_recv_record`](KtlsStream::poll_recv_record) returns every record with its type,
//! uninterpreted.

use std::{
    fmt, io,
    mem::MaybeUninit,
    os::fd::{AsRawFd, RawFd},
    task::{Context, Poll},
};

use rustls::{kernel::KernelConnection, server::ServerConnectionData};

use super::{handshake::HandshakeInfo, sys, KtlsCipher, KtlsVersion, RecordType};
use crate::{io::Interest, net::TcpStream};

/// Alert levels and descriptions used here.
const ALERT_WARNING: u8 = 1;
const ALERT_FATAL: u8 = 2;
const ALERT_CLOSE_NOTIFY: u8 = 0;
const ALERT_UNEXPECTED_MESSAGE: u8 = 10;
const ALERT_USER_CANCELED: u8 = 90;
/// Handshake message types seen after the handshake.
const HS_HELLO_REQUEST: u8 = 0;
const HS_CLIENT_HELLO: u8 = 1;
const HS_KEY_UPDATE: u8 = 24;
/// Largest control record we buffer (one TLS record).
const MAX_CONTROL: usize = 16 * 1024 + 256;

/// A TLS server connection whose record layer runs in the kernel (kTLS), made by
/// [`TcpStream::into_ktls`].
///
/// Reads and writes plaintext with direct non-blocking syscalls after the socket's readiness
/// (`poll_read`, `poll_write`, `poll_write_vectored`, `poll_shutdown`); the `tokio` shim gives it
/// `AsyncRead`/`AsyncWrite`. Must be polled inside a runtime.
pub struct KtlsStream {
    io: TcpStream,
    /// Plaintext decrypted during the handshake, served before the socket.
    prefix: Vec<u8>,
    prefix_pos: usize,
    /// Bytes of a control record read so far (records can arrive in pieces when the caller's
    /// buffer is small).
    control: Vec<u8>,
    control_type: Option<RecordType>,
    /// Kept for the key lifecycle (KeyUpdate, KTLS-KEYS).
    #[allow(dead_code)]
    kconn: KernelConnection<ServerConnectionData>,
    info: HandshakeInfo,
    /// close_notify received: reads return 0.
    read_closed: bool,
    /// A control record failed the read side (fatal alert, refused message): later reads fail
    /// the same way instead of reading on.
    read_error: Option<(io::ErrorKind, String)>,
    /// close_notify sent: writes fail with `BrokenPipe`.
    write_closed: bool,
    /// `SHUT_WR` done.
    shutdown_done: bool,
}

impl fmt::Debug for KtlsStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KtlsStream")
            .field("fd", &self.io.as_raw_fd())
            .field("version", &self.info.version)
            .field("cipher", &self.info.cipher)
            .field("prefix_left", &(self.prefix.len() - self.prefix_pos))
            .field("read_closed", &self.read_closed)
            .field("write_closed", &self.write_closed)
            .finish()
    }
}

/// What a control record means for the plain read path.
enum Control {
    /// Keep reading.
    Continue,
    /// close_notify: end of stream.
    Eof,
}

impl KtlsStream {
    pub(super) fn new(
        io: TcpStream,
        prefix: Vec<u8>,
        kconn: KernelConnection<ServerConnectionData>,
        info: HandshakeInfo,
        peer_closed: bool,
    ) -> Self {
        Self {
            io,
            prefix,
            prefix_pos: 0,
            control: Vec::new(),
            control_type: None,
            kconn,
            info,
            read_closed: peer_closed,
            read_error: None,
            write_closed: false,
            shutdown_done: false,
        }
    }

    /// What the handshake negotiated (version, cipher, ALPN, SNI, client certificates).
    pub fn handshake_info(&self) -> &HandshakeInfo {
        &self.info
    }

    /// The TLS version.
    pub fn version(&self) -> KtlsVersion {
        self.info.version
    }

    /// The AEAD cipher the kernel runs.
    pub fn cipher(&self) -> KtlsCipher {
        self.info.cipher
    }

    /// The underlying socket. Reading or writing it directly corrupts the TLS stream.
    pub fn get_ref(&self) -> &TcpStream {
        &self.io
    }

    /// Plaintext from the handshake not yet returned by a read.
    pub fn prefix_len(&self) -> usize {
        self.prefix.len() - self.prefix_pos
    }

    /// The kernel's view of the session in direction `dir`: `(version, cipher_type)` as in
    /// `linux/tls.h` (e.g. `(0x0304, 51)` = TLS 1.3 AES-128-GCM), read with
    /// `getsockopt(SOL_TLS)`. Proves the record layer is in the kernel.
    pub fn kernel_crypto(&self, dir: super::Direction) -> io::Result<(u16, u16)> {
        sys::get_crypto(self.io.as_raw_fd(), dir)
    }

    /// Whether the peer's close_notify was received.
    pub fn is_read_closed(&self) -> bool {
        self.read_closed
    }

    /// Mutable access to rustls' kernel connection (key updates).
    #[allow(dead_code)]
    pub(crate) fn kernel_connection_mut(&mut self) -> &mut KernelConnection<ServerConnectionData> {
        &mut self.kconn
    }

    fn take_prefix(&mut self, buf: &mut [MaybeUninit<u8>]) -> usize {
        let left = &self.prefix[self.prefix_pos..];
        let n = left.len().min(buf.len());
        for (dst, src) in buf[..n].iter_mut().zip(&left[..n]) {
            dst.write(*src);
        }
        self.prefix_pos += n;
        if self.prefix_pos == self.prefix.len() {
            self.prefix = Vec::new();
            self.prefix_pos = 0;
        }
        n
    }

    /// One record (or part of one) with its type, uninterpreted: the handshake prefix first (as
    /// application data), then `recvmsg` with the record-type control message.
    ///
    /// `Ok((n, ty))`: the first `n` bytes of `buf` are initialized and belong to a record of type
    /// `ty`. A record larger than `buf` comes in several pieces, each with its type. `(0, _)`:
    /// the TCP stream ended. Errors are the kernel's: `EBADMSG` (bad record MAC), `EKEYEXPIRED`
    /// (TLS 1.3: a KeyUpdate paused the receive side until the new key is set), `EMSGSIZE`, ...
    ///
    /// Don't mix with the plain read path while a control record is half read.
    pub fn poll_recv_record(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut [MaybeUninit<u8>],
    ) -> Poll<io::Result<(usize, RecordType)>> {
        if buf.is_empty() {
            // (0, _) would read as end of stream.
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "kTLS: poll_recv_record needs a non-empty buffer",
            )));
        }
        if self.prefix_len() > 0 {
            return Poll::Ready(Ok((self.take_prefix(buf), RecordType::APPLICATION_DATA)));
        }
        let fd = self.io.as_raw_fd();
        loop {
            std::task::ready!(self.io.poll_read_ready(cx))?;
            match self
                .io
                .try_io(Interest::READABLE, || sys::recv_record(fd, buf))
            {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                res => return Poll::Ready(res),
            }
        }
    }

    /// Read plaintext into `buf` (tokio's `poll_read` on the unfilled part of a `ReadBuf`).
    ///
    /// `Ok(n)`: the first `n` bytes of `buf` are initialized application data; `Ok(0)` with a
    /// non-empty `buf`: end of stream (close_notify, or the TCP stream ended without one).
    pub fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut [MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if self.prefix_len() > 0 {
            return Poll::Ready(Ok(self.take_prefix(buf)));
        }
        loop {
            if let Some((kind, msg)) = &self.read_error {
                return Poll::Ready(Err(io::Error::new(*kind, msg.clone())));
            }
            if self.read_closed {
                return Poll::Ready(Ok(0));
            }
            let (n, ty) = match std::task::ready!(self.poll_recv_record(cx, buf)) {
                Ok(r) => r,
                Err(e) => return Poll::Ready(Err(map_recv_error(e))),
            };
            if ty == RecordType::APPLICATION_DATA {
                if self.control_type.is_some() {
                    return Poll::Ready(Err(invalid("kTLS: truncated control record")));
                }
                return Poll::Ready(Ok(n));
            }
            if n == 0 {
                return Poll::Ready(Err(invalid("kTLS: empty control record")));
            }
            // SAFETY: `recv_record` returned `n`: the kernel initialized `buf[..n]`.
            let bytes = unsafe { std::slice::from_raw_parts(buf.as_ptr().cast::<u8>(), n) };
            match self.on_control(ty, bytes) {
                Ok(Control::Continue) => continue,
                Ok(Control::Eof) => {
                    self.read_closed = true;
                    return Poll::Ready(Ok(0));
                }
                Err(e) => {
                    self.read_error = Some((e.kind(), e.to_string()));
                    return Poll::Ready(Err(e));
                }
            }
        }
    }

    /// Account a piece of a control record; act once a whole message is in.
    fn on_control(&mut self, ty: RecordType, bytes: &[u8]) -> io::Result<Control> {
        match self.control_type {
            Some(t) if t != ty => return Err(invalid("kTLS: truncated control record")),
            _ => self.control_type = Some(ty),
        }
        if self.control.len() + bytes.len() > MAX_CONTROL {
            return Err(invalid("kTLS: control record too large"));
        }
        self.control.extend_from_slice(bytes);
        match ty {
            RecordType::ALERT => self.on_alerts(),
            RecordType::HANDSHAKE => self.on_handshake(),
            RecordType::CHANGE_CIPHER_SPEC => {
                Err(invalid("kTLS: change_cipher_spec after the handshake"))
            }
            RecordType(t) => Err(invalid(format!("kTLS: unknown TLS record type {t}"))),
        }
    }

    fn on_alerts(&mut self) -> io::Result<Control> {
        while self.control.len() >= 2 {
            let (level, desc) = (self.control[0], self.control[1]);
            self.control.drain(..2);
            if desc == ALERT_CLOSE_NOTIFY {
                self.control.clear();
                self.control_type = None;
                return Ok(Control::Eof);
            }
            // TLS 1.3 (RFC 8446 §6): every alert but close_notify and user_canceled is fatal,
            // whatever its level. TLS 1.2: warning alerts (no_renegotiation, ...) are not.
            let ignorable = match self.info.version {
                KtlsVersion::Tls13 => desc == ALERT_USER_CANCELED,
                KtlsVersion::Tls12 => level == ALERT_WARNING,
            };
            if !ignorable {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    format!("kTLS: peer sent alert {desc} (level {level})"),
                ));
            }
        }
        if self.control.is_empty() {
            self.control_type = None;
        }
        Ok(Control::Continue)
    }

    fn on_handshake(&mut self) -> io::Result<Control> {
        // Every post-handshake message ends the read path (until KTLS-KEYS handles KeyUpdate),
        // so only the first one is looked at.
        if self.control.len() >= 4 {
            let len =
                u32::from_be_bytes([0, self.control[1], self.control[2], self.control[3]]) as usize;
            if self.control.len() < 4 + len {
                return Ok(Control::Continue);
            }
            let msg_type = self.control[0];
            match (self.info.version, msg_type) {
                (KtlsVersion::Tls13, HS_KEY_UPDATE) => {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "kTLS: peer KeyUpdate received; rekeying is not implemented yet",
                    ));
                }
                (KtlsVersion::Tls12, HS_HELLO_REQUEST | HS_CLIENT_HELLO) => {
                    // No renegotiation: refuse with a fatal alert and give up the connection.
                    self.send_alert_now(ALERT_FATAL, ALERT_UNEXPECTED_MESSAGE);
                    return Err(io::Error::new(
                        io::ErrorKind::ConnectionAborted,
                        "kTLS: TLS 1.2 renegotiation refused",
                    ));
                }
                (_, t) => {
                    return Err(invalid(format!(
                        "kTLS: unexpected post-handshake message type {t}"
                    )));
                }
            }
        }
        Ok(Control::Continue)
    }

    /// Best effort, non-blocking: used just before failing the connection.
    fn send_alert_now(&mut self, level: u8, desc: u8) {
        let alert = [level, desc];
        let _ = sys::send_record(
            self.io.as_raw_fd(),
            RecordType::ALERT,
            &[io::IoSlice::new(&alert)],
        );
        self.write_closed = true;
    }

    /// Send one record of type `ty` with `data` as its payload (`TLS_SET_RECORD_TYPE`); for
    /// alerts and post-handshake messages. Returns the payload bytes taken.
    pub fn poll_send_record(
        &mut self,
        cx: &mut Context<'_>,
        ty: RecordType,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let fd = self.io.as_raw_fd();
        let bufs = [io::IoSlice::new(data)];
        loop {
            std::task::ready!(self.io.poll_write_ready(cx))?;
            match self
                .io
                .try_io(Interest::WRITABLE, || sys::send_record(fd, ty, &bufs))
            {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                res => return Poll::Ready(res),
            }
        }
    }

    /// Write plaintext: one `send(2)`; the kernel builds and encrypts the records.
    pub fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        if self.write_closed {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let fd = self.io.as_raw_fd();
        loop {
            std::task::ready!(self.io.poll_write_ready(cx))?;
            match self.io.try_io(Interest::WRITABLE, || sys::send(fd, buf)) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                res => return Poll::Ready(res),
            }
        }
    }

    /// Write plaintext from several slices: one `sendmsg(2)` over all of them (no flattening).
    pub fn poll_write_vectored(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.write_closed {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if bufs.iter().all(|b| b.is_empty()) {
            return Poll::Ready(Ok(0));
        }
        let fd = self.io.as_raw_fd();
        loop {
            std::task::ready!(self.io.poll_write_ready(cx))?;
            match self
                .io
                .try_io(Interest::WRITABLE, || sys::send_vectored(fd, bufs))
            {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                res => return Poll::Ready(res),
            }
        }
    }

    /// Writes go straight to the kernel: nothing to flush.
    pub fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    /// Send close_notify, then shut the write side (`SHUT_WR`). Further writes fail with
    /// `BrokenPipe`; reads go on until the peer's close_notify.
    pub fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !self.write_closed {
            let alert = [ALERT_WARNING, ALERT_CLOSE_NOTIFY];
            match std::task::ready!(self.poll_send_record(cx, RecordType::ALERT, &alert)) {
                Ok(_) => self.write_closed = true,
                // The peer is gone: nothing left to tell it.
                Err(e) if is_disconnect(&e) => self.write_closed = true,
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
        if !self.shutdown_done {
            // SAFETY: `shutdown(2)` on the socket fd this stream owns; no memory is passed.
            let rc = unsafe { libc::shutdown(self.io.as_raw_fd(), libc::SHUT_WR) };
            if rc != 0 {
                let e = io::Error::last_os_error();
                if e.raw_os_error() != Some(libc::ENOTCONN) {
                    return Poll::Ready(Err(e));
                }
            }
            self.shutdown_done = true;
        }
        Poll::Ready(Ok(()))
    }

    /// Async form of [`poll_read`](Self::poll_read) for initialized buffers.
    pub async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // SAFETY: an initialized slice is a valid `MaybeUninit` slice; the read only writes
        // initialized bytes into it.
        let buf = unsafe { &mut *(buf as *mut [u8] as *mut [MaybeUninit<u8>]) };
        std::future::poll_fn(|cx| self.poll_read(cx, buf)).await
    }

    /// Async form of [`poll_recv_record`](Self::poll_recv_record) for initialized buffers.
    pub async fn recv_record(&mut self, buf: &mut [u8]) -> io::Result<(usize, RecordType)> {
        // SAFETY: as in `read`.
        let buf = unsafe { &mut *(buf as *mut [u8] as *mut [MaybeUninit<u8>]) };
        std::future::poll_fn(|cx| self.poll_recv_record(cx, buf)).await
    }

    /// Async form of [`poll_write`](Self::poll_write).
    pub async fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        std::future::poll_fn(|cx| self.poll_write(cx, buf)).await
    }

    /// Write all of `buf`.
    pub async fn write_all(&mut self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            let n = self.write(buf).await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            buf = &buf[n..];
        }
        Ok(())
    }

    /// Async form of [`poll_write_vectored`](Self::poll_write_vectored).
    pub async fn write_vectored(&mut self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        std::future::poll_fn(|cx| self.poll_write_vectored(cx, bufs)).await
    }

    /// Async form of [`poll_send_record`](Self::poll_send_record).
    pub async fn send_record(&mut self, ty: RecordType, data: &[u8]) -> io::Result<usize> {
        std::future::poll_fn(|cx| self.poll_send_record(cx, ty, data)).await
    }

    /// Async form of [`poll_shutdown`](Self::poll_shutdown).
    pub async fn shutdown(&mut self) -> io::Result<()> {
        std::future::poll_fn(|cx| self.poll_shutdown(cx)).await
    }
}

impl AsRawFd for KtlsStream {
    fn as_raw_fd(&self) -> RawFd {
        self.io.as_raw_fd()
    }
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn is_disconnect(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset | io::ErrorKind::NotConnected
    )
}

/// Name the kTLS-specific receive errors.
fn map_recv_error(e: io::Error) -> io::Error {
    match e.raw_os_error() {
        Some(libc::EBADMSG) => invalid("kTLS: record failed authentication (bad MAC)"),
        Some(libc::EKEYEXPIRED) => io::Error::new(
            io::ErrorKind::Unsupported,
            "kTLS: peer KeyUpdate paused the receive side; rekeying is not implemented yet",
        ),
        Some(libc::EMSGSIZE) => invalid("kTLS: record too large"),
        _ => e,
    }
}
