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
//! - alert close_notify → end of stream (reads return 0 from then on); the TCP stream ending
//!   without close_notify → `UnexpectedEof`, like rustls/tokio-rustls (a possible truncation);
//! - user_canceled, and in TLS 1.2 any warning alert → ignored; every other alert →
//!   `ConnectionAborted` (sticky: later reads fail the same way);
//! - handshake messages: TLS 1.3 KeyUpdate → receive rekey (below); TLS 1.2 renegotiation
//!   (HelloRequest/ClientHello) → we send a fatal `unexpected_message` alert and fail; anything
//!   else → `InvalidData`;
//! - change_cipher_spec or an unknown type → `InvalidData`.
//!
//! [`poll_recv_record`](KtlsStream::poll_recv_record) returns every record with its type,
//! uninterpreted.
//!
//! Key lifecycle:
//! - TLS 1.3 peer KeyUpdate: the kernel pauses decryption after the KeyUpdate record (reads fail
//!   with `EKEYEXPIRED` and readiness stays off until the new key is set), so the read path sets
//!   the next receive key (`update_rx_secret`, `TLS_RX`, sequence 0) before it reads on. If the
//!   peer asked for an update, one KeyUpdate(update_not_requested) is queued.
//! - A queued KeyUpdate (peer request, [`request_key_update`](KtlsStream::request_key_update) or
//!   the record limit) goes out before the next application data or on flush, as a handshake
//!   record under the old key; once the kernel has taken it, the next transmit key is set
//!   (`update_tx_secret`, `TLS_TX`, sequence 0).
//! - Record limit: the stream counts transmitted records (one per started 16 KiB of each send,
//!   one per control record). At the cipher suite's confidentiality limit minus 2^16 (AES-GCM;
//!   ChaCha20 has none) TLS 1.3 rekeys and TLS 1.2, which has no KeyUpdate, sends close_notify
//!   and fails later writes with `BrokenPipe` (the client reconnects; rustls' own policy).

use std::{
    fmt, io,
    mem::{ManuallyDrop, MaybeUninit},
    os::fd::{AsRawFd, RawFd},
    task::{Context, Poll},
};

use rustls::{kernel::KernelConnection, server::ServerConnectionData};

use super::{
    drain::{self, DrainWait, TxLedger},
    handshake::HandshakeInfo,
    sys, KtlsCipher, KtlsVersion, RecordType,
};
use crate::{io::Interest, net::TcpStream};

/// Alert levels and descriptions used here.
const ALERT_WARNING: u8 = 1;
const ALERT_FATAL: u8 = 2;
const ALERT_CLOSE_NOTIFY: u8 = 0;
const ALERT_UNEXPECTED_MESSAGE: u8 = 10;
const ALERT_ILLEGAL_PARAMETER: u8 = 47;
const ALERT_DECODE_ERROR: u8 = 50;
const ALERT_INTERNAL_ERROR: u8 = 80;
const ALERT_USER_CANCELED: u8 = 90;
/// Handshake message types seen after the handshake.
const HS_HELLO_REQUEST: u8 = 0;
const HS_CLIENT_HELLO: u8 = 1;
const HS_KEY_UPDATE: u8 = 24;
/// Largest control record we buffer (one TLS record).
const MAX_CONTROL: usize = 16 * 1024 + 256;
/// Largest plaintext of one record the kernel builds (`TLS_MAX_PAYLOAD_SIZE`).
const MAX_RECORD_PAYLOAD: usize = 16 * 1024;
/// Records kept in reserve below the confidentiality limit. One non-blocking send takes at most
/// the socket send buffer (MiBs), far below this many records (1 GiB), so a write that starts
/// under the threshold can't cross the limit.
const LIMIT_MARGIN: u64 = 1 << 16;

/// A TLS server connection whose record layer runs in the kernel (kTLS), made by
/// [`TcpStream::into_ktls`].
///
/// Reads and writes plaintext with direct non-blocking syscalls after the socket's readiness
/// (`poll_read`, `poll_write`, `poll_write_vectored`, `poll_shutdown`); the `tokio` shim gives it
/// `AsyncRead`/`AsyncWrite`. Must be polled inside a runtime.
///
/// Closing: while TCP's send buffer is full the kernel holds already-written records outside
/// TCP, and a close or `SHUT_WR` would lose them. So [`poll_shutdown`](Self::poll_shutdown)
/// waits until TCP has every record, and dropping the stream keeps the socket open in a task
/// until then. A close with unread receive data, or one that later data from the peer reaches,
/// sends RST and drops what TCP still had to send; so the dropped stream then shuts its write
/// side and keeps the socket open, reading and discarding what the peer sends (setting the next
/// receive key after a TLS 1.3 KeyUpdate from the peer), until the peer's end of stream. Both
/// waits together last at most `SO_LINGER` seconds, or 30 s; `SO_LINGER` 0 closes at once (an
/// abortive close). Without a wait when the peer's close_notify or end of stream was read
/// already. Both re-check on the runtime's timer: in a runtime built without `enable_timer`, or
/// when dropped outside a runtime, the socket is closed at once (after discarding what is
/// readable) and those records can be lost; the same with 256 sockets of this runtime lingering
/// with records held already. Waiting for the peer's end of stream has a budget of its own (256
/// sockets per runtime), so peers that never end theirs can't take that room; with it full, the
/// socket closes once TCP has the records.
pub struct KtlsStream {
    /// Taken in `Drop` (`drain::close`), never used after.
    io: ManuallyDrop<TcpStream>,
    /// Plaintext decrypted during the handshake, served before the socket.
    prefix: Vec<u8>,
    prefix_pos: usize,
    /// Bytes of a control record read so far (records can arrive in pieces when the caller's
    /// buffer is small).
    control: Vec<u8>,
    control_type: Option<RecordType>,
    /// rustls' key schedule: derives the next traffic secrets on KeyUpdate. Always `Some` until
    /// `Drop` hands it to the drop linger (`drain::RxRekey`).
    kconn: Option<KernelConnection<ServerConnectionData>>,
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
    /// A write-side failure (failed rekey): later writes fail the same way.
    write_error: Option<(io::ErrorKind, String)>,
    /// A KeyUpdate to send before the next application data: `Some(update_requested)`.
    tx_update: Option<bool>,
    /// Records sent under the current transmit key (an upper bound).
    tx_records: u64,
    /// At this many `tx_records`: rekey (TLS 1.3) or close (TLS 1.2).
    tx_limit: u64,
    /// The record limit closed the write side (TLS 1.2).
    limit_closed: bool,
    rx_key_updates: u64,
    tx_key_updates: u64,
    /// What the kernel was given to send: `SHUT_WR` and the close wait until TCP has all of it
    /// (`drain.rs`, issue #1390). `None`: TCP's counters can't be read; nothing waits.
    tx_ledger: Option<TxLedger>,
    /// `poll_shutdown` waiting for TCP to take the kernel's last records.
    drain_wait: Option<DrainWait>,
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
            .field("tx_records", &self.tx_records)
            .field("rx_key_updates", &self.rx_key_updates)
            .field("tx_key_updates", &self.tx_key_updates)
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
        tx_seq: u64,
    ) -> Self {
        let tx_limit = default_tx_limit(kconn.negotiated_cipher_suite());
        // The transmit key went in just before (`handshake.rs`) and nothing was sent with it.
        let tx_ledger = TxLedger::new(io.as_raw_fd(), info.version, info.cipher, tx_seq);
        Self {
            io: ManuallyDrop::new(io),
            prefix,
            prefix_pos: 0,
            control: Vec::new(),
            control_type: None,
            kconn: Some(kconn),
            info,
            read_closed: peer_closed,
            read_error: None,
            write_closed: false,
            shutdown_done: false,
            write_error: None,
            tx_update: None,
            // Records rustls already sent under this key (NewSessionTickets, the 1.2 Finished).
            tx_records: tx_seq,
            tx_limit,
            limit_closed: false,
            rx_key_updates: 0,
            tx_key_updates: 0,
            tx_ledger,
            drain_wait: None,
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

    /// Queue a KeyUpdate (TLS 1.3): sent before the next application data or on flush, then
    /// the kernel switches to the next transmit key. `update_requested` asks the peer to update
    /// its key too. TLS 1.2 has no KeyUpdate: `Unsupported`. Queuing twice before the send sends
    /// one KeyUpdate (requesting if either call asked).
    pub fn request_key_update(&mut self, update_requested: bool) -> io::Result<()> {
        if self.info.version != KtlsVersion::Tls13 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "kTLS: KeyUpdate needs TLS 1.3",
            ));
        }
        self.queue_tx_update(update_requested);
        Ok(())
    }

    /// Lower the transmit record limit (default: the cipher suite's confidentiality limit minus
    /// 2^16; none for ChaCha20). At the limit TLS 1.3 sends a KeyUpdate and TLS 1.2 closes the
    /// write side with close_notify. Can't be raised above the default.
    pub fn set_tx_record_limit(&mut self, records: u64) {
        // At least 1: a limit of 0 would rekey forever before any data.
        self.tx_limit = self.tx_limit.min(records.max(1));
    }

    /// Records sent under the current transmit key (an upper bound: one per started 16 KiB of
    /// each send plus control records).
    pub fn tx_records(&self) -> u64 {
        self.tx_records
    }

    /// Receive-key updates done (peer KeyUpdates handled).
    pub fn rx_key_updates(&self) -> u64 {
        self.rx_key_updates
    }

    /// Transmit-key updates done (KeyUpdates sent).
    pub fn tx_key_updates(&self) -> u64 {
        self.tx_key_updates
    }

    fn queue_tx_update(&mut self, update_requested: bool) {
        self.tx_update = Some(self.tx_update.unwrap_or(false) | update_requested);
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
    /// the TCP stream ended, whether or not a close_notify came (a close_notify read here is not
    /// seen by [`poll_read`](Self::poll_read), which then reports `UnexpectedEof`). Errors are the kernel's: `EBADMSG` (bad record MAC), `EKEYEXPIRED`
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
    /// non-empty `buf`: end of stream, only after the peer's close_notify. The TCP stream ending
    /// without one fails with `UnexpectedEof` (as rustls/tokio-rustls do: a truncation).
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
        // A `recvmsg` that returned 0 once already in this call (see the EOF case below).
        let mut empty_before = false;
        loop {
            if let Some((kind, msg)) = &self.read_error {
                return Poll::Ready(Err(io::Error::new(*kind, msg.clone())));
            }
            if self.read_closed {
                return Poll::Ready(Ok(0));
            }
            let (n, ty) = match std::task::ready!(self.poll_recv_record(cx, buf)) {
                Ok(r) => r,
                Err(e) if e.raw_os_error() == Some(libc::EKEYEXPIRED) => {
                    // The kernel saw a KeyUpdate this path didn't get whole (split over
                    // records, or taken with `poll_recv_record`): no way to rekey safely.
                    self.send_alert_now(ALERT_FATAL, ALERT_UNEXPECTED_MESSAGE);
                    let e = map_recv_error(e);
                    self.read_error = Some((e.kind(), e.to_string()));
                    return Poll::Ready(Err(e));
                }
                Err(e) => return Poll::Ready(Err(map_recv_error(e))),
            };
            if ty == RecordType::APPLICATION_DATA {
                if n == 0 {
                    // The kernel also returns 0 (no cmsg) for an empty application-data record
                    // followed by a record of another type, which it leaves queued: ask once
                    // more. A real end of stream returns 0 again at once.
                    if !empty_before {
                        empty_before = true;
                        continue;
                    }
                    // `buf` is non-empty and close_notify was not seen (`read_closed`): the TCP
                    // stream ended without it, possibly mid-record. Like rustls/tokio-rustls, a
                    // possible truncation attack, not a clean end of stream.
                    return Poll::Ready(Err(unexpected_eof()));
                }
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
        // The kernel returns one control record per read, so `control` holds pieces of one
        // record. Only a TLS 1.3 KeyUpdate is accepted, and it must end its record (RFC 8446
        // §5.1); the first message decides.
        if self.control.len() < 4 {
            return Ok(Control::Continue);
        }
        let len =
            u32::from_be_bytes([0, self.control[1], self.control[2], self.control[3]]) as usize;
        let msg_type = self.control[0];
        match (self.info.version, msg_type) {
            (KtlsVersion::Tls13, HS_KEY_UPDATE) => {
                if len != 1 || self.control.len() > 5 {
                    self.send_alert_now(ALERT_FATAL, ALERT_DECODE_ERROR);
                    return Err(invalid("kTLS: malformed KeyUpdate"));
                }
                if self.control.len() < 5 {
                    return Ok(Control::Continue);
                }
                let update_requested = match self.control[4] {
                    0 => false,
                    1 => true,
                    _ => {
                        self.send_alert_now(ALERT_FATAL, ALERT_ILLEGAL_PARAMETER);
                        return Err(invalid("kTLS: KeyUpdate with an invalid request value"));
                    }
                };
                self.control.clear();
                self.control_type = None;
                if let Err(e) = self.update_rx_key() {
                    self.send_alert_now(ALERT_FATAL, ALERT_INTERNAL_ERROR);
                    return Err(e);
                }
                if update_requested {
                    // RFC 8446 §4.6.3: answer with update_not_requested before our next
                    // application data; several requests in a row get one answer. The answer
                    // must not request an update, even if we had queued one that does.
                    self.tx_update = Some(false);
                }
                Ok(Control::Continue)
            }
            (KtlsVersion::Tls12, HS_HELLO_REQUEST | HS_CLIENT_HELLO) => {
                // No renegotiation: refuse with a fatal alert and give up the connection.
                self.send_alert_now(ALERT_FATAL, ALERT_UNEXPECTED_MESSAGE);
                Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "kTLS: TLS 1.2 renegotiation refused",
                ))
            }
            (_, t) => {
                self.send_alert_now(ALERT_FATAL, ALERT_UNEXPECTED_MESSAGE);
                Err(invalid(format!(
                    "kTLS: unexpected post-handshake message type {t}"
                )))
            }
        }
    }

    /// Next receive key: called with the kernel's receive side paused right after the KeyUpdate
    /// record, so no record of the new epoch has been read with the old key.
    fn update_rx_key(&mut self) -> io::Result<()> {
        let (version, fd) = (self.info.version, self.io.as_raw_fd());
        drain::set_next_rx_key(self.kconn_mut()?, version, fd)?;
        self.rx_key_updates += 1;
        Ok(())
    }

    /// Next transmit key, after the KeyUpdate went out under the current one.
    fn update_tx_key(&mut self) -> io::Result<()> {
        let (seq, secrets) = self.kconn_mut()?.update_tx_secret().map_err(tls_err)?;
        let info = sys::CryptoInfo::new(self.info.version, &secrets, seq)?;
        let fd = self.io.as_raw_fd();
        // The records of the old key, for the ledger; unreadable: stop accounting (nothing waits).
        let old_records = self.tx_ledger.as_ref().map(|l| l.before_rekey(fd));
        sys::set_crypto(fd, super::Direction::Tx, &info)?;
        match old_records {
            Some(Ok(records)) => {
                if let Some(ledger) = &mut self.tx_ledger {
                    ledger.key_installed(records, seq);
                }
            }
            _ => self.tx_ledger = None,
        }
        self.tx_records = 0;
        self.tx_key_updates += 1;
        Ok(())
    }

    /// The key schedule (taken only by `Drop`).
    fn kconn_mut(&mut self) -> io::Result<&mut KernelConnection<ServerConnectionData>> {
        self.kconn
            .as_mut()
            .ok_or_else(|| io::Error::other("kTLS: key schedule gone"))
    }

    /// Before application data: fail a closed write side, act on the record limit, send a
    /// queued KeyUpdate. `Ready(Ok)` = data may be sent now.
    fn poll_tx_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ring_send_idle(&self.io)?;
        loop {
            if let Some((kind, msg)) = &self.write_error {
                return Poll::Ready(Err(io::Error::new(*kind, msg.clone())));
            }
            if self.write_closed {
                return Poll::Ready(Err(if self.limit_closed {
                    io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "kTLS: record limit reached; close_notify sent",
                    )
                } else {
                    io::ErrorKind::BrokenPipe.into()
                }));
            }
            if self.tx_records >= self.tx_limit && self.tx_update.is_none() {
                match self.info.version {
                    KtlsVersion::Tls13 => self.queue_tx_update(false),
                    KtlsVersion::Tls12 => {
                        // No KeyUpdate in TLS 1.2: close, the peer reconnects.
                        let alert = [ALERT_WARNING, ALERT_CLOSE_NOTIFY];
                        match std::task::ready!(self.poll_send_record_raw(
                            cx,
                            RecordType::ALERT,
                            &alert
                        )) {
                            Ok(_) => {}
                            Err(e) if is_disconnect(&e) => {}
                            Err(e) => return Poll::Ready(Err(e)),
                        }
                        self.write_closed = true;
                        self.limit_closed = true;
                        continue;
                    }
                }
            }
            let Some(update_requested) = self.tx_update else {
                return Poll::Ready(Ok(()));
            };
            let msg = [HS_KEY_UPDATE, 0, 0, 1, u8::from(update_requested)];
            let res =
                match std::task::ready!(self.poll_send_record_raw(cx, RecordType::HANDSHAKE, &msg))
                {
                    Ok(n) if n == msg.len() => self.update_tx_key(),
                    Ok(n) => Err(io::Error::other(format!(
                        "kTLS: KeyUpdate record cut short ({n} of {} bytes sent)",
                        msg.len()
                    ))),
                    Err(e) => Err(e),
                };
            self.tx_update = None;
            if let Err(e) = res {
                // The peer may already expect the next key: nothing more can be sent.
                self.write_error = Some((e.kind(), e.to_string()));
                return Poll::Ready(Err(e));
            }
        }
    }

    /// Account the records a data send of `n` bytes made.
    fn count_data(&mut self, res: &io::Result<usize>) {
        if let Ok(n) = *res {
            self.note_sent(n);
            self.tx_records = self
                .tx_records
                .saturating_add(n.div_ceil(MAX_RECORD_PAYLOAD) as u64);
        }
    }

    /// The kernel took `n` bytes of plaintext (a data or control record).
    fn note_sent(&mut self, n: usize) {
        if let Some(ledger) = &mut self.tx_ledger {
            ledger.sent(n);
        }
    }

    /// Best effort, non-blocking: used just before failing the connection.
    fn send_alert_now(&mut self, level: u8, desc: u8) {
        // Not after our close_notify, nor after a failed rekey (the peer may expect a key the
        // kernel doesn't have).
        if !self.write_closed && self.write_error.is_none() {
            let alert = [level, desc];
            self.tx_records = self.tx_records.saturating_add(1);
            if let Ok(n) = sys::send_record(
                self.io.as_raw_fd(),
                RecordType::ALERT,
                &[io::IoSlice::new(&alert)],
            ) {
                self.note_sent(n);
            }
        }
        self.write_closed = true;
    }

    /// Send one record of type `ty` with `data` as its payload (`TLS_SET_RECORD_TYPE`); for
    /// alerts and post-handshake messages. Returns the payload bytes taken. Like a data write,
    /// it fails once the write side is closed and sends a queued KeyUpdate first.
    pub fn poll_send_record(
        &mut self,
        cx: &mut Context<'_>,
        ty: RecordType,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        std::task::ready!(self.poll_tx_ready(cx))?;
        self.poll_send_record_raw(cx, ty, data)
    }

    /// [`poll_send_record`](Self::poll_send_record) without the write-side checks.
    fn poll_send_record_raw(
        &mut self,
        cx: &mut Context<'_>,
        ty: RecordType,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        ring_send_idle(&self.io)?;
        let fd = self.io.as_raw_fd();
        let bufs = [io::IoSlice::new(data)];
        loop {
            std::task::ready!(self.io.poll_write_ready(cx))?;
            match self
                .io
                .try_io(Interest::WRITABLE, || sys::send_record(fd, ty, &bufs))
            {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                res => {
                    if let Ok(n) = res {
                        self.note_sent(n);
                        // The kernel splits payloads over 16 KiB into several records.
                        let records = n.div_ceil(MAX_RECORD_PAYLOAD).max(1) as u64;
                        self.tx_records = self.tx_records.saturating_add(records);
                    }
                    return Poll::Ready(res);
                }
            }
        }
    }

    /// Write plaintext: one `send(2)`; the kernel builds and encrypts the records.
    pub fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        if buf.is_empty() && self.write_error.is_none() && !self.write_closed {
            return Poll::Ready(Ok(0));
        }
        std::task::ready!(self.poll_tx_ready(cx))?;
        let fd = self.io.as_raw_fd();
        loop {
            std::task::ready!(self.io.poll_write_ready(cx))?;
            match self.io.try_io(Interest::WRITABLE, || sys::send(fd, buf)) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                res => {
                    self.count_data(&res);
                    return Poll::Ready(res);
                }
            }
        }
    }

    /// Write plaintext from several slices: one `sendmsg(2)` over all of them (no flattening).
    pub fn poll_write_vectored(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if bufs.iter().all(|b| b.is_empty()) && self.write_error.is_none() && !self.write_closed {
            return Poll::Ready(Ok(0));
        }
        std::task::ready!(self.poll_tx_ready(cx))?;
        let fd = self.io.as_raw_fd();
        loop {
            std::task::ready!(self.io.poll_write_ready(cx))?;
            match self
                .io
                .try_io(Interest::WRITABLE, || sys::send_vectored(fd, bufs))
            {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                res => {
                    self.count_data(&res);
                    return Poll::Ready(res);
                }
            }
        }
    }

    /// Writes go straight to the kernel; flushing only sends a queued KeyUpdate. (The record
    /// limit acts on the next data write.)
    pub fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some((kind, msg)) = &self.write_error {
            return Poll::Ready(Err(io::Error::new(*kind, msg.clone())));
        }
        if self.tx_update.is_none() || self.write_closed {
            return Poll::Ready(Ok(()));
        }
        self.poll_tx_ready(cx)
    }

    /// Send close_notify, then shut the write side (`SHUT_WR`) once TCP holds every record (the
    /// kernel keeps records outside TCP while the send buffer is full; this waits for the peer
    /// to make room). Further writes fail with `BrokenPipe`; reads go on until the peer's
    /// close_notify.
    pub fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.write_error.is_some() {
            // A failed rekey: a close_notify under the old key would not decrypt.
            self.write_closed = true;
        }
        if !self.write_closed {
            let alert = [ALERT_WARNING, ALERT_CLOSE_NOTIFY];
            match std::task::ready!(self.poll_send_record_raw(cx, RecordType::ALERT, &alert)) {
                Ok(_) => self.write_closed = true,
                // The peer is gone: nothing left to tell it.
                Err(e) if is_disconnect(&e) => self.write_closed = true,
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
        if !self.shutdown_done {
            // The kernel may still hold records (ours, the close_notify) outside TCP, waiting
            // for room: `SHUT_WR` now would put the FIN ahead of them (drain.rs).
            std::task::ready!(self.poll_tx_drained(cx));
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

    /// `Ready` once TCP has taken every record the kernel built (or can't deliver any more, or
    /// there is no timer to wait with), see `drain.rs`.
    fn poll_tx_drained(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let fd = self.io.as_raw_fd();
        if self.drain_wait.is_none() {
            let Some(target) = self.tx_ledger.as_ref().and_then(|l| l.target(fd)) else {
                return Poll::Ready(());
            };
            if target.reached(fd) {
                return Poll::Ready(());
            }
            self.drain_wait = Some(DrainWait::new(target, None));
        }
        let wait = self.drain_wait.as_mut().expect("set above");
        std::task::ready!(wait.poll(fd, cx));
        self.drain_wait = None;
        Poll::Ready(())
    }

    /// TCP bytes since the transmit key went in and the bytes of the records the kernel built
    /// (unit tests: equal once TCP has everything).
    #[cfg(test)]
    pub(super) fn tx_balance(&self) -> (u64, u64) {
        self.tx_ledger
            .as_ref()
            .expect("ledger")
            .balance(self.io.as_raw_fd())
    }

    /// The kernel still holds records outside TCP: a drop now has something to wait for (unit
    /// tests: the precondition of a drop that must linger).
    #[cfg(test)]
    pub(super) fn records_held(&self) -> bool {
        let fd = self.io.as_raw_fd();
        self.tx_ledger
            .as_ref()
            .and_then(|l| l.target(fd))
            .is_some_and(|t| !t.reached(fd))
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

    /// Async form of [`poll_flush`](Self::poll_flush).
    pub async fn flush(&mut self) -> io::Result<()> {
        std::future::poll_fn(|cx| self.poll_flush(cx)).await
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

/// Fails while a ring send holds the socket (a splice of `net::splice_send` still in flight, e.g.
/// after its transfer was dropped): a record sent now could land between the spliced bytes, and a
/// KeyUpdate could change the key under them.
fn ring_send_idle(io: &TcpStream) -> io::Result<()> {
    if io.fd.can_send_now() {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            "kTLS: a splice into this socket is still in flight",
        ))
    }
}

/// Splicing a file into the kTLS socket (`net::splice_send`): the kernel builds and encrypts the
/// records straight from the page cache. Each splice is a data send for the stream's rules: a
/// queued KeyUpdate goes out and the record limit is checked before it (a closed write side fails
/// it), and its records are counted after it like a `send` of the same size. One splice moves at
/// most one pipe (`PIPE_SIZE`, 1 MiB: 64 records), far inside the reserve kept below the limit.
/// While a splice is in flight every other write, flush, record or shutdown of the stream fails
/// (`ring_send_idle`). Bytes a splice moved after its transfer was dropped are not counted, so
/// the close linger may shut the write side early: such a stream is cut anyway and must close.
#[cfg(feature = "splice")]
impl crate::net::splice_send::SpliceSink for KtlsStream {
    fn splice_target(&mut self) -> io::Result<crate::net::splice_send::SpliceFd> {
        Ok(crate::net::splice_send::SpliceFd::from_shared(&self.io.fd))
    }

    fn poll_splice_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        std::task::ready!(self.poll_tx_ready(cx))?;
        self.io.poll_write_ready(cx).map_ok(|_| ())
    }

    fn splice_would_block(&mut self) {
        let fd = self.io.as_raw_fd();
        let _ = self.io.try_io(Interest::WRITABLE, || {
            // SAFETY: `fd` is the socket `self.io` keeps open; the borrow ends with the call.
            crate::net::splice_send::probe_writable(unsafe {
                std::os::fd::BorrowedFd::borrow_raw(fd)
            })
        });
    }

    fn spliced(&mut self, n: usize) {
        self.count_data(&Ok(n));
    }
}

/// Closes the socket so that the peer gets every record and a FIN, not an RST: a task keeps it
/// open while the kernel still holds records outside TCP and then, write side shut, until the
/// peer ends its side, discarding what it sends; for at most `SO_LINGER` seconds or 30 s
/// (`drain.rs`). Without a runtime or its timer, or with the budget of its phase full
/// (`drain::DROP_LINGER_MAX` sockets of this runtime lingering with records held,
/// `drain::DROP_LINGER_SHUT_MAX` after `SHUT_WR`), the socket is closed at once after discarding
/// what is readable; with `SO_LINGER` 0 at once.
impl Drop for KtlsStream {
    fn drop(&mut self) {
        // SAFETY: `io` is taken exactly once, here in `drop`, and no other code touches it
        // after this point (the remaining fields drop without using it).
        let io = unsafe { ManuallyDrop::take(&mut self.io) };
        // After `poll_shutdown` (which waited for TCP to take everything) nothing was sent.
        let target = if self.shutdown_done {
            None
        } else {
            self.tx_ledger
                .as_ref()
                .and_then(|l| l.target(io.as_raw_fd()))
        };
        let closing = drain::Closing {
            target,
            shut: self.shutdown_done,
            peer_done: self.read_closed,
            // Not after a read error: a failed rekey may have advanced the key schedule already,
            // and a fatal alert ended the peer's side anyway. TLS 1.2 has no KeyUpdate.
            rekey: self
                .kconn
                .take()
                .filter(|_| self.read_error.is_none() && self.info.version == KtlsVersion::Tls13)
                .map(|k| drain::RxRekey::new(k, self.info.version)),
        };
        drain::close(io, closing);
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
        // Only reachable when a KeyUpdate record was taken with `poll_recv_record` and not
        // handled: the plain read path rekeys before it reads on.
        Some(libc::EKEYEXPIRED) => invalid(
            "kTLS: receive side paused by a KeyUpdate that was read outside the plain read path",
        ),
        Some(libc::EMSGSIZE) => invalid("kTLS: record too large"),
        _ => e,
    }
}

/// The TCP stream ended before the peer's close_notify (rustls' wording).
fn unexpected_eof() -> io::Error {
    io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "kTLS: peer closed connection without sending TLS close_notify",
    )
}

fn tls_err(e: rustls::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("kTLS: rustls: {e}"))
}

/// The suite's confidentiality limit minus the margin (`u64::MAX`: no limit).
fn default_tx_limit(suite: rustls::SupportedCipherSuite) -> u64 {
    let limit = match suite {
        rustls::SupportedCipherSuite::Tls12(s) => s.common.confidentiality_limit,
        rustls::SupportedCipherSuite::Tls13(s) => s.common.confidentiality_limit,
    };
    if limit == u64::MAX {
        u64::MAX
    } else {
        limit.saturating_sub(LIMIT_MARGIN).max(1)
    }
}
