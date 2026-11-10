//! The userspace half of kTLS: an unbuffered rustls server handshake on the raw socket, then the
//! key handoff to the kernel.
//!
//! Handoff rules (what makes the kernel's record stream line up with rustls'):
//! - every handshake record rustls produced (including TLS 1.3 NewSessionTickets) is fully
//!   written to the socket before the keys move: rustls only reports `WriteTraffic` once its
//!   outgoing queue is empty, and the conversion happens only in that state;
//! - no read crosses a record boundary: each read asks for the rest of the current record's
//!   header or body only (a [`RecordFramer`] tracks it from the raw bytes), so the handshake
//!   stops right after the record that completes it (the client Finished). Everything the client
//!   sent behind it (a pipelined request, a KeyUpdate, close_notify) stays in the socket for the
//!   kernel, which starts at the next record with the sequence numbers rustls reports
//!   (`ExtractedSecrets`). Reading past Finished would let rustls handle such records in
//!   userspace; for a KeyUpdate its reply would then be lost (rustls parks it outside the queue
//!   `dangerous_into_kernel_connection` checks). Cost: two `recv`s per client record;
//! - `TCP_ULP "tls"` is set before the handshake (a socket without keys behaves as plain TCP),
//!   so a missing module is found while a fallback to userspace TLS is still possible.
//!
//! All socket IO is readiness mode (direct non-blocking syscalls into buffers this future owns).
//! Dropping the future at any await point closes the socket; no io_uring op holds a buffer.

use std::{fmt, io, os::fd::AsRawFd, sync::Arc};

use rustls::{
    pki_types::{CertificateDer, DnsName},
    server::UnbufferedServerConnection,
    unbuffered::{ConnectionState, EncodeError, UnbufferedStatus},
    HandshakeKind, ServerConfig, SupportedCipherSuite,
};

use super::{
    probe::probe,
    stream::KtlsStream,
    sys::{self, CryptoInfo},
    Direction, KtlsCipher, KtlsVersion,
};
use crate::net::TcpStream;

/// Initial input buffer of the handshake: one full TLS record (2^14 + 2048 + 5 bytes).
const INCOMING_CAP: usize = 18 * 1024 + 64;
/// Largest input buffer: rustls keeps every record of an unfinished handshake message (up to
/// 64 KiB, e.g. a long client certificate chain) in the buffer, plus one more record header.
const INCOMING_MAX: usize = 64 * 1024 + 4 + 8 * RECORD_HEADER + 18 * 1024;
/// Initial output buffer; grown when rustls asks for more.
const OUTGOING_CAP: usize = 16 * 1024;
/// TLS record header length.
const RECORD_HEADER: usize = 5;

/// What the handshake negotiated, captured before the session moved to the kernel.
#[derive(Debug, Clone)]
pub struct HandshakeInfo {
    /// TLS version.
    pub version: KtlsVersion,
    /// AEAD cipher the kernel runs.
    pub cipher: KtlsCipher,
    /// The negotiated rustls cipher suite.
    pub suite: SupportedCipherSuite,
    /// The ALPN protocol both sides agreed on, if any.
    pub alpn_protocol: Option<Vec<u8>>,
    /// The server name (SNI) the client asked for, lower case, if it sent a valid DNS name.
    pub server_name: Option<String>,
    /// The client's certificate chain, if client authentication ran.
    pub peer_certificates: Option<Vec<CertificateDer<'static>>>,
    /// Full or resumed handshake.
    pub handshake_kind: Option<HandshakeKind>,
}

/// Why [`TcpStream::into_ktls`] failed, with the socket when it is still usable.
///
/// [`into_stream`](Self::into_stream) is `Some` when the failure happened before any byte was
/// read or written (kTLS unavailable, a [`ServerConfig`] kTLS can't run, a direct-only socket):
/// the caller can run userspace TLS on it instead. Once the handshake has started the socket is
/// gone (it is closed with the error).
pub struct KtlsError {
    error: io::Error,
    stream: Option<TcpStream>,
}

impl KtlsError {
    fn before_handshake(error: io::Error, stream: TcpStream) -> Self {
        Self {
            error,
            stream: Some(stream),
        }
    }

    fn failed(error: io::Error) -> Self {
        Self {
            error,
            stream: None,
        }
    }

    /// The error.
    pub fn error(&self) -> &io::Error {
        &self.error
    }

    /// Whether the socket came back untouched (fallback to userspace TLS is possible).
    pub fn is_fallback(&self) -> bool {
        self.stream.is_some()
    }

    /// The untouched socket, if the failure happened before the handshake started.
    pub fn into_stream(self) -> Option<TcpStream> {
        self.stream
    }

    /// The error and the socket, if it came back.
    pub fn into_parts(self) -> (io::Error, Option<TcpStream>) {
        (self.error, self.stream)
    }
}

impl fmt::Debug for KtlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KtlsError")
            .field("error", &self.error)
            .field("fallback", &self.stream.is_some())
            .finish()
    }
}

impl fmt::Display for KtlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "kTLS: {}", self.error)
    }
}

impl std::error::Error for KtlsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl From<KtlsError> for io::Error {
    fn from(e: KtlsError) -> Self {
        e.error
    }
}

fn tls_err(e: rustls::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

/// Whether `cfg` can run on kTLS: checked before the handshake so that a refusal still allows a
/// userspace fallback.
fn check_config(cfg: &ServerConfig) -> io::Result<()> {
    let invalid = |msg: String| Err(io::Error::new(io::ErrorKind::InvalidInput, msg));
    if !cfg.enable_secret_extraction {
        return invalid("ServerConfig::enable_secret_extraction must be true".into());
    }
    if cfg.max_early_data_size != 0 {
        return invalid("ServerConfig::max_early_data_size must be 0 (no 0-RTT under kTLS)".into());
    }
    let support = probe();
    let suites = &cfg.crypto_provider().cipher_suites;
    let mut has_tls12 = false;
    for suite in suites {
        if !support.supports_suite(*suite) {
            return invalid(format!(
                "cipher suite {:?} can't run on this kernel's kTLS ({})",
                suite.suite(),
                support
                    .unavailable_reason()
                    .unwrap_or_else(|| "not a kTLS AEAD suite".into())
            ));
        }
        has_tls12 |= suite.version().version == rustls::ProtocolVersion::TLSv1_2;
    }
    if has_tls12 && !cfg.require_ems {
        return invalid(
            "ServerConfig::require_ems must be true when TLS 1.2 suites are offered".into(),
        );
    }
    Ok(())
}

impl TcpStream {
    /// Run a TLS server handshake with rustls on this socket, then move the session into the
    /// kernel (kTLS) and return the stream that reads and writes plaintext through it.
    ///
    /// Requirements on `cfg`, checked first: `enable_secret_extraction = true`,
    /// `max_early_data_size = 0`, every cipher suite of its crypto provider runnable by the
    /// kernel ([`KtlsSupport::supports_suite`](super::KtlsSupport::supports_suite): the TLS 1.3
    /// AEAD suites and the TLS 1.2 ECDHE AES-GCM / ChaCha20-Poly1305 suites), and
    /// `require_ems = true` when TLS 1.2 suites are offered.
    ///
    /// Errors: if kTLS is unavailable ([`probe`](super::probe)), `cfg` doesn't qualify, the
    /// socket is direct-only or `TCP_ULP "tls"` is refused, the error carries the untouched socket
    /// ([`KtlsError::into_stream`]) for a userspace-TLS fallback. A failure during or after the
    /// handshake closes the socket (best effort: a fatal alert is sent first).
    ///
    /// Cancel safe in the sense that dropping the future closes the socket and leaks nothing.
    pub async fn into_ktls(self, cfg: Arc<ServerConfig>) -> Result<KtlsStream, KtlsError> {
        if self.is_direct() {
            return Err(KtlsError::before_handshake(
                io::Error::new(
                    io::ErrorKind::Unsupported,
                    "kTLS needs a socket fd (direct-only stream)",
                ),
                self,
            ));
        }
        if !self.fd.can_recv_now() || !self.fd.can_send_now() {
            // A ring op still holds the socket (one dropped just before): direct syscalls would
            // race it, and the handshake loop could spin waiting for it.
            return Err(KtlsError::before_handshake(
                io::Error::new(
                    io::ErrorKind::ResourceBusy,
                    "kTLS: a ring read or write is still in flight on the socket",
                ),
                self,
            ));
        }
        let support = probe();
        if !support.is_available() {
            let reason = support
                .unavailable_reason()
                .unwrap_or_else(|| "kTLS unavailable".into());
            return Err(KtlsError::before_handshake(
                io::Error::new(io::ErrorKind::Unsupported, reason),
                self,
            ));
        }
        if let Err(e) = check_config(&cfg) {
            return Err(KtlsError::before_handshake(e, self));
        }
        let conn = match UnbufferedServerConnection::new(cfg) {
            Ok(conn) => conn,
            Err(e) => return Err(KtlsError::before_handshake(tls_err(e), self)),
        };
        if let Err(e) = sys::set_ulp_tls(self.as_raw_fd()) {
            // ENOTCONN: the peer is already gone; userspace TLS can't do better, so this is a
            // plain failure, not a fallback.
            if e.raw_os_error() == Some(libc::ENOTCONN) {
                return Err(KtlsError::failed(e));
            }
            return Err(KtlsError::before_handshake(e, self));
        }
        Handshake::new(self, conn)
            .run()
            .await
            .map_err(KtlsError::failed)
    }
}

/// SNI capture state: the ClientHello is parsed from the raw input before rustls consumes it.
enum Sni {
    Pending,
    Done(Option<String>),
}

struct Handshake {
    io: TcpStream,
    conn: UnbufferedServerConnection,
    incoming: Vec<u8>,
    /// Raw copy of the input while the SNI is pending: rustls rewrites `incoming` in place when
    /// it coalesces a fragmented ClientHello. Handshake only; dropped once the SNI is decided.
    hello: Vec<u8>,
    outgoing: Vec<u8>,
    out_len: usize,
    prefix: Vec<u8>,
    framer: RecordFramer,
    sni: Sni,
    peer_closed: bool,
}

/// Where the raw input stands relative to TLS record boundaries, from the bytes as read (rustls
/// rewrites the buffered bytes in place, so they can't be re-parsed later).
#[derive(Debug, Default)]
struct RecordFramer {
    header: [u8; RECORD_HEADER],
    header_len: usize,
    body_left: usize,
}

impl RecordFramer {
    /// Bytes to read next without crossing a record boundary.
    fn want(&self) -> usize {
        if self.body_left > 0 {
            self.body_left
        } else {
            RECORD_HEADER - self.header_len
        }
    }

    /// Whether the input read so far ends on a record boundary.
    fn at_boundary(&self) -> bool {
        self.body_left == 0 && self.header_len == 0
    }

    /// Account bytes just read; `bytes.len() <= self.want()`.
    fn feed(&mut self, bytes: &[u8]) {
        debug_assert!(bytes.len() <= self.want());
        if self.body_left > 0 {
            self.body_left -= bytes.len();
            return;
        }
        let end = self.header_len + bytes.len();
        self.header[self.header_len..end].copy_from_slice(bytes);
        self.header_len = end;
        if end == RECORD_HEADER {
            self.body_left = u16::from_be_bytes([self.header[3], self.header[4]]) as usize;
            self.header_len = 0;
        }
    }
}

impl Handshake {
    fn new(io: TcpStream, conn: UnbufferedServerConnection) -> Self {
        Self {
            io,
            conn,
            incoming: Vec::with_capacity(INCOMING_CAP),
            hello: Vec::new(),
            outgoing: vec![0; OUTGOING_CAP],
            out_len: 0,
            prefix: Vec::new(),
            framer: RecordFramer::default(),
            sni: Sni::Pending,
            peer_closed: false,
        }
    }

    async fn run(mut self) -> io::Result<KtlsStream> {
        match self.drive().await {
            Ok(()) => self.convert(),
            Err(e) => {
                self.send_alert_best_effort();
                Err(e)
            }
        }
    }

    /// Drive rustls until the handshake is done, its output is on the wire and the input ends on
    /// a record boundary.
    async fn drive(&mut self) -> io::Result<()> {
        loop {
            if let Sni::Pending = self.sni {
                if let Some(name) = parse_client_hello_sni(&self.hello) {
                    self.sni = Sni::Done(name);
                    self.hello = Vec::new();
                }
            }
            let UnbufferedStatus { mut discard, state } =
                self.conn.process_tls_records(&mut self.incoming);
            let mut need_read = false;
            let mut transmit = false;
            let mut done = false;
            match state.map_err(tls_err)? {
                ConnectionState::ReadTraffic(mut traffic) => {
                    // Not expected (reads stop at the Finished record); kept so that plaintext
                    // is never lost if rustls ever reports some.
                    while let Some(record) = traffic.next_record() {
                        let record = record.map_err(tls_err)?;
                        discard += record.discard;
                        self.prefix.extend_from_slice(record.payload);
                    }
                }
                ConnectionState::EncodeTlsData(mut enc) => loop {
                    match enc.encode(&mut self.outgoing[self.out_len..]) {
                        Ok(n) => {
                            self.out_len += n;
                            break;
                        }
                        Err(EncodeError::InsufficientSize(s)) => {
                            let want = self.out_len + s.required_size;
                            self.outgoing.resize(want, 0);
                        }
                        Err(e) => {
                            return Err(io::Error::new(io::ErrorKind::InvalidData, e));
                        }
                    }
                },
                ConnectionState::TransmitTlsData(tx) => {
                    tx.done();
                    transmit = true;
                }
                ConnectionState::BlockedHandshake => need_read = true,
                ConnectionState::WriteTraffic(_) => {
                    // No complete record left in the input. In TLS 1.3 the server may already
                    // send before the client Finished arrived: wait for the handshake to end.
                    if self.conn.is_handshaking() {
                        need_read = true;
                    } else {
                        done = true;
                    }
                }
                ConnectionState::PeerClosed => {
                    if self.conn.is_handshaking() {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "peer sent close_notify during the TLS handshake",
                        ));
                    }
                    // Request then close_notify, all before the handoff: serve the prefix,
                    // then EOF.
                    self.peer_closed = true;
                }
                ConnectionState::Closed => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "TLS connection closed during the handshake",
                    ));
                }
                ConnectionState::ReadEarlyData(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unexpected TLS early data",
                    ));
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unexpected TLS connection state",
                    ));
                }
            }
            if discard > 0 {
                if let Sni::Pending = self.sni {
                    // rustls consumed input before the whole ClientHello was here to parse: the
                    // raw hello is gone, so no SNI rather than a guess.
                    self.sni = Sni::Done(None);
                    self.hello = Vec::new();
                }
                self.incoming.drain(..discard);
            }
            if transmit {
                self.write_out().await?;
            }
            if done {
                if self.peer_closed {
                    // Nothing after close_notify is read; the kernel gets an RX key anyway, its
                    // next read sees whatever follows (normally the FIN).
                    self.incoming.clear();
                    return Ok(());
                }
                if self.framer.at_boundary() {
                    return Ok(());
                }
                // Unreachable with record-sized reads; finish the record for the kernel anyway.
                need_read = true;
            }
            if need_read {
                self.read_in().await?;
            }
        }
    }

    /// One read into the input buffer, never past the end of the current record.
    async fn read_in(&mut self) -> io::Result<()> {
        let want = self.framer.want();
        if self.incoming.capacity() - self.incoming.len() < want {
            if self.incoming.len() + want > INCOMING_MAX {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "TLS handshake message larger than the handshake buffer",
                ));
            }
            self.incoming.reserve_exact(want);
        }
        let len = self.incoming.len();
        loop {
            let spare = &mut self.incoming.spare_capacity_mut()[..want];
            match self.io.try_recv_uninit(spare) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "peer closed the connection during the TLS handshake",
                    ))
                }
                Ok(n) => {
                    // SAFETY: `try_recv_uninit` returned `n`: the kernel initialized the first
                    // `n` bytes of the spare capacity, and `n <= want <= spare capacity`.
                    unsafe { self.incoming.set_len(len + n) };
                    self.framer.feed(&self.incoming[len..]);
                    if let Sni::Pending = self.sni {
                        if self.hello.len() + n > INCOMING_MAX {
                            self.sni = Sni::Done(None);
                            self.hello = Vec::new();
                        } else {
                            self.hello.extend_from_slice(&self.incoming[len..len + n]);
                        }
                    }
                    return Ok(());
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => self.io.readable().await?,
                Err(e) => return Err(e),
            }
        }
    }

    /// Write all pending output records.
    async fn write_out(&mut self) -> io::Result<()> {
        let mut off = 0;
        while off < self.out_len {
            match self.io.try_send(&self.outgoing[off..self.out_len]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => off += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => self.io.writable().await?,
                Err(e) => return Err(e),
            }
        }
        self.out_len = 0;
        Ok(())
    }

    /// After an error, rustls may have queued a fatal alert: send it if the socket takes it now.
    fn send_alert_best_effort(&mut self) {
        let mut out = [0u8; 64];
        let mut len = 0;
        let mut empty: [u8; 0] = [];
        for _ in 0..4 {
            let UnbufferedStatus { state, .. } = self.conn.process_tls_records(&mut empty);
            match state {
                Ok(ConnectionState::EncodeTlsData(mut enc)) => match enc.encode(&mut out[len..]) {
                    Ok(n) => len += n,
                    Err(_) => break,
                },
                Ok(ConnectionState::TransmitTlsData(tx)) => {
                    tx.done();
                    break;
                }
                _ => break,
            }
        }
        if len > 0 {
            let _ = self.io.try_send(&out[..len]);
        }
    }

    /// Hand the session to the kernel.
    fn convert(self) -> io::Result<KtlsStream> {
        let Handshake {
            io,
            conn,
            prefix,
            sni,
            peer_closed,
            ..
        } = self;
        let suite = conn
            .negotiated_cipher_suite()
            .ok_or_else(|| tls_err(rustls::Error::HandshakeNotComplete))?;
        let (version, cipher) = KtlsCipher::of_suite(suite).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                format!("negotiated suite {:?} has no kTLS cipher", suite.suite()),
            )
        })?;
        let info = HandshakeInfo {
            version,
            cipher,
            suite,
            alpn_protocol: conn.alpn_protocol().map(<[u8]>::to_vec),
            server_name: match sni {
                Sni::Done(name) => name,
                Sni::Pending => None,
            },
            peer_certificates: conn
                .peer_certificates()
                .map(|certs| certs.iter().map(|c| c.clone().into_owned()).collect()),
            handshake_kind: conn.handshake_kind(),
        };
        let (secrets, kconn) = conn.dangerous_into_kernel_connection().map_err(tls_err)?;
        let fd = io.as_raw_fd();
        let tx_seq = secrets.tx.0;
        {
            let (seq, ref keys) = secrets.tx;
            let tx = CryptoInfo::new(version, keys, seq)?;
            sys::set_crypto(fd, Direction::Tx, &tx)?;
        }
        {
            let (seq, ref keys) = secrets.rx;
            let rx = CryptoInfo::new(version, keys, seq)?;
            sys::set_crypto(fd, Direction::Rx, &rx)?;
        }
        // `secrets` (rustls zeroizes its key types on drop) and the `CryptoInfo` copies (zeroed
        // in their `Drop`) are gone here.
        drop(secrets);
        if version == KtlsVersion::Tls13 {
            // Decrypt straight into the caller's buffer, betting that the peer doesn't pad
            // (the kernel retries a padded record). An optimisation only: ignore a refusal.
            let _ = sys::set_rx_expect_no_pad(fd);
        }
        Ok(KtlsStream::new(
            io,
            prefix,
            kconn,
            info,
            peer_closed,
            tx_seq,
        ))
    }
}

/// The SNI host name of the ClientHello at the start of `buf` (TLS records, plaintext).
///
/// `None`: not enough bytes yet. `Some(None)`: the hello is complete but has no (valid DNS) SNI,
/// or the input isn't a ClientHello (rustls will reject it). `Some(Some(name))`: the name, lower
/// case. The hello may span several records.
fn parse_client_hello_sni(buf: &[u8]) -> Option<Option<String>> {
    // Reassemble the handshake message from the leading handshake records.
    let mut msg = Vec::new();
    let mut at = 0;
    let mut msg_len = None;
    loop {
        if let Some(len) = msg_len {
            if msg.len() >= 4 + len {
                break;
            }
        }
        let header = buf.get(at..at + RECORD_HEADER)?;
        if header[0] != 22 {
            return Some(None);
        }
        let body_len = u16::from_be_bytes([header[3], header[4]]) as usize;
        let body = buf.get(at + RECORD_HEADER..at + RECORD_HEADER + body_len)?;
        msg.extend_from_slice(body);
        at += RECORD_HEADER + body_len;
        if msg_len.is_none() && msg.len() >= 4 {
            if msg[0] != 1 {
                return Some(None);
            }
            msg_len = Some(u32::from_be_bytes([0, msg[1], msg[2], msg[3]]) as usize);
        }
        if body_len == 0 {
            return Some(None);
        }
    }
    let len = msg_len?;
    Some(sni_from_client_hello(&msg[4..4 + len]))
}

/// SNI from a ClientHello body (after the 4-byte handshake header).
fn sni_from_client_hello(body: &[u8]) -> Option<String> {
    let mut r = Reader(body);
    r.skip(2 + 32)?; // legacy_version, random
    let n = r.u8()? as usize;
    r.skip(n)?; // session id
    let n = r.u16()? as usize;
    r.skip(n)?; // cipher suites
    let n = r.u8()? as usize;
    r.skip(n)?; // compression methods
    let n = r.u16()? as usize;
    let mut exts = Reader(r.take(n)?);
    while !exts.0.is_empty() {
        let ty = exts.u16()?;
        let n = exts.u16()? as usize;
        let data = exts.take(n)?;
        if ty != 0 {
            continue;
        }
        let mut list = Reader(data);
        let n = list.u16()? as usize;
        let mut names = Reader(list.take(n)?);
        while !names.0.is_empty() {
            let kind = names.u8()?;
            let n = names.u16()? as usize;
            let name = names.take(n)?;
            if kind == 0 {
                let name = std::str::from_utf8(name).ok()?;
                let name = DnsName::try_from(name).ok()?;
                return Some(name.to_lowercase_owned().as_ref().to_owned());
            }
        }
        return None;
    }
    None
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.0.len() < n {
            return None;
        }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Some(a)
    }
    fn skip(&mut self, n: usize) -> Option<()> {
        self.take(n).map(|_| ())
    }
    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }
    fn u16(&mut self) -> Option<u16> {
        self.take(2).map(|b| u16::from_be_bytes([b[0], b[1]]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal ClientHello body with the given extensions block.
    fn hello_body(exts: &[u8]) -> Vec<u8> {
        let mut b = vec![3, 3];
        b.extend_from_slice(&[0u8; 32]);
        b.push(0); // session id
        b.extend_from_slice(&[0, 2, 0x13, 0x01]); // one suite
        b.extend_from_slice(&[1, 0]); // null compression
        b.extend_from_slice(&(exts.len() as u16).to_be_bytes());
        b.extend_from_slice(exts);
        b
    }

    fn sni_ext(name: &[u8]) -> Vec<u8> {
        let mut entry = vec![0u8];
        entry.extend_from_slice(&(name.len() as u16).to_be_bytes());
        entry.extend_from_slice(name);
        let mut list = (entry.len() as u16).to_be_bytes().to_vec();
        list.extend_from_slice(&entry);
        let mut ext = vec![0, 0];
        ext.extend_from_slice(&(list.len() as u16).to_be_bytes());
        ext.extend_from_slice(&list);
        ext
    }

    /// Handshake message + records, split into records of at most `rec` body bytes.
    fn records(body: &[u8], rec: usize) -> Vec<u8> {
        let mut msg = vec![1];
        msg.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
        msg.extend_from_slice(body);
        let mut out = Vec::new();
        for chunk in msg.chunks(rec) {
            out.extend_from_slice(&[22, 3, 1]);
            out.extend_from_slice(&(chunk.len() as u16).to_be_bytes());
            out.extend_from_slice(chunk);
        }
        out
    }

    #[test]
    fn framer_never_reads_past_a_record() {
        let mut f = RecordFramer::default();
        assert!(f.at_boundary());
        assert_eq!(f.want(), 5);
        f.feed(&[22, 3, 1]);
        assert_eq!(f.want(), 2);
        assert!(!f.at_boundary());
        f.feed(&[0x01, 0x00]);
        assert_eq!(f.want(), 256);
        f.feed(&[0; 200]);
        assert_eq!(f.want(), 56);
        f.feed(&[0; 56]);
        assert!(f.at_boundary());
        // An empty record ends at its header.
        f.feed(&[23, 3, 3, 0, 0]);
        assert!(f.at_boundary());
        assert_eq!(f.want(), 5);
    }

    #[test]
    fn sni_parsed_from_one_and_many_records() {
        let mut exts = vec![0, 0x10, 0, 0]; // an empty ALPN-typed extension first
        exts.extend_from_slice(&sni_ext(b"Example.COM"));
        let body = hello_body(&exts);
        for rec in [16384, 7, 1] {
            let wire = records(&body, rec);
            assert_eq!(
                parse_client_hello_sni(&wire),
                Some(Some("example.com".into())),
                "record size {rec}"
            );
            // Any strict prefix is "need more".
            assert_eq!(parse_client_hello_sni(&wire[..wire.len() - 1]), None);
        }
    }

    #[test]
    fn sni_absent_invalid_or_not_a_hello() {
        assert_eq!(
            parse_client_hello_sni(&records(&hello_body(&[]), 100)),
            Some(None)
        );
        assert_eq!(
            parse_client_hello_sni(&records(&hello_body(&sni_ext(b"10.0.0.1")), 100)),
            Some(None)
        );
        assert_eq!(
            parse_client_hello_sni(&records(&hello_body(&sni_ext(b"bad name")), 100)),
            Some(None)
        );
        assert_eq!(parse_client_hello_sni(&[23, 3, 3, 0, 1, 0]), Some(None));
        assert_eq!(parse_client_hello_sni(&[]), None);
        // Truncated extensions inside a complete message: no SNI, no panic.
        let mut body = hello_body(&sni_ext(b"a.b"));
        body.truncate(body.len() - 2);
        assert_eq!(parse_client_hello_sni(&records(&body, 100)), Some(None));
    }
}
