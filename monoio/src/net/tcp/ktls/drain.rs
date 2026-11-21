//! Keeping a kTLS socket open until the kernel has handed every record to TCP (issue #1390).
//!
//! A `send` on a kTLS socket encrypts the plaintext into records and pushes them into TCP. When
//! TCP's send buffer fills in the middle of that push (a non-blocking send gets `EAGAIN` from
//! TCP), the kernel keeps the encrypted rest outside TCP (`tx_list`, `partially_sent_record`),
//! still reports every byte as sent, and pushes the rest from a work item once TCP has room. Two
//! things lose those bytes:
//! - `close` (`tls_sk_proto_close`): it cancels that work, tries one more non-blocking push
//!   (the flags of the original `send`) and frees whatever TCP did not take. The peer gets a
//!   cut record, then FIN.
//! - `shutdown(SHUT_WR)`: TCP queues the FIN behind what it has, so the later push fails with
//!   `EPIPE`.
//!
//! The kernel offers no flag for "records still held". It does give both sides of a ledger:
//! TCP's byte count ([`sys::tcp_tx`]: acknowledged + `SIOCOUTQ`) and the number of records it
//! built ([`sys::tx_rec_seq`]). Each record is its plaintext plus a fixed overhead per version
//! and cipher. So when TCP has taken `plaintext + records * overhead` bytes since the transmit
//! key went in, nothing is held. [`KtlsStream`](super::KtlsStream) waits for that before
//! `SHUT_WR`, and on drop lets a task keep the socket open until then (bounded) before closing.
//!
//! There is no event for "TCP took the rest": the kernel pushes from its work item, and TCP
//! raises no writable event for that. So the wait re-checks on a timer: 1 ms, doubling up to
//! 50 ms. Without a timer in the runtime it does not wait (the old behaviour).
//!
//! Anything that can't be read or doesn't add up counts as "nothing held": the stream closes as
//! it did before, it never waits on a guess.
//!
//! The drop linger (issues #1392, #1393):
//! - Each lingering socket keeps an fd, which counts against `RLIMIT_NOFILE` (the kernel's own
//!   orphans are capped by `tcp_max_orphans`, these are not). A runtime keeps at most
//!   [`DROP_LINGER_MAX`] sockets lingering with records held and at most
//!   [`DROP_LINGER_SHUT_MAX`] lingering after `SHUT_WR` (below) at once, so at most 512 fds; a
//!   stream dropped beyond its budget closes at once, as before the linger existed (its held
//!   records can be lost).
//! - `close` with unread receive data sends RST instead of FIN and drops TCP's send queue. A
//!   peer's close_notify or pipelined request during the linger would do that, so the linger
//!   reads and discards what arrives (readiness, then a non-blocking `recvmsg` into a scratch
//!   buffer of its own), and once more right before the close.
//!
//! Every close, not only one with records held (issue #1394): data that reaches a closed socket
//! makes the kernel answer RST as well (and drop what TCP still had to send), and after `SHUT_WR`
//! our last records and the FIN typically sit unacknowledged in TCP while the peer answers our
//! close_notify with its own. So a dropped stream ([`close`]):
//! 1. with records held, lingers until TCP has them (as above);
//! 2. then shuts the write side (if `poll_shutdown` did not) and lingers, discarding, until the
//!    peer's end of stream, so the close never meets unread or later data. Skipped when the
//!    peer's close_notify or end of stream was read already: nothing but a FIN can come then;
//! 3. one deadline bounds both (`SO_LINGER` seconds, else [`DROP_LINGER`]). Where no task can
//!    linger (its phase's budget full, no timer, outside a runtime, runtime shutdown) the stream
//!    discards what is readable now and closes at once. `SO_LINGER` 0 is an abortive close: at once, nothing
//!    discarded.
//!
//! The two phases have separate budgets (KTLS-LINGER-BUDGET): peers that never send their FIN
//! (dead keep-alive clients) keep step 2 going until the deadline and can fill its budget, but
//! never the one of step 1, so a stream dropped with records held still lingers until TCP has
//! them. When step 1 ends with step 2's budget full, the socket closes at once instead (after
//! the last discard): TCP has the records by then, and the close sends the FIN behind them; only
//! data the peer sends after that close can still reset it.
//!
//! A TLS 1.3 KeyUpdate from the peer pauses the kernel's decryption (`EKEYEXPIRED`) until the
//! next receive key is set. The linger keeps the stream's rustls key schedule ([`RxRekey`]) and
//! sets that key itself, so the discarding goes on.

use std::{
    cell::Cell,
    future::Future,
    io,
    mem::MaybeUninit,
    os::fd::RawFd,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use rustls::{kernel::KernelConnection, server::ServerConnectionData};

use super::{sys, KtlsCipher, KtlsVersion};
use crate::{
    io::Interest,
    net::TcpStream,
    time::{Instant, Sleep},
};

/// First re-check delay.
const FIRST_STEP: Duration = Duration::from_millis(1);
/// Longest re-check delay.
const MAX_STEP: Duration = Duration::from_millis(50);
/// How long a dropped stream keeps its socket open for the kernel to hand its records to TCP
/// when `SO_LINGER` is off. A peer that reads nothing for this long loses the rest, as with a
/// peer that never reads.
pub(super) const DROP_LINGER: Duration = Duration::from_secs(30);
/// Most sockets one runtime (one thread, so one worker of the multi-thread runtime) keeps
/// lingering at once with records held; a dropped stream beyond that closes at once (#1392).
pub(super) const DROP_LINGER_MAX: usize = 256;
/// Most sockets one runtime keeps lingering at once after `SHUT_WR`, waiting for the peer's
/// FIN: a budget of its own, so that peers which never send one can't take the room of streams
/// with records held (KTLS-LINGER-BUDGET).
pub(super) const DROP_LINGER_SHUT_MAX: usize = 256;
/// Scratch buffer of a lingering socket for the data it discards: one full record, so that each
/// `recvmsg` takes a whole record (data or control) at once.
const DISCARD_BUF: usize = 16 * 1024 + 256;
/// Most `recvmsg` calls of one discard round (about 1 MiB): per poll of the linger task, and in
/// the last pass before the close, so a peer that keeps sending can't hold the thread or the
/// close up.
const DISCARD_CALLS: usize = 64;

thread_local! {
    /// Sockets lingering on this thread's runtime with records held (each holds a
    /// [`LingerSlot`] of [`Phase::Held`]).
    static LINGERING_HELD: Cell<usize> = const { Cell::new(0) };
    /// Sockets lingering on this thread's runtime after `SHUT_WR` ([`Phase::Shut`]).
    static LINGERING_SHUT: Cell<usize> = const { Cell::new(0) };
    /// The caps of the two: [`DROP_LINGER_MAX`] and [`DROP_LINGER_SHUT_MAX`], lowered by tests.
    static LINGER_MAX: Cell<(usize, usize)> =
        const { Cell::new((DROP_LINGER_MAX, DROP_LINGER_SHUT_MAX)) };
}

/// What a lingering socket waits for; each has its own budget per runtime.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Phase {
    /// TCP to take the records the kernel holds.
    Held,
    /// After `SHUT_WR`: the peer's end of stream.
    Shut,
}

impl Phase {
    fn count(self) -> &'static std::thread::LocalKey<Cell<usize>> {
        match self {
            Phase::Held => &LINGERING_HELD,
            Phase::Shut => &LINGERING_SHUT,
        }
    }

    fn max(self) -> usize {
        let (held, shut) = LINGER_MAX.with(Cell::get);
        match self {
            Phase::Held => held,
            Phase::Shut => shut,
        }
    }
}

/// One of this thread's lingering sockets in the budget of its [`Phase`], released when dropped
/// (the linger task ends, or the runtime drops the task). Tasks of a runtime are dropped on its
/// thread, so the release counts against the same thread's count.
struct LingerSlot(Phase);

impl LingerSlot {
    /// `None` when this thread's runtime already has its cap of sockets lingering in `phase`.
    fn take(phase: Phase) -> Option<Self> {
        let max = phase.max();
        phase.count().with(|n| {
            (n.get() < max).then(|| {
                n.set(n.get() + 1);
                Self(phase)
            })
        })
    }

    /// The held records are in TCP: moves this socket to the budget of [`Phase::Shut`] (a no-op
    /// when it is there already). `false` when that budget is full; this slot stays as it is.
    fn move_to_shut(&mut self) -> bool {
        if self.0 == Phase::Shut {
            return true;
        }
        match Self::take(Phase::Shut) {
            Some(shut) => {
                // Drops the `Held` slot: its budget gets the room back.
                *self = shut;
                true
            }
            None => false,
        }
    }
}

impl Drop for LingerSlot {
    fn drop(&mut self) {
        // `try_with`: a task dropped while the thread's locals are torn down has nothing to
        // count against any more.
        let _ = self
            .0
            .count()
            .try_with(|n| n.set(n.get().saturating_sub(1)));
    }
}

/// Sockets lingering on this thread's runtime, both phases (tests).
#[cfg(test)]
pub(super) fn lingering() -> usize {
    LINGERING_HELD.with(Cell::get) + LINGERING_SHUT.with(Cell::get)
}

/// Sockets lingering on this thread's runtime with records held (tests).
#[cfg(test)]
pub(super) fn lingering_held() -> usize {
    LINGERING_HELD.with(Cell::get)
}

/// Sockets lingering on this thread's runtime after `SHUT_WR` (tests).
#[cfg(test)]
pub(super) fn lingering_shut() -> usize {
    LINGERING_SHUT.with(Cell::get)
}

/// Sets this thread's cap of lingering sockets, the same for both phases (tests;
/// [`DROP_LINGER_MAX`] and [`DROP_LINGER_SHUT_MAX`] by default).
#[cfg(test)]
pub(super) fn set_linger_max(max: usize) {
    LINGER_MAX.with(|m| m.set((max, max)));
}

/// Restores this thread's caps of lingering sockets to [`DROP_LINGER_MAX`] and
/// [`DROP_LINGER_SHUT_MAX`] (tests).
#[cfg(test)]
pub(super) fn reset_linger_max() {
    LINGER_MAX.with(|m| m.set((DROP_LINGER_MAX, DROP_LINGER_SHUT_MAX)));
}

/// Bytes a record adds to its plaintext on the wire (`prot->overhead_size`): the 5-byte header
/// and the 16-byte tag; TLS 1.2 AES-GCM adds an 8-byte explicit nonce, TLS 1.3 the 1-byte inner
/// content type. The kernel pads no transmitted TLS 1.3 record.
pub(super) fn record_overhead(version: KtlsVersion, cipher: KtlsCipher) -> u64 {
    match (version, cipher) {
        (KtlsVersion::Tls13, _) => 5 + 16 + 1,
        (KtlsVersion::Tls12, KtlsCipher::Chacha20Poly1305) => 5 + 16,
        (KtlsVersion::Tls12, KtlsCipher::Aes128Gcm | KtlsCipher::Aes256Gcm) => 5 + 8 + 16,
    }
}

/// What the kernel was given to send since the transmit key went in.
#[derive(Debug)]
pub(super) struct TxLedger {
    cipher: KtlsCipher,
    overhead: u64,
    /// TCP's count ([`sys::TcpTx::queued`]) when the key went in: the handshake bytes.
    tcp_base: u64,
    /// Plaintext the kernel took (data and control records).
    plain: u64,
    /// Records built under earlier transmit keys (TLS 1.3 KeyUpdate).
    records_done: u64,
    /// The record sequence number the current transmit key started at.
    key_seq0: u64,
}

impl TxLedger {
    /// Right after the transmit key went in at sequence `seq0`, before any kTLS send. `None`
    /// when TCP's counters can't be read: then nothing waits.
    pub(super) fn new(
        fd: RawFd,
        version: KtlsVersion,
        cipher: KtlsCipher,
        seq0: u64,
    ) -> Option<Self> {
        let tcp = sys::tcp_tx(fd).ok()?;
        Some(Self {
            cipher,
            overhead: record_overhead(version, cipher),
            tcp_base: tcp.queued,
            plain: 0,
            records_done: 0,
            key_seq0: seq0,
        })
    }

    /// A send took `n` bytes of plaintext.
    pub(super) fn sent(&mut self, n: usize) {
        self.plain = self.plain.saturating_add(n as u64);
    }

    /// Records built under the current key so far.
    fn key_records(&self, fd: RawFd) -> std::io::Result<u64> {
        Ok(sys::tx_rec_seq(fd, self.cipher)?.saturating_sub(self.key_seq0))
    }

    /// Before installing a new transmit key: the records of the current one, for
    /// [`key_installed`](Self::key_installed).
    pub(super) fn before_rekey(&self, fd: RawFd) -> std::io::Result<u64> {
        self.key_records(fd)
    }

    /// The new transmit key went in at sequence `seq0`; `records` from
    /// [`before_rekey`](Self::before_rekey).
    pub(super) fn key_installed(&mut self, records: u64, seq0: u64) {
        self.records_done = self.records_done.saturating_add(records);
        self.key_seq0 = seq0;
    }

    /// The TCP count at which every byte sent so far is in TCP. `None`: nothing to wait for
    /// (nothing sent, or the kernel's record count can't be read).
    pub(super) fn target(&self, fd: RawFd) -> Option<DrainTarget> {
        if self.plain == 0 {
            return None;
        }
        let records = self.records_done.saturating_add(self.key_records(fd).ok()?);
        Some(DrainTarget {
            tcp_base: self.tcp_base,
            wire: self
                .plain
                .saturating_add(records.saturating_mul(self.overhead)),
        })
    }

    /// TCP bytes since the key went in, and whether the connection can still deliver them (test
    /// hook: the ledger must balance exactly once everything is in TCP).
    #[cfg(test)]
    pub(super) fn balance(&self, fd: RawFd) -> (u64, u64) {
        let tcp = sys::tcp_tx(fd).unwrap();
        let target = self.target(fd).map_or(0, |t| t.wire);
        (tcp.queued.wrapping_sub(self.tcp_base), target)
    }
}

/// Where TCP's count must get to.
#[derive(Clone, Copy, Debug)]
pub(super) struct DrainTarget {
    tcp_base: u64,
    /// Bytes of every record built so far.
    wire: u64,
}

impl DrainTarget {
    /// A target TCP never reaches while the connection is open (tests of the bounds).
    #[cfg(test)]
    pub(super) fn never() -> Self {
        Self {
            tcp_base: 0,
            wire: u64::MAX,
        }
    }

    /// `bytes` past what TCP has taken on `fd` so far (tests of the phases).
    #[cfg(test)]
    pub(super) fn ahead(fd: RawFd, bytes: u64) -> Self {
        Self {
            tcp_base: sys::tcp_tx(fd).unwrap().queued,
            wire: bytes,
        }
    }

    /// TCP has every record, or can't deliver anything anymore (closed, reset, or an error
    /// pending that fails the kernel's later pushes), or can't be asked. The count is a lower
    /// bound ([`sys::tcp_tx_at_most`]): ACKs arriving meanwhile only delay the answer to the next
    /// check, never make it early.
    pub(super) fn reached(&self, fd: RawFd) -> bool {
        match sys::tcp_tx_at_most(fd) {
            Ok(tcp) => !tcp.open || tcp.queued.wrapping_sub(self.tcp_base) >= self.wire,
            Err(_) => true,
        }
    }
}

/// Whether this thread's runtime can keep a socket open in a task: it has a timer, so that
/// [`DrainWait`] can wait, and it is not shutting its tasks down (a task spawned then would be
/// cancelled at once, see [`crate::runtime::shutting_down`]; the socket is closed here instead).
pub(super) fn can_wait() -> bool {
    crate::runtime::in_runtime()
        && !crate::runtime::shutting_down()
        && crate::time::driver::Handle::try_current().is_some()
}

/// Waits until a [`DrainTarget`] is reached (or a deadline passes), re-checking on a timer.
pub(super) struct DrainWait {
    target: DrainTarget,
    deadline: Option<Instant>,
    step: Duration,
    sleep: Option<Pin<Box<Sleep>>>,
}

impl DrainWait {
    pub(super) fn new(target: DrainTarget, deadline: Option<Instant>) -> Self {
        Self {
            target,
            deadline,
            step: FIRST_STEP,
            sleep: None,
        }
    }

    /// `Ready` once the target is reached, the deadline passed, or there is no timer to wait
    /// with.
    pub(super) fn poll(&mut self, fd: RawFd, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            if let Some(sleep) = self.sleep.as_mut() {
                std::task::ready!(sleep.as_mut().poll(cx));
                self.sleep = None;
                self.step = (self.step * 2).min(MAX_STEP);
            }
            if self.target.reached(fd) || self.deadline.is_some_and(|d| Instant::now() >= d) {
                return Poll::Ready(());
            }
            if !can_wait() {
                return Poll::Ready(());
            }
            self.sleep = Some(Box::pin(crate::time::sleep(self.step)));
        }
    }
}

/// The dropped stream's receive key schedule, for a TLS 1.3 KeyUpdate from the peer during the
/// linger (#1394).
pub(super) struct RxRekey {
    kconn: KernelConnection<ServerConnectionData>,
    version: KtlsVersion,
}

impl RxRekey {
    pub(super) fn new(kconn: KernelConnection<ServerConnectionData>, version: KtlsVersion) -> Self {
        Self { kconn, version }
    }
}

/// Sets the next receive key (`update_rx_secret`, `TLS_RX`) on `fd`, right after the kernel
/// paused its receive side on a KeyUpdate record. The secrets and the `CryptoInfo` built from
/// them wipe their key bytes when dropped at the end of this function.
pub(super) fn set_next_rx_key(
    kconn: &mut KernelConnection<ServerConnectionData>,
    version: KtlsVersion,
    fd: RawFd,
) -> io::Result<()> {
    let (seq, secrets) = kconn
        .update_rx_secret()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("kTLS: rustls: {e}")))?;
    let info = sys::CryptoInfo::new(version, &secrets, seq)?;
    sys::set_crypto(fd, super::Direction::Rx, &info)
}

/// Reads and discards what arrives on a lingering socket, so that its close sends FIN and not
/// RST (#1393, #1394). Owns its scratch buffer: plain non-blocking `recvmsg`, no ring op.
struct Discard {
    /// Allocated at the first receive: most lingering sockets never get anything.
    buf: Option<Box<[MaybeUninit<u8>]>>,
    /// Still reading: not at end of stream, and no error yet.
    reading: bool,
    /// The last `recvmsg` returned 0: another 0 right after it is the end of stream.
    empty_before: bool,
    /// Sets the next receive key after a peer KeyUpdate; `None`: reading stops there.
    rekey: Option<RxRekey>,
}

/// What one [`Discard::recv`] got.
enum Got {
    /// Data or a record, or a first 0 (an empty record), or a new receive key: receive again.
    Again,
    /// Nothing there now (`WouldBlock`), or reading stopped.
    Nothing,
}

impl Discard {
    fn new(rekey: Option<RxRekey>) -> Self {
        Self {
            buf: None,
            reading: true,
            empty_before: false,
            rekey,
        }
    }

    /// One `recvmsg` of any record type (the control message buffer is there, so a control
    /// record does not fail with `EIO`). With `readiness`, through the socket's cached readiness
    /// (`try_io`), which a `WouldBlock` clears.
    fn recv(&mut self, fd: RawFd, io: &TcpStream, readiness: bool) -> Result<Got, Broken> {
        let buf = self
            .buf
            .get_or_insert_with(|| Box::new_uninit_slice(DISCARD_BUF));
        let res = if readiness {
            io.try_io(Interest::READABLE, || sys::recv_record(fd, buf))
        } else {
            sys::recv_record(fd, buf)
        };
        match res {
            // The kernel also returns 0 (no cmsg) for an empty application-data record followed
            // by a record of another type, which it leaves queued (as in `KtlsStream::poll_read`):
            // ask once more. A real end of stream returns 0 again at once.
            Ok((0, _)) if !self.empty_before => {
                self.empty_before = true;
                Ok(Got::Again)
            }
            Ok((0, _)) => {
                // End of stream: nothing more can arrive (and the read readiness stays set).
                self.reading = false;
                Ok(Got::Nothing)
            }
            Ok(_) => {
                self.empty_before = false;
                Ok(Got::Again)
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.empty_before = false;
                Ok(Got::Nothing)
            }
            // TLS 1.3 KeyUpdate from the peer (the kernel returns this only after it found one
            // and handed the record out): it stops decrypting until the next receive key is set.
            // The transmit side is unaffected. Without the key (no key schedule, or it fails)
            // what arrives from now on stays unread, and the close sends RST.
            Err(e) if e.raw_os_error() == Some(libc::EKEYEXPIRED) => {
                self.empty_before = false;
                let rekeyed = self
                    .rekey
                    .as_mut()
                    .is_some_and(|r| set_next_rx_key(&mut r.kconn, r.version, fd).is_ok());
                if rekeyed {
                    Ok(Got::Again)
                } else {
                    self.reading = false;
                    Ok(Got::Nothing)
                }
            }
            // A socket error (the receive returned and so cleared `sk_err`, which the drain
            // check looks for), a bad record (kTLS set `sk_err`) or a reset: TCP can't deliver
            // what the kernel holds any more.
            Err(_) => {
                self.reading = false;
                Err(Broken)
            }
        }
    }

    /// Discards what is readable now and waits for more (the read readiness). `Ok(false)`: the
    /// readiness poll could not be armed, nothing wakes the task for new data; the caller
    /// re-polls on a timer. `Err`: the connection is broken, stop lingering.
    fn poll(&mut self, io: &TcpStream, cx: &mut Context<'_>) -> Result<bool, Broken> {
        use std::os::fd::AsRawFd;
        let fd = io.as_raw_fd();
        // At most this many receives per poll (the coop budget may be unlimited): a peer that
        // keeps sending can't hold the thread.
        for _ in 0..DISCARD_CALLS {
            if !self.reading {
                return Ok(true);
            }
            match io.poll_read_ready(cx) {
                Poll::Pending => return Ok(true),
                // The poll could not be armed (SQ full) or ended with an error: the next poll,
                // on the drain timer or the caller's retry, arms a new one.
                Poll::Ready(Err(_)) => return Ok(false),
                Poll::Ready(Ok(_)) => {
                    self.recv(fd, io, true)?;
                }
            }
        }
        cx.waker().wake_by_ref();
        Ok(true)
    }

    /// The last pass, right before the close: discards what is there now, without waiting.
    fn last(&mut self, io: &TcpStream) {
        use std::os::fd::AsRawFd;
        let fd = io.as_raw_fd();
        for _ in 0..DISCARD_CALLS {
            if !self.reading || !matches!(self.recv(fd, io, false), Ok(Got::Again)) {
                return;
            }
        }
    }
}

/// The connection can't deliver anything any more ([`Discard::recv`]).
#[derive(Debug)]
struct Broken;

/// How a dropped stream left its socket ([`close`]).
pub(super) struct Closing {
    /// Where TCP's count must get to: the kernel may still hold records. `None`: nothing to wait
    /// for (nothing sent, or the count can't be read).
    pub(super) target: Option<DrainTarget>,
    /// `SHUT_WR` is done (`poll_shutdown`).
    pub(super) shut: bool,
    /// The peer's close_notify was read: only its FIN can follow.
    pub(super) peer_done: bool,
    /// For a peer KeyUpdate while lingering.
    pub(super) rekey: Option<RxRekey>,
}

/// `shutdown(SHUT_WR)`: our FIN goes behind what TCP holds.
fn shut_wr(fd: RawFd) -> io::Result<()> {
    // SAFETY: `shutdown(2)` on a socket fd the caller keeps open; no memory is passed.
    if unsafe { libc::shutdown(fd, libc::SHUT_WR) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Dropping a stream: closes `io` so that the peer gets every record and a FIN, not an RST
/// (module docs, issues #1390, #1392–#1394). When the kernel still holds records, a task keeps
/// the socket open until TCP has them; then (or at once when nothing is held) the write side is
/// shut and the task discards what the peer sends until its end of stream. One deadline
/// (`SO_LINGER` seconds, else [`DROP_LINGER`]) bounds the task. Closes at once, after discarding
/// what is readable, when the peer already ended its side, outside a runtime, without a timer,
/// while the runtime shuts its tasks down, or with the budget of its phase full on this runtime
/// ([`DROP_LINGER_MAX`] sockets lingering with records held, [`DROP_LINGER_SHUT_MAX`] after
/// `SHUT_WR`; with records held, the second is checked once TCP has them); with `SO_LINGER` 0
/// (an abortive close) at once without discarding.
///
/// Returns whether a task keeps the socket open (`false`: `io` was closed here). Either way `io`
/// is closed exactly once: dropped here, or moved into the task and dropped when it ends or is
/// dropped.
pub(super) fn close(io: TcpStream, closing: Closing) -> bool {
    use std::os::fd::AsRawFd;
    let Closing {
        target,
        shut,
        peer_done,
        rekey,
    } = closing;
    let fd = io.as_raw_fd();
    let linger = match sys::linger(fd) {
        Ok(Some(0)) => return false,
        Ok(Some(secs)) => Duration::from_secs(secs.into()),
        _ => DROP_LINGER,
    };
    let mut discard = Discard::new(rekey);
    let target = target.filter(|t| !t.reached(fd));
    if target.is_none() {
        // Nothing held: what arrived goes now. After the peer's close_notify or end of stream
        // nothing but a FIN can come, so the close sends FIN.
        discard.last(&io);
        if peer_done || !discard.reading {
            return false;
        }
    }
    let slot = if can_wait() {
        let phase = if target.is_some() {
            Phase::Held
        } else {
            Phase::Shut
        };
        let slot = LingerSlot::take(phase);
        #[cfg(feature = "debug")]
        {
            if slot.is_none() {
                tracing::debug!(
                    fd,
                    ?phase,
                    max = phase.max(),
                    "kTLS: too many sockets lingering on this runtime; closing at once, records \
                     the kernel still holds or data the peer still sends can make the close an \
                     RST"
                );
            }
        }
        slot
    } else {
        None
    };
    let Some(slot) = slot else {
        if target.is_some() {
            discard.last(&io);
        }
        return false;
    };
    let deadline = Instant::now() + linger;
    let mut held = target.map(|t| DrainWait::new(t, Some(deadline)));
    let mut shut = shut;
    if held.is_none() && !shut {
        if shut_wr(fd).is_err() {
            // Not connected any more: nothing to deliver, nothing to wait for.
            return false;
        }
        shut = true;
    }
    let mut lingering = Lingering { io, discard, slot };
    // Re-polls when the read readiness could not be armed (`Discard::poll`).
    let mut retry: Option<Pin<Box<Sleep>>> = None;
    let mut until: Option<Pin<Box<Sleep>>> = None;
    // Detached, and owning nothing but the socket, its scratch buffer, the receive key schedule
    // and its slot (`Lingering`, whose drop discards once more and closes). Where it ends:
    // - the deadline passes, the connection breaks, or after the held records the peer's end of
    //   stream is read (or reading stops): the socket is closed here;
    // - the runtime is dropped: `Context::shutdown_tasks` drops the task with the others, which
    //   closes the socket (after the same last discard). A stream dropped during that shutdown does not get here (`can_wait`).
    //   A multi-thread worker (`multi_thread::compat`) aborts its tasks while its ring still
    //   runs, so a stream dropped by that abort lingers in a local task until the worker's
    //   runtime is dropped, right after every worker finished;
    // - the stream was moved here from another thread's runtime (`TcpStream` is `Send`): the
    //   task runs on this thread's runtime and uses the fd number (`getsockopt`, `ioctl`,
    //   `recvmsg`, `shutdown`, `setsockopt(TLS_RX)`; `io` keeps the fd open), this runtime's
    //   timer and its read readiness, whose poll moves to this ring (`driver/readiness.rs`,
    //   "Threads"). Dropping `io` here is the same cross-thread drop as without the linger
    //   (`SharedFd`: the readiness polls and fixed slot on the socket's own ring are released
    //   there at its next round, or go with that ring; until then they keep the file, so the
    //   FIN waits for that ring).
    drop(crate::spawn(async move {
        std::future::poll_fn(|cx| {
            let Lingering { io, discard, slot } = &mut lingering;
            let armed = match discard.poll(io, cx) {
                Ok(armed) => armed,
                Err(Broken) => return Poll::Ready(()),
            };
            if let Some(wait) = held.as_mut() {
                std::task::ready!(wait.poll(fd, cx));
                held = None;
                // TCP has the records (or can't deliver them, or the time is up).
                if peer_done || !can_wait() || Instant::now() >= deadline {
                    return Poll::Ready(());
                }
                // Waiting for the peer's FIN counts against the other budget: with that full,
                // close now (the FIN goes behind the records, which TCP has).
                if !slot.move_to_shut() {
                    #[cfg(feature = "debug")]
                    tracing::debug!(
                        fd,
                        max = Phase::Shut.max(),
                        "kTLS: too many sockets lingering after SHUT_WR on this runtime; closing \
                         at once, data the peer still sends can make the close an RST"
                    );
                    return Poll::Ready(());
                }
                if !shut {
                    if shut_wr(fd).is_err() {
                        return Poll::Ready(());
                    }
                    shut = true;
                }
            }
            if !discard.reading {
                return Poll::Ready(());
            }
            if armed {
                retry = None;
            } else {
                let sleep = retry.get_or_insert_with(|| Box::pin(crate::time::sleep(MAX_STEP)));
                if sleep.as_mut().poll(cx).is_ready() {
                    retry = None;
                    cx.waker().wake_by_ref();
                }
            }
            until
                .get_or_insert_with(|| Box::pin(crate::time::sleep_until(deadline)))
                .as_mut()
                .poll(cx)
        })
        .await;
        drop(lingering);
    }));
    true
}

/// A socket kept open by the linger task. Dropped when the task ends or when the runtime drops
/// the task: either way it discards what is readable right before the close (`io` drops first,
/// then the slot, which gives the room back to the budget of the phase it is in).
struct Lingering {
    io: TcpStream,
    discard: Discard,
    slot: LingerSlot,
}

impl Drop for Lingering {
    fn drop(&mut self) {
        // Plain non-blocking `recvmsg` into the discard's own buffer: fine in a drop, also while
        // the runtime shuts down.
        self.discard.last(&self.io);
    }
}

/// [`close`] of a socket with records held up to `target` (tests of the linger's bounds).
#[cfg(test)]
pub(super) fn linger_close(io: TcpStream, target: DrainTarget) -> bool {
    close(
        io,
        Closing {
            target: Some(target),
            shut: false,
            peer_done: false,
            rekey: None,
        },
    )
}
