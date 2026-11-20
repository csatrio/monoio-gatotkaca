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

use std::{
    future::Future,
    os::fd::RawFd,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use super::{sys, KtlsCipher, KtlsVersion};
use crate::{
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

/// Dropping a stream: when the kernel still holds records of `io`, keep the socket open in a
/// task until TCP has them (at most `SO_LINGER` seconds, else [`DROP_LINGER`]), then close it.
/// Closes at once when nothing is held, with `SO_LINGER` set to 0 (an abortive close), outside a
/// runtime, without a timer, or while the runtime shuts its tasks down.
pub(super) fn close_when_drained(io: TcpStream, ledger: Option<&TxLedger>) {
    use std::os::fd::AsRawFd;
    if let Some(target) = ledger.and_then(|l| l.target(io.as_raw_fd())) {
        linger_close(io, target);
    }
}

/// [`close_when_drained`] once the target is known. Returns whether a task keeps the socket
/// open (`false`: `io` was closed here).
pub(super) fn linger_close(io: TcpStream, target: DrainTarget) -> bool {
    use std::os::fd::AsRawFd;
    let fd = io.as_raw_fd();
    if target.reached(fd) || !can_wait() {
        return false;
    }
    let linger = match sys::linger(fd) {
        Ok(Some(0)) => return false,
        Ok(Some(secs)) => Duration::from_secs(secs.into()),
        _ => DROP_LINGER,
    };
    let mut wait = DrainWait::new(target, Some(Instant::now() + linger));
    // Detached, and owning nothing but the socket. Where it ends:
    // - the target is reached or the deadline passes: the socket is closed here;
    // - the runtime is dropped: `Context::shutdown_tasks` drops the task with the others, which
    //   closes the socket. A stream dropped during that shutdown does not get here (`can_wait`).
    //   A multi-thread worker (`multi_thread::compat`) aborts its tasks while its ring still
    //   runs, so a stream dropped by that abort lingers in a local task until the worker's
    //   runtime is dropped, right after every worker finished;
    // - the stream was moved here from another thread's runtime (`TcpStream` is `Send`): the
    //   task runs on this thread's runtime and uses only the fd number (`getsockopt`, `ioctl`;
    //   `io` keeps the fd open) and this runtime's timer. Dropping `io` here is the same
    //   cross-thread drop as without the linger (`SharedFd`: the readiness polls and fixed slot
    //   on the socket's own ring are released there at its next round, or go with that ring;
    //   until then they keep the file, so the FIN waits for that ring).
    drop(crate::spawn(async move {
        std::future::poll_fn(|cx| wait.poll(fd, cx)).await;
        drop(io);
    }));
    true
}
