//! Raw kTLS syscalls: `TCP_ULP`, the `SOL_TLS` crypto setsockopts and the record-typed
//! `recvmsg`/`sendmsg` calls. Direct non-blocking syscalls only, no io_uring ops.

use std::{
    io::{self, IoSlice},
    mem::{self, MaybeUninit},
    os::fd::RawFd,
    sync::atomic::{compiler_fence, Ordering},
};

use libc::{c_int, c_void, socklen_t};

use super::{Direction, KtlsCipher, KtlsVersion, RecordType};

/// `TLS_RX_EXPECT_NO_PAD` from `linux/tls.h`.
const TLS_RX_EXPECT_NO_PAD: c_int = 4;
/// `IOV_MAX` on Linux.
const IOV_MAX: usize = 1024;

/// Control message buffer, aligned for `cmsghdr`.
#[repr(C, align(8))]
struct CmsgBuf([u8; 64]);

/// One `linux/tls.h` crypto_info struct, ready for `setsockopt(SOL_TLS, TLS_TX/TLS_RX)`.
///
/// The key material is zeroed on drop.
pub(crate) struct CryptoInfo {
    inner: Inner,
}

enum Inner {
    Aes128Gcm(libc::tls12_crypto_info_aes_gcm_128),
    Aes256Gcm(libc::tls12_crypto_info_aes_gcm_256),
    Chacha20Poly1305(libc::tls12_crypto_info_chacha20_poly1305),
}

impl CryptoInfo {
    /// Builds the crypto_info for one direction from rustls traffic secrets and the next record
    /// sequence number.
    pub(crate) fn new(
        version: KtlsVersion,
        secrets: &rustls::ConnectionTrafficSecrets,
        seq: u64,
    ) -> io::Result<CryptoInfo> {
        use rustls::ConnectionTrafficSecrets as S;
        let (cipher, key, iv) = match secrets {
            S::Aes128Gcm { key, iv } => (KtlsCipher::Aes128Gcm, key.as_ref(), iv.as_ref()),
            S::Aes256Gcm { key, iv } => (KtlsCipher::Aes256Gcm, key.as_ref(), iv.as_ref()),
            S::Chacha20Poly1305 { key, iv } => {
                (KtlsCipher::Chacha20Poly1305, key.as_ref(), iv.as_ref())
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "kTLS: unsupported traffic secrets cipher",
                ))
            }
        };
        Self::from_parts(version, cipher, key, iv, seq)
    }

    /// Builds the crypto_info from raw key and iv bytes. Checks the key length for the cipher
    /// and that the iv is 12 bytes.
    fn from_parts(
        version: KtlsVersion,
        cipher: KtlsCipher,
        key: &[u8],
        iv: &[u8],
        seq: u64,
    ) -> io::Result<CryptoInfo> {
        let key_len = match cipher {
            KtlsCipher::Aes128Gcm => 16,
            KtlsCipher::Aes256Gcm | KtlsCipher::Chacha20Poly1305 => 32,
        };
        if key.len() != key_len || iv.len() != 12 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "kTLS: traffic secret key or iv has the wrong length",
            ));
        }
        let info = libc::tls_crypto_info {
            version: version.to_kernel(),
            cipher_type: cipher.to_kernel(),
        };
        let rec_seq = seq.to_be_bytes();
        let gcm_iv = gcm_explicit_iv(version, iv, seq);
        let mut out = Self::zeroed_layout(cipher, info);
        match &mut out.inner {
            Inner::Aes128Gcm(c) => {
                c.salt.copy_from_slice(&iv[..4]);
                c.iv = gcm_iv;
                c.key.copy_from_slice(key);
                c.rec_seq = rec_seq;
            }
            Inner::Aes256Gcm(c) => {
                c.salt.copy_from_slice(&iv[..4]);
                c.iv = gcm_iv;
                c.key.copy_from_slice(key);
                c.rec_seq = rec_seq;
            }
            Inner::Chacha20Poly1305(c) => {
                c.iv.copy_from_slice(iv);
                c.key.copy_from_slice(key);
                c.rec_seq = rec_seq;
            }
        }
        Ok(out)
    }

    /// An all-zero struct of the layout for `cipher`, with `info` filled in.
    fn zeroed_layout(cipher: KtlsCipher, info: libc::tls_crypto_info) -> CryptoInfo {
        let inner = match cipher {
            KtlsCipher::Aes128Gcm => Inner::Aes128Gcm(libc::tls12_crypto_info_aes_gcm_128 {
                info,
                iv: [0; 8],
                key: [0; 16],
                salt: [0; 4],
                rec_seq: [0; 8],
            }),
            KtlsCipher::Aes256Gcm => Inner::Aes256Gcm(libc::tls12_crypto_info_aes_gcm_256 {
                info,
                iv: [0; 8],
                key: [0; 32],
                salt: [0; 4],
                rec_seq: [0; 8],
            }),
            KtlsCipher::Chacha20Poly1305 => {
                Inner::Chacha20Poly1305(libc::tls12_crypto_info_chacha20_poly1305 {
                    info,
                    iv: [0; 12],
                    key: [0; 32],
                    salt: [0; 0],
                    rec_seq: [0; 8],
                })
            }
        };
        CryptoInfo { inner }
    }

    /// All-zero key, iv and sequence for `version`/`cipher` (kernel probe and tests).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn dummy(version: KtlsVersion, cipher: KtlsCipher) -> CryptoInfo {
        Self::raw_for_probe(version.to_kernel(), cipher.to_kernel())
    }

    /// All-zero key material with arbitrary raw version and cipher_type numbers. The layout
    /// follows the cipher type when it is one of ours, else the AES-GCM-128 layout (so a bogus
    /// cipher type can be offered to the kernel).
    pub(crate) fn raw_for_probe(version: u16, cipher_type: u16) -> CryptoInfo {
        let layout = KtlsCipher::ALL
            .into_iter()
            .find(|c| c.to_kernel() == cipher_type)
            .unwrap_or(KtlsCipher::Aes128Gcm);
        Self::zeroed_layout(
            layout,
            libc::tls_crypto_info {
                version,
                cipher_type,
            },
        )
    }

    fn header(&self) -> &libc::tls_crypto_info {
        match &self.inner {
            Inner::Aes128Gcm(c) => &c.info,
            Inner::Aes256Gcm(c) => &c.info,
            Inner::Chacha20Poly1305(c) => &c.info,
        }
    }

    /// The cipher (by layout; a `raw_for_probe` with a foreign cipher type reports AES-128-GCM).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn cipher(&self) -> KtlsCipher {
        match &self.inner {
            Inner::Aes128Gcm(_) => KtlsCipher::Aes128Gcm,
            Inner::Aes256Gcm(_) => KtlsCipher::Aes256Gcm,
            Inner::Chacha20Poly1305(_) => KtlsCipher::Chacha20Poly1305,
        }
    }

    /// The TLS version; `None` if the raw version number is neither 1.2 nor 1.3.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn version(&self) -> Option<KtlsVersion> {
        let v = self.header().version;
        KtlsVersion::ALL.into_iter().find(|k| k.to_kernel() == v)
    }

    /// Pointer and length to pass to `setsockopt`.
    pub(crate) fn as_ptr_len(&self) -> (*const c_void, socklen_t) {
        match &self.inner {
            Inner::Aes128Gcm(c) => (
                c as *const _ as *const c_void,
                mem::size_of_val(c) as socklen_t,
            ),
            Inner::Aes256Gcm(c) => (
                c as *const _ as *const c_void,
                mem::size_of_val(c) as socklen_t,
            ),
            Inner::Chacha20Poly1305(c) => (
                c as *const _ as *const c_void,
                mem::size_of_val(c) as socklen_t,
            ),
        }
    }

    /// Pointer and length for `getsockopt` to fill (the same struct as [`as_ptr_len`]).
    ///
    /// [`as_ptr_len`]: Self::as_ptr_len
    fn as_mut_ptr_len(&mut self) -> (*mut c_void, socklen_t) {
        match &mut self.inner {
            Inner::Aes128Gcm(c) => (c as *mut _ as *mut c_void, mem::size_of_val(c) as socklen_t),
            Inner::Aes256Gcm(c) => (c as *mut _ as *mut c_void, mem::size_of_val(c) as socklen_t),
            Inner::Chacha20Poly1305(c) => {
                (c as *mut _ as *mut c_void, mem::size_of_val(c) as socklen_t)
            }
        }
    }

    /// The record sequence number field (big endian).
    fn rec_seq(&self) -> u64 {
        u64::from_be_bytes(match &self.inner {
            Inner::Aes128Gcm(c) => c.rec_seq,
            Inner::Aes256Gcm(c) => c.rec_seq,
            Inner::Chacha20Poly1305(c) => c.rec_seq,
        })
    }

    /// Zeroes key, iv, salt and rec_seq.
    fn wipe(&mut self) {
        match &mut self.inner {
            Inner::Aes128Gcm(c) => {
                zero_bytes(&mut c.key);
                zero_bytes(&mut c.iv);
                zero_bytes(&mut c.salt);
                zero_bytes(&mut c.rec_seq);
            }
            Inner::Aes256Gcm(c) => {
                zero_bytes(&mut c.key);
                zero_bytes(&mut c.iv);
                zero_bytes(&mut c.salt);
                zero_bytes(&mut c.rec_seq);
            }
            Inner::Chacha20Poly1305(c) => {
                zero_bytes(&mut c.key);
                zero_bytes(&mut c.iv);
                zero_bytes(&mut c.rec_seq);
            }
        }
    }
}

impl Drop for CryptoInfo {
    fn drop(&mut self) {
        self.wipe();
    }
}

impl std::fmt::Debug for CryptoInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let h = self.header();
        f.debug_struct("CryptoInfo")
            .field("version", &format_args!("{:#06x}", h.version))
            .field("cipher_type", &h.cipher_type)
            .finish_non_exhaustive()
    }
}

/// The 8-byte `iv` field of an AES-GCM crypto_info.
///
/// TLS 1.3: the static iv tail; the kernel XORs the record sequence into it, as rustls does.
///
/// TLS 1.2: the kernel does not XOR: it sends `iv` as the record's explicit nonce and adds 1 per
/// record. rustls built its 1.2 nonces as `iv_tail XOR s` for the records `s < seq` it already
/// sent (the Finished at least), so handing over `iv_tail` itself would make the kernel's first
/// record reuse the Finished's nonce under the same key. `iv_tail + seq` is above every
/// `iv_tail XOR s` with `s < seq` (XOR with `s` adds at most `s`), so no nonce repeats. (RX takes the
/// explicit nonce from the wire and ignores this field.)
fn gcm_explicit_iv(version: KtlsVersion, iv: &[u8], seq: u64) -> [u8; 8] {
    let mut tail = [0u8; 8];
    tail.copy_from_slice(&iv[4..12]);
    match version {
        KtlsVersion::Tls13 => tail,
        KtlsVersion::Tls12 => u64::from_be_bytes(tail).wrapping_add(seq).to_be_bytes(),
    }
}

/// Zeroes `buf` with volatile writes so the compiler can't drop the stores.
fn zero_bytes(buf: &mut [u8]) {
    for b in buf.iter_mut() {
        // SAFETY: `b` is a valid, aligned, exclusive reference to one initialized byte.
        unsafe { std::ptr::write_volatile(b, 0) };
    }
    compiler_fence(Ordering::SeqCst);
}

fn cvt(ret: c_int) -> io::Result<c_int> {
    if ret == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(ret)
    }
}

fn cvt_size(ret: isize) -> io::Result<usize> {
    if ret < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(ret as usize)
    }
}

fn dir_opt(dir: Direction) -> c_int {
    match dir {
        Direction::Tx => libc::TLS_TX,
        Direction::Rx => libc::TLS_RX,
    }
}

/// Attaches the upper layer protocol `name` to a connected TCP socket
/// (`setsockopt(SOL_TCP, TCP_ULP)`). ENOENT: module missing; EEXIST: a ULP is already set.
pub(crate) fn set_ulp(fd: RawFd, name: &[u8]) -> io::Result<()> {
    // SAFETY: `name` is a valid slice for `name.len()` bytes for the duration of the call; the
    // kernel only reads it.
    cvt(unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_TCP,
            libc::TCP_ULP,
            name.as_ptr() as *const c_void,
            name.len() as socklen_t,
        )
    })?;
    Ok(())
}

/// `set_ulp(fd, b"tls")`.
pub(crate) fn set_ulp_tls(fd: RawFd) -> io::Result<()> {
    set_ulp(fd, b"tls")
}

/// Installs a key for one direction (`setsockopt(SOL_TLS, TLS_TX/TLS_RX)`).
pub(crate) fn set_crypto(fd: RawFd, dir: Direction, info: &CryptoInfo) -> io::Result<()> {
    let (ptr, len) = info.as_ptr_len();
    // SAFETY: `ptr`/`len` describe the `#[repr(C)]` crypto_info struct borrowed from `info`,
    // alive for the call; the kernel only reads it.
    cvt(unsafe { libc::setsockopt(fd, libc::SOL_TLS, dir_opt(dir), ptr, len) })?;
    Ok(())
}

/// Tells the kernel the peer sends no TLS 1.3 record padding (`TLS_RX_EXPECT_NO_PAD`).
pub(crate) fn set_rx_expect_no_pad(fd: RawFd) -> io::Result<()> {
    let one: c_int = 1;
    // SAFETY: `one` is a live c_int on the stack and the length is its size; read-only.
    cvt(unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_TLS,
            TLS_RX_EXPECT_NO_PAD,
            &one as *const c_int as *const c_void,
            mem::size_of::<c_int>() as socklen_t,
        )
    })?;
    Ok(())
}

/// Reads back the (version, cipher_type) the kernel holds for one direction.
///
/// Asks for just the 4-byte `tls_crypto_info` header: the kernel copies only the header then
/// (any other length must match the cipher's struct exactly, else EINVAL), so no key leaves it.
pub(crate) fn get_crypto(fd: RawFd, dir: Direction) -> io::Result<(u16, u16)> {
    let mut buf = [0u8; mem::size_of::<libc::tls_crypto_info>()];
    let mut len = buf.len() as socklen_t;
    // SAFETY: `buf` is writable for `len` bytes and `len` is a valid out pointer; the kernel
    // writes at most `len` bytes and updates `len`.
    let res = cvt(unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_TLS,
            dir_opt(dir),
            buf.as_mut_ptr() as *mut c_void,
            &mut len,
        )
    });
    let out = (
        u16::from_ne_bytes([buf[0], buf[1]]),
        u16::from_ne_bytes([buf[2], buf[3]]),
    );
    res?;
    if (len as usize) < buf.len() {
        return Err(io::Error::other("kTLS: short TLS crypto info"));
    }
    Ok(out)
}

/// The sequence number of the next record the kernel encrypts under the current transmit key
/// (`getsockopt(SOL_TLS, TLS_TX)` with the full struct of `cipher`). Every record the kernel
/// built advanced it, whether or not the record has reached TCP yet.
///
/// The kernel also copies the key into the struct; it is zeroed when the struct drops here.
pub(crate) fn tx_rec_seq(fd: RawFd, cipher: KtlsCipher) -> io::Result<u64> {
    let mut out = CryptoInfo::zeroed_layout(
        cipher,
        libc::tls_crypto_info {
            version: 0,
            cipher_type: 0,
        },
    );
    let (ptr, len) = out.as_mut_ptr_len();
    let mut got = len;
    // SAFETY: `ptr` points to `out`'s `#[repr(C)]` crypto_info struct, writable for `len` bytes
    // and alive for the call; `got` is a valid out pointer. The kernel writes at most `len` bytes
    // (exactly `len` for this cipher, EINVAL for any other length) and updates `got`.
    cvt(unsafe { libc::getsockopt(fd, libc::SOL_TLS, libc::TLS_TX, ptr, &mut got) })?;
    if got != len || out.header().cipher_type != cipher.to_kernel() {
        return Err(io::Error::other("kTLS: unexpected TLS_TX crypto info"));
    }
    Ok(out.rec_seq())
}

/// `TCP_ESTABLISHED` and `TCP_CLOSE_WAIT` from `include/net/tcp_states.h`.
const TCP_ESTABLISHED: u8 = 1;
const TCP_CLOSE_WAIT: u8 = 8;

/// What TCP holds of the transmit side, for [`tcp_tx`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TcpTx {
    /// Bytes ever queued to TCP since the connection started, up to a per-connection constant:
    /// the acknowledged ones (`tcpi_bytes_acked`) plus the rest (`SIOCOUTQ`, `write_seq -
    /// snd_una`).
    pub(crate) queued: u64,
    /// ESTABLISHED or CLOSE_WAIT: what TCP holds can still reach the peer.
    pub(crate) open: bool,
}

fn tcp_info(fd: RawFd) -> io::Result<libc::tcp_info> {
    // SAFETY: `tcp_info` is plain integers; all-zero is a valid value.
    let mut info: libc::tcp_info = unsafe { mem::zeroed() };
    let mut len = mem::size_of::<libc::tcp_info>() as socklen_t;
    // SAFETY: `info` is writable for `len` bytes and `len` is a valid out pointer; the kernel
    // writes at most `len` bytes and updates `len`.
    cvt(unsafe {
        libc::getsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            &mut info as *mut libc::tcp_info as *mut c_void,
            &mut len,
        )
    })?;
    let need = mem::offset_of!(libc::tcp_info, tcpi_bytes_acked) + mem::size_of::<u64>();
    if (len as usize) < need {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "TCP_INFO without tcpi_bytes_acked",
        ));
    }
    Ok(info)
}

/// How many bytes TCP has taken in total ([`TcpTx`]).
///
/// `SIOCOUTQ` is read between two `TCP_INFO`s; `tcpi_bytes_acked` grows exactly when `snd_una`
/// moves, so equal values on both sides mean `snd_una` did not move and the sum is exact for
/// the moment of the `SIOCOUTQ`. Retried while ACKs keep arriving in between.
pub(crate) fn tcp_tx(fd: RawFd) -> io::Result<TcpTx> {
    for _ in 0..16 {
        let before = tcp_info(fd)?;
        let mut unacked: c_int = 0;
        // SAFETY: `SIOCOUTQ` (`TIOCOUTQ` on Linux) writes one c_int through the pointer, which
        // points to a live c_int on the stack.
        cvt(unsafe { libc::ioctl(fd, libc::TIOCOUTQ, &mut unacked as *mut c_int) })?;
        let after = tcp_info(fd)?;
        if before.tcpi_bytes_acked == after.tcpi_bytes_acked {
            return Ok(TcpTx {
                queued: after
                    .tcpi_bytes_acked
                    .wrapping_add(u64::try_from(unacked).unwrap_or(0)),
                open: matches!(after.tcpi_state, TCP_ESTABLISHED | TCP_CLOSE_WAIT),
            });
        }
    }
    Err(io::Error::new(
        io::ErrorKind::WouldBlock,
        "TCP send counters kept moving",
    ))
}

/// A lower bound of [`TcpTx::queued`], from one `TCP_INFO` and one `SIOCOUTQ` (in that order):
/// an ACK in between makes the sum smaller than the true count, never larger, so a drain check
/// built on it can only wait longer. `open` is false also while the socket has an error pending
/// (`sk_err`): then the kernel's later pushes fail and what it holds never reaches TCP.
pub(crate) fn tcp_tx_at_most(fd: RawFd) -> io::Result<TcpTx> {
    let info = tcp_info(fd)?;
    let mut unacked: c_int = 0;
    // SAFETY: `SIOCOUTQ` (`TIOCOUTQ` on Linux) writes one c_int through the pointer, which
    // points to a live c_int on the stack.
    cvt(unsafe { libc::ioctl(fd, libc::TIOCOUTQ, &mut unacked as *mut c_int) })?;
    let mut pfd = libc::pollfd {
        fd,
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: one valid pollfd on the stack for the duration of the call; timeout 0, so it
    // never blocks. Unlike `SO_ERROR` it does not clear a pending error.
    cvt(unsafe { libc::poll(&mut pfd, 1, 0) })?;
    let error = pfd.revents & libc::POLLERR != 0;
    Ok(TcpTx {
        queued: info
            .tcpi_bytes_acked
            .wrapping_add(u64::try_from(unacked).unwrap_or(0)),
        open: !error && matches!(info.tcpi_state, TCP_ESTABLISHED | TCP_CLOSE_WAIT),
    })
}

/// `SO_LINGER`: `None` when off, `Some(seconds)` when on.
pub(crate) fn linger(fd: RawFd) -> io::Result<Option<u32>> {
    let mut l = libc::linger {
        l_onoff: 0,
        l_linger: 0,
    };
    let mut len = mem::size_of::<libc::linger>() as socklen_t;
    // SAFETY: `l` is writable for `len` bytes and `len` is a valid out pointer; the kernel
    // writes at most `len` bytes and updates `len`.
    cvt(unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            &mut l as *mut libc::linger as *mut c_void,
            &mut len,
        )
    })?;
    Ok((l.l_onoff != 0).then(|| u32::try_from(l.l_linger).unwrap_or(0)))
}

/// One `recvmsg(MSG_DONTWAIT)` into `buf`; returns the byte count (0 = EOF) and the record type
/// from the `TLS_GET_RECORD_TYPE` control message (application data when there is none).
pub(crate) fn recv_record(
    fd: RawFd,
    buf: &mut [MaybeUninit<u8>],
) -> io::Result<(usize, RecordType)> {
    let mut cbuf = CmsgBuf([0; 64]);
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr() as *mut c_void,
        iov_len: buf.len(),
    };
    loop {
        // SAFETY: msghdr is plain data; all-zero is a valid empty value (also covers the
        // private padding fields some libcs have).
        let mut msg: libc::msghdr = unsafe { mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = cbuf.0.as_mut_ptr() as *mut c_void;
        msg.msg_controllen = cbuf.0.len() as _;
        // SAFETY: `iov` points at `buf`, writable for `buf.len()` bytes (the kernel only writes
        // into it, uninit is fine); the control buffer is 64 writable bytes aligned for
        // `cmsghdr`; `msg` and both buffers outlive the call.
        let ret = unsafe { libc::recvmsg(fd, &mut msg, libc::MSG_DONTWAIT) };
        let n = match cvt_size(ret) {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if msg.msg_flags & libc::MSG_CTRUNC != 0 {
            return Err(io::Error::other("kTLS: control message truncated"));
        }
        let mut ty = RecordType::APPLICATION_DATA;
        // SAFETY: `msg` was filled by the kernel: msg_control/msg_controllen describe the
        // initialized part of `cbuf`, which is aligned for cmsghdr. CMSG_FIRSTHDR/NXTHDR stay
        // within msg_controllen and return null at the end.
        unsafe {
            let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
            while !cmsg.is_null() {
                let c = &*cmsg;
                if c.cmsg_level == libc::SOL_TLS
                    && c.cmsg_type == libc::TLS_GET_RECORD_TYPE
                    && c.cmsg_len as usize >= libc::CMSG_LEN(1) as usize
                {
                    // At least one data byte is present (checked against cmsg_len).
                    ty = RecordType(*libc::CMSG_DATA(cmsg));
                    break;
                }
                cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
            }
        }
        return Ok((n, ty));
    }
}

/// Builds a msghdr over `bufs` (count clamped to IOV_MAX).
fn msghdr_for(bufs: &[IoSlice<'_>]) -> libc::msghdr {
    // SAFETY: msghdr is plain data; all-zero is a valid empty value.
    let mut msg: libc::msghdr = unsafe { mem::zeroed() };
    // IoSlice is ABI compatible with iovec on unix (documented by std).
    msg.msg_iov = bufs.as_ptr() as *mut libc::iovec;
    msg.msg_iovlen = bufs.len().min(IOV_MAX) as _;
    msg
}

fn sendmsg_retry(fd: RawFd, msg: &libc::msghdr) -> io::Result<usize> {
    loop {
        // SAFETY: the caller built `msg` over live iovecs (and control buffer); the kernel only
        // reads them during the call.
        let ret = unsafe { libc::sendmsg(fd, msg, libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL) };
        match cvt_size(ret) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            r => return r,
        }
    }
}

/// One `sendmsg` that sends `bufs` as records of type `ty` (`TLS_SET_RECORD_TYPE`).
pub(crate) fn send_record(fd: RawFd, ty: RecordType, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
    let mut cbuf = CmsgBuf([0; 64]);
    let mut msg = msghdr_for(bufs);
    msg.msg_control = cbuf.0.as_mut_ptr() as *mut c_void;
    // SAFETY: CMSG_SPACE is a pure size computation.
    let space = unsafe { libc::CMSG_SPACE(1) } as usize;
    debug_assert!(space <= cbuf.0.len());
    msg.msg_controllen = space as _;
    // SAFETY: the control buffer is 64 zeroed bytes aligned for cmsghdr and msg_controllen
    // (CMSG_SPACE(1)) fits in it, so CMSG_FIRSTHDR is non-null and the header plus one data
    // byte are in bounds.
    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&msg);
        debug_assert!(!cmsg.is_null());
        (*cmsg).cmsg_level = libc::SOL_TLS;
        (*cmsg).cmsg_type = libc::TLS_SET_RECORD_TYPE;
        (*cmsg).cmsg_len = libc::CMSG_LEN(1) as _;
        *libc::CMSG_DATA(cmsg) = ty.0;
    }
    sendmsg_retry(fd, &msg)
}

/// One `sendmsg` over `bufs` without a control message (application data under kTLS).
pub(crate) fn send_vectored(fd: RawFd, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
    let msg = msghdr_for(bufs);
    sendmsg_retry(fd, &msg)
}

/// One `send(2)` with `MSG_DONTWAIT | MSG_NOSIGNAL`.
pub(crate) fn send(fd: RawFd, buf: &[u8]) -> io::Result<usize> {
    loop {
        // SAFETY: `buf` is readable for `buf.len()` bytes for the duration of the call.
        let ret = unsafe {
            libc::send(
                fd,
                buf.as_ptr() as *const c_void,
                buf.len(),
                libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
            )
        };
        match cvt_size(ret) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            r => return r,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::IoSlice,
        mem::{offset_of, size_of, MaybeUninit},
        net::{TcpListener, TcpStream},
        os::fd::AsRawFd,
    };

    use rustls::{
        crypto::cipher::{AeadKey, Iv},
        ConnectionTrafficSecrets,
    };

    use super::*;

    const IV: [u8; 12] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];

    fn key32() -> [u8; 32] {
        let mut k = [0u8; 32];
        for (i, b) in k.iter_mut().enumerate() {
            *b = 0x40 + i as u8;
        }
        k
    }

    #[test]
    fn crypto_info_layout_matches_header() {
        use libc::{
            tls12_crypto_info_aes_gcm_128 as A128, tls12_crypto_info_aes_gcm_256 as A256,
            tls12_crypto_info_chacha20_poly1305 as C20,
        };
        assert_eq!(size_of::<libc::tls_crypto_info>(), 4);
        assert_eq!(size_of::<A128>(), 40);
        assert_eq!(size_of::<A256>(), 56);
        assert_eq!(size_of::<C20>(), 56);
        assert_eq!(
            (
                offset_of!(A128, iv),
                offset_of!(A128, key),
                offset_of!(A128, salt),
                offset_of!(A128, rec_seq)
            ),
            (4, 12, 28, 32)
        );
        assert_eq!(
            (
                offset_of!(A256, iv),
                offset_of!(A256, key),
                offset_of!(A256, salt),
                offset_of!(A256, rec_seq)
            ),
            (4, 12, 44, 48)
        );
        assert_eq!(
            (
                offset_of!(C20, iv),
                offset_of!(C20, key),
                offset_of!(C20, rec_seq)
            ),
            (4, 16, 48)
        );
        for v in KtlsVersion::ALL {
            for c in KtlsCipher::ALL {
                let info = CryptoInfo::dummy(v, c);
                let want = if c == KtlsCipher::Aes128Gcm { 40 } else { 56 };
                assert_eq!(info.as_ptr_len().1 as usize, want);
                assert_eq!(info.cipher(), c);
                assert_eq!(info.version(), Some(v));
            }
        }
    }

    /// The raw bytes `as_ptr_len` hands to the kernel.
    fn raw(info: &CryptoInfo) -> Vec<u8> {
        let (p, l) = info.as_ptr_len();
        // SAFETY: `as_ptr_len` describes a live struct of `l` bytes without padding.
        unsafe { std::slice::from_raw_parts(p as *const u8, l as usize) }.to_vec()
    }

    fn header(v: KtlsVersion, c: KtlsCipher) -> Vec<u8> {
        let mut h = v.to_kernel().to_ne_bytes().to_vec();
        h.extend_from_slice(&c.to_kernel().to_ne_bytes());
        h
    }

    #[test]
    fn crypto_info_aes128_mapping() {
        let key: [u8; 16] = key32()[..16].try_into().unwrap();
        let seq = 0x0102_0304_0506_0708u64;
        for v in KtlsVersion::ALL {
            let info = CryptoInfo::from_parts(v, KtlsCipher::Aes128Gcm, &key, &IV, seq).unwrap();
            let mut want = header(v, KtlsCipher::Aes128Gcm);
            // iv: TLS 1.3 the iv tail; TLS 1.2 the explicit nonce of the next record,
            // tail (05..0c) + seq as a BE u64.
            match v {
                KtlsVersion::Tls13 => want.extend_from_slice(&IV[4..]),
                KtlsVersion::Tls12 => want.extend_from_slice(&[6, 8, 10, 12, 14, 16, 18, 20]),
            }
            want.extend_from_slice(&key); // key
            want.extend_from_slice(&IV[..4]); // salt
            want.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]); // rec_seq BE
            assert_eq!(raw(&info), want);
        }
        // 32-byte key under AES-128 is rejected.
        let err = CryptoInfo::new(
            KtlsVersion::Tls13,
            &ConnectionTrafficSecrets::Aes128Gcm {
                key: AeadKey::from(key32()),
                iv: Iv::new(IV),
            },
            0,
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        // Short iv is rejected.
        let err =
            CryptoInfo::from_parts(KtlsVersion::Tls13, KtlsCipher::Aes128Gcm, &key, &IV[..8], 0)
                .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn crypto_info_aes256_and_chacha_mapping() {
        let seq = 7u64;
        for v in KtlsVersion::ALL {
            let info = CryptoInfo::new(
                v,
                &ConnectionTrafficSecrets::Aes256Gcm {
                    key: AeadKey::from(key32()),
                    iv: Iv::new(IV),
                },
                seq,
            )
            .unwrap();
            assert_eq!(
                (info.version(), info.cipher()),
                (Some(v), KtlsCipher::Aes256Gcm)
            );
            let mut want = header(v, KtlsCipher::Aes256Gcm);
            match v {
                KtlsVersion::Tls13 => want.extend_from_slice(&IV[4..]),
                // tail + 7
                KtlsVersion::Tls12 => want.extend_from_slice(&[5, 6, 7, 8, 9, 10, 11, 19]),
            }
            want.extend_from_slice(&key32());
            want.extend_from_slice(&IV[..4]);
            want.extend_from_slice(&seq.to_be_bytes());
            assert_eq!(raw(&info), want);

            let info = CryptoInfo::new(
                v,
                &ConnectionTrafficSecrets::Chacha20Poly1305 {
                    key: AeadKey::from(key32()),
                    iv: Iv::new(IV),
                },
                seq,
            )
            .unwrap();
            assert_eq!(
                (info.version(), info.cipher()),
                (Some(v), KtlsCipher::Chacha20Poly1305)
            );
            let mut want = header(v, KtlsCipher::Chacha20Poly1305);
            want.extend_from_slice(&IV);
            want.extend_from_slice(&key32());
            want.extend_from_slice(&seq.to_be_bytes());
            assert_eq!(raw(&info), want);
        }
    }

    #[test]
    fn crypto_info_wipe_zeroes_key_material() {
        let mut buf = [0xaau8; 9];
        zero_bytes(&mut buf);
        assert_eq!(buf, [0; 9]);
        for c in KtlsCipher::ALL {
            let key = key32();
            let key = if c == KtlsCipher::Aes128Gcm {
                &key[..16]
            } else {
                &key[..]
            };
            let mut info =
                CryptoInfo::from_parts(KtlsVersion::Tls13, c, key, &IV, u64::MAX).unwrap();
            info.wipe();
            let bytes = raw(&info);
            assert_eq!(&bytes[..4], &header(KtlsVersion::Tls13, c)[..]);
            assert!(bytes[4..].iter().all(|&b| b == 0), "{c:?}: {bytes:?}");
        }
    }

    #[test]
    fn raw_for_probe_keeps_raw_numbers() {
        let info = CryptoInfo::raw_for_probe(0x0304, 0xfff0);
        let bytes = raw(&info);
        assert_eq!(bytes.len(), 40);
        assert_eq!(&bytes[..2], &0x0304u16.to_ne_bytes());
        assert_eq!(&bytes[2..4], &0xfff0u16.to_ne_bytes());
        assert_eq!(CryptoInfo::raw_for_probe(0x0301, 52).version(), None);
    }

    fn pair() -> (TcpStream, TcpStream) {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let a = TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let (b, _) = l.accept().unwrap();
        (a, b)
    }

    fn wait_readable(fd: RawFd) {
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` is one valid pollfd for the call.
        let n = unsafe { libc::poll(&mut pfd, 1, 5000) };
        assert_eq!(n, 1, "socket not readable in time");
    }

    /// Reads exactly `len` bytes of records of type `want`.
    fn recv_exact(fd: RawFd, len: usize, want: RecordType) -> Vec<u8> {
        let mut out = Vec::new();
        while out.len() < len {
            let mut buf = [MaybeUninit::<u8>::uninit(); 256];
            match recv_record(fd, &mut buf) {
                Ok((n, ty)) => {
                    assert!(n > 0, "unexpected EOF");
                    assert_eq!(ty, want);
                    // SAFETY: the kernel initialized the first `n` bytes.
                    out.extend(buf[..n].iter().map(|b| unsafe { b.assume_init() }));
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => wait_readable(fd),
                Err(e) => panic!("recv_record: {e}"),
            }
        }
        assert_eq!(out.len(), len);
        out
    }

    #[test]
    fn live_set_crypto_every_cell() {
        for v in KtlsVersion::ALL {
            for c in KtlsCipher::ALL {
                let (a, b) = pair();
                let (a, b) = (a.as_raw_fd(), b.as_raw_fd());
                set_ulp_tls(a).unwrap();
                set_ulp_tls(b).unwrap();
                let info = CryptoInfo::dummy(v, c);
                set_crypto(a, Direction::Tx, &info).unwrap();
                set_crypto(a, Direction::Rx, &info).unwrap();
                set_crypto(b, Direction::Tx, &info).unwrap();
                set_crypto(b, Direction::Rx, &info).unwrap();
                for dir in [Direction::Tx, Direction::Rx] {
                    assert_eq!(get_crypto(a, dir).unwrap(), (v.to_kernel(), c.to_kernel()));
                }
                if v == KtlsVersion::Tls13 {
                    set_rx_expect_no_pad(b).unwrap();
                }
            }
        }
    }

    #[test]
    fn live_ulp_twice_is_eexist() {
        let (a, _b) = pair();
        set_ulp_tls(a.as_raw_fd()).unwrap();
        let err = set_ulp_tls(a.as_raw_fd()).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EEXIST));
    }

    #[test]
    fn live_records_roundtrip() {
        for v in KtlsVersion::ALL {
            for c in KtlsCipher::ALL {
                let key = key32();
                let key = if c == KtlsCipher::Aes128Gcm {
                    &key[..16]
                } else {
                    &key[..]
                };
                let info = CryptoInfo::from_parts(v, c, key, &IV, 3).unwrap();
                let (sa, sb) = pair();
                let (a, b) = (sa.as_raw_fd(), sb.as_raw_fd());
                set_ulp_tls(a).unwrap();
                set_ulp_tls(b).unwrap();
                set_crypto(a, Direction::Tx, &info).unwrap();
                set_crypto(b, Direction::Rx, &info).unwrap();

                // Alert record.
                let n = send_record(a, RecordType::ALERT, &[IoSlice::new(&[1, 0])]).unwrap();
                assert_eq!(n, 2);
                assert_eq!(recv_exact(b, 2, RecordType::ALERT), vec![1, 0]);

                // Plain send is application data.
                assert_eq!(send(a, b"hello").unwrap(), 5);
                assert_eq!(
                    recv_exact(b, 5, RecordType::APPLICATION_DATA),
                    b"hello".to_vec()
                );

                // Three slices in one sendmsg.
                let bufs = [
                    IoSlice::new(b"abc"),
                    IoSlice::new(b"defgh"),
                    IoSlice::new(b"ij"),
                ];
                assert_eq!(send_vectored(a, &bufs).unwrap(), 10);
                assert_eq!(
                    recv_exact(b, 10, RecordType::APPLICATION_DATA),
                    b"abcdefghij".to_vec()
                );
            }
        }
    }
}
