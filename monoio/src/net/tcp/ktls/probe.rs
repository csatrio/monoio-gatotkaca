//! Kernel kTLS probe: which (version, cipher) pairs the running kernel accepts.

use std::{
    fmt, io,
    net::{TcpListener, TcpStream},
    os::fd::AsRawFd,
    sync::OnceLock,
};

use super::{
    sys::{self, CryptoInfo},
    Direction, KtlsCipher, KtlsVersion,
};

/// What the running kernel supports for kTLS. Get it with [`probe`].
pub struct KtlsSupport {
    ulp_ok: bool,
    cells: Vec<CipherSupport>,
    reason: Option<String>,
}

/// Probe result for one (version, cipher) pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CipherSupport {
    /// TLS version.
    pub version: KtlsVersion,
    /// AEAD cipher.
    pub cipher: KtlsCipher,
    /// The kernel accepted a `TLS_TX` key.
    pub tx: bool,
    /// The kernel accepted a `TLS_RX` key.
    pub rx: bool,
    /// errno of the first failure, if any.
    pub error: Option<i32>,
}

/// One probe cell: raw (version, cipher_type) numbers and the labels to report them under.
type Cell = (u16, u16, KtlsVersion, KtlsCipher);

/// Probes the kernel once per process and returns the cached result.
///
/// `MONOIO_KTLS=off` (or `0`/`false`), read at the first call, reports kTLS unavailable without
/// probing, so callers can exercise their userspace fallback.
pub fn probe() -> &'static KtlsSupport {
    static SUPPORT: OnceLock<KtlsSupport> = OnceLock::new();
    SUPPORT.get_or_init(|| {
        if disabled_by_env() {
            return KtlsSupport::unavailable(
                "kTLS disabled by MONOIO_KTLS=off".to_string(),
                None,
                &real_cells(),
            );
        }
        probe_with(b"tls", &real_cells())
    })
}

fn disabled_by_env() -> bool {
    std::env::var("MONOIO_KTLS")
        .map(|v| {
            let v = v.trim().to_ascii_lowercase();
            v == "off" || v == "0" || v == "false"
        })
        .unwrap_or(false)
}

fn real_cells() -> Vec<Cell> {
    KtlsVersion::ALL
        .into_iter()
        .flat_map(|v| {
            KtlsCipher::ALL
                .into_iter()
                .map(move |c| (v.to_kernel(), c.to_kernel(), v, c))
        })
        .collect()
}

fn loopback_pair() -> io::Result<(TcpStream, TcpStream)> {
    fn on(addr: &str) -> io::Result<(TcpStream, TcpStream)> {
        let l = TcpListener::bind(addr)?;
        let a = TcpStream::connect(l.local_addr()?)?;
        let (b, _) = l.accept()?;
        Ok((a, b))
    }
    on("127.0.0.1:0").or_else(|e4| on("[::1]:0").map_err(|_| e4))
}

/// Runs the probe with ULP `ulp` over `cells`.
fn probe_with(ulp: &[u8], cells: &[Cell]) -> KtlsSupport {
    let (a, _b) = match loopback_pair() {
        Ok(p) => p,
        Err(e) => {
            return KtlsSupport::unavailable(
                format!("kTLS probe: no loopback TCP connection ({e})"),
                e.raw_os_error(),
                cells,
            )
        }
    };
    if let Err(e) = sys::set_ulp(a.as_raw_fd(), ulp) {
        let name = String::from_utf8_lossy(ulp);
        let reason = match e.raw_os_error() {
            Some(libc::ENOENT) => format!(
                "kernel `{name}` module not loaded (setsockopt TCP_ULP \"{name}\": ENOENT); run \
                 `modprobe {name}`"
            ),
            Some(n) => format!("setsockopt TCP_ULP \"{name}\" failed: {}", errno_name(n)),
            None => format!("setsockopt TCP_ULP \"{name}\" failed: {e}"),
        };
        return KtlsSupport::unavailable(reason, e.raw_os_error(), cells);
    }
    drop((a, _b));

    let mut out = Vec::with_capacity(cells.len());
    let mut missing = Vec::new();
    for &(raw_v, raw_c, version, cipher) in cells {
        let (tx, rx, error, op) = probe_cell(ulp, raw_v, raw_c);
        if !(tx && rx) {
            let detail = match error {
                Some(n) => format!("{op}: {}", errno_name(n)),
                None => op.to_string(),
            };
            missing.push(format!(
                "{} {} ({detail})",
                version_name(version),
                cipher_name(cipher)
            ));
        }
        out.push(CipherSupport {
            version,
            cipher,
            tx,
            rx,
            error,
        });
    }
    let reason = if missing.is_empty() {
        None
    } else {
        Some(format!("kernel kTLS lacks {}", missing.join(", ")))
    };
    KtlsSupport {
        ulp_ok: true,
        cells: out,
        reason,
    }
}

/// Tries one cell on a fresh loopback pair: (tx, rx, first errno, name of the first failing op).
fn probe_cell(ulp: &[u8], raw_v: u16, raw_c: u16) -> (bool, bool, Option<i32>, &'static str) {
    let (a, b) = match loopback_pair() {
        Ok(p) => p,
        Err(e) => return (false, false, e.raw_os_error(), "loopback connection"),
    };
    let errno = |e: io::Error| e.raw_os_error().unwrap_or(libc::EIO);
    for s in [&a, &b] {
        if let Err(e) = sys::set_ulp(s.as_raw_fd(), ulp) {
            return (false, false, Some(errno(e)), "TCP_ULP");
        }
    }
    let info = CryptoInfo::raw_for_probe(raw_v, raw_c);
    let mut first: Option<(i32, &'static str)> = None;
    let tx = match sys::set_crypto(a.as_raw_fd(), Direction::Tx, &info) {
        Ok(()) => true,
        Err(e) => {
            first.get_or_insert((errno(e), "TLS_TX"));
            false
        }
    };
    let rx = match sys::set_crypto(b.as_raw_fd(), Direction::Rx, &info) {
        Ok(()) => true,
        Err(e) => {
            first.get_or_insert((errno(e), "TLS_RX"));
            false
        }
    };
    match first {
        Some((n, op)) => (tx, rx, Some(n), op),
        None => (tx, rx, None, ""),
    }
}

fn version_name(v: KtlsVersion) -> &'static str {
    match v {
        KtlsVersion::Tls12 => "TLS 1.2",
        KtlsVersion::Tls13 => "TLS 1.3",
    }
}

fn cipher_name(c: KtlsCipher) -> &'static str {
    match c {
        KtlsCipher::Aes128Gcm => "AES-128-GCM",
        KtlsCipher::Aes256Gcm => "AES-256-GCM",
        KtlsCipher::Chacha20Poly1305 => "ChaCha20-Poly1305",
    }
}

fn errno_name(n: i32) -> String {
    let name = match n {
        libc::ENOENT => "ENOENT",
        libc::EEXIST => "EEXIST",
        libc::EINVAL => "EINVAL",
        libc::EOPNOTSUPP => "EOPNOTSUPP",
        524 => "ENOTSUPP",
        libc::ENOPROTOOPT => "ENOPROTOOPT",
        libc::ENOTCONN => "ENOTCONN",
        libc::EBUSY => "EBUSY",
        libc::ENOMEM => "ENOMEM",
        libc::EPERM => "EPERM",
        libc::EACCES => "EACCES",
        libc::EIO => "EIO",
        _ => return format!("errno {n} ({})", io::Error::from_raw_os_error(n)),
    };
    name.to_string()
}

impl KtlsSupport {
    fn unavailable(reason: String, error: Option<i32>, cells: &[Cell]) -> KtlsSupport {
        KtlsSupport {
            ulp_ok: false,
            cells: cells
                .iter()
                .map(|&(_, _, version, cipher)| CipherSupport {
                    version,
                    cipher,
                    tx: false,
                    rx: false,
                    error,
                })
                .collect(),
            reason: Some(reason),
        }
    }

    /// The `tls` ULP works and at least one (version, cipher) pair takes both directions.
    pub fn is_available(&self) -> bool {
        self.ulp_ok && self.cells.iter().any(|c| c.tx && c.rx)
    }

    /// The kernel takes `v` with `c` in both directions.
    pub fn supports(&self, v: KtlsVersion, c: KtlsCipher) -> bool {
        self.ulp_ok
            && self
                .cells
                .iter()
                .any(|s| s.version == v && s.cipher == c && s.tx && s.rx)
    }

    /// The kernel can run a session negotiated with `suite`; false for suites kTLS can't run.
    pub fn supports_suite(&self, suite: rustls::SupportedCipherSuite) -> bool {
        KtlsCipher::of_suite(suite).is_some_and(|(v, c)| self.supports(v, c))
    }

    /// Per (version, cipher) results: TLS 1.2 then 1.3, each AES-128-GCM, AES-256-GCM,
    /// ChaCha20-Poly1305.
    pub fn ciphers(&self) -> &[CipherSupport] {
        &self.cells
    }

    /// The pairs the kernel does not take in both directions.
    pub fn missing(&self) -> Vec<(KtlsVersion, KtlsCipher)> {
        self.cells
            .iter()
            .filter(|c| !(self.ulp_ok && c.tx && c.rx))
            .map(|c| (c.version, c.cipher))
            .collect()
    }

    /// `None` when every pair works; else a one-line reason.
    pub fn unavailable_reason(&self) -> Option<String> {
        self.reason.clone()
    }
}

impl fmt::Debug for KtlsSupport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KtlsSupport")
            .field("ulp_ok", &self.ulp_ok)
            .field("ciphers", &self.cells)
            .field("reason", &self.reason)
            .finish()
    }
}

impl fmt::Display for KtlsSupport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ok = self
            .cells
            .iter()
            .filter(|c| self.ulp_ok && c.tx && c.rx)
            .count();
        match (&self.reason, ok) {
            (None, n) => write!(f, "kTLS available ({n}/{n} version/cipher pairs)"),
            (Some(r), 0) => write!(f, "kTLS unavailable: {r}"),
            (Some(r), n) => write!(
                f,
                "kTLS partly available ({n}/{} version/cipher pairs): {r}",
                self.cells.len()
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_reports_all_cells_on_this_kernel() {
        let s = probe();
        assert!(s.is_available(), "{s}");
        assert_eq!(s.unavailable_reason(), None, "{s:?}");
        assert_eq!(s.ciphers().len(), 6);
        assert!(s.missing().is_empty());
        for v in KtlsVersion::ALL {
            for c in KtlsCipher::ALL {
                assert!(s.supports(v, c), "{v:?} {c:?}");
            }
        }
        // aws-lc-rs: the dev-dependency's provider, so present in every test build.
        for suite in rustls::crypto::aws_lc_rs::ALL_CIPHER_SUITES {
            assert!(s.supports_suite(*suite), "{:?}", suite.suite());
        }
        assert!(s.to_string().starts_with("kTLS available"), "{s}");
    }

    #[test]
    fn probe_with_missing_ulp_is_unavailable() {
        let s = probe_with(b"gk-no-such-ulp", &real_cells());
        assert!(!s.is_available());
        assert_eq!(s.ciphers().len(), 6);
        assert_eq!(s.missing().len(), 6);
        assert!(!s.supports(KtlsVersion::Tls13, KtlsCipher::Aes128Gcm));
        let r = s.unavailable_reason().unwrap();
        assert!(r.contains("ENOENT"), "{r}");
        assert!(r.contains("gk-no-such-ulp"), "{r}");
        assert!(s.ciphers().iter().all(|c| c.error == Some(libc::ENOENT)));
        assert!(s.to_string().starts_with("kTLS unavailable"), "{s}");
    }

    #[test]
    fn probe_with_bogus_cipher_is_missing() {
        let mut cells = real_cells();
        cells.push((0x0304, 0xfff0, KtlsVersion::Tls13, KtlsCipher::Aes128Gcm));
        let s = probe_with(b"tls", &cells);
        assert!(s.is_available());
        let bogus = s.ciphers()[6];
        assert!(!bogus.tx && !bogus.rx, "{bogus:?}");
        assert!(bogus.error.is_some(), "{bogus:?}");
        assert_eq!(
            s.missing(),
            vec![(KtlsVersion::Tls13, KtlsCipher::Aes128Gcm)]
        );
        let r = s.unavailable_reason().unwrap();
        assert!(
            r.starts_with("kernel kTLS lacks TLS 1.3 AES-128-GCM (TLS_TX: "),
            "{r}"
        );
        assert!(s.to_string().contains("partly available"), "{s}");
    }

    #[test]
    fn errno_names() {
        assert_eq!(errno_name(libc::EINVAL), "EINVAL");
        assert!(errno_name(libc::E2BIG).starts_with("errno "));
    }
}
