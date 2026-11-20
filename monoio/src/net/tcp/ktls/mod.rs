//! Kernel TLS (kTLS) for server connections: a rustls handshake in userspace, then the record
//! layer in the kernel (feature `ktls`).
//!
//! [`TcpStream::into_ktls`](crate::net::TcpStream::into_ktls) runs an unbuffered rustls server
//! handshake on the socket, hands the traffic keys to the kernel (`TCP_ULP "tls"`, then
//! `SOL_TLS`/`TLS_TX` and `TLS_RX`) and returns a [`KtlsStream`]. From then on reads and writes
//! are plain `recvmsg`/`sendmsg` calls on the socket: the kernel decrypts into and encrypts from
//! the caller's buffer, so the payload is not copied in userspace. Non-data records (alerts,
//! post-handshake handshake messages) arrive with their record type in a `TLS_GET_RECORD_TYPE`
//! control message ([`KtlsStream::poll_recv_record`]).
//!
//! Supported: TLS 1.3 and TLS 1.2, each with AES-128-GCM, AES-256-GCM and ChaCha20-Poly1305.
//! [`probe`] reports what the running kernel accepts; when it can't take a session, the caller
//! falls back to userspace TLS before the handshake starts ([`KtlsError::into_stream`]).
//!
//! All IO here is readiness mode: direct non-blocking syscalls after the socket's readiness, no
//! io_uring op ever holds a caller's buffer.
//!
//! Not here yet (task KTLS-KEYS): TLS 1.3 KeyUpdate (a peer KeyUpdate is reported as an error)
//! and the TLS 1.2 close at the AES-GCM record limit.

mod drain;
mod handshake;
mod probe;
mod stream;
pub(crate) mod sys;
#[cfg(test)]
mod tests;

pub use handshake::{HandshakeInfo, KtlsError};
pub use probe::{probe, CipherSupport, KtlsSupport};
pub use stream::KtlsStream;

/// TLS protocol version of a kTLS session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KtlsVersion {
    /// TLS 1.2 (`TLS_1_2_VERSION`, 0x0303).
    Tls12,
    /// TLS 1.3 (`TLS_1_3_VERSION`, 0x0304).
    Tls13,
}

impl KtlsVersion {
    /// Both versions, 1.2 first.
    pub const ALL: [KtlsVersion; 2] = [KtlsVersion::Tls12, KtlsVersion::Tls13];

    /// From a rustls protocol version; `None` for anything but TLS 1.2 and 1.3.
    pub fn from_rustls(v: rustls::ProtocolVersion) -> Option<Self> {
        match v {
            rustls::ProtocolVersion::TLSv1_2 => Some(Self::Tls12),
            rustls::ProtocolVersion::TLSv1_3 => Some(Self::Tls13),
            _ => None,
        }
    }

    /// The `linux/tls.h` version number (`TLS_1_2_VERSION` / `TLS_1_3_VERSION`).
    pub fn to_kernel(self) -> u16 {
        match self {
            Self::Tls12 => 0x0303,
            Self::Tls13 => 0x0304,
        }
    }
}

/// AEAD cipher of a kTLS session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KtlsCipher {
    /// AES-128-GCM (`TLS_CIPHER_AES_GCM_128`).
    Aes128Gcm,
    /// AES-256-GCM (`TLS_CIPHER_AES_GCM_256`).
    Aes256Gcm,
    /// ChaCha20-Poly1305 (`TLS_CIPHER_CHACHA20_POLY1305`, Linux 5.11+).
    Chacha20Poly1305,
}

impl KtlsCipher {
    /// The three ciphers, in this order.
    pub const ALL: [KtlsCipher; 3] = [
        KtlsCipher::Aes128Gcm,
        KtlsCipher::Aes256Gcm,
        KtlsCipher::Chacha20Poly1305,
    ];

    /// The `linux/tls.h` cipher type (`TLS_CIPHER_*`).
    pub fn to_kernel(self) -> u16 {
        match self {
            Self::Aes128Gcm => 51,
            Self::Aes256Gcm => 52,
            Self::Chacha20Poly1305 => 54,
        }
    }

    /// The (version, cipher) pair kTLS would use for a rustls cipher suite; `None` for a suite
    /// the kernel can't run (anything but the TLS 1.3 AEAD suites and the TLS 1.2 ECDHE
    /// AES-GCM / ChaCha20-Poly1305 suites).
    pub fn of_suite(suite: rustls::SupportedCipherSuite) -> Option<(KtlsVersion, KtlsCipher)> {
        use rustls::CipherSuite as C;
        let cipher = match suite.suite() {
            C::TLS13_AES_128_GCM_SHA256 => (KtlsVersion::Tls13, Self::Aes128Gcm),
            C::TLS13_AES_256_GCM_SHA384 => (KtlsVersion::Tls13, Self::Aes256Gcm),
            C::TLS13_CHACHA20_POLY1305_SHA256 => (KtlsVersion::Tls13, Self::Chacha20Poly1305),
            C::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
            | C::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 => (KtlsVersion::Tls12, Self::Aes128Gcm),
            C::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
            | C::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384 => (KtlsVersion::Tls12, Self::Aes256Gcm),
            C::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256
            | C::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256 => {
                (KtlsVersion::Tls12, Self::Chacha20Poly1305)
            }
            _ => return None,
        };
        Some(cipher)
    }
}

/// Direction of a kTLS key: what we send (`TLS_TX`) or receive (`TLS_RX`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Direction {
    /// Transmit (`TLS_TX`).
    Tx,
    /// Receive (`TLS_RX`).
    Rx,
}

/// TLS record content type, as carried by the `TLS_GET_RECORD_TYPE` / `TLS_SET_RECORD_TYPE`
/// control messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RecordType(pub u8);

impl RecordType {
    /// change_cipher_spec (20).
    pub const CHANGE_CIPHER_SPEC: RecordType = RecordType(20);
    /// alert (21).
    pub const ALERT: RecordType = RecordType(21);
    /// handshake (22).
    pub const HANDSHAKE: RecordType = RecordType(22);
    /// application_data (23).
    pub const APPLICATION_DATA: RecordType = RecordType(23);
}
