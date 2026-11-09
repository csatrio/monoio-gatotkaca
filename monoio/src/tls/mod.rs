//! TLS support.
//!
//! - `tls-rustls`: [`rustls`] backend.

mod io_wrapper;

#[cfg(feature = "tls-rustls")]
pub mod rustls;
