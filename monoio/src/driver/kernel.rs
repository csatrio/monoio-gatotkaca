//! What the running kernel supports, detected once per process.
//!
//! Detection uses the kernel's own answers, not its version number (distributions backport
//! io_uring features): a throwaway ring is built with the flags in question, its opcode probe
//! and feature flags are read, and `IORING_REGISTER_SEND_MSG_RING` posts one message into it.
//! The runtime picks its defaults and wakeup paths from the result, so a binary uses the best
//! mechanism of whatever kernel it runs on.
//!
//! The cargo features `min-kernel-6-1`, `min-kernel-6-7` and `min-kernel-6-13` declare a
//! minimum kernel: the checks they cover become constants, so the fallbacks for older kernels
//! are compiled out, and building a runtime on an older kernel fails with `Unsupported` instead
//! of falling back.

use std::{fmt, io, os::fd::AsRawFd, sync::OnceLock};

use io_uring::{opcode, IoUring, Probe};

/// What the running kernel supports (see [`kernel_support`]).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct KernelSupport {
    /// `uname -r`.
    pub release: String,
    /// `(major, minor)` parsed from `release` (`(0, 0)` if unparsable). For display only; every
    /// decision uses the detected features below.
    pub version: (u32, u32),
    /// io_uring works at all (a ring could be built).
    pub io_uring: bool,
    /// `IORING_SETUP_DEFER_TASKRUN` with `SINGLE_ISSUER` and `TASKRUN_FLAG` (Linux 6.1+).
    pub defer_taskrun: bool,
    /// `IORING_OP_FUTEX_WAIT` (Linux 6.7+).
    pub futex_wait: bool,
    /// `IORING_REGISTER_SEND_MSG_RING`: a thread without a ring posts into one (Linux 6.13+).
    pub send_msg_ring: bool,
    /// `IORING_OP_MSG_RING` (Linux 5.18+).
    pub msg_ring: bool,
    /// `IORING_FEAT_EXT_ARG`: wait with a timeout without a timeout SQE (Linux 5.11+).
    pub ext_arg: bool,
    /// `IORING_FEAT_MIN_TIMEOUT`: batching waits (Linux 6.12+).
    pub min_timeout: bool,
}

impl fmt::Display for KernelSupport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Linux {}: io_uring {}, defer_taskrun {}, futex_wait {}, send_msg_ring {}, msg_ring {}, \
             ext_arg {}, min_timeout {}",
            self.release,
            self.io_uring,
            self.defer_taskrun,
            self.futex_wait,
            self.send_msg_ring,
            self.msg_ring,
            self.ext_arg,
            self.min_timeout
        )
    }
}

/// What the running kernel supports, detected on the first call (one throwaway ring, a few
/// syscalls) and cached for the process.
pub fn kernel_support() -> &'static KernelSupport {
    static SUPPORT: OnceLock<KernelSupport> = OnceLock::new();
    SUPPORT.get_or_init(detect)
}

fn detect() -> KernelSupport {
    let release = release();
    let version = parse_version(&release);
    let mut s = KernelSupport {
        release,
        version,
        io_uring: false,
        defer_taskrun: false,
        futex_wait: false,
        send_msg_ring: false,
        msg_ring: false,
        ext_arg: false,
        min_timeout: false,
    };
    let defer = IoUring::builder()
        .setup_single_issuer()
        .setup_defer_taskrun()
        .setup_taskrun_flag()
        .build(2);
    let ring = match defer {
        Ok(ring) => {
            s.defer_taskrun = true;
            ring
        }
        Err(_) => match IoUring::new(2) {
            Ok(ring) => ring,
            Err(_) => return s,
        },
    };
    s.io_uring = true;
    s.ext_arg = ring.params().is_feature_ext_arg();
    s.min_timeout = ring.params().is_feature_min_timeout();
    let mut probe = Probe::new();
    if ring.submitter().register_probe(&mut probe).is_ok() {
        s.futex_wait = probe.is_supported(opcode::FutexWait::CODE);
        s.msg_ring = probe.is_supported(opcode::MsgRingData::CODE);
    }
    // Post one message into the probe ring: only a kernel with the call accepts it.
    s.send_msg_ring = s.msg_ring && super::doorbell::send_msg_ring_raw(ring.as_raw_fd(), 0);
    s
}

fn release() -> String {
    // SAFETY: `uname` fills the zeroed struct; its fields are NUL-terminated.
    unsafe {
        let mut u: libc::utsname = std::mem::zeroed();
        if libc::uname(&mut u) != 0 {
            return String::new();
        }
        std::ffi::CStr::from_ptr(u.release.as_ptr())
            .to_string_lossy()
            .into_owned()
    }
}

fn parse_version(release: &str) -> (u32, u32) {
    let mut it = release
        .split(|c: char| !c.is_ascii_digit())
        .map(|x| x.parse::<u32>().ok());
    match (it.next().flatten(), it.next().flatten()) {
        (Some(a), Some(b)) => (a, b),
        _ => (0, 0),
    }
}

// ===== checks with the minimum-kernel features folded in =====

/// `DEFER_TASKRUN` rings.
#[inline]
pub(crate) fn has_defer_taskrun() -> bool {
    cfg!(feature = "min-kernel-6-1") || kernel_support().defer_taskrun
}

/// `IORING_OP_FUTEX_WAIT`.
#[inline]
pub(crate) fn has_futex_wait() -> bool {
    cfg!(feature = "min-kernel-6-7") || kernel_support().futex_wait
}

/// `IORING_REGISTER_SEND_MSG_RING`.
#[inline]
pub(crate) fn has_send_msg_ring() -> bool {
    cfg!(feature = "min-kernel-6-13") || kernel_support().send_msg_ring
}

/// `IORING_SEND_ZC_REPORT_USAGE` on zero-copy sends (Linux 6.2+; older kernels reject the flag
/// with `EINVAL`). No opcode to probe: decided by the kernel version, or by `min-kernel-6-13`.
pub(crate) fn has_zc_report_usage() -> bool {
    cfg!(feature = "min-kernel-6-13") || kernel_support().version >= (6, 2)
}

/// The minimum kernel the crate was built for (`min-kernel-*` features), if any.
pub(crate) const MIN_KERNEL: Option<&str> = if cfg!(feature = "min-kernel-6-13") {
    Some("6.13")
} else if cfg!(feature = "min-kernel-6-7") {
    Some("6.7")
} else if cfg!(feature = "min-kernel-6-1") {
    Some("6.1")
} else {
    None
};

/// With a `min-kernel-*` feature: `Unsupported` if the running kernel lacks what it promises.
/// Checked once per process, when the first runtime is built.
pub(crate) fn check_min_kernel() -> io::Result<()> {
    let Some(min) = MIN_KERNEL else {
        return Ok(());
    };
    static CHECK: OnceLock<Result<(), String>> = OnceLock::new();
    let res = CHECK.get_or_init(|| {
        let s = kernel_support();
        let missing: Vec<&str> = [
            (
                cfg!(feature = "min-kernel-6-1") && !s.defer_taskrun,
                "defer_taskrun",
            ),
            (
                cfg!(feature = "min-kernel-6-7") && !s.futex_wait,
                "futex_wait",
            ),
            (
                cfg!(feature = "min-kernel-6-13") && !s.send_msg_ring,
                "send_msg_ring",
            ),
        ]
        .into_iter()
        .filter_map(|(miss, name)| miss.then_some(name))
        .collect();
        if missing.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "monoio was built with min-kernel-{} (Linux {min}+), but this kernel ({}) lacks {}",
                min.replace('.', "-"),
                s.release,
                missing.join(", ")
            ))
        }
    });
    res.clone()
        .map_err(|e| io::Error::new(io::ErrorKind::Unsupported, e))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions() {
        assert_eq!(parse_version("7.0.0-42-generic"), (7, 0));
        assert_eq!(parse_version("6.13.2"), (6, 13));
        assert_eq!(parse_version("5.15.0-1.el9"), (5, 15));
        assert_eq!(parse_version(""), (0, 0));
    }

    #[test]
    fn this_kernel() {
        let s = kernel_support();
        println!("{s}");
        // Each later feature implies the earlier ones on mainline kernels.
        if s.send_msg_ring {
            assert!(s.msg_ring);
        }
        assert!(check_min_kernel().is_ok());
    }
}
