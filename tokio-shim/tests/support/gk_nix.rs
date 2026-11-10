//! gk: stand-in for the few `nix` items `net_unix_pipe.rs` uses (nix is not a dev-dependency of the
//! shim), over `libc`. Included as `#[path = "support/gk_nix.rs"] mod nix;`.
#![allow(dead_code, non_upper_case_globals)]

pub mod sys {
    pub mod stat {
        #[derive(Clone, Copy)]
        pub struct Mode(pub libc::mode_t);

        impl Mode {
            pub const S_IRWXU: Mode = Mode(libc::S_IRWXU);
        }
    }
}

pub mod fcntl {
    use std::io;
    use std::os::fd::{AsRawFd, BorrowedFd};

    #[derive(Clone, Copy)]
    pub struct OFlag(pub libc::c_int);

    impl OFlag {
        pub const O_CLOEXEC: OFlag = OFlag(libc::O_CLOEXEC);
        pub const O_NONBLOCK: OFlag = OFlag(libc::O_NONBLOCK);
    }

    impl std::ops::BitOr for OFlag {
        type Output = OFlag;
        fn bitor(self, rhs: OFlag) -> OFlag {
            OFlag(self.0 | rhs.0)
        }
    }

    /// Only `F_GETFL`.
    pub struct FcntlGetFl;
    pub const F_GETFL: FcntlGetFl = FcntlGetFl;

    pub fn fcntl(fd: BorrowedFd<'_>, _cmd: FcntlGetFl) -> io::Result<libc::c_int> {
        let r = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
        if r < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(r)
        }
    }
}

pub mod unistd {
    use super::fcntl::OFlag;
    use super::sys::stat::Mode;
    use std::io;
    use std::os::fd::{FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    pub fn mkfifo(path: &Path, mode: Mode) -> io::Result<()> {
        let c = std::ffi::CString::new(path.as_os_str().as_bytes())?;
        if unsafe { libc::mkfifo(c.as_ptr(), mode.0) } < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    pub fn pipe2(flags: OFlag) -> io::Result<(OwnedFd, OwnedFd)> {
        let mut fds = [0; 2];
        if unsafe { libc::pipe2(fds.as_mut_ptr(), flags.0) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
    }
}
