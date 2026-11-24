use std::{ffi::CString, io, os::unix::ffi::OsStrExt, path::Path};

pub(super) fn cstr(p: &Path) -> io::Result<CString> {
    Ok(CString::new(p.as_os_str().as_bytes())?)
}

// Convert Duration to Timespec
// It's strange that io_uring does not impl From<Duration> for Timespec.
pub(super) fn timespec(duration: std::time::Duration) -> io_uring::types::Timespec {
    io_uring::types::Timespec::new()
        .sec(duration.as_secs())
        .nsec(duration.subsec_nanos())
}

/// Do a libc syscall and return `std::io::Result<T>`, where `T` is the return type of
/// `libc::$fn`: `syscall!(fn@RAW(args...))` gives `Ok(ret)`, or `Err(io::Error::last_os_error())`
/// when the call returns -1. The explicit `@RAW` marks that the raw return value (an fd, for
/// example) is not wrapped in an owning type; the caller takes care of it.
///
/// Every argument expression is evaluated exactly once, left to right, outside the `unsafe`
/// block, so an argument that needs `unsafe` must carry its own `unsafe {}` and `// SAFETY:` note
/// at the call site. Each value is bound with `match`, so temporaries created by an argument
/// expression live until the call has returned (as they would in a plain call expression).
///
/// The caller guarantees that the values are valid for `libc::$fn`: pointers point to live memory
/// of the size the function reads or writes, flags are ones it accepts.
#[macro_export]
macro_rules! syscall {
    // Internal: all arguments bound; call the function with the bound values.
    (@bind $fn: ident [$($bound: ident)*]) => {{
        // SAFETY: the block only calls `libc::$fn` with values evaluated before it; the caller of
        // the macro guarantees they are valid for that function (pointers to live memory of the
        // right size, flags it accepts). A bad fd number is not UB: the call fails with -1 and
        // `errno`, turned into `Err` below.
        let res = unsafe { libc::$fn($($bound),*) };
        if res == -1 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(res)
        }
    }};
    // Internal: evaluate the first remaining argument once and bind it to a fresh (hygienic)
    // `arg`, then go on with the rest. `match` keeps the argument's temporaries alive until the
    // whole call has returned.
    (@bind $fn: ident [$($bound: ident)*] $first: expr, $($rest: expr,)*) => {
        match $first {
            arg => $crate::syscall!(@bind $fn [$($bound)* arg] $($rest,)*),
        }
    };
    ($fn: ident @RAW ( $($arg: expr),* $(,)* ) ) => {
        $crate::syscall!(@bind $fn [] $($arg,)*)
    };
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    // Calls libc through FFI, which miri cannot run.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn syscall_args_evaluated_once_in_order() {
        let order = RefCell::new(Vec::new());
        let arg = |i: usize, v: libc::c_int| {
            order.borrow_mut().push(i);
            v
        };
        // fcntl on fd -1 is harmless and fails with EBADF.
        let res = crate::syscall!(fcntl@RAW(arg(0, -1), arg(1, libc::F_GETFD), arg(2, 0),));
        assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::EBADF));
        assert_eq!(*order.borrow(), vec![0, 1, 2]);

        // Integer literals still take the parameter type of the libc function.
        let res = crate::syscall!(close@RAW(-1));
        assert_eq!(res.unwrap_err().raw_os_error(), Some(libc::EBADF));
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn syscall_zero_args() {
        let pid = crate::syscall!(getpid@RAW()).unwrap();
        assert_eq!(pid as u32, std::process::id());
    }
}
