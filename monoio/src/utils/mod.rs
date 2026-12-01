//! Common utils

pub(crate) mod box_into_inner;
pub(crate) mod cell;
pub(crate) mod gk_rc;
pub(crate) mod linked_list;
pub(crate) mod slab;
pub(crate) mod spin_lock;
#[cfg(test)]
pub(crate) mod test_pause;
pub(crate) mod thread_id;
pub(crate) mod uring_detect;

mod rand;
pub use rand::thread_rng_n;
pub use uring_detect::detect_uring;

#[cfg(feature = "signal")]
mod ctrlc;
#[cfg(feature = "signal")]
pub use self::ctrlc::{CtrlC, Error as CtrlCError};

#[cfg(feature = "utils")]
mod bind_to_cpu_set;
#[cfg(feature = "utils")]
pub use bind_to_cpu_set::{bind_to_cpu_set, BindError};

#[cfg(feature = "utils")]
mod thread_per_core;
#[cfg(feature = "utils")]
pub use thread_per_core::{CoreInfo, ThreadPerCore, TpcHandle};
