//! Tasks. `spawn`, `JoinHandle`, `JoinSet` and `LocalSet` arrive with SH-RT; the cooperative
//! scheduling hooks the vendored `sync` code calls are here.

pub mod coop;
