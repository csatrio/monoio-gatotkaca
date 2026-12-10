# Changelog

Changes to `adaptif-gatotkaca-monoio` and the other crates of this workspace, newest first. The engine and its macros
crate are published to crates.io as `adaptif-gatotkaca-monoio` / `adaptif-gatotkaca-monoio-macros`; the private `tokio`
shim is never published and is pinned by a git tag, `tokio-shim-v<tokio version>-gk.<N>`. This file starts at `gk.14`.
For earlier changes see the tags and their messages, and [docs/RELEASES.md](docs/RELEASES.md) for the engine's versions.

## tokio-shim-v1.54.1-gk.15 (2026-12-05)

`tokio` 1.54.1+gk.15, `tokio-macros` 2.7.2+gk.15, `adaptif-gatotkaca-monoio` 0.11.0.

### `adaptif-gatotkaca-monoio`

#### Changed

- Requires `adaptif-gatotkaca-utils` 0.18.1 (was 0.17.1). The runtime's paths are unchanged: both
  `GkTreiberChannel`s (the remote-waker queue and `uring::event_channel`) and the blocking pool's `GkTreiberMpmc`
  use the same API, configuration and protocols. 0.18 adds pooled intrusive nodes, a oneshot on one and
  `gk_dispatch!` (none used here), moves a channel's registry link beside its outbox head (one cache line per
  sender per receive), makes `recv_timeout` treat `Duration::MAX` as no deadline, and aborts on a handle count
  beyond `isize::MAX` as `Arc` does. See
  [docs/performance-improvement/UTILS-0.17.md](docs/performance-improvement/UTILS-0.17.md) ("0.18.1").
- `BlockingQueue::Mpmc` takes its job nodes from a `GkTreiberPool` (utils 0.18) per runtime instead of its own
  per-lane recycling stack: same protocol (no atomic to allocate, one compare-and-swap to return), about 90 fewer
  lines of `unsafe`, nodes allocated in blocks of 1024 (about 40 KiB per runtime, allocated when it first uses the
  pool) instead of one `Box` each. Nodes may outlive the queue, so the queue's ordered teardown is gone.
- No `dyn` where the cases are known: `ring::post` (a command run on another ring's thread) keeps its closure
  inline in the waker's allocation instead of a second `Box<dyn FnOnce>`, the blocking queues' drain callbacks are
  generic, and the unused `Box<dyn Unpark>` / `Arc<dyn Unpark>` impls are gone. What stays `dyn` holds user
  closures, open generic sets, or a public or std signature.
- The workspace uses rustls' aws-lc-rs crypto provider instead of ring, which rustls 0.23.48 deprecates (no
  post-quantum key exchange): the TLS and kTLS tests (dev-dependency), the `ktls-server` and `tls-*` examples,
  `tokio-shim-tests`' `ktls` feature, the shim's `gk-ktls` tests and the feature set of `scripts/check.sh`.
  The library's `tls-rustls-ring` feature stays, documented as deprecated; enabling it with `tls-rustls-aws-lc-rs`
  leaves rustls without a default provider. aws-lc-rs needs a C toolchain to build.
- **Breaking:** `RuntimeBuilder::attach_thread_pool` takes a `blocking::DefaultThreadPool` (was
  `Box<dyn ThreadPool + Send>`): `attach_thread_pool(pool.clone())` instead of `attach_thread_pool(Box::new(..))`.
  `spawn_blocking` reaches the pool through a field, no box and no virtual call.
- `JoinError::into_panic`/`try_into_panic` and `multi_thread::WorkerError` name their payload `task::PanicPayload`,
  an alias of what `std::thread::Result` carries (the same `Box<dyn Any + Send>` type as before).
- Doc examples return `std::io::Result<()>` instead of `Box<dyn Error>`.

#### Removed

- **Breaking:** the `blocking::ThreadPool` trait (custom pools) and the public `blocking::BlockingTask`. A runtime
  takes `DefaultThreadPool` only.

#### Tooling

- `scripts/check.sh` has a `dyn` step (`scripts/check/dyn-guard.sh`): trait objects only where
  `scripts/check/dyn-guard.allow` lists them with the reason (closures and data of any user type, signatures std
  and rustls impose, two vendored tokio files, tests that the public API works behind a trait object). The tests,
  examples and the rustls split tests that used one only to erase a type now use generics, tuples or `gk_dispatch!`
  enums.

### `tokio` (shim) and `tokio-macros`

- `#[tokio::test]` and `#[tokio::main]` check the body's output type with a generic function instead of a
  `dyn Future` coercion; a test's `block_on` takes the pinned future itself (`gk:` patch of `tokio-macros`,
  `scripts/vendor.py` lists it in `MACROS_PATCHED`).
- `gk::zc`: a lent registered buffer is a `Source` enum (the ring buffer's home, or a test buffer) instead of an
  `Arc<dyn FixedSource>`.
- Vendored doc examples return `std::io::Result<()>` (`gk:` markers; three map a non-io error with
  `io::Error::other`).

## tokio-shim-v1.54.1-gk.14 (2026-12-01)

`tokio` 1.54.1+gk.14, `tokio-macros` 2.7.2+gk.14, `adaptif-gatotkaca-monoio` 0.11.0.

### `adaptif-gatotkaca-monoio`

#### Fixed

- **Lost wakeups with `adaptif-gatotkaca-utils` 0.17.1**, in `uring::event_channel` and, with the `sync` feature, in
  wakes from other threads. Since 0.17.1, while a sender is still inside the channel's `unpark`, a receiver that goes
  back to sleep is woken only through the task waker it gave `poll_recv`. Both receivers gave it a waker that did
  nothing, so the next sender woke nobody:
  - an `event_channel` receiver could stay asleep although messages were queued, until something else polled it or the
    last `EventSender` was dropped;
  - a runtime could stay parked with a woken task not run, until another event woke it.

  Both now pass a task waker that wakes. The earlier code asked for `adaptif-gatotkaca-utils = "0.17.0"`, which also
  admits 0.17.1: a build of it that resolved 0.17.1 is affected.
- **Undefined behaviour in the channels' memory arena** (under Stacked Borrows; Tree Borrows accepts the old code, and no
  misbehaviour was observed). The pointer to a reused block was made from a reference to the block's header, which does
  not cover the block. It is now made from the memory segment's pointer.

#### Changed

- Requires `adaptif-gatotkaca-utils` 0.17.1, which fixes use-after-frees and stranded sends in its channel, stacks and
  job queue.

#### Tests

- Lost-wakeup tests for both sleep protocols: a forced interleaving (a sender held inside `unpark`, also with the
  receiver dropped meanwhile) and runs against two sending threads.
- Tests of the channel on the runtime's arena (sender churn while the receiver drains and drops), of reusing a freed
  arena block, and of concurrent push and pop on the blocking pool's MPMC queue.
- `scripts/check/loom-miri.sh` runs them, five more arena tests, and a second pass over several seeds that makes miri
  reuse freed addresses (`MIRI_SEEDS`, default 8).

### Lint cleanup

- Clippy with `-D warnings` is clean in debug and release, with and without default features. The driver's borrow
  guard now implements `Drop` in every build (empty without debug assertions).
- The tests and examples build under `--no-default-features` (a dev-dependency enables `macros`; test items are gated on
  the features they need). `tokio-shim-tests` takes `hyper-util` and `http-body-util` as dev-dependencies.
- `shellcheck` is clean (`.shellcheckrc` at the root).
