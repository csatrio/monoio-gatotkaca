# tokio-shim: the `tokio` package over monoio-gatotkaca

A package literally named **`tokio`** (version `1.54.1+gk.N`, `publish = false`) that replaces crates.io
tokio in a dependency tree via `[patch.crates-io]`. hyper, hyper-util, h2, tokio-util, tokio-rustls,
tokio-tungstenite, quinn, tus and salvo keep their `tokio::…` code. **Private: never publish it**
(the name belongs to the tokio project).

`tokio-shim-macros/` is the matching `tokio-macros` (2.7.2, vendored verbatim, `publish = false`).

## Wiring (downstream workspace, e.g. salvo-zc)

```toml
[patch.crates-io]
tokio        = { git = "ssh://git@github.com/csatrio/monoio-gatotkaca-zc.git", tag = "tokio-shim-v1.54.1-gk.1" }
tokio-macros = { git = "ssh://git@github.com/csatrio/monoio-gatotkaca-zc.git", tag = "tokio-shim-v1.54.1-gk.1" }
```

* Pin a **tag**, never a branch. Only the root workspace's `[patch]` counts: every downstream workspace
  repeats the two lines.
* Local development: the same two keys with `path = "…/monoio-gatotkaca-zc/tokio-shim"` and
  `"…/tokio-shim-macros"` in an uncommitted `.cargo/config.toml` `[patch.crates-io]` table.
* Tree guard: `cargo tree -i tokio` lists exactly one `tokio`, with the shim as its source.
* This workspace patches itself the same way (root `Cargo.toml`), so anything built here that depends on
  `tokio` uses the shim.
* The version satisfies every `tokio` requirement in the tree (tokio-util needs `>= 1.51`). `+gk.N` counts
  shim revisions on the 1.54.1 base (Cargo ignores build metadata when resolving). Bump both versions (`tokio-shim/Cargo.toml` to `<X>+gk.N`, `tokio-shim-macros/Cargo.toml` to `…+gk.N`) in the commit that is tagged `tokio-shim-v<X>-gk.N`; `scripts/check.sh --tag` fails on a mismatch.

## What is in it

| Module | State | Source |
|---|---|---|
| `io` traits and utilities (`AsyncRead`, `AsyncWrite`, `AsyncBufRead`, `AsyncSeek`, `ReadBuf`, `Interest`, `Ready`, `split`, `copy*`, `duplex`, `BufReader`/`BufWriter`/`BufStream`, Ext traits, `empty`/`sink`/`repeat`) | done | vendored tokio 1.54.1 |
| `sync` (`mpsc`, `oneshot`, `watch`, `broadcast`, `Mutex`, `RwLock`, `Semaphore`, `Notify`, `Barrier`, `OnceCell`, `SetOnce`, `AtomicWaker`) | done | vendored tokio 1.54.1 |
| `select!`, `join!`, `try_join!`, `pin!`, `ready!` | done | vendored tokio 1.54.1 |
| `#[main]`, `#[test]` | re-exported; they expand to `tokio::runtime::Builder`, so they work with SH-RT | tokio-macros 2.7.2 |
| `time` | engine `sleep`/`timeout`/`Instant`/`Sleep`/`Timeout`/`error` + vendored tokio `Interval` (`reset*`, `MissedTickBehavior`); `pause`/`resume`/`advance` (`test-util`) are the engine's virtual clock (current-thread only, one clock per `block_on` ring); see the `time` module docs | engine + vendored tokio 1.54.1 |
| `task::coop` | done: the engine's budget (`monoio::task::coop`, 128 per task poll, reset by the engine before each task poll); `poll_proceed`, `RestoreOnPending`, `has_budget_remaining`, `consume_budget`, `unconstrained`/`Unconstrained` re-exported, `cooperative`/`Coop` and `poll_budget_available` built on them. Outside an engine runtime (`runtime::park` `block_on` on a plain thread) there is no budget | shim over engine |
| `net` (`TcpListener`, `TcpStream`, `TcpSocket`, `UdpSocket`, `UnixListener`, `UnixStream`, `UnixDatagram`, `UnixSocket`, `unix::pipe`, splits, `lookup_host`, `ToSocketAddrs`) | done, readiness mode: one direct non-blocking syscall per read/write into the caller's memory (`writev` for vectored writes, `is_write_vectored()` true), readiness from `PollEvented` over the engine (`src/io/poll_evented.rs`), mio replaced by `src/net/sys/` (std sockets, `NONBLOCK|CLOEXEC`); lazy registration (readiness starts empty as in tokio; only accepted/connected sockets and `pair()` `assume_ready`, and UDP/Unix datagram sockets start WRITABLE; `try_io` sees only what a wait folded), no `PRIORITY`, host names resolved on the runtime's blocking pool (`spawn_blocking`, panics outside a runtime as in tokio); no `windows` | vendored tokio 1.54.1 + shim |
| `io::unix::AsyncFd` (+ guards, `TryIoError`, `AsyncFdRegisterError`) | done: tokio's signatures over `monoio::io::AsyncFd` (`src/io/async_fd.rs`); nothing registered until the first wait (no panic outside a runtime at construction); `Interest::PRIORITY` is `ErrorKind::Unsupported` (io_uring poll CQEs carry the wakeup key and every data wakeup has `POLLPRI`, so priority cannot be told apart) | shim |
| `task` (`spawn`, `spawn_blocking`, `spawn_local`, `block_in_place`, `yield_now`, `JoinHandle`, `AbortHandle`, `JoinError`, `Id`, `JoinSet`, `LocalSet`, `task_local!`) | done: handles from the engine, `JoinSet` and `task_local!` vendored, `LocalSet` a shim newtype (also a `Future`); `block_in_place` runs in place and never panics (see Known differences) | engine + vendored + shim |
| `runtime` (`Builder`, `Runtime`, `Handle`, `EnterGuard`, `RuntimeFlavor`, `TryCurrentError`) | done: the engine's compat launcher (`monoio::multi_thread::compat`, spawn-time placement, no migration); `Builder` is a shim newtype (`start_paused` forwards to the engine builder; current-thread only) | engine + shim |
| `signal` (`ctrl_c`, `unix::{signal, Signal, SignalKind}`) | done: vendored tokio 1.54.1 registry/`SignalKind`/`Signal` (signal-hook-registry handler + `watch`); tokio's signal driver is replaced by one process-global std thread `tokio-shim-signal` that blocks on the self-pipe and broadcasts, so `signal()` works from any thread, inside or outside a runtime (tokio panics without a signal driver); no `windows` | vendored tokio 1.54.1 + shim |
| `io::{stdin, stdout, stderr}` (`io-std`) | done: tokio's `Blocking<T>` over the engine's `spawn_blocking` (stdio is not zero-copy) | vendored tokio 1.54.1 |
| `fs` | done (SH-FS): tokio's `File` over the engine's borrowed-mode `fs::File` (staged ring IO, `RWF_NOWAIT` warm reads); `gk` adds the owned API | shim |
| `process` | never implemented (feature exists so dependents resolve) | |
| `gk` (feature) | shim-only extensions (kTLS, owned fs mode, `bind_per_core`), filled by their tasks | |

### Not provided (tokio 1.54.1 stable items)

- `Handle::id`, `runtime::Id`
- `LocalSet::enter`, `LocalSet::id`, `task::LocalEnterGuard`
- runtime metrics: `Handle::metrics`, `Runtime::metrics`, `LocalRuntime::metrics`, `runtime::RuntimeMetrics`
- `runtime::is_rt_shutdown_err`
- `process` (`Command`, `Child`, …): the module is a stub

### Known differences (from the tokio test subset)

tokio 1.54.1's own tests run against the shim (`tokio-shim/tests/`, files not ported:
`tokio-shim-tests/SKIPPED.md`, gate: `scripts/check/tokio-subset.sh`). Tests that hit one of these are
`#[ignore = "gk: known difference: …"]`:

- IO is driven per ring: a socket or file future must be polled on a runtime thread (a worker, a task,
  or inside any `block_on`). Timers and `spawn_blocking` also work on a `spawn_blocking` thread or after
  a bare `rt.enter()` (they use a wheel of the entered runtime); socket and file IO there panics with
  "there is no reactor running".
- IO and timers are always enabled; nothing panics on a runtime built without `enable_io`/`enable_time`.
  A socket can be created outside any runtime (it registers with a ring on its first poll).
- Lazy registration: a fresh socket has empty readiness and nothing armed until the first wait, so
  `try_io` sees only readiness that an earlier wait folded (tokio's epoll registration already reported
  the initial state).
- After a runtime shut down, its timers do not panic on the next poll, and a `spawn_blocking` task the
  pool has not started is cancelled.
- No work stealing, `block_in_place` runs the closure in place, concurrent `block_on`s of a
  current-thread runtime each report `worker_index() == Some(0)`: see the headers of `tests/rt_handle.rs`, `tests/task_blocking.rs`.

### Known differences (behaviour)

- A woken task isn't run in the waker's LIFO slot. Tasks are placed on a worker at spawn and never
  migrate, so a task woken from another worker runs at once on its own worker, in parallel with
  the waker. tokio runs it after the waking task yields. Races that tokio's ordering hides show up
  here. Example: hyper's `client::conn::http1::SendRequest::send_request` called without awaiting
  `SendRequest::ready()` first fails with "operation was canceled" (source: "connection was not
  ready"). Call `ready()` before every `send_request`, as hyper requires. Test:
  `tokio-shim-tests/tests/hyper_client_keepalive.rs` (the no-`ready()` variant is ignored as a
  known difference; #1329, #1330).
- `block_on`'s future is polled as an ordinary task: it is queued FIFO among the spawned tasks and
  polled after each wake. tokio's current-thread scheduler polls it only at the top of its loop
  (after the run queue drains, or every 61 tasks). Same scheduler area as #1337 (self-woken tasks
  re-polled in the same round). A server connection run as the `block_on` future therefore flushes
  after each wake from a spawned task, as it would on tokio inside `tokio::spawn`. Example: hyper's
  `h2_connect_zero_window_then_release` writes 3 times instead of once, the h2 client closes with
  the last frame unread, and the server can see `ConnectionReset`. That test is skipped in
  `scripts/check/deps-suites.list` (#1320, #1350).

Every feature any crate in the tree requests exists (`full`, `fs`, `io-util`, `io-std`, `macros`, `net`,
`process`, `rt`, `rt-multi-thread`, `signal`, `sync`, `test-util`, `time`, `parking_lot`, `tracing`,
`stats`, `taskdump`), even when it has no content yet: Cargo fails resolution otherwise. Shim-only:
`gk`, `gk-udp-zc`.

## Known differences (ignored tokio tests)

Each one is a ported tokio 1.54.1 test marked `#[ignore = "known difference: …"]` (issue #105). None
of them is reachable from what salvo, hyper, h2, tokio-util, tokio-rustls, tokio-tungstenite and quinn
call (checked in their sources, SH-RT-PARITY): none of them calls `block_in_place`, `task::id`/`try_id`
or nests a `block_on`. tokio-util's `SyncIoBridge` calls `Handle::block_on` only from `spawn_blocking`,
as its docs require. hyper's and tokio-util's `spawn_local` users run inside a `LocalSet` or local
executor, where both behave the same. Where the shim differs, it allows what tokio forbids, or the
difference is only in a panic message.

| Test(s) | tokio | shim | Why it stays |
|---|---|---|---|
| `task_blocking`: `no_block_in_current_thread_scheduler`, `no_block_in_current_thread_block_on`; `task_local_set`: `local_threadpool_blocking_in_place`, `block_in_place_in_{run_until,spawn_local,spawn_local_drop}_{mt,ct}` (9) | `block_in_place` panics on a current-thread runtime and inside a `LocalSet` | runs the closure in place, never panics | the engine never moves tasks off a thread, so running in place is its only mode; panicking would only reject code that works |
| `task_blocking::can_enter_current_thread_rt_from_within_block_in_place`, `task_id::task_id_block_in_place_block_on_spawn` (2) | a `block_on` inside `block_in_place` (multi-thread) works | panics "Cannot start a runtime from within a runtime" | the closure runs on the thread that drives the ring, which stays current; nesting a second ring there would block the first one's tasks and IO |
| `task_blocking::useful_panic_message_when_dropping_rt_in_rt` (1) | dropping a runtime inside a runtime panics "Cannot drop a runtime …" | no panic: the inner runtime is dropped | dropping a compat runtime inside another runtime works (its tasks are cancelled or dropped there); the panic would only reject code that works |
| `task_id::task_try_id_inside_block_on`, `task_id_inside_block_on_panic_caller` (2) | `task::try_id()` is `None` and `task::id()` panics inside `block_on` | `Some`: the engine runs the `block_on` future as a task | only observable through `try_id`/`id` |
| `task_id::task_id_output_destructor_handle_dropped_{before,after}_completion` (2) | a task output dropped with its `JoinHandle` sees the task's id | `task::try_id()` is not the task's id there | only observable through `try_id`/`id` in an output's `Drop` |
| `rt_local::test_spawn_local_in_{current,multi}_thread_runtime`, `task_join_set::spawn_local::panic_in_multi_thread_runtime` (3) | `spawn_local` outside a `LocalSet`/`LocalRuntime` panics | allowed on any thread that drives a runtime (every engine task is local) | allows more than tokio; no correct program sees it |
| `rt_local::test_spawn_local_from_guard_other_thread` (1) | panics "Local tasks can only be spawned on a LocalRuntime from the thread …" | panics, with the "`spawn_local` called from outside …" message | only the message differs |

Not test-ignored, documented where they live:
- **First poll of a due timer** (issue #106): on tokio's paused clock, `sleep(0)`, `sleep_until(now)`,
  a fresh `Interval`'s first tick and `timeout(0, …)` are `Ready` on their first poll, and in the shim
  too. On a real clock both tokio 1.54.1 and the shim return `Pending` (the deadline is rounded up to
  the next 1 ms tick). A deadline already passed is `Ready` in both, although on a busy runtime both
  can return `Pending` for one wheel tick. `tests/time_shim.rs` (`first_poll_*`) pins this.
- **Current-thread task placement** (issue #60): a task stays on the thread that first ran it. A
  shutdown cancels it on that thread: at once if the thread is inside a `block_on` of the runtime,
  otherwise at its next compat `block_on` or when it exits. tokio cancels it in the shutdown. See
  `monoio::multi_thread::compat` (module docs) and `monoio/tests/compat_runtime.rs`.

## Vendoring and licence

Vendored code is tokio, MIT, Copyright (c) Tokio Contributors: `LICENSE-MIT-TOKIO`, the repository's
`NOTICE` and `LICENSE-THIRD-PARTY`. Original headers stay in every file, local edits are marked `gk:`.
`vendor-tokio.toml` pins the upstream tag and commit and lists each vendored file as `verbatim` or
`patched`, plus the files that are deliberately not vendored. `python3 -I scripts/vendor.py check`
verifies it against the upstream tag (`TOKIO_REPO`, default `/home/csatrio/rust-dev/tokio`);
`manifest` regenerates the file list. Re-vendor on the triggers in `recon/fork/02-tokio-shim.md` §7–§9.

## Checks

`scripts/check/shim-build.sh` (every feature alone, fmt, clippy `-D warnings`, doc, cargo deny, vendoring
manifest, shim tree guard). The `test` step of `scripts/check.sh` (scripts/check/test.sh), under the test
lock, runs the workspace tests and then `cargo test -p tokio -p tokio-macros --features full,test-util`
(`GK_SHIM_TEST_FEATURES`): the unit tests (vendored `sync`, `util`, `io`) and `tests/vendored_smoke.rs`,
which must run at least 8 tests or the step fails. The tokio test subset and
the dependency suites arrive with SH-VALIDATE. The vendored `loom` models (tokio's `sync::tests::loom_*` and
`sync::watch::tests`) build with the `cfg(loom)` `loom` dev-dependency (as upstream tokio) and run in the
`loom-miri` step of `scripts/check.sh` (`scripts/check/loom-miri.sh`, `SHIM_LOOM_GROUPS`, `--cfg loom`, release,
with a minimum test count per group); the same step runs the shim's lib unit tests without FFI under miri
(`MIRI_SHIM_MODULES`).
