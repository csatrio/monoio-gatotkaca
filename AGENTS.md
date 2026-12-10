# AGENTS.md

Monoio (published as `adaptif-gatotkaca-monoio`, library name `monoio`): a stripped-down, thread-per-core async runtime built only on io_uring. Linux only, kernel 5.6+. There is no epoll/legacy/IOCP driver. A fork of bytedance/monoio; keep `LICENSE-*` and `NOTICE` when changing licensing or packaging.

## Layout
- `monoio/`: the runtime crate (package `adaptif-gatotkaca-monoio`; refer to it as `-p adaptif-gatotkaca-monoio`).
  - `src/`: `builder`, `runtime`, `scheduler`, `task`, `driver/uring` (+ `op`), `io` (rent traits), `buf`, `net/{tcp,udp,unix}`, `fs`, `time`, `blocking`, `macros` (`join!`, `select!`, `try_join!`), `utils`, `tls/rustls` (feature-gated; `tls/io_wrapper.rs` bridges the sync TLS engines to rent IO).
  - `tests/`: integration tests; most need a working io_uring.
  - `examples/`: load reproducers that pin a server runtime to one CPU and clients to others (`--cpu`, `--client-cpus`), built with `cargo build --release -p adaptif-gatotkaca-monoio --example <name>`: `fairness` (bulk streams, open-loop request/response, accept ramp), `smallframes` (many connections, small frames, a `timeout` per frame), `thread_per_core` (echo server on `ThreadPerCore`), `reqresp` (closed-loop request/response: `--conns N` connections send `--sizes 4k,16k,64k` frames and wait for a 70-byte reply, `--bulk M` bulk writers next to them; `--path plain|pipe|mshot|eager|pair|vec` is the server loop, `--ring coop,defer,skipenter,ringfd,fixedfd,minwait<us>,drain<N>` the ring, `--deadline none|timeout|coarse|deadline` the per-frame deadline, `--wset I,S` the working set of the `mshot` ring, `--direct` direct accept; prints frames/s, reply p50/p99, user instructions per frame, and with `metrics` both stats structs), `fs_read_bench` (warm-file read throughput of borrowed `poll_read` vs owned `read_bytes_at`: `-- <dir> <MiB> <chunk KiB> <passes> [both|borrowed|owned]`), `wake_latency` (`--features sync`: latency of a wake into a parked runtime: `rr` two runtimes waking each other, `tr` a plain thread waking a runtime, `et` a plain thread sending over an `event_channel` once per `--wake auto,eventfd,futex`, `pp` two plain threads with `Thread::unpark` as the floor; `--ring defer`), `lfq_bench` (`--features sync`: `event_channel` throughput from 1/4/8 producer threads (`--only chan`) and remote wakes of 256 tasks (`--only wake`), best of N rounds, pinned with `--cpu`/`--producer-cpus`), `multi_thread_bench` (`--features sync`: SO_REUSEPORT echo, a server of `--workers 1,2,4,6` rings against a `launch`ed client runtime of `--client-threads` rings and `--conns` connections doing closed-loop ping-pong of `--size` bytes for `--secs`: messages/s, round-trip p50/p99, connections per server ring; `--pin`, `--steer` (SO_INCOMING_CPU), `--remote` (`spawn_on` round trip); over a real network `--serve addr --for secs --workers W [--pin] [--steer]` on the server (prints per ring: connections, how many had their packets on the ring's CPU, frames) and `--connect addr` on the client), `compat_bench` (`--features sync`: `compat::spawn` against `monoio::spawn` on a worker, and from `block_on` onto the workers), `blocking_bench` (`--features sync`: `--pools ring,mpmc,threadpool` with `--runtimes 1,4,8` sharing one pool of `--threads`: runtime-side cost per `spawn_blocking`, jobs/s, round trip p50/p99 back to back and with workers parked, 1 ms jobs wall time, a blocked job ahead of empty ones, fairness under a flood from another runtime, round trip after the pool grew to 256 threads; `--rescue-us` sets the mpmc `rescue_after`).
- `bench/xversion/`: the fork against its base (upstream monoio 0.2.4, `8675e94`).
  - What it builds: the same request/response server source against `base`, an older fork commit (`old`) and this tree (`new`), plus the fork's recommended server (`best`), all driven by one client built from this tree.
  - How to run: `setup.sh` (worktrees and builds in `target/xversion`), then `VARIANTS="base:server new:server new:best" run.sh <rounds>`; the wakeup benchmark is `target/xversion/b-<v>/t-sync/release/wake`.
  - Results: `docs/performance-improvement/BASELINE.md` (fork `best` against the base: +17% at 8 connections, +30% at 2000).
- `monoio-macros/`: separate proc-macro crate (package `adaptif-gatotkaca-monoio-macros`; proc macros cannot live in the runtime crate, so it is published first): proc macros `#[monoio::main]`, `#[monoio::test]`, `#[monoio::test_all]`, and `select!` internals.
- `tokio-shim/` (package `tokio`, version `1.54.1+gk.N`) and `tokio-shim-macros/` (package `tokio-macros`): the private tokio-compatible API over this runtime, wired into dependent trees with `[patch.crates-io]`; both `publish = false`. Vendors tokio 1.54.1 `io`/`sync`/`net`/macros code (MIT; `vendor-tokio.toml`, `tokio-shim/README.md`). Do not edit vendored files without a `gk:` marker and a `scripts/vendor.py manifest` run. `net` runs in readiness mode: non-blocking std sockets (`tokio-shim/src/net/sys`) inside `io/poll_evented.rs` over the engine's `AsyncFd`; reads `recv` straight into the `ReadBuf`, vectored writes are one `writev(2)`, no io_uring op ever touches a borrowed buffer. Check: `scripts/check/shim-build.sh`.
- `tokio-shim-tests/`: unpublished; reserved for the shim's test subset and dependency suites (later task). Now: the hyper `TokioIo` adapter and the `hyper_h1_zc` example.
- `examples/`: unpublished crate, built with default features off. Run one with `cargo run -p monoio-examples --example echo`. Examples: accept, builder, channel, echo, echo-tfo, join, macro, proxy, tcp_uring, timer, timer-select, uds, tls-rustls-{server,client} (certs in `monoio/tests/certs`).

## Commands
- Check: `cargo check --workspace`
- Test: `cargo test -p adaptif-gatotkaca-monoio` (add `--features splice,mkdirat,...` for the optional ops; they need a new enough kernel)
- Format and lint: `cargo fmt`, `cargo clippy --workspace` (style is in `rustfmt.toml`; some options are nightly-only)
- Local checks before a merge to `main` (no CI): `scripts/check.sh` (kernel, fmt, clippy `-D warnings`, tests under `/tmp/test.lock`, loom models + miri, tree guard, `dyn` guard); `scripts/check.sh --zc` adds the zero-copy proof for IO-path changes; `--bench` the `bench/xversion` throughput gate (≤ 3 % against the previous release tag); `--tag` (before a release tag) both. Details: `scripts/README.md`.
- Zero-copy proof of the shim's `tokio::net::TcpStream`: `scripts/zc/shim-h1.sh` builds `tokio-shim-tests`' `hyper_h1_zc` example (hyper HTTP/1 over the shim on a monoio runtime, `TokioIo` adapter in `tokio-shim-tests/src/lib.rs`) and runs the `h1-writev` case with it: the 64 KiB `GET /big` response must leave as one `writev` with head + body iovecs, no flattened write.
- Concurrency validation (`scripts/check/loom-miri.sh`, about 3 min): every `*::loom_tests` module under `--cfg loom` (task state word: abort and JoinHandle; blocking pool; `SpinLock`; timer entry vs wheel; readiness word and waiters; `SharedFd` close/last drop and in-flight guards), and miri over the lib modules without io_uring FFI (list in the script). A new lock-free or `unsafe` cross-thread protocol gets a `loom_tests` model (shown to fail when the protocol is broken) and its group in the script. The script reruns what drives the `adaptif-gatotkaca-utils` channel and job queue across threads over several seeds with forced address reuse. **A `Waker` given to a `GkReceiver::poll_recv` must really wake**: while a sender is still inside the custom waker's `unpark`, utils (0.17.1 and later) publishes a clone of that task waker and wakes only it, so a no-op waker loses the wakeup (`driver::thread::publish_driver_waker`, `BellContext` in the event channel; forced tests in both `miri_tests`, which hold a sender in `unpark` with `utils::test_pause`). User-visible changes go into `CHANGELOG.md`, under the heading of the release tag that ships them. Cross-thread move/drop matrix of every handle type: `tests/cross_thread.rs` (header lists where each cell is tested).
- **No trait objects** unless `scripts/check/dyn-guard.allow` lists the file with the reason (the `dyn` step of `scripts/check.sh` counts them per file): values of several known types in one place are an enum (`adaptif_gatotkaca_utils::gk_dispatch!`, a `macro_rules!` macro, so nothing extra to publish; or a plain enum when it needs several methods), one type per call site a generic or `impl Trait`. Allowed: closures and data of any user type stored where one type must be named (hooks, builder closures, remote-spawn closures, the CQE hook, `MultiOp<T>` data, the `event_channel` sender cache), signatures std or rustls impose (`Error::source`, rustls provider traits), `tokio-shim`'s vendored `util/typeid.rs` and `signal/reusable_box.rs`, and tests that the API works behind a trait object. Panic payloads are `task::PanicPayload` (named through `std::thread::Result`).
- Stable Rust 1.85+ (the `adaptif-gatotkaca-utils` dependency uses edition 2024). Only the `unstable` feature needs nightly.

## Where to look

This file is for agents working on the repository: layout, commands, checks and the rules to follow. Usage and recipes, requirements, runtime configuration, feature flags, TLS and measured results live in [README.md](README.md); the performance rounds and design notes live under `docs/`.

## Fork rules (gatotkaca zero-copy programme)
These rules apply to every fork in the programme: salvo, monoio-gatotkaca (with the `tokio` shim), tungstenite, tokio-tungstenite, quinn, h3 and h3-quinn. The plan lives in `/home/csatrio/rust-dev/PROJECT_MANAGEMENT/projects/salvo-zc/recon/` (start with `CURRENT-STATE.md` and `fork/00-INDEX.md`).
### Branches
- Name every branch `gk-{crate}-{feature}`.
  - `{crate}` is the Cargo **package** name of the crate you change (for example `salvo-core`, `salvo-extra`, `adaptif-gatotkaca-monoio`, `tokio`, `tungstenite`, `quinn`, `h3-quinn`).
  - `{feature}` is a short description of the change.
  - Both parts are kebab-case: lowercase letters, digits and `-` only. No `/`, `_` or capitals.
  - Examples: `gk-salvo-core-ktls-acceptor`, `gk-adaptif-gatotkaca-monoio-arc-shared-fd`, `gk-quinn-recv-slots`, `gk-tungstenite-vectored-write`.
- One feature per branch. If a change touches two packages, name the branch after the package that carries the main change.
- `main` is the integration branch. Never commit to it directly.
### Merging
- Rebase the branch onto the latest `main`, run the local checks (below), then fast-forward `main` (`git merge --ff-only`). Never create merge commits; history stays linear.
- Commit messages follow Conventional Commits (`feat(ktls): …`, `fix(quinn): …`, `perf: …`, `test: …`, `docs: …`, `chore: …`).
- Every fork is private: never open upstream PRs, and never push to a public remote.
### No GitHub Actions, no CI
- No `.github/` directory, workflows, actions, Dependabot or any other hosted-CI configuration. Delete them if they come in from upstream.
- Don't add CI badges, CI config or references to Actions anywhere.
- All checks run locally (see the next section).
### Local checks (required before every merge to `main`)
Run the repo's check script (`scripts/check.sh`, or `cargo xtask check` where present). It must pass on a Linux ≥ 6.13 machine with the `tls` kernel module loaded. It runs:
1. `cargo fmt --all -- --check`
2. `cargo clippy --workspace --all-targets -- -D warnings`
3. `cargo test --workspace`. Include the io_uring and kTLS tests; don't skip them.
4. The tree guard. These must be empty:
   - `cargo tree -i tower-service`;
   - any `native-tls` or `openssl` crate;
   - any second `tokio`, meaning anything that isn't the shim.
### Zero-copy proof (required for any IO-path change)
Any change that touches socket, TLS, file, body, codec or QUIC data paths must pass the zero-copy check script before merge:
- strace/bpftrace checks:
  - data goes out with `writev`/`sendmsg` and is never flattened into a single `write`;
  - kTLS sockets show `SOL_TLS`;
  - zero-copy sends show `MSG_ZEROCOPY`/`SEND_ZC`.
- Copy and allocation counters: the per-protocol copy counts must match `recon/CURRENT-STATE.md` §5 (HTTP/1 and HTTP/2 0/0, HTTPS 0/0, WebSocket 0/0, HTTP/3 0/1, tus/files 0).
- A change that adds a copy on a hot path is rejected unless `CURRENT-STATE.md` lists it as accepted.
### Development rules
- **Readiness IO only behind tokio traits.** Never submit io_uring ops against a borrowed buffer (`ReadBuf`, `&[u8]`). Use owned buffers (`Bytes`, `BytesMut`, `Vec`) or readiness plus direct syscalls.
- **Vectored writes.** Every stream type that wraps a socket must forward `poll_write_vectored` and return `is_write_vectored() = true`.
- **One tokio.** Code uses `tokio::…` paths, which resolve to the monoio-gatotkaca shim through `[patch.crates-io]`. Never depend on the real tokio or on a second async runtime.
- **TLS** is rustls only, served by kTLS (TLS 1.2 and 1.3, the three AEAD suites, `require_ems = true`). tokio-rustls is only the fallback when kTLS is unavailable. native-tls and openssl are forbidden.
- **Keep the recon current.** When a change alters a plan decision, a copy count or a day estimate, update `PROJECT_MANAGEMENT/projects/salvo-zc/recon/CURRENT-STATE.md` (and the matching `fork/0N-*.md`) as part of the same change.
