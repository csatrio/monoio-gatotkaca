# Monoio

A thread-per-core Rust async runtime built purely on io_uring.

This is a stripped-down fork of [Monoio](https://github.com/bytedance/monoio) by ByteDance and the Monoio contributors. It runs only on Linux and only on io_uring. It is the runtime behind the transport system of adaptif-gatotkaca, from [Adaptif](https://www.adaptif.co.id).

- Linux only, kernel 5.6+.
- TLS: rustls behind the `tls-rustls` feature (see `monoio::tls`), plus in-kernel TLS (`ktls`, Linux 6.13+) for TLS 1.2/1.3 server sessions.
- Tasks are `!Send`, so thread-local state is safe and cheap. With `sync`, the IO and timer handles themselves are `Send + Sync` and may move between runtime threads.
- Tasks have join handles: `JoinHandle<T>` with `abort()` from any thread, `JoinSet`, `LocalSet`, task ids, and panics captured as `JoinError` (0.11).
- IO takes ownership of buffers, which io_uring requires. Calls return `(result, buffer)`.
- One runtime per core is the model: `RuntimeBuilder::multi_thread()` runs one io_uring ring per thread with `SO_REUSEPORT`, optionally steering connections by packet CPU.
- Tokio compatibility: this repository also contains `tokio-shim`, a package literally named `tokio` (1.54.1-based) that runs tokio-API code on this runtime through `[patch.crates-io]`. See [Tokio compatibility](#tokio-compatibility-the-tokio-shim).
- Intended for IO-bound servers such as proxies and load balancers. It is not a drop-in replacement for Tokio in general: tasks never migrate between cores, so with very unbalanced workloads some cores sit idle and Tokio's work stealing can do better. The shim removes the API barrier, not this scheduling difference.

For the design, feature flags and configuration, see [AGENTS.md](https://github.com/csatrio/monoio-gatotkaca/blob/main/AGENTS.md).

## What's new in 0.11

- **Tokio compatibility.** The `tokio` shim (`tokio` 1.54.1+gk.15): tokio's API, including hyper, h2, tokio-util and salvo, running on this runtime through `[patch.crates-io]`. See [Tokio compatibility](#tokio-compatibility-the-tokio-shim).
- **Tokio's task model (breaking).** `JoinHandle<T>` resolves to `Result<T, task::JoinError>`; a panic in a spawned task is caught and returned instead of unwinding out of `block_on`. `spawn_blocking` returns a `JoinHandle<R>`. New: `JoinHandle::{abort, abort_handle, id}`, `task::AbortHandle`, `task::{Id, id, try_id}`, `JoinSet`, `LocalSet`, `spawn_local`, `block_in_place` and `task::compat`.
- **Send IO and timer handles (`sync`).** Sockets, listeners, `UdpSocket`, the Unix types, `File`, `Sleep`/`Interval`/`Deadline`/`Timeout` and `JoinHandle` are `Send + Sync` and can move between runtime threads; ring state is released on its own ring.
- **In-kernel TLS (`ktls`).** `TcpStream::into_ktls(config)` for TLS 1.2/1.3 server sessions handed to the kernel after a rustls handshake (Linux 6.13+).
- **UDP zero-copy (`udp-zc`).** `UdpSocket::send_msg_zc` with `SENDMSG_ZC` and GSO/pktinfo/ECN control messages (Linux 6.1+).
- **Virtual clock for tests (`test-util`).** `time::{pause, resume, advance}`, `RuntimeBuilder::start_paused` and auto-advance (tokio's `test-util`).
- **Runtime shutdown releases the ring.** Dropping a runtime drains its completions, lets staged file writes finish, cancels in-flight ops and drops the tasks parked on IO. Data the kernel may still be using is never freed (it is leaked at the deadline instead).
- **Blocking pool (breaking).** `RuntimeBuilder::attach_thread_pool` takes a `blocking::DefaultThreadPool`; the `ThreadPool` trait is gone. The `Mpmc` queue uses `adaptif-gatotkaca-utils`' pooled job nodes.
- **TLS backends.** Native-TLS/OpenSSL support is removed: TLS is rustls only. The workspace's tests and examples use rustls' `aws-lc-rs` provider; `tls-rustls-ring` remains but is deprecated by rustls.
- **Dependency.** `adaptif-gatotkaca-utils` 0.18.1.

## Requirements
- Rust 1.85 or newer (nightly only for the `unstable` feature).
- Linux kernel 5.6+ with io_uring enabled. Containers and sandboxes often block it. Check with `monoio::utils::detect_uring()`.
- Newer kernels get faster defaults automatically. The runtime checks once per process what the kernel supports (`monoio::uring::kernel_support()`, from the kernel's io_uring feature flags and opcodes, not its version number):
  - **Linux 6.1+:** `RuntimeBuilder::new()` builds a `defer_taskrun` ring with `drain_taskrun(2)`, the recommended server setup. `register_ring_fd` and `skip_empty_enter` are on everywhere.
  - **Linux 6.7+:** other threads wake a `defer_taskrun` ring through a futex.
  - **Linux 6.13+:** other threads wake a plain ring by posting a message straight into it.
  - **Older kernels** fall back to an eventfd.

  `RuntimeBuilder::kernel_defaults(false)` keeps the old plain ring. If you know the kernel your binary will run on, the cargo features `min-kernel-6-1`, `min-kernel-6-7` and `min-kernel-6-13` compile out the fallbacks; building a runtime on an older kernel then fails with `Unsupported`.
- A sufficient memlock limit: `ulimit -l` should be at least 512 (KiB), or `unlimited`. If IO fails with os error 105 (`No buffer space available`), raise it in `/etc/security/limits.conf` or via systemd `LimitMEMLOCK`.

## Quick start
```toml
[dependencies]
adaptif-gatotkaca-monoio = "0.11"
```
The library is still named `monoio`, so code says `use monoio::...` and `#[monoio::main]`.

```rust,no_run
use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
use monoio::net::{TcpListener, TcpStream};

#[monoio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:50002").unwrap();
    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                println!("accepted a connection from {addr}");
                monoio::spawn(echo(stream));
            }
            Err(e) => {
                println!("accept failed: {e}");
                return;
            }
        }
    }
}

async fn echo(mut stream: TcpStream) -> std::io::Result<()> {
    let mut buf: Vec<u8> = Vec::with_capacity(8 * 1024);
    let mut res;
    loop {
        (res, buf) = stream.read(buf).await;
        if res? == 0 {
            return Ok(());
        }
        (res, buf) = stream.write_all(buf).await;
        res?;
        buf.clear();
    }
}
```
Try it with `nc 127.0.0.1 50002`. More runnable programs live in [examples/](https://github.com/csatrio/monoio-gatotkaca/tree/main/examples/) and, for load reproducers (`fairness`, `smallframes`, `reqresp`, `thread_per_core`), in `monoio/examples/`.

## Using it
- **Runtime options.** Build one with `RuntimeBuilder` or configure `#[monoio::main(...)]` with `entries`, `timer_enabled` and `worker_threads`. The timer is off by default, and `monoio::time` panics unless you enable it.
- **Multiple cores.** One runtime (one io_uring ring) per thread, all running the same server code: see [Multi-ring servers](#multi-ring-servers) below. `worker_threads = n` in the macro uses it, and `monoio::utils::ThreadPerCore` is the pinned, one-per-CPU variant.
- **Tasks.** `monoio::spawn` returns a `JoinHandle<T>`; awaiting it gives `Result<T, task::JoinError>` (a panic is captured, not unwound). `JoinHandle::abort()`/`AbortHandle` cancel at the next poll from any thread; `JoinSet`, `LocalSet`, `task::spawn_local`, `task::block_in_place` and `task::{id, try_id}` follow tokio's model. Dropping a `JoinHandle` detaches the task.
- **Handles across threads (`sync`).** Sockets, listeners, `UdpSocket`, the Unix types, `File`, `Sleep`/`Interval`/`Deadline`/`Timeout` and `JoinHandle` are `Send + Sync`: move them to another runtime's thread and use them there. Ring state stays on its own ring and is released there.
- **Talking between tasks.** Within a thread use [local-sync](https://crates.io/crates/local-sync). Between runtime threads use `monoio::uring::msg_ring` (`IORING_OP_MSG_RING`); from any thread into a runtime thread, `monoio::uring::event_channel()`. Neither needs the `sync` feature; with it, any async channel or atomics work too.
- **Timeouts and cancellation.** Dropping a future does not reliably cancel the kernel operation. Use the `Cancelable*` IO traits with `Canceller`/`CancelHandle`, then await the future to get your buffer back. A cancelled op may still have completed, so check for `ECANCELED` (os error 125). `TcpStream::read_with_deadline`/`write_with_deadline` attach a kernel link timeout without the timer; with the timer, `monoio::time::Deadline` is one re-armable timer per connection for request deadlines.
- **Servers.** Accept with `listener.accept_batch_into(..)` (a multishot accept kept in the listener), not one `accept()` per loop round. For request/response loops see "Recommended configuration for request/response servers" in [AGENTS.md](https://github.com/csatrio/monoio-gatotkaca/blob/main/AGENTS.md): the ring part (`defer_taskrun`, `drain_taskrun(2)`) is the default on Linux 6.1+, the rest (replies through `send_eager`, ...) is up to the server.
- **Raw io_uring.** The `io_uring` and `libc` crates are re-exported (`monoio::io_uring`, `monoio::uring::libc`, plus `monoio::uring::{opcode, squeue, cqueue, types, IoUring, Probe}`), so you don't need your own dependency on them. The same goes for TLS: `monoio::tls::rustls::rustls`. For operations the crate doesn't wrap, `monoio::uring::submit(sqe, data)` (unsafe) queues any `io_uring::squeue::Entry` and resolves to `(Cqe, data)`. `monoio::uring::with_ring(|ring| ..)` (unsafe) gives you the underlying `IoUring` for registering files or probing opcodes. Both are also methods on `IoUringDriver`, reachable with `Runtime::driver()`. The SQE must point into heap memory owned by `data`; to use multishot or other ops yourself, push SQEs inside `with_ring` tagged with `monoio::uring::user_data(id)` and receive their completions with `monoio::uring::set_cqe_hook(|id, cqe| ..)`. Never reap the completion queue yourself.
- **Provided buffers and shared worker pool.** `monoio::uring::BufRing` registers a kernel-selected buffer pool (`IOSQE_BUFFER_SELECT`, Linux 5.19+): `stream.recv_multi(&ring)` receives into it, or submit a `Recv`/`RecvMulti` with the ring's group yourself and call `ring.take(cqe)` for the data. `RuntimeBuilder::attach_wq(fd)` shares the io-wq of another runtime (`IORING_SETUP_ATTACH_WQ`). Both work with the timer enabled.
- **Registered (fixed) buffers.** `monoio::uring::FixedBufPool::new(count, size)` registers a pool (Linux 5.13+); `pool.get()` gives a `FixedBuf` for `File::read_fixed_at`/`write_fixed_at` and `TcpStream::recv_fixed`/`send_fixed`. Fixed files: `RuntimeBuilder::with_fixed_files(n)` and `stream.register_fixed()`, or `listener.accept_direct()`/`accept_batch_direct_into(..)` for sockets with no fd at all.
- **Kernel TLS.** With `ktls` (Linux 6.13+ with the `tls` module), `TcpStream::into_ktls(ServerConfig)` runs an unbuffered rustls server handshake and then hands the session to the kernel (`SOL_TLS`, `TLS_TX`/`TLS_RX`): TLS 1.2/1.3 with AES-GCM-128/256 and ChaCha20-Poly1305, KeyUpdate, record limits, and a fallback that gives the untouched socket back. See `monoio::net::ktls`.
- **UDP zero-copy.** With `udp-zc` (Linux 6.1+), `UdpSocket::send_msg_zc` sends with `SENDMSG_ZC` and GSO/pktinfo/ECN control messages.
- **Tokio types.** The runtime crate itself exposes the ownership-based `*Rent` traits, not Tokio's `AsyncRead`/`AsyncWrite`. Code written against `tokio::…` runs on this runtime through the separate [`tokio` shim](#tokio-compatibility-the-tokio-shim).

## Multi-ring servers
`RuntimeBuilder::multi_thread()` starts one runtime per thread, each with its own io_uring ring, and runs the same factory on every one. Every ring binds a listener on the same port with `SO_REUSEPORT`, and the kernel hands each new connection to one of them. Tasks never move between rings.

```rust,no_run
use monoio::{net::ListenerOpts, IoUringDriver, RuntimeBuilder};

fn main() -> std::io::Result<()> {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .multi_thread()
        .worker_threads(4)                           // default: one per CPU
        .pin_threads([0, 1, 2, 3])                   // optional; needed for connection steering
        .listen("0.0.0.0:8080", ListenerOpts::new()) // one SO_REUSEPORT socket per ring
        .on_thread_start(|| { /* per-ring setup */ })
        .build()?;
    println!("steering: {}", rt.handle().steering());
    rt.block_on(|w| async move {
        let listener = w.listener(0).unwrap();
        loop {
            let (_conn, _) = listener.accept().await.unwrap();
            monoio::spawn(async move { /* serve the connection on this ring */ });
        }
    });
    Ok(())
}
```

- **Shutdown.** `Handle::shutdown()` from any thread makes `monoio::multi_thread::stopping()` resolve on every ring; after `shutdown_grace` the factory's future is dropped.
- **Panics.** A panic on one ring stops the others by default (`stop_on_panic`).
- **Blocking work.** With the `sync` feature all rings share one blocking pool.
- **Remote spawn.** `remote_spawn(true)` enables `Handle::spawn_on(i, ..)`.

### Connection steering
By default the kernel spreads connections over the rings by hashing their addresses. Steering does better: it gives each connection to the ring running on the CPU that processes its packets (`SO_INCOMING_CPU`), so that ring finds them warm in cache.

- **When it turns on.** Steering is automatic. With pinned rings, `build()` turns it on only if every network interface the `listen` addresses receive on spreads its receive processing over the ring CPUs:
  - by RPS: the receive queues' `rps_cpus` masks cover them;
  - or by RSS: the NIC's queue interrupts land on all of them.

  Loopback and virtual interfaces never qualify. `Handle::steering()` tells you whether it is on and, if not, why. `steer_by_cpu(true/false)` forces it either way.
- **Why it isn't unconditional.** A single-queue NIC without RPS processes every packet on its interrupt CPU. Steering there sends every connection to one ring: in our measurement, all 64 connections went to one of 4 rings, and throughput fell 57%. With RPS over the ring CPUs, every connection ran on its packet CPU and the server used about 4% less CPU at the same throughput.
- **Host setup** for a single-queue NIC (root; the sysfs settings need a udev rule to survive a reboot):
  ```sh
  echo ff    > /sys/class/net/eth0/queues/rx-0/rps_cpus      # mask = the ring CPUs (here 0-7)
  echo 32768 > /sys/class/net/eth0/queues/rx-0/rps_flow_cnt  # RFS
  sysctl -w net.core.rps_sock_flow_entries=32768             # RFS
  sysctl -w net.ipv4.tcp_migrate_req=1                       # a closing ring's queued connections move to another ring
  ```
  RFS alone, without steering, gave the same CPU saving in our test.
- **Details.** Measurements are in [docs/performance-improvement/MULTI-THREAD.md](https://github.com/csatrio/monoio-gatotkaca/blob/main/docs/performance-improvement/MULTI-THREAD.md), and the API is in [AGENTS.md](https://github.com/csatrio/monoio-gatotkaca/blob/main/AGENTS.md).

## Tokio compatibility (the `tokio` shim)

This repository also contains a **`tokio` shim**: a package literally named `tokio` (version `1.54.1+gk.N`) and its matching `tokio-macros` (2.7.2), in `tokio-shim/` and `tokio-shim-macros/`. It implements tokio's API on this runtime, so a tree written against `tokio::…` can run here once its `tokio` dependency is patched. It is how the fork's own downstream stack (hyper, hyper-util, h2, tokio-util, tokio-rustls, tokio-tungstenite, quinn, tus and salvo) runs on this runtime.

The shim is private and `publish = false`; it is **not** part of the published `adaptif-gatotkaca-monoio` crate. Wire it in the root workspace of the tree that uses it:

```toml
[patch.crates-io]
tokio        = { git = "https://github.com/csatrio/monoio-gatotkaca.git", tag = "tokio-shim-v1.54.1-gk.15" }
tokio-macros = { git = "https://github.com/csatrio/monoio-gatotkaca.git", tag = "tokio-shim-v1.54.1-gk.15" }
```

Pin a tag, not a branch. Only the root workspace's `[patch]` applies, so every workspace in the build repeats the two lines. For local development use `path = "…/tokio-shim"` and `path = "…/tokio-shim-macros"` instead. This repository patches itself the same way, so anything built in it that depends on `tokio` gets the shim, and `cargo tree -i tokio` shows exactly one `tokio`.

### What the shim provides

| Area | Implementation |
|---|---|
| `io` traits and utilities (`AsyncRead`, `AsyncWrite`, `AsyncBufRead`, `AsyncSeek`, `ReadBuf`, `split`, `copy*`, `BufReader`/`BufWriter`, Ext traits, `empty`/`sink`/`repeat`) | vendored tokio 1.54.1 |
| `sync` (`mpsc`, `oneshot`, `watch`, `broadcast`, `Mutex`, `RwLock`, `Semaphore`, `Notify`, `Barrier`, `OnceCell`, `SetOnce`, `AtomicWaker`) | vendored tokio 1.54.1 |
| `select!`, `join!`, `try_join!`, `pin!`, `ready!`, `#[tokio::main]`, `#[tokio::test]` | vendored tokio 1.54.1 / tokio-macros 2.7.2 |
| `net` (`TcpListener`, `TcpStream`, `TcpSocket`, `UdpSocket`, `Unix*`, splits, `lookup_host`) | readiness mode over the engine's `AsyncFd`: one non-blocking syscall per read/write into the caller's memory, `writev` for vectored writes (`is_write_vectored() == true`) |
| `time` (`sleep`, `timeout`, `Instant`, `Interval`, `MissedTickBehavior`; `test-util` virtual clock) | engine timer plus vendored `Interval` |
| `task` (`spawn`, `spawn_blocking`, `spawn_local`, `block_in_place`, `yield_now`, `JoinHandle`, `AbortHandle`, `JoinError`, `Id`, `JoinSet`, `LocalSet`, `task_local!`) | engine 0.11 task model plus vendored glue |
| `runtime` (`Builder`, `Runtime`, `Handle`, `EnterGuard`, `RuntimeFlavor`) | engine compat launcher (`monoio::multi_thread::compat`) |
| `signal` (`ctrl_c`, `unix::{signal, Signal, SignalKind}`) | vendored registry over one process-global signal thread |
| `fs` (`File`, `OpenOptions`, …) | engine file IO; a `gk` extension adds an owned-buffer API |
| `io-std` (`stdin`, `stdout`, `stderr`) | engine `spawn_blocking` |
| `gk` (shim-only extensions) | kTLS (`gk::ktls`), owned file IO, per-core binding |

Not provided: `process` (the module is a stub), `Handle::id`/`runtime::Id`, `LocalSet::enter`/`id`, runtime metrics (`Handle::metrics`, `RuntimeMetrics`) and `runtime::is_rt_shutdown_err`. Windows is not supported, as for the runtime itself.

### Where it differs from tokio

The shim is interchangeable for the supported API surface, but scheduling and reactor details are not identical:

- **IO is per ring.** A socket or file future must be polled on a runtime thread (a worker, a task, or inside any `block_on`). Timers and `spawn_blocking` also work after a bare `rt.enter()`; socket and file IO there panics with "there is no reactor running".
- **IO and timers are always enabled.** Nothing panics on a runtime built without `enable_io`/`enable_time`, and a socket can be created outside any runtime (it registers on its first poll).
- **Readiness is lazy.** A fresh socket starts with empty readiness; `try_io` sees only what an earlier wait folded, whereas tokio's epoll registration already reports the initial state.
- **No work stealing and no task migration.** A task stays on the worker that spawned it, and a task woken from another worker can run immediately, in parallel with the waker, instead of after the waker yields. Code that relies on tokio's exact ordering may observe different interleavings; for example, call hyper's `SendRequest::ready()` before `send_request`, as hyper requires.
- **`block_in_place` runs the closure in place** and never panics; `spawn_local` works on any thread that drives a runtime.
- **No runtime metrics or `runtime::Id`**, and `process` is a stub.

The shim is checked against tokio 1.54.1's own test subset. Tests that cannot pass are marked `#[ignore = "gk: known difference: …"]` with the reason. `tokio-shim/README.md` has the full list, the vendoring manifest and the checks.

## Cargo features
Defaults: `async-cancel`, `bytes`, `macros`, `utils`. Optional: `sync` (cross-thread wakers, `Send` IO/timer handles, `spawn_blocking`), `signal`, `signal-termination`, `zero-copy`, `udp-zc` (Linux 6.1+), `splice`, `mkdirat`, `unlinkat`, `renameat`, `symlinkat`, `metrics` (driver and scheduler counters; off for production builds), `test-util` (tokio's virtual clock for tests), `min-kernel-6-1` / `min-kernel-6-7` / `min-kernel-6-13` (assume that kernel, drop the fallbacks), `debug`, `unstable`, and TLS: `tls-rustls` with `tls-rustls-aws-lc-rs` (the workspace default) or `tls-rustls-ring` (deprecated by rustls) for the crypto provider, plus `ktls` (in-kernel TLS, Linux 6.13+, implies `tls-rustls`). Native-TLS/OpenSSL backends are not supported. See [AGENTS.md](https://github.com/csatrio/monoio-gatotkaca/blob/main/AGENTS.md) for what each one does and its kernel requirement.

## Development
```sh
cargo check --workspace
cargo test -p adaptif-gatotkaca-monoio
cargo run -p monoio-examples --example echo
```

## Documentation
- [AGENTS.md](https://github.com/csatrio/monoio-gatotkaca/blob/main/AGENTS.md): design, APIs, feature flags and configuration.
- [docs/RELEASES.md](https://github.com/csatrio/monoio-gatotkaca/blob/main/docs/RELEASES.md): what each release changed.
- [docs/TODO.md](https://github.com/csatrio/monoio-gatotkaca/blob/main/docs/TODO.md): open work and known limits.
- [docs/performance-improvement/](https://github.com/csatrio/monoio-gatotkaca/tree/main/docs/performance-improvement/): the performance rounds, each with a spec (`ROUNDn.md`), a work plan (`ROUNDn-PLAN.md`) and the gate results (`roundn/G*.md`).
- [tokio-shim/README.md](https://github.com/csatrio/monoio-gatotkaca/blob/main/tokio-shim/README.md): the tokio compatibility layer, module by module, with its known differences and checks.

## Related projects
- [local-sync](https://github.com/monoio-rs/local-sync): thread-local channels.
- [monoio-tls](https://github.com/monoio-rs/monoio-tls): TLS wrapper.
- [monoio-codec](https://github.com/monoio-rs/monoio-codec): codec utilities.

## Credits and license
This crate is a modified fork of [Monoio](https://github.com/bytedance/monoio), Copyright (c) 2024 Monoio Contributors, and its TLS support is derived from [monoio-tls](https://github.com/monoio-rs/monoio-tls). Both are licensed under MIT or Apache-2.0, as is this crate: see [LICENSE-MIT](https://github.com/csatrio/monoio-gatotkaca/blob/main/LICENSE-MIT) and [LICENSE-APACHE](https://github.com/csatrio/monoio-gatotkaca/blob/main/LICENSE-APACHE). Code derived from Mio, Tokio, Tokio-uring, Futures-rs and Slab is covered by [LICENSE-THIRD-PARTY](https://github.com/csatrio/monoio-gatotkaca/blob/main/LICENSE-THIRD-PARTY). [NOTICE](https://github.com/csatrio/monoio-gatotkaca/blob/main/NOTICE) lists the changes made to the original.

Maintained by [csatrio](https://github.com/csatrio) for [Adaptif](https://www.adaptif.co.id).
