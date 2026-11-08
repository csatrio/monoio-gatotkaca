# Multi-threaded runtime (multiple rings)

`RuntimeBuilder::multi_thread()` starts N io_uring runtimes ("workers"), one ring and one thread each, built from one
builder template, all running the same server code. The kernel balances connections between them: every worker has a
listener on the same port with `SO_REUSEPORT`, and the kernel picks one per connection. Tasks never move between
threads. With the `sync` feature all workers share one blocking pool.

Code: `monoio/src/multi_thread/` (`mod.rs`; `remote.rs` for the opt-in remote spawn). Tests:
`monoio/tests/multi_thread.rs`. Benchmark: `monoio/examples/multi_thread_bench.rs`. `utils::ThreadPerCore` and
`#[monoio::main(worker_threads = n)]` are built on it.

```rust
let mut rt = RuntimeBuilder::<IoUringDriver>::new()
    .enable_timer()
    .defer_taskrun()                          // every ring gets the template's settings
    .multi_thread()
    .worker_threads(4)                        // default: available_parallelism
    .listen("0.0.0.0:8080", ListenerOpts::new()) // optional: bind one socket per worker in build()
    .shutdown_grace(Duration::from_secs(10))  // optional: time to drain after shutdown()
    .on_thread_start(|| { /* per ring: ring_handle(), set_cqe_hook, spawn, ... */ })
    .build()?;

let handle = rt.handle().clone();             // shutdown() from any thread, e.g. a signal thread
let results = rt.block_on(|w: WorkerInfo| async move {
    let listener = w.listener(0)?;            // or TcpListener::bind(..) here: it sets SO_REUSEPORT
    let mut stop = pin!(monoio::multi_thread::stopping());
    loop {
        monoio::select! {
            _ = &mut stop => break,
            conn = listener.accept() => { let (conn, _) = conn?; monoio::spawn(serve(conn)); }
        }
    }
    Ok::<_, io::Error>(())
});
// one Result<T, WorkerError> per worker, in worker order
```

## Design

| Piece | What it does |
|---|---|
| **Workers** | `build()` builds worker 0 on the calling thread and workers `1..n` on background threads (`monoio-worker-{i}`), each from a copy of the builder. `build()` returns once every runtime is built. If one fails (a runtime, pinning, a listener), the others are stopped and the first error is returned. `launch(f)` puts worker 0 on a background thread too. |
| **`block_on(factory)`** | Runs `factory(WorkerInfo)` on every worker and returns once all of them have returned, with one result per worker. A worker whose future has returned keeps driving its ring (its spawned tasks, messages from other rings) until the last one is done. Tasks run only inside `block_on`, as on a single runtime. Can be called again. |
| **Listeners** | Bind inside the factory (`TcpListener::bind` sets `SO_REUSEPORT` and `SO_REUSEADDR`), or use `listen(addr, opts)`. `listen` binds one socket per worker in `build()`, in worker order, with `SO_REUSEPORT` forced on; port 0 picks one port for all of them. A busy port makes `build()` fail. The sockets stay bound across `block_on` calls, and `WorkerInfo::listener(k)` hands out a new descriptor of the same socket. |
| **Steering** | Automatic by default, and only with pinned rings (`pin_threads`). `build()` sets `SO_INCOMING_CPU` on each `listen` socket if every interface the addresses receive on spreads receive processing over the ring CPUs: RPS masks covering them, or NIC queue interrupts on all of them (RSS). Then for a new connection the kernel prefers the listener on the CPU that processed its packets (inside a reuseport group since Linux 6.1). Otherwise the kernel hashes. `Handle::steering()` gives the decision and the reason; `steer_by_cpu(bool)` forces it. `ListenerOpts::incoming_cpu(Some(cpu))` sets it on a socket you bind yourself. |
| **Control channel** | Each worker has a small `event_channel`. Shutdown, a stop after a panic, and "all workers done" travel on it as wakeups; the state itself is in atomics. With remote spawn on, it also carries closures. The control loop handles at most 61 messages before it lets other tasks run (tokio's `event_interval`). |
| **Shutdown** | `Handle::shutdown()` works from any thread and is final. On every worker `stopping()` resolves. After `shutdown_grace` (default 0), the worker's future is dropped and its result is `WorkerError::Stopped`. The grace timer is a kernel `IORING_OP_TIMEOUT`, so it needs no `enable_timer`. Dropping the runtime ends the threads, and tasks still spawned are dropped with their runtime. `shutdown_timeout(d)` bounds the wait. |
| **Panics** | A panic in a worker's future or in the factory comes back as `WorkerError::Panicked`. A panic in a plain `monoio::spawn` task unwinds that worker's `block_on`: it is caught, and the worker is not used again (`WorkerError::Gone` from then on). With `stop_on_panic` (default on), the other workers' futures are dropped (`Stopped`). |
| **Hooks** | `on_thread_start` / `on_thread_stop` run on every ring thread with its runtime current, so `uring::*`, `monoio::spawn` and `Handle::current()` work in them. `on_thread_park` / `on_thread_unpark` run around every park. |
| **Blocking pool** (`sync`) | Every worker gets a clone of one `DefaultThreadPool`: the default, or the one given with `blocking_pool(pool)`. |
| **Remote spawn** (`sync`, opt in) | With `remote_spawn(true)`, `Handle::spawn_on(i, f)` sends the `Send` closure `f` to worker `i`, which builds and spawns its `!Send` future there. `spawn` picks round robin, and `spawn_on_all` targets every worker. Each returns a `RemoteJoinHandle`, awaitable from any thread. A spawn onto the current worker skips the channel. |

The last worker to finish sends its "done" wakeups as `MSG_RING` entries queued in its own submission queue. The
worker then leaves `block_on`, so it pushes its queue to the kernel first (`Driver::submit`). Without that, the other
rings would never be woken.

### Defaults

| Setting | Default | Why |
|---|---|---|
| `worker_threads` | `available_parallelism()` | One ring per CPU the process may use. |
| `pin_threads` | off | Pinning helps a thread-per-core server but hurts next to other busy processes. Opt in with a CPU list. |
| `steer_by_cpu` | automatic | It steers only when rings are pinned and the host spreads receive work over their CPUs (RPS/RSS), where it measured 4% less server CPU. A single-queue NIC without RPS would put every connection on the interrupt CPU's ring (−57%), so steering stays off there. |
| `share_io_wq` | off | Each ring keeps its own kernel async workers. Share them when many rings send little work to them. |
| `shutdown_grace` | 0 | `shutdown()` stops at once unless the server asks for time to drain. |
| `stop_on_panic` | on | When a ring dies, the kernel resets the connections waiting in its listener's accept queue (unless `net.ipv4.tcp_migrate_req=1`, which moves them to another listener in the group). A clean exit that a supervisor restarts beats a server running with a ring missing. |
| `remote_spawn` | off | The kernel balances connections, and work stays on the ring that accepted it. |
| Blocking pool (`sync`) | `DefaultThreadPool::builder().build()` | One pool for every ring. |

### Built on it

- **`utils::ThreadPerCore`** is a thin wrapper: pinned workers (one per listed CPU), a per-core builder closure,
  `attach_wq`, and `launch`. Its API is unchanged.
- **`#[monoio::main(worker_threads = n)]`** runs the body on every worker of a `multi_thread()` runtime.
  - It returns worker 0's output and re-raises a panic from any worker.
  - Before, it ignored panics on the other threads.
  - With `sync`, the workers share one blocking pool.

## Measurements

`multi_thread_bench`: an SO_REUSEPORT echo server on 1, 2, 4 and 6 rings, set up with `listen("127.0.0.1:0")`.
- **Client:** a second `multi_thread()` runtime of 4 rings, started with `launch`, holding 64 connections.
- **Load:** each connection does closed-loop ping-pong of 64 B frames for 3 s.
- **Machine:** AMD Ryzen 5 4600G (6 cores / 12 threads), Linux 7.0, release build, loopback.

| Server rings | Unpinned, run 1 | Unpinned, run 2 | `--pin` | `--pin --steer` |
|---|---|---|---|---|
| 1 | 161,918 msg/s, p50 382 µs, p99 461 | 166,842, p50 374, p99 507 | 181,177, p50 350, p99 433 | 181,385, p50 352, p99 396 |
| 2 | 337,422, p50 209, p99 297 | 335,119, p50 191, p99 265 | 343,968, p50 186, p99 243 | 344,322, p50 185, p99 223 |
| 4 | 565,830, p50 108, p99 178 | 548,384, p50 117, p99 188 | 563,016, p50 112, p99 175 | 566,954, p50 105, p99 190 |
| 6 | 587,845, p50 111, p99 170 | 557,640, p50 117, p99 155 | 543,374, p50 109, p99 179 | 547,635, p50 118, p99 137 |

Connections per ring (the kernel's hash split):

| Server rings | Unpinned, run 1 | Unpinned, run 2 | `--pin` | `--pin --steer` |
|---|---|---|---|---|
| 2 | 41, 23 | 29, 35 | 35, 29 | 33, 31 |
| 4 | 21, 14, 14, 15 | 17, 17, 19, 11 | 19, 10, 18, 17 | 20, 22, 12, 10 |
| 6 | 11, 11, 8, 15, 14, 5 | 8, 14, 9, 10, 13, 10 | 13, 15, 20, 2, 9, 5 | 3, 12, 14, 13, 12, 10 |

- **Scaling:** throughput doubles from 1 to 2 rings and grows 1.65× more at 4. From 4 to 6 rings it is flat, because
  the 4 client rings are the limit.
- **Split:** hashing over 64 connections is uneven: on 6 rings one ring got 2 connections and another 20. With
  long-lived connections this imbalance stays for their whole life. It averages out with many short connections.
- **`--pin`:** about +10% on 1 ring; no clear change from 2 rings on. At 6 rings the client rings run on the SMT
  siblings of server CPUs 0–3.
- **`--steer`** (SO_INCOMING_CPU): over loopback a connection's packets are processed on the client's CPU. The client
  CPUs (6–9) match no server CPU, so the kernel falls back to hashing. Steering needs a real NIC whose receive queues
  (RSS/RPS) are mapped to the server CPUs.

**Remote spawn** (`--remote`, 4 server rings): worker 0 spawns an empty task onto worker 1 with `spawn_on` and awaits
it, back to back, 20,000 times.

| | p50 | p99 |
|---|---|---|
| `spawn_on` + await, ring to ring | 8.85 µs (10.84 in a second run) | 17.55 µs (14.59) |
| `spawn_on` call alone | 0.16 µs (0.36) | 0.37 µs (2.33) |
| `monoio::spawn` + await on the same ring | 0.36 µs (0.37) | 0.45 µs (0.39) |

A remote spawn costs two cross-thread wakes, the spawn and the completion, about 9–11 µs.

## Over a real NIC: hashing, steering, RPS, RFS

Run with `multi_thread_bench --serve` on the server and `--connect` on the client.

**Setup**
- **Server:** a laptop with a Ryzen 5 7520U (4 cores / 8 threads; CPUs 2k and 2k+1 share a core). Its NIC is a Realtek
  r8169 at 1 Gbit/s with one receive queue, and the NIC's interrupt is on CPU 3.
- **Client:** the Ryzen 5 4600G desktop, same NIC model, over a LAN switch (ping 0.2–0.7 ms). It runs 8 rings doing
  closed-loop 64 B ping-pong for 10 s.
- **Server rings:** 4, pinned one per core (CPUs 0, 2, 4, 6) unless noted.
- **"Local":** a connection whose accepted socket's `SO_INCOMING_CPU` (the CPU that processed its packets) is its
  ring's CPU.
- **Restored:** RPS/RFS were set with sysfs for the runs and set back afterwards on both machines.

**64 connections**

| Run | msg/s | RTT p50 / p99 (µs) | Connections per ring | Local | Notes |
|---|---|---|---|---|---|
| A: unpinned, RPS off | 170,925 | 339 / 846 | 19/17/18/10 | – | All packets processed on CPU 3. |
| B: pinned, RPS off | 170,085 | 374 / 472 | 14/17/15/18 | 0 | CPU 3 is 86% busy with packet processing (softirq); the rings 41–55%. |
| C: pinned on 0,3,4,6 + `steer_by_cpu`, RPS off | **73,129** | 847 / 1,210 | **0/64/0/0** | 64 | Steering without spread puts every connection on the ring on the interrupt CPU. |
| D: pinned, RPS on CPUs 0,2,4,6 | 171,778 | 370 / 475 | 17/14/19/14 | 19 | The CPU 3 load falls to 42%; packets hash over the ring CPUs. |
| E: pinned + `steer_by_cpu`, RPS on | 171,754 | 370 / 483 | 14/18/14/18 | **64** | Every connection is on the ring of its packet CPU. |

**256 connections, RPS on CPUs 0,2,4,6**

Every run gave 172.1–172.4k msg/s, so the comparison is server CPU.

| Run | Local | Server CPU, all cores (softirq) |
|---|---|---|
| Hashing (3 runs) | 60–64 / 256 | 321–326% (131–137%) |
| `steer_by_cpu` (3 runs) | 256 / 256 | **310–311%** (116–130%) |
| RFS, `rps_sock_flow_entries` = `rps_flow_cnt` = 32768 (2 runs) | (learned after accept) | 310–313% (119–128%) |
| RFS + `steer_by_cpu` | 256 / 256 | 313% |
| 2 rings (CPUs 0, 2, both 100% busy), RPS on both; hashing vs steering | 125 / 256 vs 256 / 256 | 167,665 vs 167,930 msg/s, 243% vs 241% |

**Findings**
- **The limit is the network path.** About 172k packets/s each way: 256 B frames gave 141k msg/s, about 390 Mbit/s.
  Neither machine's CPUs were saturated, and RPS on the client (which moved its own CPU 11 from 90% to 83% busy) did
  not change it.
- **Steering does what it says.** All connections are on the ring of their packet CPU, against about 1 in 4 with
  hashing.
- **Without RPS/RSS, steering hurts.** A single-queue NIC processes every packet on its interrupt CPU, so steering
  sends every connection to the ring there: −57%. That is why steering is only automatic: `build()` turns it on only when the host spreads receive work over the ring CPUs.
- **With RPS on these NICs, the gain is small.** About 4% less server CPU at the same throughput, and nothing
  measurable once the rings are saturated. RFS (the kernel moves packet processing to the reading thread's CPU) gets
  the same saving with no change to the application.
- **Not measured.** A multi-queue NIC (RSS: one hard interrupt per CPU, no RPS hand-off from the interrupt CPU) is
  where steering should matter more.

### Host tuning

Both machines already had most of the usual settings: BBR with `fq`, `somaxconn` 65535, large buffers,
`tcp_tw_reuse`, TCP Fast Open, no slow start after idle, 1M file descriptors. Two additions, from the runs above:

- **`/etc/sysctl.d/99-monoio-rings.conf`**
  - `net.ipv4.tcp_migrate_req = 1`: when a ring's listener closes, its queued connections move to another socket in
    the SO_REUSEPORT group instead of being reset.
  - `net.core.rps_sock_flow_entries = 32768`: the global RFS table.
- **`/etc/udev/rules.d/60-rps-rfs.rules`**: on the wired NIC's receive queue, `rps_cpus` = all CPUs and
  `rps_flow_cnt` = 32768. These live in sysfs, so sysctl.d can't set them.

Effect on the laptop server (64 connections, client unchanged; throughput stays at the network limit, 171k msg/s):

| | Before | After |
|---|---|---|
| Unpinned rings: p99 | 846 µs | 615 µs |
| Pinned rings: p99 | 472 µs | 444 µs |
| Pinned rings: interrupt CPU | 86% busy | 46% busy |
| Pinned rings: total server CPU | 275% | 301% |

RPS costs about 9% more CPU in total (the hand-off from the interrupt CPU) and removes the one-CPU bottleneck of a
single-queue NIC.

### Automatic steering on the laptop

Checked with the persistent tuning in place (RPS `ff` on the wired NIC, Wi-Fi untuned), 4 rings pinned on CPUs 0,2,4,6:

| `listen` address | `Handle::steering()` |
|---|---|
| `0.0.0.0` | off: wlp2s0 (Wi-Fi, 1 queue, RPS off, interrupt on CPU 7) does not spread receive processing |
| `192.168.0.20` (wired) | on |
| `127.0.0.1` | off: loopback |
| any, rings not pinned | off: rings are not pinned |

With `192.168.0.20` and 64 connections from the desktop: 171,345 msg/s, p50 373 / p99 445 µs.
- **Partial steering:** 36 of 64 connections ran on their packet CPU. RPS `ff` also processes packets on CPUs 1,3,5,7,
  which have no ring, and the kernel hashes those connections.
- **Full steering:** the RPS mask should equal the ring CPUs. With the default of one ring per CPU, that is all
  CPUs.

## Bugs the tests found

1. **A panic in a plain `monoio::spawn` task hung the other workers** (with `sync`).
   - With `sync`, `Runtime::block_on` runs its future as a task, and a panic that unwinds `block_on` leaves that task
     in the runtime.
   - The worker's "finished" report lived in that future, so it was never sent.
   - Fix: the report flag is shared with `WorkerThread::run`, which reports from its `catch_unwind` with the runtime
     current (`Runtime::enter`). The flush of the wakeups also reaps this ring's own wakeup, which wakes a task of this
     runtime, so it needs the runtime current too.
2. **A remote task parked on a wakeup never resolved its `RemoteJoinHandle`** after the runtime was dropped.
   - A monoio runtime has no list of its tasks, so a task parked on a timer, an op or a channel is never dropped.
   - Fix: each worker keeps weak references to the join slots of the remote tasks spawned on it (pruned as they
     finish). They are canceled when the worker shuts down, and the first result wins.

Tests: `tests/multi_thread.rs`, 36 with `sync`, 24 without. Repeat runs: 20 sequential and 10 concurrent, no
failures.
