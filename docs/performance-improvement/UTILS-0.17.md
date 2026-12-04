# adaptif-gatotkaca-utils 0.17 on the runtime's hot paths

What the upgrade from utils 0.15 to 0.17 brings to the runtime's channels, how the runtime's use was tuned against the
crate's recommendations, and the measurements (2026-11-30). The blocking pool's `GkTreiberMpmc` and its fence
handshake are covered in `BLOCKING-POOL.md` ("utils 0.17: fence handshake" and "Thread growth").

## 0.18.1 (2026-12-04)

`adaptif-gatotkaca-utils` 0.17.1 → 0.18.1. No API the runtime uses changed: both channels and the blocking pool's
`GkTreiberMpmc` keep the same types, configuration (`GkTreiberChannelConfig` with `slab_nodes`, `grow_nodes` and
`spin_polls(0)`; FIFO for the waker queue) and paths. What the release adds or changes:

- **Pooled intrusive nodes** (`GkTreiberPool`, `GkPoolBox`) and **a oneshot on one** (`gk_oneshot`, `gk_oneshot_with`,
  `GkTreiberPool::oneshot`, `GkOneshotNode`, `GkWaiter`/`GkWakeHandle`) for request/response between threads. The
  runtime uses neither: it queues `Box`ed or inline task nodes, and it already has `uring::msg_ring` and
  `event_channel` for cross-thread requests.
- **`gk_dispatch!`**, the crate's replacement for trait objects in queues and fields; the crate itself now has no
  `dyn`. The runtime's `dyn` uses (a user-supplied `ThreadPool`, runtime hooks) are not on these paths and are
  unchanged.
- **One cache line per sender on a receive**: a channel's registry link moved beside the outbox head and its
  owner-gone flag, so a receiver that visits a sender reads (and rarely writes) one line. Internal layout only; the
  crate measured no gain beyond its run-to-run noise.
- `recv_timeout` treats a timeout too long to add to the clock (`Duration::MAX`) as no deadline, and a channel or job
  queue with more than `isize::MAX` handles aborts the process as `Arc` does. The runtime calls neither path (it does
  not use `recv_timeout`; its handle counts are bounded).

The 0.17 measurements below still describe the code the runtime runs: the send path, the parked markers and the
waker hand-off are unchanged, and the crate reports no slower cell of its channel benchmark against 0.17.1.

## Where the crate uses utils

| Hot path | utils type | Compiled | Default |
|---|---|---|---|
| Remote-waker queue (`driver/thread.rs`): every wake from another thread into a runtime: `spawn_blocking` results, cross-thread `.await`, `abort()`, remote spawn | `GkTreiberChannel<Waker, DriverWaker, ChannelArena>` | feature `sync` | the only implementation |
| `uring::event_channel` (`driver/msg_ring/event_channel.rs`): the public channel into a runtime; also each `multi_thread` worker's control channel (shutdown, `spawn_on`, compat `spawn` placement) | `GkTreiberChannel<T, BellWaker, ChannelArena>`, FIFO | always | the only implementation |
| Blocking pool queue `BlockingQueue::Mpmc` (`blocking/mpmc.rs`) | `GkTreiberMpmc` | feature `sync` | **no**: `Ring` is the default |

Both channels allocate from `ChannelArena` (`driver/gk_arena.rs`, the crate's `GkChannelMemory`).

## What 0.17 changed for a `GkTreiberChannel`

- **Parked markers in the outbox heads.** Before it sleeps, the receiver publishes its waker, runs a `SeqCst` fence and
  marks every empty outbox parked. A send is then one `Release` compare-and-swap that reads nothing else. Only the send
  that replaces a marker fences and claims the waker. In 0.15/0.16 every send was a `SeqCst` compare-and-swap plus a
  `SeqCst` load of the waiter. Markers stay set across wakeups, so idle senders cost the next sleep nothing.
- **The waker hand-off reads before it claims.** A producer that finds no sleeping receiver writes nothing.
- **The library's own numbers** (Apple M3, one producer, M msgs/s against 0.16): FIFO 261 → 276, `lifo` 102 → 332.
  With 2–6 producers FIFO is unchanged and `lifo` is 1–2.5% lower. The README calls `lifo` the fastest mode at any
  producer count.

## Audit against the crate's recommendations

The integration already followed the 0.17 protocol, with one exception: the waker queue's `lifo` mode.

- **Sends:** one `try_send` per message, no extra fence or load. The runtime publishes its waker only before a park
  (`poll_recv` after a `try_recv` drain), as the crate's receive loop does.
- **`spin_polls(0)` on both channels:** a runtime thread must not spin waiting for a message.
- **`event_channel` stays FIFO:** order per sending thread is part of its API. Its `waiting` flag keeps a sender that
  claims the still-published waker while the receiver is awake from ringing.
- **Slab caps stay at 256 nodes per sender** (8 KiB of wakers, `event_channel` slabs of 256 slots). The README suggests
  a larger `slab_nodes` for throughput, mainly for bounded channels. Here senders exist per waking thread and per
  runtime (256 pool threads × 8 runtimes × 4096 nodes would be hundreds of MiB), and unbounded senders keep the
  chunks they grew into, so a burst costs one allocation and nothing after it.
- **Changed: the waker queue goes from `lifo` to FIFO.**
  - Since 0.17, a `lifo` receiver that drained a chain shorter than 64 runs `Backoff::spin` (growing to 64 hints)
    before its next take. The point is to let batches build up for a dedicated receiver thread that races its
    producers.
  - The waker queue's receiver is the driver's drain on the runtime thread. Every drain that took short chains ends in
    that spin, and the runtime gains nothing from waiting.
  - The library's own module docs also say FIFO is faster with one producer. Measured below.
- **Fixed:** a stale cost comment in `driver/thread.rs` ("one compare-and-swap and one load").

## Setup

- colima VM on an Apple M3 host: 8 vCPUs (4 performance + 4 efficiency cores), 3 GiB, Linux 6.8, aarch64.
  - Kernel 6.8 has no `SEND_MSG_RING`, so wakes into `defer_taskrun` rings use the futex.
- Docker, Rust 1.100, release builds, seccomp unconfined.
- Variants:
  - `base`: utils 0.15, the tree before f9233e0.
  - `new`: utils 0.17 at f9233e0, waker queue `lifo`.
  - `fifo`: `new` with the waker queue in FIFO, the change above.
- Rounds: 3 interleaved rounds with the variant order rotated, plus 5 alternating rounds of `new` against `fifo` on the
  waker queue. Cells are the median and [range] over rounds.
- Benchmarks:
  - `lfq_bench` (scratch): `chan` = `event_channel` throughput, receiver pinned to CPU 0, producers on CPUs 1–7,
    1 M `u64`s per producer; `wake` = remote wakes of 256 parked tasks. Best and worst of 5 per round.
  - `wake_latency` (`monoio/examples`): `--cpu 2 --peer-cpus 3 --iters 100000 --rounds 3`.
  - `compat_bench` (scratch, from 00e913f^): 4 workers.
  - `blocking_bench` (scratch): table only, `Ring` pool of 4 threads.

## `event_channel` throughput (M msgs/s)

| Producers | base best | 0.17 best | base worst | 0.17 worst |
|---|---|---|---|---|
| 1 | 11.5 [11.3–11.9] | **21.3** [19.4–21.9] (+86%) | 9.6 [9.2–10.0] | **13.6** [13.5–14.6] (+42%) |
| 2 | 127.3 [125.1–127.4] | **136.9** [136.7–137.1] (+7.5%) | 124.3 [122.5–126.6] | **134.9** [133.1–135.4] (+8.5%) |
| 4 | 118.4 [116.0–119.1] | **127.0** [125.4–127.1] (+7.3%) | 114.6 [110.2–117.8] | **125.1** [124.6–125.4] (+9.2%) |
| 7 | 115.5 [114.4–117.0] | **121.6** [120.4–121.9] (+5.3%) | 110.3 [73.9–113.9] | 76.1 [74.7–119.7] |

- **This comes from the library alone.** The `event_channel` code did not change, and the `fifo` variant (same channel
  code) gives the same numbers: 21.0 / 136.6 / 126.7 / 122.8 best.
- **Why 1 producer gains most.** With one producer, the producer is the bottleneck. The receiver keeps catching up
  and taking tiny chains, moving the outbox's cache line on every take, so the cost of each send sets the
  throughput. 0.15 paid a `SeqCst` compare-and-swap and a `SeqCst` load per send; 0.17 pays one `Release`
  compare-and-swap. With 2 or more producers the receiver is the bottleneck, so the cheaper send shows less.
- **The 7-producer worst cells are bimodal** (one round at 74–76 against 110–120) in both `base` and `new`: the 7
  producers and the receiver fill all 8 vCPUs. The `fifo` variant's worst was 119.9–120.6.

## Remote-waker queue: wakes into 256 tasks (M wakes/s)

Three interleaved rounds:

| Waking threads | base (0.15, lifo) | new (0.17, lifo) | fifo (0.17, FIFO) |
|---|---|---|---|
| 1, best / worst | 19.7 / 18.4 | 20.0 / 17.5 | **25.3 / 19.8** |
| 2, best / worst | 20.5 / 19.5 | 20.1 / 17.4 | **21.6 / 19.6** |
| 4, best / worst | 9.9 / 9.1 | 9.9 / 9.1 | **12.4 / 11.4** |
| 7, best / worst | 8.1 / 6.1 | 7.6 / 6.1 | 7.6 / 6.3 |

Five more alternating rounds, `new` against `fifo`:

| Waking threads | lifo best [range] | FIFO best [range] | lifo worst | FIFO worst |
|---|---|---|---|---|
| 1 | 19.6 [18.9–20.3] | **25.2** [21.6–25.9] (+29%) | 16.8 | **20.4** (+21%) |
| 2 | 20.8 [20.3–21.3] | **22.0** [20.2–23.6] (+6%) | 19.6 | 19.8 |
| 4 | 10.0 [9.8–10.4] | **11.6** [11.5–11.9] (+16%) | 9.3 | **11.2** (+20%) |
| 7 | **6.6** [6.5–6.9] | 6.2 [5.5–7.6] (−7%) | **6.0** | 5.0 (−16%) |

- **With `lifo`, 0.17 brings the waker queue nothing.** Each send is cheaper, but the new receiver pacing spends the
  saving on the runtime thread.
- **FIFO gets the saving.** It is 6–29% faster than 0.17's `lifo` (and than 0.15) with 1 to 4 waking threads.
- **`lifo` still wins at 7 waking threads,** the case its pacing is built for: many producers feeding one busy
  receiver, here 7 producers plus the receiver on 8 vCPUs.
- **Why FIFO is the default.** Wakes into one runtime usually come from a few threads at once: blocking-pool workers,
  a peer runtime, a compat `block_on`.

## Wake latency into a parked runtime (µs, round trip)

| Case | p50 base / new / fifo | p99 base / new / fifo |
|---|---|---|
| `rr`: two runtimes wake each other (waker queue) | 27.0 / 27.2 / 27.0 | 30.6 / 30.2 / 29.6 |
| `ec`: two runtimes ping-pong over `event_channel` | 24.1 / 24.1 / 24.2 | 31.8 / 32.0 / 32.2 |
| `tr`: a plain thread wakes a task (waker queue) | 13.7 / 13.7 / 13.7 | 15.3 / 15.3 / 15.3 |
| `et-auto`: a plain thread sends over `event_channel` (futex wake) | 13.4 / 13.5 / 13.5 | 15.1 / 15.2 / 15.2 |
| `et-eventfd` | 13.4 / 13.5 / 13.5 | 15.3 / 15.2 / 15.1 |

- **Unchanged.** A wake into a sleeping runtime is a futex or eventfd syscall plus the VM's wakeup path, about 13 µs
  here. The channel's part is tens of nanoseconds.
- **The p999 cells (18–50 µs) vary more between rounds than between variants.** For example, `et-eventfd` p999 was
  19.1–27.1 for `new` and 26.5–49.6 for `fifo`, although `et` never uses the waker queue.

## Spawns and blocking round trips

| Measure | base | new | fifo |
|---|---|---|---|
| compat `spawn` + join from `block_on` onto 4 workers, one at a time (µs) | 24.7 | 24.9 | 24.9 |
| compat `spawn` from `block_on`, 1024 at a time over 4 workers (ns/task) | 158.6 | 159.8 | 159.8 |
| compat `spawn` on the worker itself, batched (ns/task) | 53.2 | 53.4 | 53.3 |
| `spawn_blocking` submit, 1 runtime (ns) | 68 | 61 | 68 |
| `spawn_blocking` submit, 4 runtimes (ns) | 230 [187–262] | 186 [134–237] | **128** [119–156] |
| `spawn_blocking` jobs/s, 4 runtimes (M) | 8.2 | 9.0 | **9.8** |
| `spawn_blocking` round trip, hot p50 / p99, 1 runtime (µs) | 26.3 / 29.0 | 26.2 / 29.5 | 26.6 / 29.8 |
| `spawn_blocking` round trip, idle p50, 1 runtime (µs) | 60.4 | 59.4 | 56.5 |

- **Remote spawn + join is unchanged** within 1%. It is two cross-thread wakes, so the VM's wake latency dominates.
- **The `spawn_blocking` rows for `new` and `fifo` also contain the pool's fence handshake** (f9233e0).
- **With 4 runtimes, `fifo` lowers the submit cost and raises jobs/s further.** The runtime drains the pool threads'
  results (4 waking threads) with no pacing spin.

## Result

- **`event_channel`:** +86% throughput with one sending thread, +5–9% with 2 to 7. This comes from the library
  upgrade alone, with no code change.
- **Remote-waker queue:** no gain from 0.17 in `lifo` mode. In FIFO it is +6–29% wakes/s with 1 to 4 waking threads,
  and −7% (best) to −16% (worst) with 7 on 8 vCPUs. FIFO is now the default (`driver/thread.rs`).
- **Latency into a sleeping runtime:** unchanged. It is set by the wake syscall, not the channel.
- **Blocking pool:** see `BLOCKING-POOL.md`. With 4 runtimes, the FIFO waker queue lowered the `spawn_blocking`
  submit cost from 186 to 128 ns on top of it.

Checks on the FIFO tree:
- **fmt:** clean.
- **clippy** (`-D warnings`, with `unnecessary_cast` allowed for a lint in an untouched file that is new in clippy
  1.100): clean.
- **Tests:** `--lib` plus `remote_wake`, `cross_thread`, `send_handles`, `blocking_pool`, `multi_thread`,
  `compat_runtime`, `compat_rt_common`, `compat_rt_handle`, `event_channel`, `event_channel_lockfree`,
  `thread_per_core` and `macro_multi_thread` all pass. `msg_ring` fails the same 3 tests as `base` on this 6.8 kernel.
- **Not run:** the full `scripts/check.sh` (needs Linux 6.13+ and nightly miri).

## Confirmation: the pacing spin is the cost

To check that the pacing spin, not the queue order, made `lifo` slow, a third variant `nopace` ran 0.17's `lifo`
with the spin patched out of a scratch copy of utils: `pace.spin()` became `pace.reset()` in
`GkReceiver::poll`, wired in through `[patch.crates-io]` in the scratch bench only. Three rotating rounds, same VM
(M wakes/s, best per round; median):

| Waking threads | lifo (0.17) | FIFO (shipped) | lifo, no pacing |
|---|---|---|---|
| 256 tasks, 1 | 19.5 | **24.1** | 22.4 |
| 256 tasks, 2 | 19.6 | 20.9 | 20.9 |
| 256 tasks, 4 | 10.1 | 12.3 | **12.5** |
| 256 tasks, 6 | 7.8 | 6.9 | **9.2** |
| 256 tasks, 7 | 7.5 | 7.0 | **7.8** |
| 16 tasks, 1 | 8.8 | 10.5 | 10.5 |
| 16 tasks, 2 | 10.6 | 11.0 | **11.5** |
| 16 tasks, 4 | 4.7 | 5.5 | **6.0** |
| 16 tasks, 6 | 3.3 | **4.1** | 3.9 |
| 16 tasks, 7 | 3.0 | 3.7 | **4.2** |

- **The spin was the cost.** Without it, `lifo` matches FIFO with 1–4 waking threads.
- **What `lifo` itself is worth.** With 6–7 threads and long batches, skipping the reverse is worth 12–33% over FIFO
  (9.2 against 6.9 at 6 threads); the spin took most of that away again.
- **FIFO trails the shipped `lifo` only in those two long-batch rows** (−6 to −12%). With short batches it is ahead
  even at 7 threads (+23%).

Fan-in from a shared pool (`blocking_bench`, `Ring` pool of 8 threads; median of 3):

| Runtimes | Measure | lifo (0.17) | FIFO | lifo, no pacing |
|---|---|---|---|---|
| 4 | jobs/s (M) | 7.35 | 8.62 | 9.50 |
| 4 | submit ns | 211 | 188 | 193 |
| 8 | round trip hot p50 / p99 (µs) | 36.6 / 122.3 | 32.8 / 106.9 | 32.8 / 105.8 |
| 8 | submit ns | 163 | 146 | 176 |

`compat_bench` remote spawns are unchanged in all three: 24.9 µs per round trip, 150–162 ns per batched spawn.

Idle round trip p99 with 1 runtime was 116 µs for `lifo` against 132 (FIFO) and 135 (no pacing), at the same p50
(about 100 µs). In the earlier three-variant run the same cell was 108.5 against 109.2, so this reads as VM noise;
repeat it on bare metal.

**Decision.** FIFO stays: it is the best setting utils 0.17 offers, and it loses only with 6–7 threads waking one
runtime with long batches. The end state is `lifo` without pacing, which needs a switch in utils (for example
`GkTreiberChannelConfig::with_lifo_pacing(false)`); with it, the waker queue goes back to `with_lifo(true)` and
pacing off.

## Not done

- **Bare-metal confirmation.** The VM mixes performance and efficiency cores, and its wake floor (13 µs) hides the
  channel's share of latency. Repeat `lfq_bench --only chan,wake` on the Ryzen (or any 6.13+ host).
- **`lifo` without pacing.** Measured above as the best setting for the waker queue: as fast as FIFO with 1–4 waking
  threads and faster with 6–7. It needs a utils config switch to disable pacing; then set `with_lifo(true)` with
  pacing off in `driver/thread.rs`.
