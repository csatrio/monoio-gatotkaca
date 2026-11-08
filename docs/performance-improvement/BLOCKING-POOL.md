# Blocking pool: queue benchmarks and the default

`spawn_blocking` runs on `blocking::DefaultThreadPool` (`monoio/src/blocking/`). The pool can run on two queues,
chosen with `DefaultThreadPool::builder().queue(..)`:

- **`BlockingQueue::Ring`** (default): one ring per runtime, adapted from tokio's local run queue. The runtime pushes
  with a slot write and a `Release` store. Workers take one job at a time with tokio's two-step claim. A full ring
  spills into a locked overflow. A spill counter keeps each runtime's jobs in strict FIFO order.
- **`BlockingQueue::Mpmc`**: `GkTreiberMpmc` from `adaptif-gatotkaca-utils` 0.15. One Treiber stack per runtime; a
  worker reaps a whole stack and shares the rest of it in a chain slot. An idle worker takes over a chain whose
  worker has not moved for `rescue_after` (50 µs). Job nodes are recycled per lane.

Both use the same pool around them: tokio's searching/sleeping wake protocol, growth up to `max_threads`, shrink after
`keep_alive`, and mandatory tasks at shutdown.

## Decision: `Ring` stays the default

| Criterion | Winner | Why it decides |
|---|---|---|
| Blocking jobs (1 ms each) | **Ring**: 54.2–54.5 ms against 58.2–59.1 | The pool's real work is DNS, fsync and compute: jobs that block or run for µs to ms. |
| Quick jobs behind a blocked one | **Ring**: 0.04–0.18 ms against 0.06–0.23 | Same: blocking work at the front of a burst. |
| Order | **Ring**: strict FIFO per runtime | The stated requirement. Mpmc is FIFO within a chain only. |
| Empty jobs, 4–8 runtimes | Mpmc: 15–25 M/s against 12–17 | Rates no blocking workload reaches. |
| Round trip while another runtime floods the pool | Mpmc: p99 350–370 µs against 530–600 | Both far from the old pool's 46 ms. |

Use `Mpmc` for many runtimes sending short compute jobs at high rates.

## Setup

- AMD Ryzen 5 4600G (6 cores, 12 threads), Linux 7.0, release build, no CPU pinning, nothing else running.
- `cargo run --release -p adaptif-gatotkaca-monoio --features sync --example blocking_bench`
- Pools of 8 threads (fixed), shared by 1, 4 or 8 runtimes (one thread each). `threadpool` is the crate the fork
  used before.
- Two runs each; both values are shown.

## Final run: Ring, Mpmc (with node recycling), threadpool

`submit`: runtime-side cost of one `spawn_blocking`. `jobs/s`: empty jobs, all runtimes submitting at once.
`hot`: spawn and await one empty job at a time. `idle`: the same with 200 µs between jobs (workers park in between).

| Pool | Runtimes | Submit (ns) | Jobs/s | Hot p50 / p99 (µs) | Idle p50 / p99 (µs) |
|---|---|---|---|---|---|
| Ring | 1 | 175 / 154 | 4.63 M / 5.09 M | 9.5 / 12.8, 7.8 / 12.0 | 46.3 / 248.0, 32.4 / 77.0 |
| Ring | 4 | 208 / 237 | 14.03 M / 11.83 M | 10.8 / 17.8, 10.0 / 17.5 | 16.4 / 56.4, 30.2 / 60.6 |
| Ring | 8 | 193 / 170 | 17.05 M / 17.05 M | 9.0 / 28.8, 9.4 / 32.3 | 16.4 / 55.0, 15.5 / 54.4 |
| Mpmc | 1 | 86 / 165 | 6.92 M / 4.09 M | 7.8 / 14.5, 7.9 / 12.4 | 46.0 / 114.7, 45.2 / 125.3 |
| Mpmc | 4 | 124 / 162 | 18.20 M / 15.41 M | 11.4 / 23.3, 9.4 / 17.1 | 18.9 / 65.6, 29.1 / 62.4 |
| Mpmc | 8 | 141 / 192 | 24.87 M / 20.77 M | 9.4 / 20.5, 10.5 / 21.4 | 16.5 / 52.1, 15.6 / 54.8 |
| threadpool | 1 | 131 / 213 | 4.91 M / 2.22 M | 9.1 / 16.9, 10.1 / 15.6 | 45.2 / 126.2, 39.6 / 95.0 |
| threadpool | 4 | 259 / 370 | 2.96 M / 2.97 M | 11.7 / 18.0, 12.2 / 19.4 | 21.8 / 64.1, 26.9 / 65.8 |
| threadpool | 8 | 444 / 441 | 4.48 M / 3.18 M | 13.7 / 29.6, 13.3 / 30.4 | 14.2 / 49.1, 14.3 / 38.5 |

**400 jobs of 1 ms from 4 runtimes at once** (wall time, ideal 50 ms; three tries per run):

| Pool | Run 1 (ms) | Run 2 (ms) |
|---|---|---|
| Ring | 54.5 / 54.4 / 54.3 | 54.2 / 54.2 / 54.2 |
| Mpmc | 58.9 / 58.9 / 58.4 | 59.1 / 58.8 / 58.2 |
| threadpool | 54.3 / 54.4 / 54.4 | 54.1 / 54.3 / 54.1 |

**A 20 ms job, then 200 empty ones** from one runtime (ms until the empty ones are done; five tries per run):

| Pool | Run 1 | Run 2 |
|---|---|---|
| Ring | 0.06 / 0.09 / 0.09 / 0.18 / 0.08 | 0.04 / 0.09 / 0.09 / 0.07 / 0.12 |
| Mpmc | 0.17 / 0.22 / 0.06 / 0.22 / 0.20 | 0.15 / 0.21 / 0.21 / 0.23 / 0.22 |
| threadpool | 0.10 / 0.09 / 0.07 / 0.10 / 0.10 | 0.09 / 0.14 / 0.12 / 0.16 / 0.11 |

**Fairness:** runtime 0 floods 400 jobs of 1 ms; runtime 1 measures its round trip meanwhile (µs).

| Pool | Run 1 p50 / p99 | Run 2 p50 / p99 |
|---|---|---|
| Ring | 72.5 / 532.6 | 53.9 / 599.8 |
| Mpmc | 55.4 / 369.9 | 66.8 / 350.9 |
| threadpool | 69.3 / 46,162.6 | 51.7 / 45,525.5 |

**Grown pool:** round trip before and after an elastic pool grew to its 256-thread maximum, each thread having woken
the runtime once. This measures the remote-waker queue with many registered senders (µs).

| Queue | Before: hot p50 / p99 | After: hot p50 / p99 | After: idle p50 / p99 |
|---|---|---|---|
| Ring (256 threads) | 9.3 / 14.1, 7.8 / 12.5 | 9.4 / 14.2, 10.5 / 14.8 | 47.6 / 100.5, 36.5 / 133.2 |
| Mpmc (151 / 161 threads) | 9.4 / 13.8, 9.3 / 14.8 | 9.5 / 13.7, 10.0 / 14.2 | 38.9 / 168.8, 45.0 / 243.0 |

Mpmc grew to fewer threads: a reaped chain of blocked jobs is spread by rescues rather than by one wake per job.

## Mpmc job nodes: Box, shared arena, per-lane recycling

`GkTreiberMpmc` takes intrusive job nodes. Three ways to get them, Mpmc pool only, two runs each:

| Node source | Jobs/s: 1 / 4 / 8 runtimes | Submit (ns): 1 / 4 / 8 runtimes |
|---|---|---|
| `Box` per job | 4.50, 3.99 M / 12.30, 12.28 M / 19.77, 13.60 M | 182, 207 / 213, 230 / 272, 281 |
| Runtime's `ChannelArena` (shared mmap'd memory) | 3.46, 3.81 M / **4.91, 4.46 M / 5.13, 5.16 M** | 251, 223 / **661, 667 / 1049, 1074** |
| **Recycled per lane (kept)** | **5.49, 5.48 M / 17.57, 17.10 M / 18.71, 17.00 M** | **141, 139 / 137, 150** / 246, 277 |
| Ring (reference) | 5.00, 5.28 M / 13.63, 13.54 M / 14.42, 15.90 M | 163, 152 / 224, 216 / 182, 190 |

- **The shared arena is the slowest:** it keeps one free list per block size and one byte counter, and every
  runtime and every worker touch them on each job.
- **Recycling:** a worker pushes a used node onto its lane's `returned` stack (one compare-and-swap). The runtime takes
  them all back with one swap when its cache is empty, so a warm lane allocates nothing.
- The 1 ms, blocked-head and fairness results did not change with the node source.

## Mpmc on 1 ms jobs: `rescue_after` and timer slack

Mpmc's parallelism on a reaped chain grows by one rescue at a time. Each rescue waits `rescue_after`, plus the timer
slack of the poller's timed park (Linux default 50 µs). Wall time for 400 jobs of 1 ms (ideal 50 ms):

| `rescue_after` | Mpmc, default slack | Mpmc, 1 µs slack | Ring, 1 µs slack |
|---|---|---|---|
| 10 µs | 57.7 / 57.2 / 56.8 | 53.6 / 53.1 / 52.6 | 52.0 / 51.8 / 51.8 |
| 25 µs | 57.7 / 57.1 / 57.3 | 53.2 / 53.2 / 52.6 | 51.8 / 51.8 / 51.5 |
| 50 µs (default) | 58.4–59.1 | 54.7 / 54.0 / 54.5 | 51.6 / 51.7 / 51.7 |
| 100 µs | 62.0 / 61.2 / 61.2 | – | – |

- **Not adopted:** setting 1 µs slack on pool threads. It also helps the ring, because the benchmark's jobs are
  `thread::sleep(1 ms)` and overshoot by the slack too. It would change how precisely users' own blocking code
  sleeps.
- **Ideas for `GkTreiberMpmc`:**
  - Split a stalled chain on rescue (take half) instead of moving all of it.
  - A smaller default `rescue_after`.

## Correctness checks

- **Unit and integration tests:**
  - Unit tests of both queues, including strict FIFO under 4 stealers (without the spill counter: 3,783 reorders in
    40 runs under CPU load; with it: 0).
  - Mpmc node recycling and drop.
  - Every pool integration test on both queues (17 tests), 40 concurrent stress runs with no failures.
- **loom models** (`src/blocking/loom_tests.rs`), ring queue and wake protocol: no lost wake-up, two workers, shutdown
  racing a push, single-job steal. They pass at preemption bound 3.
- **valgrind 3.22 (memcheck):**
  - The ring and Mpmc queue unit tests show 0 bytes definitely or indirectly lost and 0 errors.
  - The pool integration tests are too slow under valgrind to finish (their timing assertions fail), so they were
    not checked.
