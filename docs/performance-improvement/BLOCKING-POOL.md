# Blocking pool: queue benchmarks and the default

`spawn_blocking` runs on `blocking::DefaultThreadPool` (`monoio/src/blocking/`). The pool can run on two queues,
chosen with `DefaultThreadPool::builder().queue(..)`:

- **`BlockingQueue::Ring`** (default): one ring per runtime, adapted from tokio's local run queue. The runtime pushes
  with a slot write and a `Release` store. Workers take one job at a time with tokio's two-step claim. A full ring
  spills into a locked overflow. A spill counter keeps each runtime's jobs in strict FIFO order.
- **`BlockingQueue::Mpmc`**: `GkTreiberMpmc` from `adaptif-gatotkaca-utils` (0.15, now 0.18). One Treiber stack per runtime; a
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

Mpmc grew to fewer threads: a reaped chain of blocked jobs is spread by rescues rather than by one wake per job. This
is slower growth, not a smaller need: see "Thread growth: Ring against Mpmc" below.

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
  them all back with one swap when its cache is empty, so a warm lane allocates nothing. (Since utils 0.18 this is
  `GkTreiberPool`, the same protocol in the utils crate, one pool per lane; it allocates nodes in blocks of 1024
  instead of one `Box` each. Not re-measured.)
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

## utils 0.17: fence handshake, and against tokio (2026-11-29)

`adaptif-gatotkaca-utils` 0.17 makes a `GkTreiberChannel` send one `Release` compare-and-swap. Only the send that
finds the receiver asleep fences and wakes it. This speeds up the remote-waker queue, which carries every
`spawn_blocking` result home, and `event_channel`, with no code change here. Its `GkTreiberMpmc` docs also recommend
a cheaper producer handshake for pools that park workers. The pool now uses it on both queues:

- **Producer, after a push** (`after_push`, `notify_one`): `fence(SeqCst)` and a relaxed load of the state word.
  Before, this was `fetch_add(0, SeqCst)`, which wrote the word's cache line on every push from every runtime.
- **Worker:** a `fence(SeqCst)` between the read-modify-write that leaves the searching or unparked count and the
  queue re-check (`has_work_after_fence`: parking, the last searcher finding work, a failed thread start). Also one
  fence before the shutdown drain, since the producer no longer learns about the shutdown from a read-modify-write.
- **loom:** `fence_handshake` models the pair. Two `#[should_panic]` variants weaken the producer's or the worker's
  fence to `Acquire`, and loom finds the stranded job in both. The pool models pass at bounds 2 and 3.

**Setup.** colima VM: Apple M3 host, 2 vCPUs, aarch64, Linux 6.8 (no `SEND_MSG_RING`, so remote wakes use the
futex). Docker (Rust 1.100, seccomp unconfined), release build, no pinning except `lfq_bench`. 2 pool threads.
Variants: `base` = HEAD with utils 0.15, `lib` = utils 0.17 with the old code, `new` = utils 0.17 with the fence
handshake. With 2 vCPUs, runs with 2 or 4 runtimes are bimodal: ring at 2 runtimes gave 2.8 M or 16 M jobs/s,
depending on placement. Read medians, not single runs. Absolute numbers are not comparable with the Ryzen tables above.

**Pool, 10 interleaved rounds** (median [min–max]):

| Queue, runtimes | Metric | base | lib | new |
|---|---|---|---|---|
| Ring, 1 | submit ns | 335 [303–367] | 310 [79–439] | 307 [251–326] |
| Ring, 1 | jobs/s | 2.11 M [1.97–2.42] | 2.35 M [1.75–9.49] | 2.33 M [2.16–2.64] |
| Ring, 2 | submit ns | 455 [376–556] | 434 [228–548] | **377** [335–422] |
| Ring, 2 | jobs/s | 2.91 M [2.65–3.34] | 3.19 M [2.64–4.91] | **3.31 M** [3.17–3.66] |
| Mpmc, 1 | submit ns | 328 [209–570] | 344 [275–399] | **263** [94–321] |
| Mpmc, 1 | jobs/s | 2.01 M [1.35–2.81] | 1.99 M [1.76–2.20] | **2.42 M** [2.04–6.37] |
| Mpmc, 2 | submit ns | 443 [395–557] | 456 [332–491] | **406** [338–466] |
| Mpmc, 2 | jobs/s | 2.97 M [2.64–3.22] | 2.98 M [2.60–3.48] | 3.05 M [2.54–3.86] |

Round-trip p50/p99, hot and idle, are the same in all three variants (ring at 1 runtime: hot 26 / 59–60 µs, idle 101 /
138–142 µs; the VM's wake latency sets the floor).

**Against tokio 1.54.1, 3 rounds.** Two tokio rows:
- `tokio`: tokio's blocking pool behind monoio's `spawn_blocking`, so only the pool differs.
- `tokio-rt`: native tokio, a multi-thread runtime of n workers calling `tokio::task::spawn_blocking`.

| Measure | Ring (new) | Mpmc (new) | tokio pool | tokio-rt |
|---|---|---|---|---|
| Submit ns, 1 / 2 / 4 runtimes | 47–80 / 69–420 / 341–487 | 180–288 / 316–399 / 74–549 | 349–350 / 341–1158 / 1218–1580 | 642–794 / 729–1089 / 1078–1156 |
| Jobs/s, 1 runtime | 8.3–10.1 M | 2.1–2.7 M | 2.5–2.6 M | 0.88–1.22 M |
| Hot round trip p50, 2 runtimes (µs) | 3.2–7.6 | 4.9–7.1 | 6.7–27.5 | 15.3–18.8 |
| 400 × 1 ms jobs from 4 runtimes (ms) | 61.1–70.7 | 60.8–69.8 | 60.9–67.9 | 60.1–68.6 |
| A 20 ms job, then 200 empty ones (ms) | 0.15–0.38 | 0.29–0.44 | 0.16–0.38 | 0.10–0.86 |
| Round trip while another runtime floods, p99 (µs) | 4,047–5,317 | 864–1,220 | 51,787–58,232 | 48,254–57,768 |

- **Fairness is the largest gap.** tokio keeps one global FIFO queue for its blocking pool, so a runtime's round
  trip waits behind the whole flood: about 50 ms at p99. Per-runtime lanes cut that 10× with Ring and 50× with Mpmc.
- **Ring at 1 runtime** reached 8–10 M jobs/s and 47–80 ns per submit in this run, but 2.3 M and about 310 ns in
  the 10-round run an hour later, for all three variants alike. The VM's state moved, so compare rows within one
  table only.
- **The 1 ms jobs are a tie.** They are bound by the 2 threads. The VM drifted from about 61 to 68 ms between
  rounds, for every pool.

**`event_channel` / remote wakes against tokio** (`lfq_bench`, receiver pinned to CPU 0, producers on CPU 1, 1 M
`u64`s, best and worst of 5 per round, 3 rounds). Worst-of-5 is the steadier figure on this VM:

| Producers | base (0.15) worst | 0.17 worst (lib, new) | tokio `mpsc` (bounded) worst | tokio best |
|---|---|---|---|---|
| 1 | 8.1–8.4 M/s | 11.7–15.8 M/s | 9.0–9.8 M/s | 17.8–17.9 M/s |
| 2 | 10.7–11.9 | 17.5–19.1 | 11.8–13.8 | 16.5–17.9 |
| 4 | 12.7–13.2 | 18.1–19.2 | 1.9–3.0 | 5.5–10.0 |

Best-of-5 for 0.17 ranges from 18 to 66 M/s: at that rate a round that lands well on the two CPUs is a different
regime. Foreign wakes into 256 parked tasks (`wake`): 0.17 is unchanged against 0.15 (17.6–19.7 M/s from 1 thread,
7.3–9.7 from 4). tokio's current-thread runtime manages 10.8–11.2 and 6.9–7.8.

## Thread growth: Ring against Mpmc (2026-11-30)

The grown-pool runs above always left Mpmc with fewer threads: 151–161 on the Ryzen, 113–177 on the VM, against 256
for Ring. That looked like a saving, so this measures what the growth phase costs.

**Benchmark** (`blocking_bench` `grow` section, scratch). A fresh elastic pool: `core_threads(1)`, `max_threads(256)`,
`keep_alive` 60 s, so the thread count at the end is the peak. One runtime submits n jobs at once, each sleeping 5,
20 or 100 ms. The run reports:
- the wall time until all jobs are done;
- how long after the submission began each job started (p50 / max);
- the pool's threads.

The ideal wall time is one job length. Setup: colima VM, Apple M3 host, **8 vCPUs** (4 performance + 4 efficiency
cores), 3 GiB, Linux 6.8, release build, commit f9233e0, 3 rounds (ranges are over the rounds).

| Jobs | Queue | Wall ms | Start p50 ms | Start max ms | Threads |
|---|---|---|---|---|---|
| 32 × 20 ms | Ring | 21.1–21.2 | 0.53–0.58 | 0.98–1.06 | 33 |
| 32 × 20 ms | Mpmc | 25.2–25.5 | 2.5–2.6 | 4.9–5.2 | 33 |
| 128 × 20 ms | Ring | 23.8–24.2 | 1.9–2.1 | 3.7–4.1 | 129 |
| 128 × 20 ms | Mpmc | 41.2–41.4 | 10.4–10.7 | 20.8–21.2 | 123–125 |
| 256 × 20 ms | Ring | 27.9–28.3 | 4.2 | 7.8–8.2 | 256 |
| 256 × 20 ms | Mpmc | 58.3–61.4 | 20.7–21.6 | 38.2–41.3 | 132–151 |
| 128 × 5 ms | Ring | 9.0–9.9 | 1.9–2.6 | 3.9–4.9 | 129 |
| 128 × 5 ms | Mpmc | 24.7–25.3 | 9.9–10.4 | 19.4–20.1 | 37–38 |
| 256 × 5 ms | Ring | 11.3–11.4 | 3.6–3.8 | 6.2–6.3 | 211–216 |
| 256 × 5 ms | Mpmc | 42.8–44.4 | 18.3–20.3 | 37.6–39.3 | 39–49 |
| 128 × 100 ms | Ring | 108.9–109.3 | 4.5–5.0 | 8.7–9.0 | 129 |
| 128 × 100 ms | Mpmc | 125.4–127.0 | 13.5–14.2 | 25.3–26.9 | 129 |
| 256 × 100 ms | Ring | 111.3–117.6 | 5.9–9.2 | 11.2–17.4 | 256 |
| 256 × 100 ms | Mpmc | 144.6–147.5 | 23.4–25.5 | 44.6–47.3 | 256 |

The 2-vCPU VM, 2 rounds each, showed the same shape, with growth about half as fast. 256 × 20 ms: Ring 31–35 ms and
256 threads, Mpmc 66–70 ms and 118–123 threads. 256 × 5 ms: Ring 13.3–13.5 ms and 186–189 threads, Mpmc 47–49 ms and
35 threads.

**What it shows.**
- **Mpmc does not need fewer threads; it adds them more slowly.** Ring wakes or starts a worker for every blocked job.
  On 8 vCPUs it reached 256 threads within about 8–17 ms, roughly 0.05 ms per thread.
- **How Mpmc grows.** A worker reaps a whole lane and parks the rest of it in a chain slot. Further workers join only
  by rescuing a chain that has not moved for `rescue_after` (50 µs, plus timer slack and thread start). That is about
  0.17 ms per thread on 8 vCPUs and 0.4 ms on 2.
- **Why the count stops short.** Growth ends as soon as the first jobs finish and their threads take the waiting ones.
  So Mpmc's final count is about the number of jobs that started within one job length. With 100 ms jobs it reaches
  256 like Ring; with 5 ms jobs it stops at 37–49.
- **The fewer threads are paid for in latency.** The latest job starts 5× later than with Ring (38–41 against 8 ms at
  256 × 20 ms), and the burst takes 2.1× (20 ms jobs) to 3.8× (5 ms jobs) as long. With fewer jobs than threads
  (32 jobs) both queues reach the same 33 threads, and Mpmc still starts each job 2–5 ms late.
- **To bound threads, cap them.** If the thread count is what matters, `max_threads` limits it directly, with either
  queue and without the rescue delay.

**Ring against Mpmc on 8 vCPUs** (`blocking_bench`, fixed pool of 8 threads, 3 rounds). With 4 and 8 runtimes these
are 4 and 8 runtime threads next to the 8 pool threads on 8 vCPUs:

| Measure | Ring | Mpmc | tokio pool |
|---|---|---|---|
| Submit ns, 1 / 4 / 8 runtimes | 108–142 / 162–267 / 125–228 | 72–192 / 132–188 / 79–124 | 1,881–2,487 / 1,588–1,739 / 3,067–3,181 |
| Jobs/s, 1 runtime | 4.1–6.7 M | 3.3–5.6 M | 0.38–0.52 M |
| Jobs/s, 4 runtimes | 3.9–8.7 M | 5.0–5.6 M | 1.60–1.66 M |
| Jobs/s, 8 runtimes | 9.3–11.7 M | 7.5–7.6 M (one round 20.5 M) | 1.82–1.86 M |
| Hot round trip p99, 8 runtimes (µs) | 93–109 | 99–107 | 278–284 |
| 400 × 1 ms jobs from 4 runtimes (ms) | 60.5–61.4 | 64.9–68.0 | 57.7–61.5 |
| A 20 ms job, then 200 empty ones (ms) | 0.06–0.37 | 0.26–0.45 | 0.36–0.80 |
| Round trip while another runtime floods, p50 / p99 (µs) | 105 / 371–1,235 | 41–65 / 176–572 | 105–109 / 50,532–52,055 |
| Threads after the 256-job grow test | 256 | 130–153 | — |

- **Throughput.** The Ryzen's Mpmc lead at 4 and 8 runtimes (about +30%) does not repeat here. Ring is ahead at 8
  runtimes in two of three rounds.
- **Flood tail.** Mpmc keeps the better tail under a flood in two of three rounds; in the third, Ring's p99 was lower.
- **Blocking jobs.** Ring stays ahead on 1 ms jobs (6–10%) and on the blocked head.

**Decision: Ring stays the default.** The pool exists for blocking work (file ops without an opcode, `fsync`, DNS,
`set_len`), i.e. jobs that hold a thread for milliseconds. That is where Mpmc's rescue-paced growth costs 2–4× in
burst time, and where Ring's one-job claim keeps a blocked job from holding others. Mpmc's advantages:
- cheaper submits from several runtimes;
- a better p50, and usually a better p99, for one runtime while another floods.

Both matter for floods of very short jobs, which are better kept off the blocking pool. Mpmc stays as the opt-in
for that shape. A smaller thread count is not a reason to choose it: use `max_threads`.

**Suggestions (not done):**
- **Mpmc: wake on chain publish.** A worker that reaps a lane of more than one job and parks the rest in a chain slot
  could wake one sleeper (or start a thread) at once, instead of leaving the chain until a rescue after
  `rescue_after`. Growth would then follow the blocked jobs, as Ring's does, and the 2–4× burst cost and late starts
  should mostly go. To check: the `grow` table above, plus the empty-job throughput, which a wake per chain must not
  give back.
- **Ring: steadier flood tail.** Ring's p99 under another runtime's flood moved from 371 to 1,235 µs between rounds,
  against Mpmc's 176–572. The likely cause is the order in which workers scan the lanes (the flooding lane is found
  first). Starting each worker's scan at a rotating lane would give every runtime an equal chance at the next free
  thread. Measure with `fairness`, and check that strict FIFO per runtime still holds.
- **Measure on bare metal.** The 8-vCPU VM mixes performance and efficiency cores. Repeat `grow` and the 8-runtime
  rows on the Ryzen before deciding anything from the throughput rows.

**Changes in this round:**
- Docs only: this section; the note on the grown-pool result above; one sentence on thread growth in `AGENTS.md`.
  No pool code changed.
- The `grow` section (and its `GK_GROW_MS` job length) was added to the scratch `blocking_bench` used for these runs.
  Like the rest of that benchmark since 00e913f, it is not in the tree.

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
