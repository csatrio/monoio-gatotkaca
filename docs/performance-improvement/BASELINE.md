# The fork against its base

How this fork compares with the code it forked from: upstream monoio 0.2.4 at `8675e94`, the
commit before the fork's first one.

Measured on a Ryzen 5 4600G, Linux 7.0, loopback. The harness is `bench/xversion/`:
- `setup.sh` checks out the versions as worktrees and builds them.
- `run.sh` runs the request/response benchmark.
- `target/xversion/b-<v>/t-sync/release/wake` runs the wakeup benchmark.

## Versions

| Name | Commit | Server runtime |
|---|---|---|
| base | `8675e94` (upstream monoio 0.2.4) | its `RuntimeBuilder::new()` |
| old default | `6d4d506` | plain ring (before the kernel defaults) |
| new default | `752550c` | `defer_taskrun`, `drain_taskrun(2)`, `skip_empty_enter`, `register_ring_fd`, picked from the kernel |

## The benchmark

One server ring pinned to CPU 2. The client is built once from the current tree and shared by
every run; it runs on CPUs 3 and 4. Each connection sends a frame (a 4-byte length plus a
payload) and waits for a 70-byte reply. Each run has a 1 s warmup and a 4 s window. Variants
are interleaved within a round, and every table shows the median of three rounds.

There are two servers:

- **`server`**, the portable loop. It compiles against every version and uses only what the
  base has: one plain `accept()` per loop round, then per connection `read_exact` of the
  header, `read_exact` of the payload and `write_all` of the reply.
- **`best`**, the fork's recommended request/response server (fork only):
  - the recommended ring (`defer_taskrun`, `drain_taskrun(2)`, `skip_empty_enter`,
    `register_ring_fd`);
  - `accept_batch_into`;
  - the reply through `send_eager`;
  - the next receive queued in the same poll (`recv_poll_first_op`);
  - one receive buffer per connection that keeps its capacity;
  - no request deadlines (the base server has none either).

## Results

**Request/response.** Rows are frames/s, then reply latency at p50 / p99.

| Load | base `server` | new default `server` | fork `best` |
|---|---|---|---|
| 8 connections, 4/16/64 KiB | 101.0k | 101.0k | **118.2k (+17%)** |
| | 77 / 111 µs | 77 / 109 µs | **65 / 99 µs** |
| 2000 connections × 4 KiB | 91.3k | 93.9k (+3%) | **118.3k (+30%)** |
| | 21.7 / 24.7 ms | 21.1 / 24.1 ms | **16.8 / 18.0 ms** |

The old default `server` matched the new default `server` in a separate three-round run:
- 8 connections: 97.4k against 99.6k;
- 2000 connections: 95.3k against 95.7k.

The base was 95.1k and 92.9k in that run. Across all runs the base's portable loop is the
slowest at 2000 connections (88.8k to 94.5k against 93.3k to 97.6k). At 8 connections the three
overlap within the ±5% spread between runs.

What the numbers say:
- **Version alone (same loop):** the fork's runtime is worth about 3% at 2000 connections. The
  ring setup alone does little for a plain read/write loop.
- **The fork's I/O calls:** most of the gain comes from them together with the ring setup.
  `reqresp --path eager` measured the ring's share: the plain ring against the new defaults
  was +13.7% at 2000 connections.
- **Ring setup inside `best`:** `old:best` and `new:best` set the same ring explicitly, and
  they measure the same (113.2k against 114.0k in a one-round check).

**Accept bursts.** When 2000 connections arrive at once, a one-at-a-time accept loop
sometimes overflows the accept queue. The dropped handshake ACK then costs a 1 to 2 s
retransmit, which shows up as a 1 to 2 s p999. The base and the old default each did this in
1 of 3 rounds; the new default did not in 3 rounds. `best` accepts in batches.

**Wakeups.** This is `wake_latency`'s `rr` and `tr` with each version's default runtime
(feature `sync`), two runs each.

| Round trip, p50 | base | old default | new default |
|---|---|---|---|
| ring ↔ ring (`rr`) | 12.0–12.1 µs | 10.1 µs (−16%) | 10.2–10.3 µs |
| plain thread → parked ring (`tr`) | 6.1 µs | 5.2 µs (−15%) | 5.3 µs |

The old default posts the wakeup straight into its plain ring. The new default's
`defer_taskrun` ring is woken through a futex. Both cost about the same.
