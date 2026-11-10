# scripts/: local checks (no CI)

Run on Linux >= 6.13 with the `tls` kernel module (`sudo modprobe tls`) and io_uring enabled.

```
scripts/check.sh                 # kernel fmt clippy test loom-miri tree shim  (what must pass before a merge to main)
scripts/check.sh --zc            # + the zero-copy proof (required for socket/TLS/file/body/codec/QUIC changes)
scripts/check.sh --bench         # + the bench/xversion throughput gate against the previous release (20-40 min)
scripts/check.sh --tag           # before a release tag: --zc --bench
scripts/check.sh --only tree     # one step; --skip a,b; --fail-fast; extra cargo test args after `--`
scripts/selftest.sh              # tests the tooling itself (tree guard + zero-copy assertions)
```

| Step | Script | What |
|---|---|---|
| kernel | `lib/common.sh` | kernel >= 6.13, io_uring not disabled, kTLS usable (real `TCP_ULP "tls"` probe via python3) |
| fmt | `check/fmt.sh` | `cargo fmt --all -- --check` |
| clippy | `check/clippy.sh` | `cargo clippy --workspace --all-targets <features> -- -D warnings` |
| test | `check/test.sh` | `cargo test --workspace --no-fail-fast <features>` under `/tmp/test.lock` |
| loom-miri | `check/loom-miri.sh` | the engine's loom models (every `*::loom_tests` group with its `LOOM_MAX_PREEMPTIONS` and a minimum test count, `--cfg loom`, release, `target/loom`) and miri over the lib modules without io_uring FFI (nightly + `miri` component, `target/miri`); under `/tmp/test.lock`, about 3 min |
| tree | `check/tree-guard.sh` | `tower-service`, native-tls/openssl/boring, a second async runtime, a non-shim or second `tokio` must be absent from the whole tree (normal+build+dev, all targets, the repo feature set) |
| shim | `check/shim-build.sh` | the `tokio` shim (tokio-shim/, tokio-shim-macros/): every feature builds alone, fmt, clippy, doc, cargo deny (licenses, bans), vendored files match `vendor-tokio.toml`, one tokio = the shim and it pulls no mio/tokio-util/openssl |
| zc | `zc-check.sh` | zero-copy proof, see below |
| bench | `check/bench-gate.sh` | throughput regression gate: this tree against `GK_BENCH_BASE` (default tag `0.10.0`) on `reqresp`, `smallframes`, `thread_per_core` and the `bench/xversion` server/client, both built in `target/xversion`; `GK_BENCH_ROUNDS` (default 5, < 3 refuses) interleaved rounds under `/tmp/test.lock`, server CPU 2; fails (exit 1) when a median drops more than `GK_BENCH_MAX_REGRESSION` % (default 3); prints a table and `BENCH <load> old= new= delta=` lines; loads and CLI notes in the script header (20–40 min) |

Repo-specific settings (feature set, forbidden crates): `check/config.sh`. Violations tolerated until the task that
removes them lands are listed in `check/tree-guard.known` (a stale entry is warned about; `GK_TREE_STRICT=1`
ignores the list).

**Test lock.** The test step (and the zc cases) take `/tmp/test.lock` with the protocol in
`PROJECT_MANAGEMENT/AGENTS.md` (wait while a live process holds it, remove a stale one). When the caller already holds it
(`harness with-test-lock -- scripts/check.sh`) the script recognises its ancestor's lock and does not deadlock.

**Escape hatch for development only:** `GK_ALLOW_NO_KTLS=1` turns a missing `tls` module into a warning. A run with it
is not valid for a merge.

## Zero-copy proof (`zc-check.sh`)

1. **Self-test** of the assertions (`--selftest` runs only this): real `strace` of `zc/probe.py` plus fixtures, each
   assertion must pass on a good trace and fail on a bad one.
2. **Cases** `zc/cases/*.sh`, each started with the server command in an env var and traced with
   `strace -ff -yy -s 8` (`ZC_PORT` is exported to the server): `ZC_H1_SERVER` (HTTP/1 head+body flush is one
   `writev`/`sendmsg` with >= 2 iovecs and never a flattened write >= `ZC_FLATTEN_BYTES`, default 16384),
   `ZC_HTTPS_SERVER` (`TCP_ULP "tls"` + `SOL_TLS` TX/RX, head + body in one `sendmsg`; unset: the engine's
   `ktls-server` example, built by the case), `ZC_ZC_SERVER` (`MSG_ZEROCOPY`, or io_uring `SEND_ZC`
   from a tracepoint log in `ZC_URING_TRACE`). A case without its server is SKIPPED; `--require` (used by
   `check.sh --zc`) turns a skip into a failure, so the proof cannot pass by running nothing.
3. Copy counters: servers print `ZC <name>=<n>` lines, checked with `zc_assert_counter` against
   `recon/CURRENT-STATE.md` section 5 (HTTP/1, HTTP/2, HTTPS, WebSocket 0/0, HTTP/3 0/1, tus/files 0).

strace cannot see io_uring SQEs (only `io_uring_enter`), so the zero-copy proof covers readiness-mode IO (direct
syscalls) by strace; the `SEND_ZC` opcode needs the `io_uring:io_uring_submit_req` tracepoint (root or CAP_PERFMON) or an
engine counter. New cases: add `zc/cases/<name>.sh` defining `case_describe`, `case_available`, `case_run <outdir>`.
