# scripts/: local checks (no CI)

Run on Linux >= 6.13 with the `tls` kernel module (`sudo modprobe tls`) and io_uring enabled.

```
scripts/check.sh                 # kernel fmt clippy test loom-miri tree dyn shim subset  (what must pass before a merge to main)
scripts/check.sh --zc            # + the zero-copy proof (required for socket/TLS/file/body/codec/QUIC changes)
scripts/check.sh --tag           # before a release tag: --zc
scripts/check.sh --only tree     # one step; --skip a,b; --fail-fast; extra cargo test args after `--`
scripts/selftest.sh              # tests the tooling itself (tree guard, test lock, test timeout runner, zero-copy assertions)
```

| Step | Script | What |
|---|---|---|
| kernel | `lib/common.sh` | kernel >= 6.13, io_uring not disabled, kTLS usable (real `TCP_ULP "tls"` probe via python3) |
| fmt | `check/fmt.sh` | `cargo fmt --all -- --check` |
| clippy | `check/clippy.sh` | `cargo clippy --workspace --all-targets <features> -- -D warnings` |
| test | `check/test.sh` | `cargo test --workspace --no-fail-fast <features>` under `/tmp/test.lock` |
| loom-miri | `check/loom-miri.sh` | the engine's loom models (every `*::loom_tests` group with its `LOOM_MAX_PREEMPTIONS` and a minimum test count, `--cfg loom`, release, `target/loom`) plus the tokio shim's vendored loom models (`SHIM_LOOM_GROUPS`), and miri over the engine's and the shim's lib modules without io_uring FFI (nightly + `miri` component, `target/miri`), then the modules that run `adaptif-gatotkaca-utils`' channel and job queue across threads again over `MIRI_SEEDS` seeds (default 8) with forced address reuse; under `/tmp/test.lock` |
| tree | `check/tree-guard.sh` | `tower-service`, native-tls/openssl/boring, a second async runtime, a non-shim or second `tokio` must be absent from the whole tree (normal+build+dev, all targets, the repo feature set) |
| dyn | `check/dyn-guard.sh` | trait objects (`dyn` in code and doctests, counted per file by `check/dyn-scan.py`) only where `check/dyn-guard.allow` lists them with the reason (values of any user type, signatures std/rustls impose, two vendored tokio files, tests that the API works behind a trait object); new code uses a generic, `impl Trait` or an enum (`gk_dispatch!`) |
| shim | `check/shim-build.sh` | the `tokio` shim (tokio-shim/, tokio-shim-macros/): every feature builds alone, fmt, clippy, doc, cargo deny (licenses, bans), vendored files match `vendor-tokio.toml`, one tokio = the shim and it pulls no mio/tokio-util/openssl |
| zc | `zc-check.sh` | zero-copy proof, see below |

Repo-specific settings (feature set, forbidden crates): `check/config.sh`. Violations tolerated until the task that
removes them lands are listed in `check/tree-guard.known` (a stale entry is warned about; `GK_TREE_STRICT=1`
ignores the list).

**Test lock.** The test step (and the zc cases) take `/tmp/test.lock` with the protocol in
`PROJECT_MANAGEMENT/AGENTS.md` (wait while a live process holds it, remove a stale one). When the caller already holds it
(`harness with-test-lock -- scripts/check.sh`) the script recognises its ancestor's lock and does not deadlock.

**Per-binary timeout of the shim tests.** The test step runs the `tokio` shim's tests with
`check/test-timeout.sh` as the cargo runner (`--config target.<host>.runner=[...]`, host triple from `rustc -vV`):
each test binary (and each doctest) gets `GK_SHIM_TEST_TIMEOUT` seconds (default 900, `0` = no limit; SIGKILL
`GK_SHIM_TEST_KILL_AFTER`=30 s after the SIGTERM). A hung binary prints `GK-TEST-TIMEOUT: <binary> timed out after <n> s`
and the step FAILs naming it (`tokio shim: tests/<file>.rs (<binary>) timed out after <n> s`).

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
   from a tracepoint log in `ZC_URING_TRACE`; unset: `shim_zc_server --zc`, whose `send_zc_ops`/`zc_notifs`
   counters and the absence of the body from the plain writes prove `SEND_ZC`). A case without its server is SKIPPED; `--require` (used by
   `check.sh --zc`) turns a skip into a failure, so the proof cannot pass by running nothing.
3. Copy counters: servers print `ZC <name>=<n>` lines, checked with `zc_assert_counter` against
   `recon/CURRENT-STATE.md` section 5 (HTTP/1, HTTP/2, HTTPS, WebSocket 0/0, HTTP/3 0/1, tus/files 0).

strace cannot see io_uring SQEs (only `io_uring_enter`), so the zero-copy proof covers readiness-mode IO (direct
syscalls) by strace; the `SEND_ZC` opcode needs the `io_uring:io_uring_submit_req` tracepoint (root or CAP_PERFMON) or an
engine counter. New cases: add `zc/cases/<name>.sh` defining `case_describe`, `case_available`, `case_run <outdir>`.
