# tokio 1.54.1 tests not ported to the shim

The shim's tokio test subset is tokio 1.54.1's `tests/*.rs`, ported to `tokio-shim/tests/<same name>.rs`
(header "Adapted from tokio 1.54.1 tests/<file>.rs", local edits marked `gk:`). This file lists the
upstream files that are **not** ported and why. `scripts/check/tokio-subset.sh` (a `check.sh` step) fails
when an upstream file is neither ported nor listed here, when a listed file is ported, when a ported file
still has a `gk: TRIAGE` marker, and when this list or the number of `#[ignore]`d tests in ported files
grows (`GK_TOKIO_SKIPPED_MAX`, `GK_TOKIO_IGNORED_MAX` in `scripts/check/config.sh`). **The list may only
shrink.** Single tests skipped inside a ported file are `#[ignore = "gk: <reason>"]` and named in that
file's header.

Reasons in short: *platform* = not Linux; *unstable* = needs `--cfg tokio_unstable`, which the shim
doesn't build (taskdump, metrics, hooks, io-uring fs, alt timer); *not provided* = listed under "Not
provided" in `tokio-shim/README.md`; *E5* = waits for the shim's paused clock (SH-RT: `start_paused`, `time::pause`);
*part 2* = runtime (`rt_*`) tests ported by SH-VALIDATE part 2 after SH-RT lands (run 5's ports are
parked on branch `pm/SH-VALIDATE-DEPS-run5-wip`).

## Files

| File | Reason |
|---|---|
| `coop_budget` | part 2: rt/coop, ported by SH-VALIDATE part 2 (the engine coop budget landed with E8) |
| `dump` | unstable: taskdump |
| `fs_open_options_windows` | platform: Windows |
| `fs_symlink_dir_windows` | platform: Windows |
| `fs_symlink_file_windows` | platform: Windows |
| `fs_uring_cancel_open` | unstable: io-uring fs backend (as `fs_uring`) |
| `fs_uring_completed_then_dropped_before_repoll` | unstable: io-uring fs backend (as `fs_uring`) |
| `fs_uring_file_read` | unstable: io-uring fs backend (as `fs_uring`) |
| `fs_uring_no_io` | unstable: io-uring fs backend (as `fs_uring`) |
| `fs_uring_read` | unstable: io-uring fs backend (as `fs_uring`) |
| `fs_uring_rename` | unstable: io-uring fs backend (as `fs_uring`) |
| `fs_uring_runtime_shutdown` | unstable: io-uring fs backend (as `fs_uring`) |
| `fs_uring_statx_fd_leak_test` | unstable: io-uring fs backend (as `fs_uring`) |
| `fs_uring_statx` | unstable: io-uring fs backend (as `fs_uring`) |
| `fs_uring` | unstable: tokio's io-uring fs backend (`tokio_unstable` + `io-uring`); the shim's fs always runs on the engine's ring (tests/fs_*.rs, monoio tests) |
| `io_async_fd` | covered by the shim's own `tests/async_fd.rs` (SH-READY: tokio's cases adapted to the engine readiness model, differences in `tokio-shim/src/io/async_fd.rs` docs) |
| `io_emscripten` | platform: emscripten |
| `io_poll_aio` | platform: FreeBSD POSIX AIO |
| `net_named_pipe` | platform: Windows |
| `process_arg0` | not provided: `process` is a stub module (out of the kept scope) |
| `process_change_of_runtime` | not provided: `process` |
| `process_issue_2174` | not provided: `process` |
| `process_issue_42` | not provided: `process` |
| `process_issue_7144` | not provided: `process` |
| `process_issue_8042` | not provided: `process` |
| `process_kill_after_wait` | not provided: `process` |
| `process_kill_on_drop` | not provided: `process` |
| `process_raw_handle` | platform: Windows (and `process`) |
| `process_smoke` | not provided: `process` |
| `rt_basic` | part 2: runtime (current-thread) tests; ported on the parked branch, need SH-RT runtime changes |
| `rt_blocking_thread_exhaust` | part 2: runtime blocking pool |
| `rt_busy_tick` | part 2: `Builder::max_io_events_per_busy_tick` (runtime API) |
| `rt_common_before_park` | part 2: runtime park hooks |
| `rt_emscripten_block_on` | platform: emscripten |
| `rt_emscripten_jspi` | platform: emscripten |
| `rt_metrics` | not provided: runtime metrics |
| `rt_multi_thread_emscripten` | platform: emscripten |
| `rt_poll_callbacks` | unstable: poll callbacks |
| `rt_shutdown_err` | not provided: `runtime::is_rt_shutdown_err` (every test calls it) |
| `rt_threaded` | part 2: multi-thread runtime tests; ported on the parked branch, need SH-RT runtime changes |
| `rt_time_start_paused` | E5: `#[tokio::test(start_paused = true)]` |
| `rt_unstable_eager_driver_handoff` | unstable: eager driver handoff |
| `rt_unstable_metrics` | unstable: metrics |
| `rt_worker_index` | part 2: `runtime::worker_index` (runtime API) |
| `signal_info` | platform: SIGINFO (BSD/macOS) |
| `sync_emscripten_blocking` | platform: emscripten |
| `task_builder` | unstable: `task::Builder` (`tokio_unstable` + `tracing`) |
| `task_emscripten` | platform: emscripten |
| `task_hooks` | unstable: task hooks |
| `task_trace_self` | unstable: taskdump |
| `task_trace_wake` | unstable: taskdump |
| `test_clock` | E5: every test pauses the clock |
| `time_alt` | unstable: alternative timer |
| `time_pause` | E5: `time::pause`/`advance`/`start_paused` |
| `time_wasm` | platform: wasm |
| `tracing_sync` | unstable: tracing instrumentation (`tokio_unstable` + `tracing`) |
| `tracing_task` | unstable: tracing instrumentation |
| `tracing_time` | unstable: tracing instrumentation |
