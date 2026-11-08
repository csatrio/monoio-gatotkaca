//! `#[monoio::main(worker_threads = n)]` / `#[monoio::test(worker_threads = n)]` run the body
//! on every worker of a `RuntimeBuilder::multi_thread()` runtime.

use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
    time::Duration,
};

use monoio::multi_thread::worker_index;

static RAN: AtomicUsize = AtomicUsize::new(0);
static INDICES: Mutex<Vec<usize>> = Mutex::new(Vec::new());

#[monoio::main(worker_threads = 3)]
async fn run_three() {
    RAN.fetch_add(1, Ordering::SeqCst);
    INDICES
        .lock()
        .unwrap()
        .push(worker_index().expect("not on a worker"));
}

#[test]
fn body_runs_on_every_worker() {
    run_three();
    assert_eq!(RAN.load(Ordering::SeqCst), 3);
    let mut indices = INDICES.lock().unwrap().clone();
    indices.sort_unstable();
    assert_eq!(indices, vec![0, 1, 2]);
}

static TEST_RAN: AtomicUsize = AtomicUsize::new(0);

#[monoio::test(worker_threads = 3)]
async fn test_attribute_runs_on_workers() {
    let i = worker_index().expect("not on a worker");
    assert!(i < 3, "worker index {i}");
    TEST_RAN.fetch_add(1, Ordering::SeqCst);
}

#[monoio::main(worker_threads = 2, timer_enabled = true)]
async fn sleep_on_two() {
    monoio::time::sleep(Duration::from_millis(1)).await;
    RAN_TIMER.fetch_add(1, Ordering::SeqCst);
}

static RAN_TIMER: AtomicUsize = AtomicUsize::new(0);

#[test]
fn timer_works_on_every_worker() {
    sleep_on_two();
    assert_eq!(RAN_TIMER.load(Ordering::SeqCst), 2);
}

#[monoio::main(worker_threads = 2)]
async fn panics_on_one() {
    if worker_index() == Some(1) {
        panic!("boom on 1")
    } else {
        std::future::pending::<()>().await
    }
}

#[test]
fn panic_on_a_worker_propagates() {
    let err = std::panic::catch_unwind(panics_on_one).expect_err("the panic was swallowed");
    let msg = err
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| err.downcast_ref::<String>().map(String::as_str))
        .expect("payload is not a string");
    assert_eq!(msg, "boom on 1");
}

static AUTO_RAN: AtomicUsize = AtomicUsize::new(0);

#[monoio::main(worker_threads = 0)]
async fn run_auto() {
    AUTO_RAN.fetch_add(1, Ordering::SeqCst);
}

#[test]
fn zero_means_available_parallelism() {
    run_auto();
    let n = std::thread::available_parallelism().map_or(1, |n| n.get());
    assert_eq!(AUTO_RAN.load(Ordering::SeqCst), n);
}

#[cfg(feature = "sync")]
static BLOCKING_THREADS: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[cfg(feature = "sync")]
#[monoio::main(worker_threads = 2)]
async fn blocking_on_two() {
    let name =
        monoio::spawn_blocking(|| std::thread::current().name().unwrap_or_default().to_owned())
            .await
            .expect("blocking task failed");
    BLOCKING_THREADS.lock().unwrap().push(name);
}

#[cfg(feature = "sync")]
#[test]
fn spawn_blocking_uses_the_shared_pool() {
    blocking_on_two();
    let names = BLOCKING_THREADS.lock().unwrap().clone();
    assert_eq!(names.len(), 2);
    for name in names {
        assert!(name.starts_with("monoio-blocking"), "ran on {name:?}");
    }
}
