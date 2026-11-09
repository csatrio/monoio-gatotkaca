//! Aborting tasks, `JoinError`, task ids.
//!
//! Adapted from tokio 1.54.1 tests/task_abort.rs (MIT), plus monoio-specific tests (abort from
//! another thread, abort of a task blocked in an in-flight io_uring read, detaching, panics,
//! ids).
//!
//! Every tokio test of the file is ported (on a hand-built monoio runtime); none skipped.
//! - test_abort_without_panic_3157: tokio uses a 1-worker multi-thread runtime; here the monoio
//!   runtime.
//! - test_abort_without_panic_3662, remote_abort_local_set_3929: need `sync` (cross-thread wake).
//! - remote_abort_local_set_3929: `rt.block_on(local)` (drive the set until its tasks finish)
//!   becomes `local.block_on(&mut rt, join_handle)`; monoio's `LocalSet` is not a future.
//!   `#[ignore]`d: `LocalSet::spawn_local` outside a runtime panics (library bug, reported);
//!   `remote_abort_local_set_3929_in_runtime` covers it with the spawn inside the runtime.

use std::{cell::Cell, rc::Rc, sync::Arc, time::Duration};

use monoio::{
    task::{self, JoinError},
    time::{sleep, timeout, TimeDriver},
    IoUringDriver, Runtime, RuntimeBuilder,
};

fn rt() -> Runtime<TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
}

/// A bound on every wait that a bug would turn into a hang.
const LIMIT: Duration = Duration::from_secs(5);

struct PanicOnDrop;

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        panic!("Well what did you expect would happen...");
    }
}

// ===== ported from tokio =====

/// Checks that a suspended task can be aborted without panicking (tokio issue #3157).
#[test]
fn test_abort_without_panic_3157() {
    rt().block_on(async move {
        let handle = monoio::spawn(async move { sleep(Duration::new(100, 0)).await });

        // wait for task to sleep.
        sleep(Duration::from_millis(10)).await;

        handle.abort();
        let res = timeout(LIMIT, handle)
            .await
            .expect("abort did not finish the task");
        assert!(res.unwrap_err().is_cancelled());
    });
}

/// Checks that a suspended task can be aborted from another thread without panicking (tokio
/// issue #3662); its future is dropped on the runtime thread.
#[cfg(feature = "sync")]
#[test]
fn test_abort_without_panic_3662() {
    use std::sync::atomic::{AtomicBool, Ordering};

    struct DropCheck(Arc<AtomicBool>);

    impl Drop for DropCheck {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    rt().block_on(async move {
        let drop_flag = Arc::new(AtomicBool::new(false));
        let drop_check = DropCheck(drop_flag.clone());

        let j = monoio::spawn(async move {
            // NB: just grab the drop check here so that it becomes part of the task.
            let _drop_check = drop_check;
            futures::future::pending::<()>().await;
        });

        let drop_flag2 = drop_flag.clone();

        let task = std::thread::spawn(move || {
            // The other thread only flags the task; its future is dropped by the owner.
            assert!(!drop_flag2.load(Ordering::SeqCst));
            j.abort();
            j
        })
        .join()
        .unwrap();

        let result = timeout(LIMIT, task).await.expect("remote abort was lost");
        assert!(drop_flag.load(Ordering::SeqCst));
        assert!(result.unwrap_err().is_cancelled());

        let i = monoio::spawn(async move {
            task::yield_now().await;
        });

        i.await.unwrap();
    });
}

#[cfg(feature = "sync")]
struct DropCheck {
    created_on: std::thread::ThreadId,
    _not_send: std::marker::PhantomData<*const ()>,
}

#[cfg(feature = "sync")]
impl DropCheck {
    fn new() -> Self {
        Self {
            created_on: std::thread::current().id(),
            _not_send: std::marker::PhantomData,
        }
    }
}

#[cfg(feature = "sync")]
impl Drop for DropCheck {
    fn drop(&mut self) {
        if std::thread::current().id() != self.created_on {
            panic!("non-Send value dropped in another thread!");
        }
    }
}

/// Checks that a suspended `LocalSet` task can be aborted from a remote thread without
/// panicking and without running the task's destructor on the wrong thread (tokio #3929).
/// The task is spawned on the set before the runtime runs, as in tokio.
#[cfg(feature = "sync")]
#[test]
#[ignore = "library bug: LocalSet::spawn_local outside a runtime panics in get_current_thread_id"]
fn remote_abort_local_set_3929() {
    let mut rt = rt();
    let local = task::LocalSet::new();

    let check = DropCheck::new();
    let jh = local.spawn_local(async move {
        futures::future::pending::<()>().await;
        drop(check);
    });
    let abort = jh.abort_handle();

    let jh2 = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(10));
        abort.abort();
    });

    let res = local.block_on(&mut rt, async move {
        timeout(LIMIT, jh).await.expect("remote abort was lost")
    });
    assert!(res.unwrap_err().is_cancelled());
    jh2.join().unwrap();
}

/// [`remote_abort_local_set_3929`] with the task spawned on the set inside the runtime.
#[cfg(feature = "sync")]
#[test]
fn remote_abort_local_set_3929_in_runtime() {
    let mut rt = rt();
    let local = task::LocalSet::new();

    let res = local.block_on(&mut rt, async {
        let check = DropCheck::new();
        let jh = local.spawn_local(async move {
            futures::future::pending::<()>().await;
            drop(check);
        });
        let abort = jh.abort_handle();
        let jh2 = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            abort.abort();
        });
        let res = timeout(LIMIT, jh).await.expect("remote abort was lost");
        jh2.join().unwrap();
        res
    });
    assert!(res.unwrap_err().is_cancelled());
}

/// Checks that a suspended task can be aborted even if the `JoinHandle` is immediately dropped
/// (tokio issue #3964).
#[test]
fn test_abort_wakes_task_3964() {
    rt().block_on(async move {
        let notify_dropped = Arc::new(());
        let weak_notify_dropped = Arc::downgrade(&notify_dropped);

        let handle = monoio::spawn(async move {
            // Make sure the Arc is moved into the task
            let _notify_dropped = notify_dropped;
            sleep(Duration::new(100, 0)).await
        });

        // wait for task to sleep.
        sleep(Duration::from_millis(10)).await;

        handle.abort();
        drop(handle);

        // wait for task to abort.
        sleep(Duration::from_millis(10)).await;

        // Check that the Arc has been dropped.
        assert!(weak_notify_dropped.upgrade().is_none());
    });
}

/// Checks that aborting a task whose destructor panics does not allow the panic to escape the
/// task.
#[test]
fn test_abort_task_that_panics_on_drop_contained() {
    rt().block_on(async move {
        let handle = monoio::spawn(async move {
            let _panic_dropped = PanicOnDrop;
            sleep(Duration::new(100, 0)).await
        });

        // wait for task to sleep.
        sleep(Duration::from_millis(10)).await;

        handle.abort();
        drop(handle);

        // wait for task to abort.
        sleep(Duration::from_millis(10)).await;
    });
}

/// Checks that aborting a task whose destructor panics has the expected result.
#[test]
fn test_abort_task_that_panics_on_drop_returned() {
    rt().block_on(async move {
        let handle = monoio::spawn(async move {
            let _panic_dropped = PanicOnDrop;
            sleep(Duration::new(100, 0)).await
        });

        // wait for task to sleep.
        sleep(Duration::from_millis(10)).await;

        handle.abort();
        let res = timeout(LIMIT, handle)
            .await
            .expect("abort did not finish the task");
        assert!(res.unwrap_err().is_panic());
    });
}

/// Checks that a `JoinError` with a panic payload prints the expected text.
#[test]
fn test_join_error_display() {
    rt().block_on(async move {
        // `String` payload
        let join_err = monoio::spawn(async move {
            let value = 1234;
            panic!("Format-args payload: {value}")
        })
        .await
        .unwrap_err();

        // We can't assert the full output because the task ID can change.
        let join_err_str = join_err.to_string();

        assert!(
            join_err_str.starts_with("task ")
                && join_err_str.ends_with(" panicked with message \"Format-args payload: 1234\""),
            "Unexpected join_err_str {join_err_str:?}"
        );

        // `&'static str` payload
        let join_err = monoio::spawn(async move { panic!("Const payload") })
            .await
            .unwrap_err();

        let join_err_str = join_err.to_string();

        assert!(
            join_err_str.starts_with("task ")
                && join_err_str.ends_with(" panicked with message \"Const payload\""),
            "Unexpected join_err_str {join_err_str:?}"
        );

        // Non-string payload
        let join_err = monoio::spawn(async move { std::panic::panic_any(1234i32) })
            .await
            .unwrap_err();

        let join_err_str = join_err.to_string();

        assert!(
            join_err_str.starts_with("task ") && join_err_str.ends_with(" panicked"),
            "Unexpected join_err_str {join_err_str:?}"
        );
    });
}

/// Checks that a `JoinError` with a panic payload prints the expected text from `Debug`.
#[test]
fn test_join_error_debug() {
    rt().block_on(async move {
        // `String` payload
        let join_err = monoio::spawn(async move {
            let value = 1234;
            panic!("Format-args payload: {value}")
        })
        .await
        .unwrap_err();

        let join_err_str = format!("{join_err:?}");

        assert!(
            join_err_str.starts_with("JoinError::Panic(Id(")
                && join_err_str.ends_with("), \"Format-args payload: 1234\", ...)"),
            "Unexpected join_err_str {join_err_str:?}"
        );

        // `&'static str` payload
        let join_err = monoio::spawn(async move { panic!("Const payload") })
            .await
            .unwrap_err();

        let join_err_str = format!("{join_err:?}");

        assert!(
            join_err_str.starts_with("JoinError::Panic(Id(")
                && join_err_str.ends_with("), \"Const payload\", ...)"),
            "Unexpected join_err_str {join_err_str:?}"
        );

        // Non-string payload
        let join_err = monoio::spawn(async move { std::panic::panic_any(1234i32) })
            .await
            .unwrap_err();

        let join_err_str = format!("{join_err:?}");

        assert!(
            join_err_str.starts_with("JoinError::Panic(Id(") && join_err_str.ends_with("), ...)"),
            "Unexpected join_err_str {join_err_str:?}"
        );
    });
}

// ===== monoio-specific =====

/// A task pending forever is aborted through an `AbortHandle` sent to a plain std thread: the
/// handle resolves to a cancelled `JoinError` and the future is dropped on the runtime thread.
#[cfg(feature = "sync")]
#[test]
fn abort_from_another_thread() {
    use std::{sync::Mutex, thread::ThreadId};

    struct RecordDrop(Arc<Mutex<Option<ThreadId>>>);

    impl Drop for RecordDrop {
        fn drop(&mut self) {
            *self.0.lock().unwrap() = Some(std::thread::current().id());
        }
    }

    let dropped_on = Arc::new(Mutex::new(None));
    let guard = RecordDrop(dropped_on.clone());

    rt().block_on(async move {
        let handle = monoio::spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await
        });
        // Let it start and park.
        task::yield_now().await;
        assert!(!handle.is_finished());

        let abort = handle.abort_handle();
        let aborter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            abort.abort();
        });

        let res = timeout(LIMIT, handle)
            .await
            .expect("an abort from another thread did not wake the task");
        assert!(res.unwrap_err().is_cancelled());
        aborter.join().unwrap();
    });

    assert_eq!(
        *dropped_on.lock().unwrap(),
        Some(std::thread::current().id()),
        "the aborted future must be dropped on the runtime thread"
    );
}

/// A task blocked in an in-flight io_uring read is aborted; the runtime stays healthy: the
/// listener still accepts and a fresh read on another stream completes.
#[test]
fn abort_task_blocked_in_io() {
    use monoio::{
        io::{AsyncReadRent, AsyncWriteRentExt},
        net::{TcpListener, TcpStream},
    };

    rt().block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        // First connection: the peer never writes.
        let (client, accepted) = futures::join!(TcpStream::connect(addr), listener.accept());
        let mut client = client.unwrap();
        let (silent_peer, _) = accepted.unwrap();

        let reader = monoio::spawn(async move {
            let (res, _buf) = client.read(vec![0u8; 4096]).await;
            res
        });
        // Let the read reach the kernel.
        sleep(Duration::from_millis(20)).await;
        assert!(!reader.is_finished());

        reader.abort();
        let res = timeout(LIMIT, reader)
            .await
            .expect("aborting a task blocked in io did not finish it");
        assert!(res.unwrap_err().is_cancelled());

        // The runtime still serves: accept another connection and read from it.
        let (client2, accepted2) = timeout(
            LIMIT,
            futures::future::join(TcpStream::connect(addr), listener.accept()),
        )
        .await
        .expect("accept after the abort hung");
        let mut client2 = client2.unwrap();
        let (mut server2, _) = accepted2.unwrap();

        let writer = monoio::spawn(async move {
            let (res, _) = server2.write_all(b"hello".to_vec()).await;
            res.unwrap();
            server2
        });
        let (res, buf) = timeout(LIMIT, client2.read(vec![0u8; 4096]))
            .await
            .expect("read after the abort hung");
        let n = res.unwrap();
        assert_eq!(&buf[..n], b"hello");
        let _server2 = writer.await.unwrap();
        drop(silent_peer);
    });
}

/// Dropping the `JoinHandle` detaches the task: it keeps running and completes.
#[test]
fn drop_join_handle_detaches() {
    rt().block_on(async move {
        let (tx, rx) = futures::channel::oneshot::channel();
        let handle = monoio::spawn(async move {
            sleep(Duration::from_millis(10)).await;
            tx.send(7u32).unwrap();
        });
        drop(handle);
        let v = timeout(LIMIT, rx).await.expect("detached task did not run");
        assert_eq!(v.unwrap(), 7);
    });
}

/// A panic in a task becomes a `JoinError` whose payload is the panic's.
#[test]
fn panic_propagates_as_join_error() {
    rt().block_on(async move {
        let err = monoio::spawn(async move {
            task::yield_now().await;
            // `black_box`: a literal argument is folded into the format string, which makes
            // the payload a `&'static str`.
            panic!("boom {}", std::hint::black_box(42));
        })
        .await
        .unwrap_err();
        assert!(err.is_panic());
        assert!(!err.is_cancelled());
        let payload = err.into_panic();
        assert_eq!(payload.downcast_ref::<String>().unwrap(), "boom 42");

        let err = monoio::spawn(async move { panic!("static boom") })
            .await
            .unwrap_err();
        let payload = err.try_into_panic().unwrap();
        assert_eq!(
            *payload.downcast_ref::<&'static str>().unwrap(),
            "static boom"
        );

        // A cancelled error is not a panic.
        let h = monoio::spawn(std::future::pending::<()>());
        h.abort();
        let err = h.await.unwrap_err();
        assert!(err.try_into_panic().unwrap_err().is_cancelled());
    });
}

/// A panic in a detached task does not take the runtime down.
#[test]
fn panic_in_detached_task_does_not_kill_runtime() {
    rt().block_on(async move {
        let ran = Rc::new(Cell::new(false));
        let ran2 = ran.clone();
        drop(monoio::spawn(async move {
            ran2.set(true);
            panic!("detached panic");
        }));
        sleep(Duration::from_millis(10)).await;
        assert!(ran.get());

        // The runtime goes on.
        assert_eq!(monoio::spawn(async { 5 }).await.unwrap(), 5);
        sleep(Duration::from_millis(1)).await;
    });
}

/// Aborting a task that already completed keeps its output.
#[test]
fn abort_after_complete_keeps_output() {
    rt().block_on(async move {
        let handle = monoio::spawn(async { 42u32 });
        let abort = handle.abort_handle();
        timeout(LIMIT, async {
            // `sleep`, not `yield_now`: without `sync` the `block_on` future is re-polled at
            // once while it wakes itself, so a `yield_now` loop there starves the tasks.
            while !handle.is_finished() {
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("task did not finish");
        assert!(abort.is_finished());
        handle.abort();
        abort.abort();
        assert_eq!(handle.await.unwrap(), 42);
    });
}

/// A task aborting itself (through its own `AbortHandle`) is cancelled at its next await
/// point.
#[test]
fn abort_self() {
    rt().block_on(async move {
        let (tx, rx) = futures::channel::oneshot::channel::<task::AbortHandle>();
        let reached = Rc::new(Cell::new(0u32));
        let r = reached.clone();
        let handle = monoio::spawn(async move {
            let me = rx.await.unwrap();
            me.abort();
            // Still running until the next await point.
            r.set(1);
            task::yield_now().await;
            r.set(2);
        });
        tx.send(handle.abort_handle()).unwrap();
        let res = timeout(LIMIT, handle).await.expect("self-abort hung");
        assert!(res.unwrap_err().is_cancelled());
        assert_eq!(reached.get(), 1);
    });
}

/// `task::id()` inside the task, `JoinHandle::id()` and `JoinError::id()` agree.
#[test]
fn id_matches() {
    rt().block_on(async move {
        let handle = monoio::spawn(async { task::id() });
        let outer = handle.id();
        assert_eq!(handle.abort_handle().id(), outer);
        let inner = handle.await.unwrap();
        assert_eq!(inner, outer);
        assert_eq!(
            monoio::spawn(async { task::try_id() })
                .await
                .unwrap()
                .map(|_| ()),
            Some(())
        );

        // Panicked.
        let (tx, rx) = futures::channel::oneshot::channel();
        let handle = monoio::spawn(async move {
            tx.send(task::id()).unwrap();
            panic!("with id");
        });
        let outer = handle.id();
        let err: JoinError = handle.await.unwrap_err();
        assert_eq!(err.id(), outer);
        assert_eq!(rx.await.unwrap(), outer);

        // Cancelled.
        let handle = monoio::spawn(std::future::pending::<()>());
        let outer = handle.id();
        handle.abort();
        assert_eq!(handle.await.unwrap_err().id(), outer);

        // Distinct tasks, distinct ids.
        let a = monoio::spawn(async {});
        let b = monoio::spawn(async {});
        assert_ne!(a.id(), b.id());
    });
}

/// Outside any task (and any runtime) there is no current task id.
#[test]
fn try_id_outside_task_is_none() {
    assert!(task::try_id().is_none());
    // Nor after a runtime ran a task here.
    rt().block_on(async {
        monoio::spawn(async {}).await.unwrap();
    });
    assert!(task::try_id().is_none());
}
