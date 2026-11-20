//! `uring::event_channel`: any thread to a runtime thread, without the `sync` feature.

use std::{thread, time::Duration};

use monoio::{uring, IoUringDriver, RuntimeBuilder};

#[monoio::test]
async fn std_thread_to_runtime_in_order() {
    const N: u64 = 10_000;
    let (tx, mut rx) = uring::event_channel::<u64>().unwrap();
    let sender = thread::spawn(move || {
        for i in 0..N {
            tx.send(i).unwrap();
            if i % 1000 == 999 {
                // Let the receiver catch up and wait, so some sends have to wake it.
                thread::sleep(Duration::from_millis(2));
            }
        }
    });
    for i in 0..N {
        assert_eq!(rx.recv().await, Some(i));
    }
    // The last sender is gone once the thread ended.
    assert_eq!(rx.recv().await, None);
    sender.join().unwrap();
    // Far fewer wakeups than messages.
    #[cfg(feature = "metrics")]
    assert!(
        rx.wakeups() >= 1 && rx.wakeups() < N / 10,
        "{}",
        rx.wakeups()
    );
}

#[monoio::test]
async fn closed_when_all_senders_dropped() {
    let (tx, mut rx) = uring::event_channel::<String>().unwrap();
    let tx2 = tx.clone();
    let t = thread::spawn(move || {
        tx2.send("a".into()).unwrap();
        drop(tx2);
        thread::sleep(Duration::from_millis(20));
        tx.send("b".into()).unwrap();
        // The receiver is waiting again: dropping the last sender wakes it.
        thread::sleep(Duration::from_millis(20));
        drop(tx);
    });
    assert_eq!(rx.recv().await.as_deref(), Some("a"));
    assert_eq!(rx.recv().await.as_deref(), Some("b"));
    assert_eq!(rx.recv().await, None);
    assert!(rx.is_closed());
    assert_eq!(rx.recv().await, None);
    t.join().unwrap();
}

#[monoio::test]
async fn send_after_receiver_dropped() {
    let (tx, rx) = uring::event_channel::<u8>().unwrap();
    assert!(!tx.is_closed());
    drop(rx);
    assert!(tx.is_closed());
    assert_eq!(tx.send(1), Err(uring::SendError::Disconnected(1)));
}

/// Polls one `recv` to pending and drops it: the receiver is now waiting on the ring.
async fn arm_wait(rx: &mut uring::EventReceiver<u32>) {
    let mut fut = std::pin::pin!(rx.recv());
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(fut.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
}

/// Sends cost no wakeup unless the receiver waits; a batch sent while it waits costs one.
#[monoio::test]
async fn batch_wakes_once() {
    let (tx, mut rx) = uring::event_channel::<u32>().unwrap();
    // `try_recv` doesn't arm a wakeup, so these sends ring nothing.
    assert_eq!(rx.try_recv(), None);
    let t = thread::spawn(move || {
        for i in 0..100 {
            tx.send(i).unwrap();
        }
        tx
    });
    let tx = t.join().unwrap();
    #[cfg(feature = "metrics")]
    assert_eq!(rx.wakeups(), 0);
    for i in 0..100 {
        assert_eq!(rx.recv().await, Some(i));
    }
    // Not waiting (queue non-empty or never found empty since): no write.
    tx.send(100).unwrap();
    tx.send(101).unwrap();
    #[cfg(feature = "metrics")]
    assert_eq!(rx.wakeups(), 0);
    assert_eq!(rx.recv().await, Some(100));
    assert_eq!(rx.recv().await, Some(101));
    // Now the receiver really waits on the ring: a burst of 50 costs one wakeup. No sleeps: the
    // runtime thread arms the wait (one poll, then the future is dropped; the armed read stays,
    // see `recv_is_cancel_safe`), then blocks until the whole burst is sent, so it cannot wake
    // and drain between two sends however loaded the machine is.
    let (armed_tx, armed_rx) = std::sync::mpsc::channel::<()>();
    let (sent_tx, sent_rx) = std::sync::mpsc::channel::<()>();
    let (drop_tx, drop_rx) = std::sync::mpsc::channel::<()>();
    let t = thread::spawn(move || {
        armed_rx.recv().unwrap();
        for i in 0..50 {
            tx.send(i).unwrap();
        }
        sent_tx.send(()).unwrap();
        drop_rx.recv().unwrap();
        drop(tx);
    });
    arm_wait(&mut rx).await;
    armed_tx.send(()).unwrap();
    sent_rx.recv().unwrap();
    assert_eq!(rx.recv().await, Some(0));
    #[cfg(feature = "metrics")]
    assert_eq!(rx.wakeups(), 1);
    for i in 1..50 {
        assert_eq!(rx.recv().await, Some(i));
    }
    // Armed again; dropping the last sender rings it once more. The runtime thread blocks until
    // the drop is done: if it looked while the sender was dropping, it could see the close
    // (`senders == 0`) and stop waiting before the sender rings, or wake through the ring before
    // the sender counted it (#1322). Both are correct, but the count would be 1. That a waiting
    // receiver is woken by the drop is `close_wakes_waiting_receiver`.
    arm_wait(&mut rx).await;
    drop_tx.send(()).unwrap();
    t.join().unwrap();
    #[cfg(feature = "metrics")]
    assert_eq!(rx.wakeups(), 2);
    // A plain thread posts into the ring (Linux 6.13+) or writes the eventfd.
    #[cfg(feature = "metrics")]
    {
        let s = rx.stats();
        assert_eq!(s.eventfd_wakeups + s.ring_wakeups, 2);
    }
    assert_eq!(rx.recv().await, None);
}

/// The last sender is dropped on another thread at varying moments while the receiver arms its
/// wait or sleeps (the thread's start-up alone usually lets it arm first). The receiver always
/// ends with `None` (a lost close wakeup would hang until the timeout), and the drop rings at
/// most once.
#[monoio::test(timer_enabled = true)]
async fn close_wakes_waiting_receiver() {
    for round in 0..500u32 {
        let (tx, mut rx) = uring::event_channel::<u32>().unwrap();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let t = thread::spawn(move || {
            go_rx.recv().unwrap();
            // 0 to ~50 µs of spinning, so the drop lands at different points of the wait.
            for _ in 0..(round % 50) * 200 {
                std::hint::spin_loop();
            }
            drop(tx);
        });
        go_tx.send(()).unwrap();
        let got = monoio::time::timeout(Duration::from_secs(10), rx.recv()).await;
        assert!(
            matches!(got, Ok(None)),
            "round {round}: the close was not seen"
        );
        t.join().unwrap();
        #[cfg(feature = "metrics")]
        assert!(rx.wakeups() <= 1, "round {round}: {}", rx.wakeups());
    }
}

/// Dropping a `recv` future loses neither messages nor the armed read.
#[monoio::test(timer_enabled = true)]
async fn recv_is_cancel_safe() {
    let (tx, mut rx) = uring::event_channel::<u32>().unwrap();
    monoio::select! {
        _ = rx.recv() => panic!("nothing was sent"),
        _ = monoio::time::sleep(Duration::from_millis(10)) => {}
    }
    let t = thread::spawn(move || {
        tx.send(5).unwrap();
        tx
    });
    assert_eq!(rx.recv().await, Some(5));
    drop(t.join().unwrap());
    assert_eq!(rx.recv().await, None);
}

/// The receiver on a `defer_taskrun` ring, the receiver dropped while its read is armed.
#[test]
fn defer_taskrun_and_drop_while_armed() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .defer_taskrun()
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async {
        let (tx, mut rx) = uring::event_channel::<u32>().unwrap();
        let t = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            tx.send(1).unwrap();
            tx
        });
        assert_eq!(rx.recv().await, Some(1));
        let tx = t.join().unwrap();
        monoio::select! {
            _ = rx.recv() => panic!("nothing was sent"),
            _ = monoio::time::sleep(Duration::from_millis(5)) => {}
        }
        drop(rx);
        assert_eq!(tx.send(2), Err(uring::SendError::Disconnected(2)));
        // Let the completed read be reaped.
        monoio::time::sleep(Duration::from_millis(5)).await;
    });
}

#[test]
fn sender_is_send_sync() {
    fn assert_send_sync<T: Send + Sync + Clone>() {}
    assert_send_sync::<uring::EventSender<Vec<u8>>>();
}
