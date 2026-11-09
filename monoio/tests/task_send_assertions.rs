//! Compile-time `Send`/`Sync` checks of the task API (tokio's `async_send_sync` subset for
//! `task`). A failure is a build error of this test.
#![cfg(feature = "sync")]
#![allow(dead_code)]

use std::error::Error;

use monoio::task::{AbortHandle, Id, JoinError, JoinHandle, JoinSet, LocalSet};

const fn send_sync<T: Send + Sync>() {}
const fn send_sync_clone<T: Send + Sync + Clone>() {}
const fn send_sync_static<T: Send + Sync + 'static>() {}
const fn send_sync_copy<T: Send + Sync + Copy>() {}

const _: () = {
    send_sync::<JoinHandle<()>>();
    send_sync_clone::<AbortHandle>();
    send_sync_static::<JoinError>();
    send_sync::<JoinSet<u32>>();
    send_sync_copy::<Id>();
};

/// `JoinError` boxes into the usual error object (`?` in a function returning one).
fn join_error_boxes(e: JoinError) -> Box<dyn Error + Send + Sync> {
    e.into()
}

fn join_error_question_mark(r: Result<(), JoinError>) -> Result<(), Box<dyn Error + Send + Sync>> {
    r?;
    Ok(())
}

/// `LocalSet` is `!Send`: this trait has two impls for `T: Send`, so naming
/// `<T as NotSend<_>>::OK` is ambiguous (a compile error) exactly when `T` is `Send`.
const _: () = {
    trait NotSend<A> {
        const OK: () = ();
    }
    impl<T: ?Sized> NotSend<()> for T {}
    struct IsSend;
    impl<T: ?Sized + Send> NotSend<IsSend> for T {}

    let () = <LocalSet as NotSend<_>>::OK;
};

#[test]
fn join_error_into_boxed_error() {
    let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .build()
        .unwrap();
    rt.block_on(async {
        let h = monoio::spawn(std::future::pending::<()>());
        h.abort();
        let boxed = join_error_boxes(h.await.unwrap_err());
        assert!(boxed.to_string().ends_with("was cancelled"));
        let e = boxed.downcast::<JoinError>().unwrap();
        assert!(e.is_cancelled());
        assert!(join_error_question_mark(Ok(())).is_ok());
    });
}
