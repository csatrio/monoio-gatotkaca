//! `#[tokio::main]` with the default (multi_thread) flavor: prints how many distinct worker threads
//! ran 64 spawned tasks.
use std::collections::HashSet;
use std::thread::ThreadId;

#[tokio::main]
async fn main() {
    let main_thread = std::thread::current().id();
    let handles: Vec<_> = (0..64)
        .map(|_| {
            tokio::spawn(async {
                // Give other workers a chance to pick up tasks.
                tokio::task::yield_now().await;
                std::thread::sleep(std::time::Duration::from_millis(2));
                std::thread::current().id()
            })
        })
        .collect();
    let mut ids: HashSet<ThreadId> = HashSet::new();
    for h in handles {
        ids.insert(h.await.unwrap());
    }
    println!("distinct worker threads used by 64 tasks: {}", ids.len());
    println!(
        "any task ran on the main thread: {}",
        ids.contains(&main_thread)
    );
}
