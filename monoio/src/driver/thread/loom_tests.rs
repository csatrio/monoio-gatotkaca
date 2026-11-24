//! loom models of the sweep of a thread's [`TargetCache`] (its `RemoteTargets`, #1462) racing
//! runtimes that register and unregister on other threads: a sweep never takes the entry of a
//! registered (live) runtime, and once an unregister happened before a `stale` check, that
//! check reports it and the sweep takes the dead runtime's entry.
//!
//! The cache holds plain ids instead of senders: the registry and the cache are the real code.
//!
//! RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
//!     cargo test -p adaptif-gatotkaca-monoio --features sync --lib --release \
//!     driver::thread::loom_tests

use loom::{sync::Arc, thread};

use super::{Registry, TargetCache};

/// A registry with runtimes `ids`, and a cache holding an entry for each.
fn setup(ids: &[usize]) -> (Arc<Registry<usize>>, TargetCache<usize>) {
    let registry = Arc::new(Registry::new());
    let mut cache = TargetCache::default();
    for &id in ids {
        registry.register(id, id);
        assert!(cache.get_or_insert_with(id, || registry.get(id)).is_some());
    }
    (registry, cache)
}

/// The owner's sweep point: sweep if stale (a park: waiting for the lock), return what was
/// taken.
fn sweep_if_stale(cache: &mut TargetCache<usize>, registry: &Registry<usize>) -> Vec<usize> {
    if cache.stale(registry) {
        cache.sweep(registry, true)
    } else {
        Vec::new()
    }
}

/// Runtime 1 is dropped on another thread while the owner sweeps: runtime 2's entry is never
/// taken, and after the drop (joined) the next check sweeps runtime 1's entry out.
#[test]
fn sweep_vs_unregister() {
    loom::model(|| {
        let (registry, mut cache) = setup(&[1, 2]);
        let r = registry.clone();
        let t = thread::spawn(move || r.unregister(1));

        let mut dead = sweep_if_stale(&mut cache, &registry);
        assert!(!dead.contains(&2), "a live runtime's entry was swept");
        t.join().unwrap();
        dead.extend(sweep_if_stale(&mut cache, &registry));

        assert_eq!(dead, [1], "the dead runtime's entry is swept exactly once");
        assert_eq!(cache.len(), 1);
        assert!(!cache.stale(&registry));
        assert_eq!(cache.get_or_insert_with(2, || None), Some(&mut 2));
    });
}

/// Two runtimes are dropped on two threads while the owner sweeps twice: both entries are
/// swept, each once, whatever the order of the unregisters, the count loads and the locks.
#[test]
fn sweep_vs_two_unregisters() {
    loom::model(|| {
        let (registry, mut cache) = setup(&[1, 2, 3]);
        let threads: Vec<_> = [1, 2]
            .into_iter()
            .map(|id| {
                let r = registry.clone();
                thread::spawn(move || r.unregister(id))
            })
            .collect();

        let mut dead = sweep_if_stale(&mut cache, &registry);
        dead.extend(sweep_if_stale(&mut cache, &registry));
        assert!(!dead.contains(&3), "a live runtime's entry was swept");
        for t in threads {
            t.join().unwrap();
        }
        dead.extend(sweep_if_stale(&mut cache, &registry));

        dead.sort_unstable();
        assert_eq!(dead, [1, 2]);
        assert_eq!(cache.len(), 1);
        assert!(!cache.stale(&registry));
    });
}

/// A runtime registers on another thread (and an old one is dropped) while the owner caches
/// it and sweeps: an entry made from the registry is never swept while its runtime is
/// registered, and the dropped runtime's entry is.
#[test]
fn sweep_vs_register() {
    loom::model(|| {
        let (registry, mut cache) = setup(&[1]);
        let r = registry.clone();
        let t = thread::spawn(move || {
            r.register(2, 2);
            r.unregister(1);
        });

        let cached = cache.get_or_insert_with(2, || registry.get(2)).is_some();
        let mut dead = sweep_if_stale(&mut cache, &registry);
        assert!(!dead.contains(&2), "a live runtime's entry was swept");
        t.join().unwrap();
        dead.extend(sweep_if_stale(&mut cache, &registry));

        assert_eq!(dead, [1]);
        assert_eq!(cache.len(), usize::from(cached));
    });
}

/// A wake's sweep (`try_lock`, no wait) while another thread unregisters a runtime under the
/// lock: a sweep that finds the lock taken leaves the cache stale, so a later wake still
/// sweeps the dead runtime's entry; a live one's is never taken.
#[test]
fn try_sweep_vs_unregister() {
    loom::model(|| {
        let (registry, mut cache) = setup(&[1, 2]);
        let r = registry.clone();
        let t = thread::spawn(move || r.unregister(1));

        let mut dead = Vec::new();
        if cache.stale(&registry) {
            dead.extend(cache.sweep(&registry, false));
        }
        assert!(!dead.contains(&2), "a live runtime's entry was swept");
        t.join().unwrap();
        // Uncontended now: the next wake's sweep takes the lock.
        if cache.stale(&registry) {
            dead.extend(cache.sweep(&registry, false));
        }

        assert_eq!(dead, [1]);
        assert_eq!(cache.len(), 1);
        assert!(!cache.stale(&registry));
    });
}
