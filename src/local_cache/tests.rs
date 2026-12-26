use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};

type TestCache = Cache<String, u64, &'static str>;

fn start<T>(future: impl Future<Output = T>) -> std::pin::Pin<Box<impl Future<Output = T>>> {
    let mut future = Box::pin(future);
    assert!(matches!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Pending
    ));
    future
}

fn numbered(builder: CacheBuilder<String, u64, &'static str>) -> TestCache {
    let calls = AtomicU64::new(0);
    builder
        .loader(move |_| {
            let n = calls.fetch_add(1, Ordering::Relaxed) + 1;
            async move {
                tokio::task::yield_now().await;
                Ok(n)
            }
        })
        .finish()
}

fn expire(cache: &TestCache, key: &str) {
    cache
        .store
        .write()
        .unwrap()
        .entries
        .get_mut(&Key(key))
        .unwrap()
        .value
        .as_mut()
        .unwrap()
        .at -= cache.ttl;
}

#[tokio::test]
async fn cold_get_starts_one_task_before_any_await() {
    let cache = numbered(Cache::build());
    assert_eq!(cache.get("a").as_deref().copied(), None);
    assert_eq!(cache.get("a").as_deref().copied(), None);
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 1);
    assert_eq!(cache.get("a").as_deref().copied(), Some(1));
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 1);
    assert_eq!(*cache.get_or_load("b").await.unwrap(), 2);
}

#[tokio::test]
async fn get_alone_runs_loader_on_captured_runtime_from_another_thread() {
    let done = Arc::new(tokio::sync::Notify::new());
    let signal = done.clone();
    let cache = TestCache::build()
        .loader(move |key| {
            let signal = signal.clone();
            async move {
                assert_eq!(key, "a");
                signal.notify_one();
                Ok(7)
            }
        })
        .finish();
    std::thread::scope(|s| {
        s.spawn(|| assert_eq!(cache.get("a").as_deref().copied(), None))
            .join()
            .unwrap();
    });
    done.notified().await;
    assert_eq!(cache.get("a").as_deref().copied(), Some(7));
}

#[tokio::test]
async fn stale_get_starts_one_refresh_and_strict_read_joins_it() {
    let cache = numbered(Cache::build());
    cache.insert("a".into(), 42);
    let written = || {
        cache.store.read().unwrap().entries[&Key("a")]
            .value
            .as_ref()
            .unwrap()
            .at
    };
    let original = written();
    assert_eq!(cache.get("a").as_deref().copied(), Some(42));
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 42);
    assert_eq!(written(), original);
    expire(&cache, "a");
    assert_eq!(cache.get("a").as_deref().copied(), Some(42));
    assert_eq!(cache.get("a").as_deref().copied(), Some(42));
    let waiter = start(cache.get_or_load("a"));
    assert_eq!(*waiter.await.unwrap(), 1);
    assert_eq!(cache.get("a").as_deref().copied(), Some(1));
}

#[tokio::test]
async fn get_returns_stale_while_strict_load_is_running() {
    let cache = numbered(Cache::build());
    cache.insert("a".into(), 42);
    expire(&cache, "a");
    let leader = start(cache.get_or_load("a"));
    assert_eq!(cache.get("a").as_deref().copied(), Some(42));
    assert_eq!(*leader.await.unwrap(), 1);
    assert_eq!(cache.get("a").as_deref().copied(), Some(1));
}

#[tokio::test]
async fn failed_refresh_shares_error_keeps_stale_value_and_allows_retry() {
    let calls = AtomicU64::new(0);
    let cache = TestCache::build()
        .max_age(Duration::from_secs(120))
        .loader(move |_| {
            let n = calls.fetch_add(1, Ordering::Relaxed);
            async move { if n == 0 { Err("offline") } else { Ok(2) } }
        })
        .finish();
    cache.insert("a".into(), 1);
    expire(&cache, "a");
    assert_eq!(cache.get("a").as_deref().copied(), Some(1));
    let a = start(cache.get_or_load("a"));
    let b = start(cache.get_or_load("a"));
    let (Err(LoadError::Loader(a)), Err(LoadError::Loader(b))) = (a.await, b.await) else {
        panic!()
    };
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(cache.get("a").as_deref().copied(), Some(1));
    expire(&cache, "a");
    assert_eq!(cache.get("a").as_deref().copied(), None);
    let Err(LoadError::Loader(cached)) = cache.get_or_load("a").await else {
        panic!()
    };
    assert!(Arc::ptr_eq(&a, &cached));
    {
        let mut store = cache.store.write().unwrap();
        let LoadState::Failed(error) = &mut store.entries.get_mut(&Key("a")).unwrap().load else {
            panic!()
        };
        error.at -= cache.retry_interval;
    }
    assert_eq!(cache.get("a").as_deref().copied(), None);
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 2);
}

#[tokio::test]
async fn zero_ttl_coalesces_only_concurrent_calls() {
    let cache = numbered(Cache::build().ttl(Duration::ZERO));
    let leader = start(cache.get_or_load("a"));
    let follower = start(cache.get_or_load("a"));
    assert_eq!(cache.get("a").as_deref().copied(), None);
    assert_eq!(*leader.await.unwrap(), 1);
    assert_eq!(*follower.await.unwrap(), 1);
    cache.insert("a".into(), 3);
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 2);
}

#[tokio::test]
async fn cancelled_leader_releases_waiters_and_allows_retry() {
    let cache = numbered(Cache::build());
    let leader = start(cache.get_or_load("a"));
    let follower = start(cache.get_or_load("a"));
    drop(leader);
    assert!(matches!(follower.await, Err(LoadError::Cancelled)));
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 2);
}

#[tokio::test]
async fn invalidated_load_only_serves_existing_waiters() {
    let cache = numbered(Cache::build());
    let leader = start(cache.get_or_load("a"));
    let follower = start(cache.get_or_load("a"));
    assert!(cache.invalidate("a"));
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 2);
    assert_eq!(*leader.await.unwrap(), 1);
    assert_eq!(*follower.await.unwrap(), 1);
    assert_eq!(cache.get("a").as_deref().copied(), Some(2));
}

#[tokio::test]
async fn cancelling_old_leader_preserves_background_load_and_insert_supersedes_it() {
    let cache = numbered(Cache::build());
    let old = start(cache.get_or_load("a"));
    cache.invalidate("a");
    assert_eq!(cache.get("a").as_deref().copied(), None);
    drop(old);
    let waiter = start(cache.get_or_load("a"));
    cache.insert("a".into(), 42);
    assert_eq!(*waiter.await.unwrap(), 2);
    assert_eq!(cache.get("a").as_deref().copied(), Some(42));
}

#[tokio::test]
async fn independent_keys_load_concurrently_even_with_one_slot() {
    let cache = Arc::new(numbered(Cache::build().capacity(1)));
    let loading = start(cache.get_or_load("a"));
    let other = cache.clone();
    let task = tokio::spawn(async move { other.get_or_load("b").await });
    assert_eq!(*task.await.unwrap().unwrap(), 2);
    assert_eq!(cache.get("b").as_deref().copied(), Some(2));
    drop(loading);
}

#[test]
fn capacity_evicts_oldest_write_not_oldest_read() {
    let cache = Cache::<u32, u32>::build()
        .capacity(2)
        .loader(|key| async move { Ok(key) })
        .finish();
    cache.insert(1, 1);
    cache.insert(2, 2);
    cache.insert(1, 3);
    assert_eq!(cache.get(&2).as_deref().copied(), Some(2));
    cache.insert(3, 4);
    assert_eq!(cache.get(&2).as_deref().copied(), None);
    assert_eq!(cache.get(&1).as_deref().copied(), Some(3));
    assert_eq!(cache.get(&3).as_deref().copied(), Some(4));
}

#[test]
fn get_without_runtime_does_not_block_or_leave_a_load_registered() {
    let cache = numbered(Cache::build());
    assert_eq!(cache.get("a").as_deref().copied(), None);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    assert_eq!(*runtime.block_on(cache.get_or_load("a")).unwrap(), 1);
    assert_eq!(cache.get("a").as_deref().copied(), Some(1));
}

#[test]
fn default_max_age_uses_final_ttl_and_saturates() {
    assert_eq!(
        numbered(Cache::build()).max_age,
        Duration::from_millis(60_100)
    );
    for (ttl, max_age) in [(0, 0), (500, 550), (1000, 1100)] {
        assert_eq!(
            numbered(Cache::build().ttl(Duration::from_millis(ttl))).max_age,
            Duration::from_millis(max_age)
        );
    }
    assert_eq!(
        numbered(Cache::build().ttl(Duration::from_secs(3))).max_age,
        Duration::from_millis(3100)
    );
    assert_eq!(
        numbered(Cache::build().ttl(Duration::MAX)).max_age,
        Duration::MAX
    );
}

#[tokio::test]
async fn max_age_stops_stale_reads_during_refresh_without_restarting_it() {
    let cache = numbered(
        Cache::build()
            .max_age(Duration::from_secs(4))
            .ttl(Duration::from_secs(3)),
    );
    cache.insert("a".into(), 42);
    expire(&cache, "a");
    assert_eq!(cache.get("a").as_deref().copied(), Some(42));
    cache
        .store
        .write()
        .unwrap()
        .entries
        .get_mut(&Key("a"))
        .unwrap()
        .value
        .as_mut()
        .unwrap()
        .at -= Duration::from_secs(1);
    assert_eq!(cache.get("a").as_deref().copied(), None);
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 1);
    assert_eq!(cache.get("a").as_deref().copied(), Some(1));
}

#[tokio::test]
async fn max_age_equal_to_ttl_hides_expired_values_and_starts_refresh() {
    let cache = TestCache::build()
        .ttl(Duration::from_secs(3))
        .loader(|_| async { Ok(7) })
        .max_age(Duration::from_secs(3))
        .finish();
    cache.insert("a".into(), 42);
    expire(&cache, "a");
    assert_eq!(cache.get("a").as_deref().copied(), None);
    assert!(matches!(
        cache.store.read().unwrap().entries[&Key("a")].load,
        LoadState::Loading(_)
    ));
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 7);
}

#[test]
fn no_runtime_still_respects_max_age() {
    let cache = numbered(Cache::build());
    cache.insert("a".into(), 42);
    expire(&cache, "a");
    assert_eq!(cache.get("a").as_deref().copied(), Some(42));
    expire(&cache, "a");
    assert_eq!(cache.get("a").as_deref().copied(), None);
    let unlimited = numbered(Cache::build().max_age(Duration::MAX));
    unlimited.insert("a".into(), 42);
    expire(&unlimited, "a");
    expire(&unlimited, "a");
    assert_eq!(unlimited.get("a").as_deref().copied(), Some(42));
}

#[test]
#[should_panic(expected = "max_age must be at least ttl")]
fn rejects_max_age_shorter_than_ttl() {
    numbered(Cache::build().max_age(Duration::from_secs(1)));
}

#[test]
fn retry_defaults_to_tenth_of_final_ttl_without_stale_window_cap() {
    for (ttl, retry) in [(0, 0), (500, 50), (3000, 300), (60_000, 6000)] {
        let cache = numbered(Cache::build().ttl(Duration::from_millis(ttl)));
        assert_eq!(cache.retry_interval, Duration::from_millis(retry));
    }
}

#[tokio::test]
async fn hot_cold_miss_is_throttled_per_key_until_invalidated_or_replaced() {
    let calls = Arc::new(AtomicU64::new(0));
    let counter = calls.clone();
    let cache = TestCache::build()
        .retry_interval(Duration::from_secs(30))
        .loader(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
            async { Err("offline") }
        })
        .finish();
    assert_eq!(cache.get("a").as_deref().copied(), None);
    assert!(cache.get_or_load("a").await.is_err());
    for _ in 0..1000 {
        assert_eq!(cache.get("a").as_deref().copied(), None);
        assert!(cache.get_or_load("a").await.is_err());
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(cache.get_or_load("b").await.is_err());
    assert!(cache.invalidate("a"));
    assert!(cache.get_or_load("a").await.is_err());
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    cache.insert("a".into(), 42);
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 42);
    expire(&cache, "a");
    assert!(cache.get_or_load("a").await.is_err());
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[tokio::test]
async fn zero_retry_interval_allows_immediate_retry() {
    let calls = AtomicU64::new(0);
    let cache = TestCache::build()
        .loader(move |_| {
            let n = calls.fetch_add(1, Ordering::Relaxed);
            async move { if n == 0 { Err("offline") } else { Ok(2) } }
        })
        .retry_interval(Duration::ZERO)
        .finish();
    assert!(cache.get_or_load("a").await.is_err());
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 2);
}

#[tokio::test]
async fn failure_records_are_bounded_and_do_not_evict_values() {
    let cache = TestCache::build()
        .capacity(1)
        .loader(|_| async { Err("offline") })
        .finish();
    cache.insert("ok".into(), 42);
    assert!(cache.get_or_load("a").await.is_err());
    assert!(cache.get_or_load("b").await.is_err());
    assert_eq!(cache.get("ok").as_deref().copied(), Some(42));
    assert!(!cache.invalidate("a"));
    assert!(cache.invalidate("b"));
}

#[tokio::test]
async fn detached_failure_does_not_suppress_a_new_load() {
    let calls = AtomicU64::new(0);
    let cache = TestCache::build()
        .loader(move |_| {
            let n = calls.fetch_add(1, Ordering::Relaxed);
            async move {
                tokio::task::yield_now().await;
                if n == 0 { Err("offline") } else { Ok(2) }
            }
        })
        .finish();
    let old = start(cache.get_or_load("a"));
    assert!(cache.invalidate("a"));
    assert!(old.await.is_err());
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 2);
}

#[tokio::test]
async fn snapshots_of_non_clone_values_survive_refresh_invalidation_and_drop() {
    struct User {
        name: String,
    }
    let cache = Cache::<String, User>::build()
        .loader(|name| async move { Ok(User { name }) })
        .finish();
    let initial = cache.get_or_load("user").await.unwrap();
    let same = cache.get("user").unwrap();
    assert!(std::ptr::eq(&*initial, &*same));
    cache
        .store
        .write()
        .unwrap()
        .entries
        .get_mut(&Key("user"))
        .unwrap()
        .value
        .as_mut()
        .unwrap()
        .at -= cache.ttl;
    let stale = cache.get("user").unwrap();
    let refreshed = cache.get_or_load("user").await.unwrap();
    assert!(!std::ptr::eq(&*stale, &*refreshed));
    cache.insert(
        "user".into(),
        User {
            name: "changed".into(),
        },
    );
    let current = cache.get("user").unwrap();
    cache.invalidate("user");
    drop(cache);
    assert_eq!(initial.name, "user");
    assert_eq!(stale.name, "user");
    assert_eq!(current.name, "changed");
}

#[tokio::test]
async fn capacity_is_shared_by_all_keys_and_failures() {
    let calls = Arc::new(AtomicU64::new(0));
    let counter = calls.clone();
    let cache = Cache::<u64, u64, ()>::build()
        .capacity(8)
        .loader(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
            async { Err(()) }
        })
        .finish();
    for key in 0..8 {
        cache.insert(key, key);
    }
    for i in 0..8000 {
        let key = i % 8;
        assert_eq!(*cache.get(&key).unwrap(), key);
        assert!(cache.get_or_load(&(key + 8)).await.is_err());
    }
    assert_eq!(calls.load(Ordering::Relaxed), 8);
    let store = cache.store.read().unwrap();
    assert_eq!(
        (
            store.values.len(),
            store.failures.len(),
            store.entries.len()
        ),
        (8, 8, 16)
    );
}

#[tokio::test]
async fn eviction_of_a_stale_value_preserves_active_refresh() {
    let cache = numbered(Cache::build().capacity(1));
    cache.insert("a".into(), 42);
    expire(&cache, "a");
    let stale = cache.get("a").unwrap();
    cache.insert("b".into(), 99);
    assert!(cache.get("a").is_none());
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 1);
    assert_eq!(*stale, 42);
    assert_eq!(*cache.get("a").unwrap(), 1);
}

#[tokio::test]
async fn eviction_of_a_value_preserves_cooldown_and_vice_versa() {
    let cache = TestCache::build()
        .capacity(1)
        .loader(|_| async { Err("offline") })
        .finish();
    cache.insert("a".into(), 1);
    expire(&cache, "a");
    assert!(cache.get_or_load("a").await.is_err());
    assert!(cache.get_or_load("b").await.is_err());
    assert_eq!(*cache.get("a").unwrap(), 1);
    assert!(cache.get_or_load("a").await.is_err());
    cache.insert("b".into(), 2);
    assert!(cache.get("a").is_none());
    assert!(matches!(
        cache.store.read().unwrap().entries[&Key("a")].load,
        LoadState::Failed(_)
    ));
}

#[test]
fn repeated_replacement_and_invalidation_do_not_accumulate_fifo_records() {
    let cache = numbered(Cache::build().capacity(2));
    for i in 0..1000 {
        cache.insert("a".into(), i);
        if i % 3 == 0 {
            cache.invalidate("a");
        }
    }
    let store = cache.store.read().unwrap();
    assert!(store.values.is_empty());
    assert!(store.entries.is_empty());
}

#[tokio::test]
async fn concurrent_readers_elect_one_background_loader() {
    let calls = Arc::new(AtomicU64::new(0));
    let counter = calls.clone();
    let cache = TestCache::build()
        .loader(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
            async { Ok(1) }
        })
        .finish();
    let start = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                start.wait();
                assert!(cache.get("a").is_none());
            });
        }
    });
    assert_eq!(*cache.get_or_load("a").await.unwrap(), 1);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
fn snapshots_can_outlive_the_cache_and_move_across_threads() {
    let cache = numbered(Cache::build().capacity(1));
    cache.insert("a".into(), 1);
    let old = cache.get("a").unwrap();
    cache.insert("b".into(), 2);
    drop(cache);
    assert_eq!(std::thread::spawn(move || *old).join().unwrap(), 1);
}
