use std::collections::HashMap;
use std::hash::Hash;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Supplies time from a consistent origin. Returning `None` uses the local
/// monotonic clock. Entries are only read in the clock domain they were written in.
pub type CacheClock = fn() -> Option<Duration>;

/// An in-process cache with a fixed time to live for each entry.
pub struct LocalCache<K, V> {
    entries: Mutex<HashMap<K, (Sample, V)>>,
    ttl: Duration,
    clock: Option<CacheClock>,
}

#[derive(Clone, Copy)]
enum Sample {
    Local(Instant),
    Supplied(Duration),
}

impl Sample {
    fn age_since(self, stored: Self) -> Option<Duration> {
        match (self, stored) {
            (Self::Local(now), Self::Local(stored)) => now.checked_duration_since(stored),
            (Self::Supplied(now), Self::Supplied(stored)) => now.checked_sub(stored),
            _ => None,
        }
    }
}

impl<K: Eq + Hash, V> LocalCache<K, V> {
    /// Use the local monotonic clock to measure TTL.
    pub fn new(ttl: Duration) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            ttl,
            clock: None,
        }
    }

    /// Use a caller-supplied clock to measure TTL.
    pub fn with_clock(ttl: Duration, clock: CacheClock) -> Self {
        Self {
            clock: Some(clock),
            ..Self::new(ttl)
        }
    }

    fn now(&self) -> Sample {
        match self.clock.and_then(|clock| clock()) {
            Some(time) => Sample::Supplied(time),
            None => Sample::Local(Instant::now()),
        }
    }

    /// Clone a fresh value. A missing or expired entry returns `None`.
    pub fn get(&self, key: &K) -> Option<V>
    where
        V: Clone,
    {
        let now = self.now();
        let entries = self.entries.lock().ok()?;
        let (stored, value) = entries.get(key)?;
        now.age_since(*stored)
            .filter(|age| *age < self.ttl)
            .map(|_| value.clone())
    }

    /// Store a value, refreshing its TTL and removing entries that have expired.
    pub fn insert(&self, key: K, value: V) {
        let now = self.now();
        let Ok(mut entries) = self.entries.lock() else {
            return;
        };
        entries.retain(|_, (stored, _)| now.age_since(*stored).is_none_or(|age| age < self.ttl));
        entries.insert(key, (now, value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    thread_local! {
        static TIME: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    }

    #[test]
    fn custom_clock_controls_lookup_and_expiry() {
        let cache = LocalCache::with_clock(Duration::from_secs(30), || Some(TIME.get()));
        TIME.set(Duration::from_secs(10));
        cache.insert("page", 1);
        TIME.set(Duration::from_secs(9));
        assert_eq!(cache.get(&"page"), None);
        cache.insert("other page", 2);
        TIME.set(Duration::from_secs(39));
        assert_eq!(cache.get(&"page"), Some(1));
        TIME.set(Duration::from_secs(40));
        assert_eq!(cache.get(&"page"), None);
        cache.insert("page", 3);
        assert_eq!(cache.get(&"page"), Some(3));
    }
}
