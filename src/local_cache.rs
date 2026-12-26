use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt;
use std::hash::{Hash, RandomState};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::{ArcSwap, Guard};
use crossbeam_utils::sync::ShardedLock;
use hashbrown::{Equivalent, HashMap};
use tokio::runtime::Handle;
use tokio::sync::watch;

type LoadFuture<V, E> = std::pin::Pin<Box<dyn Future<Output = Result<V, E>> + Send>>;
type Loader<K, V, E> = Arc<dyn Fn(K) -> LoadFuture<V, E> + Send + Sync>;

/// A read-only snapshot. Keeping it alive does not lock the cache or delay writes.
#[derive(Debug)]
pub struct CacheRef<V>(Guard<Arc<V>>);

impl<V> std::ops::Deref for CacheRef<V> {
    type Target = V;
    fn deref(&self) -> &V {
        &self.0
    }
}

impl<V> AsRef<V> for CacheRef<V> {
    fn as_ref(&self) -> &V {
        self
    }
}

/// Shared fixed-TTL cache. Values need not implement Clone.
/// A hit never refreshes the TTL. Misses for the same key share one loader.
///
/// ```
/// use brz_ds::Cache;
/// use std::time::Duration;
/// # async fn example() -> Result<(), brz_ds::LoadError<std::io::Error>> {
/// let cache = Cache::<String, u64, std::io::Error>::build()
///     .ttl(Duration::from_secs(3))
///     .max_age(Duration::from_secs(4))
///     .loader(|key| async move { Ok(key.len() as u64) })
///     .finish();
/// assert!(cache.get("count").is_none());
/// let value = cache.get_or_load("count").await?;
/// assert_eq!(cache.get("count").as_deref(), Some(&5));
/// assert_eq!(*value, 5);
/// # Ok(())
/// # }
/// ```
pub struct Cache<K, V, E = Infallible> {
    ttl: Duration,
    max_age: Duration,
    retry_interval: Duration,
    loader: Loader<K, V, E>,
    runtime: Option<Handle>,
    store: Arc<ShardedLock<Store<K, V, E>>>,
}

/// Configuration for [`Cache`]. Defaults to 60 seconds and 1024 entries.
pub struct CacheBuilder<K, V, E, L = ()> {
    ttl: Duration,
    max_age: Option<Duration>,
    retry_interval: Option<Duration>,
    loader: L,
    capacity: usize,
    types: std::marker::PhantomData<(K, V, E)>,
}

impl<K, V, E> Cache<K, V, E> {
    pub fn build() -> CacheBuilder<K, V, E> {
        CacheBuilder {
            ttl: Duration::from_secs(60),
            max_age: None,
            retry_interval: None,
            loader: (),
            capacity: 1024,
            types: std::marker::PhantomData,
        }
    }
}

impl<K, V, E> CacheBuilder<K, V, E> {
    /// Bind the loader shared by all reads. Only one caller invokes it per key
    /// and generation. Do not recursively wait for the same key.
    pub fn loader<F, Fut>(self, loader: F) -> CacheBuilder<K, V, E, F>
    where
        F: Fn(K) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<V, E>> + Send + 'static,
    {
        CacheBuilder {
            ttl: self.ttl,
            max_age: self.max_age,
            retry_interval: self.retry_interval,
            capacity: self.capacity,
            loader,
            types: std::marker::PhantomData,
        }
    }
}

impl<K, V, E, L> CacheBuilder<K, V, E, L> {
    /// Time since successful insertion. Zero only coalesces concurrent loads.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// Exclusive age limit for values returned by [`Cache::get`], measured from
    /// the last successful write. Defaults to TTL plus the smaller of 10% of TTL
    /// and 100 ms. Set equal to the TTL to disable stale reads, or to `Duration::MAX` for unlimited stale reads.
    pub fn max_age(mut self, max_age: Duration) -> Self {
        self.max_age = Some(max_age);
        self
    }

    /// Delay retries for the same key after a loader error. Defaults to TTL / 10.
    /// Zero disables the delay. Cancellation never starts a delay.
    pub fn retry_interval(mut self, interval: Duration) -> Self {
        self.retry_interval = Some(interval);
        self
    }

    /// Maximum successful values and, independently, failure records. Oldest writes go first.
    /// Panics for zero. Loading keys do not consume capacity.
    pub fn capacity(mut self, entries: usize) -> Self {
        assert!(entries > 0);
        self.capacity = entries;
        self
    }

    /// Capture the current Tokio runtime, if available, for synchronous callers.
    ///
    /// # Panics
    /// Panics if the configured maximum age is shorter than the TTL.
    pub fn finish<Fut>(self) -> Cache<K, V, E>
    where
        L: Fn(K) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<V, E>> + Send + 'static,
    {
        let max_age = self.max_age.unwrap_or_else(|| {
            self.ttl
                .saturating_add((self.ttl / 10).min(Duration::from_millis(100)))
        });
        assert!(max_age >= self.ttl, "max_age must be at least ttl");
        Cache {
            ttl: self.ttl,
            max_age,
            retry_interval: self.retry_interval.unwrap_or(self.ttl / 10),
            loader: Arc::new(move |key| Box::pin((self.loader)(key))),
            runtime: Handle::try_current().ok(),
            store: Arc::new(ShardedLock::new(Store::new(self.capacity))),
        }
    }
}

/// Loader errors are shared with waiters and retained during the retry interval.
#[derive(Debug)]
pub enum LoadError<E> {
    Loader(Arc<E>),
    /// The caller running the loader dropped its future or panicked.
    Cancelled,
}

impl<E: fmt::Display> fmt::Display for LoadError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Loader(e) => e.fmt(f),
            Self::Cancelled => f.write_str("cache loader cancelled"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for LoadError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Loader(e) => Some(e.as_ref()),
            Self::Cancelled => None,
        }
    }
}

type Outcome<V, E> = Result<Arc<V>, Arc<E>>;
type Receiver<V, E> = watch::Receiver<Option<Outcome<V, E>>>;

// Permit String keys to be looked up by &str without allocating or cloning.
#[derive(Hash)]
struct Key<'a, Q: ?Sized>(&'a Q);
impl<K, Q: Eq + ?Sized> Equivalent<Arc<K>> for Key<'_, Q>
where
    K: Borrow<Q>,
{
    fn equivalent(&self, key: &Arc<K>) -> bool {
        self.0 == key.as_ref().borrow()
    }
}

struct Record<T> {
    at: Instant,
    order: u64,
    data: T,
}

enum LoadState<V, E> {
    Idle,
    Loading(Receiver<V, E>),
    Failed(Record<Arc<E>>),
}

struct Entry<V, E> {
    value: Option<Record<ArcSwap<V>>>,
    load: LoadState<V, E>,
}

impl<V, E> Entry<V, E> {
    fn is_empty(&self) -> bool {
        self.value.is_none() && matches!(self.load, LoadState::Idle)
    }
}

// One key index. The two order queues only track sequence numbers and shared
// keys, so a failed cold load cannot displace a value or cancel another load.
struct Store<K, V, E> {
    entries: HashMap<Arc<K>, Entry<V, E>, RandomState>,
    values: BTreeMap<u64, Arc<K>>,
    failures: BTreeMap<u64, Arc<K>>,
    capacity: usize,
    sequence: u64,
}

impl<K, V, E> Store<K, V, E> {
    fn new(capacity: usize) -> Self {
        Self {
            entries: HashMap::with_hasher(RandomState::new()),
            values: BTreeMap::new(),
            failures: BTreeMap::new(),
            capacity,
            sequence: 0,
        }
    }
}

impl<K: Eq + Hash, V, E> Store<K, V, E> {
    fn remove<Q: Eq + Hash + ?Sized>(&mut self, key: &Q) -> Option<Entry<V, E>>
    where
        K: Borrow<Q>,
    {
        let entry = self.entries.remove(&Key(key))?;
        if let Some(value) = &entry.value {
            self.values.remove(&value.order);
        }
        if let LoadState::Failed(error) = &entry.load {
            self.failures.remove(&error.order);
        }
        Some(entry)
    }

    fn store_value(&mut self, key: Arc<K>, value: Arc<V>) -> Option<Record<ArcSwap<V>>> {
        self.sequence += 1;
        self.values.insert(self.sequence, key.clone());
        let record = Record {
            at: Instant::now(),
            order: self.sequence,
            data: ArcSwap::from(value),
        };
        self.entries.insert(
            key,
            Entry {
                value: Some(record),
                load: LoadState::Idle,
            },
        );
        if self.values.len() <= self.capacity {
            return None;
        }
        let (_, oldest) = self.values.pop_first().unwrap();
        let entry = self.entries.get_mut(&oldest).unwrap();
        let retired = entry.value.take();
        if entry.is_empty() {
            self.entries.remove(&oldest);
        }
        retired
    }

    fn store_error(&mut self, key: Arc<K>, error: Arc<E>) -> Option<LoadState<V, E>> {
        self.sequence += 1;
        let entry = self.entries.get_mut(&key).unwrap();
        entry.load = LoadState::Failed(Record {
            at: Instant::now(),
            order: self.sequence,
            data: error,
        });
        self.failures.insert(self.sequence, key);
        if self.failures.len() <= self.capacity {
            return None;
        }
        let (_, oldest) = self.failures.pop_first().unwrap();
        let entry = self.entries.get_mut(&oldest).unwrap();
        let retired = std::mem::replace(&mut entry.load, LoadState::Idle);
        if entry.is_empty() {
            self.entries.remove(&oldest);
        }
        Some(retired)
    }
}

type Claim<K, V, E> = Result<(Pending<K, V, E>, Option<CacheRef<V>>), Lookup<V, E>>;

enum Lookup<V, E> {
    Ready(Option<CacheRef<V>>),
    Join(Receiver<V, E>),
    Failed(Arc<E>),
    Load(Option<CacheRef<V>>),
}

impl<K: Eq + Hash, V, E> Cache<K, V, E> {
    /// Replace the current value and detach any previous loader.
    pub fn insert(&self, key: K, value: V) {
        let mut store = self.store.write().expect("cache lock poisoned");
        let previous = store.remove(&key);
        let retired = if self.ttl.is_zero() {
            None
        } else {
            store.store_value(Arc::new(key), Arc::new(value))
        };
        drop(store);
        drop((previous, retired));
    }

    /// Remove the value and cooldown. Existing waiters still receive their result.
    pub fn invalidate<Q: Eq + Hash + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        let removed = self.store.write().expect("cache lock poisoned").remove(key);
        removed.is_some()
    }

    fn read<Q: Eq + Hash + ?Sized>(&self, key: &Q, background: bool) -> Lookup<V, E>
    where
        K: Borrow<Q>,
    {
        let store = self.store.read().expect("cache lock poisoned");
        self.lookup(store.entries.get(&Key(key)), background)
    }

    // Used both under the read lock and to recheck after acquiring the write lock.
    fn lookup(&self, entry: Option<&Entry<V, E>>, background: bool) -> Lookup<V, E> {
        let Some(entry) = entry else {
            return Lookup::Load(None);
        };
        let stale = if let Some(value) = &entry.value {
            let age = value.at.elapsed();
            if age < self.ttl {
                return Lookup::Ready(Some(CacheRef(value.data.load())));
            }
            (background && age < self.max_age).then(|| CacheRef(value.data.load()))
        } else {
            None
        };
        match &entry.load {
            LoadState::Loading(rx) => {
                if background {
                    Lookup::Ready(stale)
                } else {
                    Lookup::Join(rx.clone())
                }
            }
            LoadState::Failed(error) if error.at.elapsed() < self.retry_interval => {
                if background {
                    Lookup::Ready(stale)
                } else {
                    Lookup::Failed(error.data.clone())
                }
            }
            _ => Lookup::Load(stale),
        }
    }

    fn claim<Q>(&self, key: &Q, background: bool) -> Claim<K, V, E>
    where
        Q: Eq + Hash + ToOwned<Owned = K> + ?Sized,
        K: Borrow<Q>,
    {
        let mut store = self.store.write().expect("cache lock poisoned");
        let existing = store.entries.get_key_value(&Key(key));
        let decision = self.lookup(existing.map(|(_, entry)| entry), background);
        let Lookup::Load(stale) = decision else {
            return Err(decision);
        };
        let key = existing.map_or_else(|| Arc::new(key.to_owned()), |(k, _)| k.clone());
        let (tx, rx) = watch::channel(None);
        let entry = store.entries.entry(key.clone()).or_insert_with(|| Entry {
            value: None,
            load: LoadState::Idle,
        });
        let previous = std::mem::replace(&mut entry.load, LoadState::Loading(rx.clone()));
        if let LoadState::Failed(error) = &previous {
            store.failures.remove(&error.order);
        }
        drop(store);
        let pending = Pending {
            store: self.store.clone(),
            key,
            rx,
            tx,
            active: true,
            cache_value: !self.ttl.is_zero(),
            cache_error: !self.retry_interval.is_zero(),
        };
        drop(previous);
        Ok((pending, stale))
    }

    /// Read a snapshot immediately. When stale or absent, refresh in the background
    /// unless cooling down. Without a current or captured Tokio runtime, only read.
    pub fn get<Q>(&self, key: &Q) -> Option<CacheRef<V>>
    where
        Q: Eq + Hash + ToOwned<Owned = K> + ?Sized,
        K: Borrow<Q> + Clone + Send + Sync + 'static,
        V: Send + Sync + 'static,
        E: Send + Sync + 'static,
    {
        let decision = self.read(key, true);
        let stale = match decision {
            Lookup::Ready(value) => return value,
            Lookup::Load(stale) => stale,
            _ => unreachable!(),
        };
        let Some(runtime) = Handle::try_current().ok().or_else(|| self.runtime.clone()) else {
            return stale;
        };
        drop(stale);
        match self.claim(key, true) {
            Ok((pending, stale)) => {
                let loader = self.loader.clone();
                runtime.spawn(async move {
                    let _ = pending.run(&loader).await;
                });
                stale
            }
            Err(Lookup::Ready(value)) => value,
            _ => unreachable!(),
        }
    }

    /// Wait for a fresh snapshot. Join an existing loader or return a cached error.
    pub async fn get_or_load<Q>(&self, key: &Q) -> Result<CacheRef<V>, LoadError<E>>
    where
        Q: Eq + Hash + ToOwned<Owned = K> + ?Sized,
        K: Borrow<Q> + Clone,
    {
        let mut decision = self.read(key, false);
        if matches!(decision, Lookup::Load(_)) {
            decision = match self.claim(key, false) {
                Ok((pending, _)) => return pending.run(&self.loader).await,
                Err(decision) => decision,
            };
        }
        match decision {
            Lookup::Ready(Some(value)) => Ok(value),
            Lookup::Failed(e) => Err(LoadError::Loader(e)),
            Lookup::Join(mut rx) => {
                let ready = rx
                    .wait_for(Option::is_some)
                    .await
                    .map_err(|_| LoadError::Cancelled)?;
                snapshot(ready.as_ref().unwrap().clone())
            }
            _ => unreachable!(),
        }
    }
}

fn snapshot<V, E>(result: Outcome<V, E>) -> Result<CacheRef<V>, LoadError<E>> {
    result
        .map(|value| CacheRef(Guard::from_inner(value)))
        .map_err(LoadError::Loader)
}

struct Pending<K: Eq + Hash, V, E> {
    store: Arc<ShardedLock<Store<K, V, E>>>,
    key: Arc<K>,
    rx: Receiver<V, E>,
    tx: watch::Sender<Option<Outcome<V, E>>>,
    active: bool,
    cache_value: bool,
    cache_error: bool,
}

impl<K: Eq + Hash, V, E> Pending<K, V, E> {
    fn current(&self, store: &Store<K, V, E>) -> bool {
        store.entries.get(&self.key).is_some_and(
            |entry| matches!(&entry.load, LoadState::Loading(rx) if rx.same_channel(&self.rx)),
        )
    }

    async fn run(mut self, loader: &Loader<K, V, E>) -> Result<CacheRef<V>, LoadError<E>>
    where
        K: Clone,
    {
        let result = loader((*self.key).clone())
            .await
            .map(Arc::new)
            .map_err(Arc::new);
        let mut store = self.store.write().expect("cache lock poisoned");
        self.active = false;
        let mut previous = None;
        let mut evicted = None;
        let mut error = None;
        if self.current(&store) {
            match &result {
                Ok(value) if self.cache_value => {
                    previous = store.remove(self.key.as_ref());
                    evicted = store.store_value(self.key.clone(), value.clone());
                }
                Err(e) if self.cache_error => {
                    error = store.store_error(self.key.clone(), e.clone())
                }
                _ => self.clear(&mut store),
            }
        }
        drop(store);
        if self.tx.receiver_count() > 1 {
            self.tx.send_replace(Some(result.clone()));
        }
        drop((previous, evicted, error));
        snapshot(result)
    }

    fn clear(&self, store: &mut Store<K, V, E>) {
        let entry = store.entries.get_mut(&self.key).unwrap();
        entry.load = LoadState::Idle;
        if entry.is_empty() {
            store.entries.remove(&self.key);
        }
    }
}

impl<K: Eq + Hash, V, E> Drop for Pending<K, V, E> {
    fn drop(&mut self) {
        if self.active {
            let mut store = self.store.write().expect("cache lock poisoned");
            if self.current(&store) {
                self.clear(&mut store);
            }
        }
    }
}

#[cfg(test)]
mod tests;
