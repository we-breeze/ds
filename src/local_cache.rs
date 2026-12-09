use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::watch;

/// A cache operation before it is applied to the local store.
#[derive(Clone, Copy)]
pub enum CacheOperation {
    Lookup,
    Write(Duration),
    Invalidate,
}

/// A controller's admission decision. Values stay in the local store.
#[derive(Clone, Copy)]
pub enum CacheDecision {
    Hit,
    Miss { joined_inflight: bool },
    Apply,
}

type CacheFuture<'a, T> = Pin<Box<dyn Future<Output = io::Result<T>> + Send + 'a>>;

/// Optional controller installed when constructing a cache.
pub trait CacheController<K>: Send + Sync {
    fn begin<'a>(
        &'a self,
        key: &'a K,
        operation: CacheOperation,
    ) -> CacheFuture<'a, Box<dyn CachePermit>>;
}

/// Report whether the cache successfully applied the admitted operation.
pub trait CachePermit: Send {
    fn decision(&self) -> CacheDecision;
    fn complete(self: Box<Self>, applied: bool) -> CacheFuture<'static, ()>;
}

/// An in-process cache that loads each missing key once for concurrent callers.
pub struct LocalCache<K, V, E = Arc<io::Error>> {
    state: Mutex<State<K, V, E>>,
    ttl: Duration,
    controller: Option<Box<dyn CacheController<K>>>,
}

type LoadResult<V, E> = Option<Result<V, E>>;

struct State<K, V, E> {
    entries: HashMap<K, (Instant, V)>,
    inflight: HashMap<K, watch::Receiver<LoadResult<V, E>>>,
}

impl<K, V, E> LocalCache<K, V, E> {
    /// Use the local monotonic clock to measure TTL.
    pub fn new(ttl: Duration) -> Self {
        Self {
            state: Mutex::new(State {
                entries: HashMap::new(),
                inflight: HashMap::new(),
            }),
            ttl,
            controller: None,
        }
    }

    pub fn with_controller(ttl: Duration, controller: Box<dyn CacheController<K>>) -> Self {
        Self {
            controller: Some(controller),
            ..Self::new(ttl)
        }
    }

    async fn begin(
        &self,
        key: &K,
        operation: CacheOperation,
    ) -> io::Result<Option<Box<dyn CachePermit>>> {
        match &self.controller {
            Some(controller) => controller.begin(key, operation).await.map(Some),
            None => Ok(None),
        }
    }
}

impl<K, V, E> LocalCache<K, V, E>
where
    K: Clone + Eq + Hash,
    V: Clone,
    E: Clone + From<io::Error>,
{
    /// Return the local value, share an in-flight load, or run the supplied loader.
    pub async fn get_or_try_load(
        &self,
        key: K,
        load: impl Future<Output = Result<V, E>>,
    ) -> Result<V, E> {
        let permit = self.begin(&key, CacheOperation::Lookup).await?;
        let action = self.lookup(&key, permit.as_deref().map(CachePermit::decision));
        complete(permit, action.is_ok()).await?;
        match action? {
            Lookup::Hit(value) => Ok(value),
            Lookup::Join(mut result) => match result.wait_for(Option::is_some).await {
                Ok(result) => result.as_ref().expect("load result is ready").clone(),
                Err(_) => Err(io::Error::other("cache loader was cancelled").into()),
            },
            Lookup::Load(pending) => {
                let result = self.load(&key, load).await;
                pending.finish(result.clone());
                result
            }
        }
    }

    pub async fn invalidate(&self, key: &K) -> io::Result<()> {
        let permit = self.begin(key, CacheOperation::Invalidate).await?;
        let permit = admit_mutation(permit).await?;
        self.state
            .lock()
            .expect("cache lock poisoned")
            .entries
            .remove(key);
        complete(permit, true).await
    }

    fn lookup(&self, key: &K, decision: Option<CacheDecision>) -> io::Result<Lookup<'_, K, V, E>> {
        let now = Instant::now();
        let mut state = self.state.lock().expect("cache lock poisoned");
        match decision {
            Some(CacheDecision::Hit) => {
                return state
                    .entries
                    .get(key)
                    .map(|(_, value)| Lookup::Hit(value.clone()))
                    .ok_or_else(|| io::Error::other("cache hit requires a local value"));
            }
            None => {
                if let Some((stored, value)) = state.entries.get(key)
                    && now.duration_since(*stored) < self.ttl
                {
                    return Ok(Lookup::Hit(value.clone()));
                }
            }
            Some(CacheDecision::Miss { .. }) => {}
            Some(CacheDecision::Apply) => {
                return Err(io::Error::other("invalid cache lookup decision"));
            }
        }

        let inflight = state.inflight.get(key);
        let joined = inflight.is_some();
        if let Some(CacheDecision::Miss { joined_inflight }) = decision
            && joined != joined_inflight
        {
            return Err(io::Error::other(
                "cache miss differs from the recorded in-flight load",
            ));
        }
        if let Some(result) = inflight {
            return Ok(Lookup::Join(result.clone()));
        }
        let (sender, receiver) = watch::channel(None);
        state.entries.remove(key);
        state.inflight.insert(key.clone(), receiver);
        Ok(Lookup::Load(Pending {
            cache: self,
            key: key.clone(),
            result: sender,
        }))
    }

    async fn load(&self, key: &K, load: impl Future<Output = Result<V, E>>) -> Result<V, E> {
        let value = load.await?;
        let permit = self.begin(key, CacheOperation::Write(self.ttl)).await?;
        let permit = admit_mutation(permit).await?;
        let now = Instant::now();
        {
            let mut state = self.state.lock().expect("cache lock poisoned");
            if permit.is_none() {
                state
                    .entries
                    .retain(|_, (stored, _)| now.duration_since(*stored) < self.ttl);
            }
            state.entries.insert(key.clone(), (now, value.clone()));
            state.inflight.remove(key);
        }
        complete(permit, true).await?;
        Ok(value)
    }
}

enum Lookup<'a, K: Eq + Hash, V, E> {
    Hit(V),
    Join(watch::Receiver<LoadResult<V, E>>),
    Load(Pending<'a, K, V, E>),
}

/// Drop removes an unfinished load so another request can retry it.
struct Pending<'a, K: Eq + Hash, V, E> {
    cache: &'a LocalCache<K, V, E>,
    key: K,
    result: watch::Sender<LoadResult<V, E>>,
}

impl<K: Eq + Hash, V, E> Pending<'_, K, V, E> {
    fn finish(self, result: Result<V, E>) {
        self.result.send_replace(Some(result));
    }
}

impl<K: Eq + Hash, V, E> Drop for Pending<'_, K, V, E> {
    fn drop(&mut self) {
        let mut state = self.cache.state.lock().expect("cache lock poisoned");
        if state
            .inflight
            .get(&self.key)
            .is_some_and(|active| active.same_channel(&self.result.subscribe()))
        {
            state.inflight.remove(&self.key);
        }
    }
}

async fn complete(permit: Option<Box<dyn CachePermit>>, applied: bool) -> io::Result<()> {
    match permit {
        Some(permit) => permit.complete(applied).await,
        None => Ok(()),
    }
}

async fn admit_mutation(
    permit: Option<Box<dyn CachePermit>>,
) -> io::Result<Option<Box<dyn CachePermit>>> {
    if permit
        .as_ref()
        .is_some_and(|permit| !matches!(permit.decision(), CacheDecision::Apply))
    {
        complete(permit, false).await?;
        return Err(io::Error::other("invalid cache mutation decision"));
    }
    Ok(permit)
}

#[cfg(test)]
mod tests;
