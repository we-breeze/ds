use super::*;

struct Controller(Mutex<Vec<CacheDecision>>, Arc<Mutex<Vec<bool>>>);
struct Permit(CacheDecision, Arc<Mutex<Vec<bool>>>);

impl CacheController<&'static str> for Controller {
    fn begin<'a>(
        &'a self,
        _key: &'a &'static str,
        _operation: CacheOperation,
    ) -> CacheFuture<'a, Box<dyn CachePermit>> {
        let permit = Permit(self.0.lock().unwrap().pop().unwrap(), self.1.clone());
        Box::pin(async { Ok(Box::new(permit) as Box<dyn CachePermit>) })
    }
}

impl CachePermit for Permit {
    fn decision(&self) -> CacheDecision {
        self.0
    }

    fn complete(self: Box<Self>, applied: bool) -> CacheFuture<'static, ()> {
        self.1.lock().unwrap().push(applied);
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn recorded_hit_returns_local_value_past_ttl() {
    let receipts = Arc::new(Mutex::new(Vec::new()));
    let controller = Controller(
        Mutex::new(vec![
            CacheDecision::Hit,
            CacheDecision::Apply,
            CacheDecision::Miss {
                joined_inflight: false,
            },
        ]),
        receipts.clone(),
    );
    let cache = LocalCache::<_, u32>::with_controller(Duration::ZERO, Box::new(controller));
    assert_eq!(
        cache
            .get_or_try_load("page", async { Ok(41) })
            .await
            .unwrap(),
        41
    );
    assert_eq!(
        cache
            .get_or_try_load("page", async { panic!("unexpected load") })
            .await
            .unwrap(),
        41
    );
    assert_eq!(*receipts.lock().unwrap(), [true, true, true]);
}

#[tokio::test]
async fn recorded_hit_without_a_value_reports_divergence() {
    let receipts = Arc::new(Mutex::new(Vec::new()));
    let controller = Controller(Mutex::new(vec![CacheDecision::Hit]), receipts.clone());
    let cache = LocalCache::<_, u32>::with_controller(Duration::ZERO, Box::new(controller));
    let error = cache
        .get_or_try_load("page", async { panic!("unexpected load") })
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "cache hit requires a local value");
    assert_eq!(*receipts.lock().unwrap(), [false]);
}

#[tokio::test]
async fn without_a_controller_zero_ttl_requires_a_fresh_load() {
    let cache = LocalCache::<_, u32>::new(Duration::ZERO);
    assert_eq!(
        cache
            .get_or_try_load("page", async { Ok(1) })
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        cache
            .get_or_try_load("page", async { Ok(2) })
            .await
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn recorded_follower_returns_leaders_local_value() {
    let receipts = Arc::new(Mutex::new(Vec::new()));
    let controller = Controller(
        Mutex::new(vec![
            CacheDecision::Apply,
            CacheDecision::Miss {
                joined_inflight: true,
            },
            CacheDecision::Miss {
                joined_inflight: false,
            },
        ]),
        receipts.clone(),
    );
    let cache = LocalCache::<_, u32>::with_controller(Duration::ZERO, Box::new(controller));
    let (wait_for_follower, follower_ready) =
        (tokio::sync::Notify::new(), tokio::sync::Notify::new());
    let loader = async {
        wait_for_follower.notify_one();
        follower_ready.notified().await;
        Ok(17)
    };
    let leader = cache.get_or_try_load("page", loader);
    let follower = async {
        wait_for_follower.notified().await;
        let result = cache.get_or_try_load("page", async { panic!("follower started a load") });
        tokio::pin!(result);
        assert!(
            std::future::poll_fn(|context| std::task::Poll::Ready(
                result.as_mut().poll(context).is_pending()
            ))
            .await
        );
        follower_ready.notify_one();
        result.await
    };
    let (leader, follower) = tokio::join!(leader, follower);
    assert_eq!(leader.unwrap(), 17);
    assert_eq!(follower.unwrap(), 17);
    assert_eq!(*receipts.lock().unwrap(), [true, true, true]);
}
