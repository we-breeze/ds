# Cache 使用和设计

每个实例绑定一个异步 loader，所有 key 共用一个 TTL。写入成功后开始计时，命中不会续期。服务应复用实例。

```rust
use brz_ds::{Cache, CacheRef, LoadError};
use std::{io, time::Duration};

async fn read_region() -> Result<CacheRef<String>, LoadError<io::Error>> {
    let cache = Cache::<String, String, io::Error>::build()
        .ttl(Duration::from_secs(3))
        .max_age(Duration::from_secs(4))
        .loader(|key| async move {
            std::env::var(key).map_err(io::Error::other)
        })
        .finish();

    // 首次访问触发后台任务，调用方可以继续使用默认值。
    let region = cache.get("REGION");
    println!("{}", region.as_deref().map(String::as_str).unwrap_or("east"));

    // 必须读取有效值时，等待同一份加载结果。
    cache.get_or_load("REGION").await
}
```

## 读取快照

`get` 返回 `Option<CacheRef<V>>`，`get_or_load` 返回 `Result<CacheRef<V>, LoadError<E>>`。通过 Deref 直接访问字段，V 不需要实现 Clone。两种读法都不会把缓存的读锁交给调用方。可以在持有快照时读写其他 key，或等待同一 key 的新值。

```rust
if let Some(user) = cache.get("user") {
    println!("{}", user.name);
}
```

快照固定在读取时的版本。刷新、失效、淘汰和销毁缓存均不会改变已返回的快照。最后一个快照释放之前，旧值会继续占用内存。max_age 约束新读取，不会撤销已经返回的快照。

## 过期和重试

从最近一次成功写入起计算数据年龄。默认 `max_age = ttl + min(ttl / 10, 100ms)`，例如 TTL 为 3 秒时上限为 3.1 秒。上例显式设置为 4 秒，因此从满 3 秒到不足 4 秒可以使用旧值。设置为 TTL 可禁用旧值，设置为 `Duration::MAX` 可取消上限。小于 TTL 的配置会在 finish 时触发 panic。

| 读取 | 年龄 < ttl | ttl ≤ 年龄 < max_age | 年龄 ≥ max_age 或无值 |
| --- | --- | --- | --- |
| `get(key)` | 返回 Some | 返回旧值，触发后台刷新 | 返回 None，触发后台加载 |
| `get_or_load(key).await` | 返回 Ok | 等待刷新 | 等待加载 |

- 同一代的同一个 key 同时只运行一个 loader。两个入口共享加载结果。loader 接收拥有所有权的 key，返回满足 Send + 'static 的 Future。值在缓存内部共享，通常可以直接使用业务类型。
- `get` 优先使用当前 Tokio 运行时，普通线程可以使用构建时捕获的运行时。两者都没有时只返回本地值。运行时需要持续运行才能执行后台任务。没有定时器，刷新由读取触发。
- 加载失败后，同一 key 从失败时刻起暂停重试。默认 `retry_interval = ttl / 10`，没有 100ms 上限。TTL 为 3 秒时，默认重试间隔为 300ms。可通过 `.retry_interval(Duration::from_millis(200))` 覆盖，设为零可禁用。冷却结束后由下一次访问触发重试。
- 冷却期内，`get_or_load` 立即返回上次错误，`get` 仅返回未达到 max_age 的旧值或 None。失败不会更新写入时间。达到 max_age 后，即使刷新仍在进行，get 也只返回 None。建议在 loader 中记录错误。有新鲜度要求时使用 get_or_load。等待者共享 loader 错误，加载者被取消时收到 LoadError::Cancelled。避免 loader 递归等待同一个 key。
- 失败记录有独立的全局配额，上限与值容量相同。超过上限时淘汰最早的失败记录，对应 key 可以提前重试。取消加载不触发冷却。
- insert 和 invalidate 清除对应的失败记录，并使旧加载失去写回资格。之前的等待者仍会收到旧任务结果。不同 key 的加载不设并发上限。TTL 为零时仅合并同时进行的加载，不保存值，此时 get 始终返回 None。
- 默认 TTL 60 秒，max_age 60.1 秒，容量 1024 条。所有 key 共享容量，过期值占用配额，直到被替换、淘汰或失效。
- 已移除原 LocalCache 和 Replay 控制器 API。依赖旧接口的调用方需在升级前迁移。

## 存储结构

单个 ShardedLock 保护一个按 key 查询的 HashMap。每个条目同时保存可选值和 Idle、Loading、Failed 三种加载状态之一。读取时用 ArcSwap 获取值快照，返回前释放读锁。后台任务和调用方共享 key，仅在 loader 需要拥有 key 时克隆。

值和失败记录分别用按序号排序的 BTreeMap 维护 FIFO。队列记录共享 key，不复制业务数据。覆盖和失效时删除对应的序号，写入成本为 O(log capacity)，命中不更新队列。淘汰值会保留仍在执行的加载或失败冷却，淘汰失败记录也会保留仍可用的旧值。

## 本机微基准

运行 `cargo run --release --example local_cache_baseline`。u64 键值，TTL 一小时。预热后用 get_or_load 重复测量同一缺失键的立即成功加载，每次在计时外失效，共 501 次。命中测试每线程调用 get 并解引用 20 万次。以下为本机五轮中位数，吞吐为所有线程合计。

| 条目 | 未命中含写回 p50 (µs) | 单线程命中 (百万次/s) | 8 线程命中 (百万次/s) |
| ---: | ---: | ---: | ---: |
| 1 | 1.09 | 12.75 | 101.52 |
| 16 | 1.10 | 12.76 | 100.77 |
| 1,000 | 1.11 | 12.52 | 99.72 |
| 10,000 | 1.14 | 10.02 | 80.08 |
| 30,000 | 1.13 | 9.21 | 76.06 |

对照实验使用重构前的分片版本，值类型为 Arc<u64>，每次命中克隆并解引用 Arc。单热 key、8 线程下，旧版命中吞吐为每秒 1,210 万次，未命中含写回 p50 为 0.85 µs。快照提高了并发共享读取吞吐，增加了加载写回成本。该对照只反映合成负载，不代表直接复制小整数时也有同样的收益。
