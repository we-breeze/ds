//! Run with cargo run --release --example local_cache_baseline.
use brz_ds::Cache;
use std::hint::black_box;
use std::sync::Barrier;
use std::time::{Duration, Instant};
use tokio::runtime::Builder;

fn main() {
    let runtime = Builder::new_current_thread().build().unwrap();
    for size in [1u64, 16, 1_000, 10_000, 30_000] {
        let cache = Cache::<u64, u64>::build()
            .capacity(size as usize * 4 + 1024)
            .ttl(Duration::from_secs(3600))
            .loader(|key| async move { Ok(key) })
            .finish();
        runtime.block_on(async {
            for key in 0..size {
                cache.get_or_load(&key).await.unwrap();
            }
            let mut samples = Vec::with_capacity(501);
            for _ in 0..501 {
                let start = Instant::now();
                black_box(cache.get_or_load(&size).await.unwrap());
                samples.push(start.elapsed().as_nanos());
                cache.invalidate(&size);
            }
            samples.sort_unstable();
            println!(
                "entries={size} miss+fill ns p50={} p99={}",
                samples[250], samples[495]
            );
        });
        for workers in [1, 4, 8] {
            let start = Barrier::new(workers);
            let cache = &cache;
            let start = &start;
            let count = 200_000u64;
            std::thread::scope(|scope| {
                let threads: Vec<_> = (0..workers)
                    .map(|id| {
                        scope.spawn(move || {
                            start.wait();
                            let now = Instant::now();
                            for i in 0..count {
                                let key = (i + id as u64 * 7919) % size;
                                black_box(*cache.get(&key).expect("unexpected miss"));
                            }
                            now.elapsed()
                        })
                    })
                    .collect();
                let elapsed = threads
                    .into_iter()
                    .map(|t| t.join().unwrap())
                    .max()
                    .unwrap();
                println!(
                    "entries={size} workers={workers} hits Mops/s {:.2}",
                    count as f64 * workers as f64 / elapsed.as_secs_f64() / 1e6
                );
            });
        }
    }
}
