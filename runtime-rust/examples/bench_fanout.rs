//! Fan-out throughput benchmark.
//!
//! Measures how many event deliveries per second the registry sustains as the
//! number of concurrent publishers grows. Because publish fan-out runs on the
//! publisher's own task over a lock-free-read directory (not through a single
//! registry actor), throughput scales with available cores as publishers are
//! added. On a single-core host the tasks interleave and throughput stays flat
//! — the scaling only shows on multi-core machines.
//!
//! Run: `cargo run --release --example bench_fanout -- [subscribers] [seconds]`

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axon::event::AxonEvent;
use axon::metrics::Metrics;
use axon::registry::registry_cluster;
use axon::{Principal, Scope};

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let subscribers: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(200);
    let secs: u64 = args.next().and_then(|s| s.parse().ok()).unwrap_or(1);

    println!(
        "cores={}  subscribers={}  window={}s\n",
        std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        subscribers,
        secs
    );
    println!("{:>11}  {:>16}  {:>16}", "publishers", "publishes/s", "deliveries/s");

    for &publishers in &[1usize, 2, 4, 8] {
        let (router, drivers) = registry_cluster(8, 4096, Arc::new(Metrics::default()));
        for d in drivers {
            tokio::spawn(d.run(0));
        }
        let tenant = Principal::new("bench", "acme", [Scope::Publish]);

        // Subscribers: register and continuously drain so channels never clog.
        for _ in 0..subscribers {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<AxonEvent>(1024);
            router.register(tx, tenant.clone()).await;
            tokio::spawn(async move { while rx.recv().await.is_some() {} });
        }

        // A dedicated publisher identity per task (also a subscriber).
        let mut pubs = Vec::new();
        for _ in 0..publishers {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<AxonEvent>(1024);
            let id = router.register(tx, tenant.clone()).await;
            tokio::spawn(async move { while rx.recv().await.is_some() {} });
            pubs.push(id);
        }

        let counter = Arc::new(AtomicU64::new(0));
        let deadline = Instant::now() + Duration::from_secs(secs);
        let mut tasks = Vec::new();
        for id in pubs {
            let r = router.clone();
            let p = tenant.clone();
            let c = counter.clone();
            tasks.push(tokio::spawn(async move {
                let mut n = 0u64;
                while Instant::now() < deadline {
                    for _ in 0..64 {
                        r.publish(
                            AxonEvent::new("bench.msg", &id, serde_json::json!({})),
                            Some(id.clone()),
                            Some(p.clone()),
                        )
                        .await;
                        n += 1;
                    }
                }
                c.fetch_add(n, Ordering::Relaxed);
            }));
        }
        let start = Instant::now();
        for t in tasks {
            t.await.unwrap();
        }
        let elapsed = start.elapsed().as_secs_f64();

        let total_pub = counter.load(Ordering::Relaxed) as f64;
        let pubs_per_s = total_pub / elapsed;
        // Each publish fans out to (subscribers + publishers - 1) recipients.
        let recips = (subscribers + publishers - 1) as f64;
        println!(
            "{:>11}  {:>16.0}  {:>16.0}",
            publishers,
            pubs_per_s,
            pubs_per_s * recips
        );
    }
}
