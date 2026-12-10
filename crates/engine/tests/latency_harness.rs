//! Manual latency harness: applies a real profile (env LATENCY_CONFIG) and runs
//! delay tests against named nodes (env LATENCY_NODES, comma separated),
//! LATENCY_ROUNDS times, sleeping LATENCY_SLEEP_SECS between rounds.
//! Run with --ignored --nocapture in CI; prints LATENCY lines.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use concord_common::{CoreEvent, CoreOptions, EventSink};
use concord_engine::{DelayTarget, Engine, EngineConfig, SetupRequest};
use concord_platform::NativePlatform;

struct Events;
impl EventSink for Events {
    fn enabled(&self) -> bool {
        false
    }
    fn publish(&self, _event: CoreEvent) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual latency harness"]
async fn latency_harness() {
    let config_path = std::env::var("LATENCY_CONFIG").expect("LATENCY_CONFIG");
    let config = std::fs::read_to_string(&config_path).expect("read config");
    let nodes: Vec<String> = std::env::var("LATENCY_NODES")
        .unwrap_or_else(|_| "家宽JP".into())
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();
    let rounds: usize = std::env::var("LATENCY_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3);
    let sleep_secs: u64 = std::env::var("LATENCY_SLEEP_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let url = std::env::var("LATENCY_URL")
        .unwrap_or_else(|_| "https://www.gstatic.com/generate_204".into());

    let home = tempfile::tempdir().unwrap();
    let engine = Engine::new(EngineConfig {
        sink: Arc::new(Events),
        android: false,
        platform: Arc::new(NativePlatform::new()),
    });
    engine
        .init_async(home.path().to_str().unwrap(), 0)
        .await
        .unwrap();
    std::fs::write(home.path().join("config.yaml"), &config).unwrap();
    engine
        .setup(SetupRequest {
            source: concord_engine::ProfileSource::Working,
            selected: BTreeMap::new(),
            options: CoreOptions::default(),
        })
        .await
        .unwrap();

    for round in 0..rounds {
        if round > 0 && sleep_secs > 0 {
            println!("LATENCY sleep {sleep_secs}s before round {round}");
            tokio::time::sleep(Duration::from_secs(sleep_secs)).await;
        }
        for node in &nodes {
            let started = Instant::now();
            let result = engine
                .prepare_delay(&url, Default::default(), 15000)
                .run(&DelayTarget::Named, node)
                .await;
            println!(
                "LATENCY round={round} node={node} value={} wall_ms={}",
                result.value,
                started.elapsed().as_millis()
            );
        }
    }
    engine.shutdown().await;
}
