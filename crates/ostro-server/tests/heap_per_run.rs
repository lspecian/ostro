//! Live heap per completed run (ignored; run explicitly). rc.3 regression bench for the
//! "heap grows with every run executed since boot" report.
//!
//! Every run is the `agent-bench` guest (5 LLM + 2 tool calls against a local mock, then a
//! signal wait) on a single in-process server with 24 partitions; each one is signalled and
//! waited to completion. A counting global allocator tracks live heap bytes. After the load,
//! once the partitions have been idle for `idle_release_after` (10 s), the memtables the
//! burst filled are released, so live heap must come back to the warm-up level plus the
//! bounded caches (WAL tail cache: about 2.3 MiB per partition when full).
//!
//! ```sh
//! HEAP_RUNS=3000 cargo test --release -p ostro-server --test heap_per_run -- --ignored --nocapture
//! ```
//!
//! Measured 2026-12-10 (3000 runs): live heap grew about 35 KiB per run during the load
//! (memtables) and fell from 126 MiB to 56 MiB once idle; before the idle release it stayed
//! at 126 MiB.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::routing::post;
use common::fx::{configure, deploy_fx};
use common::{BridgeTestOpts, TestServer, bridge_server_config, rss_bytes};
use serde_json::json;
use tokio::time::{Instant, sleep};

/// System allocator that counts live bytes.
struct Counting;

static LIVE: AtomicI64 = AtomicI64::new(0);

// SAFETY: forwards every call to `System` unchanged; only adds a relaxed counter.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size() as i64, Ordering::Relaxed);
        // SAFETY: same contract as the caller's.
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size() as i64, Ordering::Relaxed);
        // SAFETY: same contract as the caller's.
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size() as i64, Ordering::Relaxed);
        // SAFETY: same contract as the caller's.
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        LIVE.fetch_add(n as i64 - l.size() as i64, Ordering::Relaxed);
        // SAFETY: same contract as the caller's.
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

const MIB: i64 = 1 << 20;

fn mib(b: i64) -> f64 {
    b as f64 / MIB as f64
}

fn rss_mib() -> f64 {
    rss_bytes().unwrap_or(0) as f64 / MIB as f64
}

fn env_u64(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

/// `/llm` (~0.6 KiB JSON) and `/tool` (~24 KiB JSON) mock on 127.0.0.1.
async fn start_mock() -> String {
    let llm = json!({"id": "c", "model": "bench-model", "content": "lorem ipsum ".repeat(50),
        "usage": {"prompt_tokens": 2500}});
    let tool = json!({"results": (0..24)
        .map(|_| json!({"title": "lorem ipsum ".repeat(3), "snippet": "lorem ipsum ".repeat(78)}))
        .collect::<Vec<_>>()});
    let app = Router::new()
        .route(
            "/llm",
            post(move || {
                let b = llm.clone();
                async move { axum::Json(b) }
            }),
        )
        .route(
            "/tool",
            post(move || {
                let b = tool.clone();
                async move { axum::Json(b) }
            }),
        );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock");
    let addr = l.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(l, app).await;
    });
    format!("http://{addr}")
}

/// `n` agent runs (32 at a time), each signalled and waited to `completed`.
async fn runs(s: &Arc<TestServer>, mock: &str, n: u64, first: u64) {
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for _ in 0..32 {
        let (s, next, mock) = (Arc::clone(s), Arc::clone(&next), mock.to_owned());
        tasks.push(tokio::spawn(async move {
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= n {
                    break;
                }
                let run = s
                    .start_rest(
                        "agent-bench",
                        json!({"input": {"base_url": mock, "agent": first + i}}),
                    )
                    .await;
                // Signals arriving before the wait are buffered.
                let (st, b) = s
                    .post_json(
                        &format!("/v1/runs/{run}/signals/go"),
                        &json!({"payload": 1}),
                    )
                    .await;
                assert!(st.is_success(), "signal {run}: {st} {b}");
                let deadline = Instant::now() + Duration::from_secs(120);
                loop {
                    let (_, v) = s.get_json(&format!("/v1/runs/{run}")).await;
                    match v["status"].as_str().unwrap_or("") {
                        "completed" => break,
                        "failed" | "cancelled" | "terminated" | "timed_out" => {
                            panic!("run {run} did not complete: {v}")
                        }
                        _ => {}
                    }
                    assert!(Instant::now() < deadline, "run {run} stuck: {v}");
                    sleep(Duration::from_millis(50)).await;
                }
            }
        }));
    }
    for t in tasks {
        t.await.expect("runner");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "heap bench: run explicitly with --ignored --nocapture"]
async fn heap_returns_after_completed_runs() {
    let warm = env_u64("HEAP_WARM", 300);
    let n = env_u64("HEAP_RUNS", 3000);
    let dir = tempfile::tempdir().expect("tempdir");
    // Default bridge options allow the loopback mock.
    let mut cfg = bridge_server_config(dir.path(), &BridgeTestOpts::default());
    cfg.node.partitions = env_u64("HEAP_PARTITIONS", 24) as u16;
    let s = TestServer::start_cfg(cfg, Some(dir)).await;
    s.wait_ready(Duration::from_secs(60)).await;
    let mock = start_mock().await;
    let module = deploy_fx(&s, "agent-bench").await;
    configure(&s).egress(&module, &[&mock]).apply().await;
    let s = Arc::new(s);

    runs(&s, &mock, warm, 0).await;
    // Past the idle release of the warm-up too.
    sleep(Duration::from_secs(20)).await;
    let base = LIVE.load(Ordering::Relaxed);
    println!(
        "HEAP after {warm} warm-up runs: live {:.1} MiB rss {:.1} MiB",
        mib(base),
        rss_mib()
    );

    #[allow(clippy::disallowed_methods)]
    let t = std::time::Instant::now(); // clock-exempt: bench duration
    runs(&s, &mock, n, warm).await;
    let loaded = LIVE.load(Ordering::Relaxed);
    println!(
        "HEAP after {n} runs ({:.0} s): live {:.1} MiB ({:.1} KiB/run) rss {:.1} MiB",
        t.elapsed().as_secs_f64(),
        mib(loaded),
        (loaded - base) as f64 / 1024.0 / n as f64,
        rss_mib()
    );
    // Idle release after 10 s, then the flushes and the version GC.
    sleep(Duration::from_secs(25)).await;
    let idle = LIVE.load(Ordering::Relaxed);
    println!(
        "HEAP idle: live {:.1} MiB ({:.1} KiB/run) rss {:.1} MiB",
        mib(idle),
        (idle - base) as f64 / 1024.0 / n as f64,
        rss_mib()
    );
    // Bounded: the WAL tail caches (about 56 MiB when full at 24 partitions) plus slack; with
    // the memtables still resident, 3000 runs left about 100 MiB.
    assert!(
        idle - base < 64 * MIB,
        "live heap did not come back after {n} runs: {:.1} MiB above the warm-up level",
        mib(idle - base)
    );
}
