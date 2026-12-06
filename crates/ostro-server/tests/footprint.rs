//! Storage / memory footprint bench (ignored; run explicitly): bytes per parked AI agent.
//!
//! Models durable-bench's parked-agent case: every agent (guest `agent-bench`) makes 5 LLM
//! calls (about 10 KiB request, 0.7 KiB response) and 2 tool calls (about 24 KiB response)
//! against a local mock, then parks on a signal wait. The bench starts `FOOTPRINT_AGENTS`
//! agents (default 1000) on a single in-process server with `FOOTPRINT_PARTITIONS`
//! partitions (default 16), waits until every agent is parked, and reports disk usage
//! (allocated blocks, like `du`) per data-dir component and the process RSS:
//!
//! - `idle`: after start-up, before any run;
//! - `parked`: every agent parked (WAL and state both hold the data);
//! - `trimmed`: after a forced snapshot and retention pass on every partition.
//!
//! Components: `wal` (partition WALs), `state` (fjall tables), `fjall-journal` (fjall's own
//! journals inside `state/`), `snapshots`, and `other` (meta, blobs, audit, ...).
//!
//! ```sh
//! FOOTPRINT_AGENTS=1000 cargo test --release -p ostro-server --test footprint -- --ignored --nocapture
//! ```
//!
//! `FOOTPRINT_DIR` puts the data dir under that directory (default: the system temp dir, not
//! `/dev/shm`, so the numbers are real disk blocks).

mod common;

use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::routing::post;
use common::fx::{configure, deploy_fx};
use common::{BridgeTestOpts, TestServer, bridge_server_config, rss_bytes};
use ostro_types::PartitionId;
use ostro_types::journal::EventKind;
use serde_json::json;
use tokio::time::{Instant, sleep};

const WORDS: &[&str] = &[
    "the",
    "model",
    "returned",
    "an",
    "answer",
    "with",
    "several",
    "points",
    "first",
    "second",
    "result",
    "found",
    "page",
    "title",
    "snippet",
    "source",
    "relevance",
    "score",
    "document",
    "customer",
    "order",
    "status",
    "shipped",
    "pending",
    "refund",
    "approved",
    "policy",
    "days",
    "price",
    "currency",
    "total",
    "item",
    "quantity",
    "warehouse",
    "region",
    "north",
    "south",
    "and",
    "of",
    "to",
    "in",
    "for",
    "is",
    "on",
    "that",
    "by",
    "this",
    "from",
    "at",
    "as",
];

/// Pseudo natural-language text of `n` bytes (distinct per `seed`).
fn text(seed: u64, n: usize) -> String {
    let mut s = seed.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1;
    let mut out = String::with_capacity(n + 16);
    while out.len() < n {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        out.push_str(WORDS[(s % WORDS.len() as u64) as usize]);
        out.push(if s.is_multiple_of(13) { '.' } else { ' ' });
    }
    out.truncate(n);
    out
}

/// LLM (`/llm`, ~0.7 KiB JSON) and tool (`/tool`, ~24 KiB JSON) mock on 127.0.0.1.
async fn start_mock() -> String {
    let seq = Arc::new(AtomicU64::new(1));
    let s1 = Arc::clone(&seq);
    let s2 = Arc::clone(&seq);
    let app = Router::new()
        .route(
            "/llm",
            post(move || {
                let n = s1.fetch_add(1, Ordering::Relaxed);
                async move {
                    axum::Json(json!({
                        "id": format!("cmpl-{n}"),
                        "model": "bench-model",
                        "content": text(n, 600),
                        "usage": {"prompt_tokens": 2500, "completion_tokens": 150},
                    }))
                }
            }),
        )
        .route(
            "/tool",
            post(move || {
                let n = s2.fetch_add(1, Ordering::Relaxed);
                async move {
                    let results: Vec<_> = (0..24)
                        .map(|i| json!({"title": text(n * 100 + i, 40), "snippet": text(n * 1000 + i, 940)}))
                        .collect();
                    axum::Json(json!({ "results": results }))
                }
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

/// Allocated bytes (`st_blocks * 512`) per component under `data`.
fn usage(data: &Path) -> BTreeMap<&'static str, u64> {
    fn walk(p: &Path, data: &Path, out: &mut BTreeMap<&'static str, u64>) {
        let Ok(rd) = std::fs::read_dir(p) else { return };
        for e in rd.flatten() {
            let path = e.path();
            let Ok(md) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if md.is_dir() {
                walk(&path, data, out);
                continue;
            }
            let rel = path.strip_prefix(data).unwrap_or(&path);
            let first = rel
                .components()
                .next()
                .map(|c| c.as_os_str().to_string_lossy().to_string())
                .unwrap_or_default();
            // fjall journals are `<db>/<n>.jnl`.
            let journal = rel.extension().is_some_and(|e| e == "jnl");
            let key = match first.as_str() {
                "wal" => "wal",
                "state" if journal => "fjall-journal",
                "state" => "state",
                "snapshots" => "snapshots",
                _ => "other",
            };
            *out.entry(key).or_default() += md.blocks() * 512;
            *out.entry("apparent").or_default() += md.len();
        }
    }
    let mut out = BTreeMap::new();
    for k in [
        "wal",
        "state",
        "fjall-journal",
        "snapshots",
        "other",
        "apparent",
    ] {
        out.insert(k, 0);
    }
    walk(data, data, &mut out);
    out
}

fn report(
    label: &str,
    u: &BTreeMap<&'static str, u64>,
    base: Option<&BTreeMap<&'static str, u64>>,
    agents: u64,
) {
    let rss = rss_bytes().unwrap_or(0);
    let total: u64 = u
        .iter()
        .filter(|(k, _)| **k != "apparent")
        .map(|(_, v)| *v)
        .sum();
    let mut line = format!(
        "FOOTPRINT {label:>8}: total {:>9.1} MiB (apparent {:>9.1} MiB) rss {:>7.1} MiB |",
        total as f64 / 1048576.0,
        u["apparent"] as f64 / 1048576.0,
        rss as f64 / 1048576.0
    );
    for (k, v) in u {
        if *k == "apparent" {
            continue;
        }
        line.push_str(&format!(" {k} {:.1} MiB", *v as f64 / 1048576.0));
    }
    println!("{line}");
    if let Some(b) = base {
        let mut per = format!("FOOTPRINT {label:>8}: per agent (minus idle):");
        let mut sum = 0i64;
        for (k, v) in u {
            if *k == "apparent" {
                continue;
            }
            let d = *v as i64 - b[k] as i64;
            sum += d;
            per.push_str(&format!(
                " {k} {:.1} KiB",
                d as f64 / 1024.0 / agents as f64
            ));
        }
        per.push_str(&format!(
            " | TOTAL {:.1} KiB/agent",
            sum as f64 / 1024.0 / agents as f64
        ));
        println!("{per}");
    }
}

fn env_u64(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "footprint bench: run explicitly with --ignored --nocapture"]
async fn parked_agent_footprint() {
    let agents = env_u64("FOOTPRINT_AGENTS", 1000);
    let partitions = env_u64("FOOTPRINT_PARTITIONS", 16) as u16;
    let mut b = tempfile::Builder::new();
    b.prefix("ostro-footprint-");
    let dir = match std::env::var_os("FOOTPRINT_DIR") {
        Some(d) => {
            std::fs::create_dir_all(&d).expect("FOOTPRINT_DIR");
            b.tempdir_in(d)
        }
        None => b.tempdir(),
    }
    .expect("tempdir");
    let data = dir.path().to_path_buf();
    let mut cfg = bridge_server_config(&data, &BridgeTestOpts::default());
    cfg.node.partitions = partitions;
    // `FOOTPRINT_WAL_SEGMENT` (bytes): small segments let the `trimmed` stage show the
    // steady state (retention deletes only whole sealed segments, never the last one).
    if let Some(b) = std::env::var("FOOTPRINT_WAL_SEGMENT")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        cfg.storage.wal_segment_bytes = b;
    }
    let s = TestServer::start_cfg(cfg, Some(dir)).await;
    s.wait_ready(Duration::from_secs(60)).await;
    let mock = start_mock().await;
    let module = deploy_fx(&s, "agent-bench").await;
    configure(&s).egress(&module, &[&mock]).apply().await;
    sleep(Duration::from_secs(2)).await;
    let idle = usage(&data);
    report("idle", &idle, None, agents);

    let started = Instant::now();
    let runs = Arc::new(tokio::sync::Mutex::new(Vec::with_capacity(agents as usize)));
    let next = Arc::new(AtomicU64::new(0));
    let s = Arc::new(s);
    let mut tasks = Vec::new();
    for _ in 0..32 {
        let (s, runs, next, mock) = (
            Arc::clone(&s),
            Arc::clone(&runs),
            Arc::clone(&next),
            mock.clone(),
        );
        tasks.push(tokio::spawn(async move {
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= agents {
                    break;
                }
                let run = s
                    .start_rest(
                        "agent-bench",
                        json!({"input": {"base_url": mock, "agent": i}}),
                    )
                    .await;
                runs.lock().await.push(run);
            }
        }));
    }
    for t in tasks {
        t.await.expect("starter");
    }
    let mut pending: Vec<_> = runs.lock().await.clone();
    let deadline = Instant::now() + Duration::from_secs(1800);
    while !pending.is_empty() {
        let mut still = Vec::new();
        for r in pending {
            let j = s.journal(&r).await;
            if !j
                .iter()
                .any(|e| e.body.kind() == EventKind::SignalWaitStarted)
            {
                still.push(r);
            }
        }
        pending = still;
        assert!(
            Instant::now() < deadline,
            "{} agents not parked",
            pending.len()
        );
        if !pending.is_empty() {
            sleep(Duration::from_millis(500)).await;
        }
    }
    println!(
        "FOOTPRINT parked {agents} agents in {:.1}s ({partitions} partitions)",
        started.elapsed().as_secs_f64()
    );
    // Every effect journaled: 5 LLM + 2 tool calls per agent.
    let sample = s.journal(&runs.lock().await[0]).await;
    assert_eq!(
        sample
            .iter()
            .filter(|e| e.body.kind() == EventKind::EffectCompleted)
            .count(),
        7
    );
    let elided = sample
        .iter()
        .filter(|e| {
            matches!(&e.body, ostro_types::journal::EventBody::EffectScheduled(s) if s.elided_body.is_some())
        })
        .count();
    println!(
        "FOOTPRINT codec v2 permitted: {}; elided request bodies in a sample journal: {elided}",
        ostro_types::journal::codec_v2_permitted()
    );
    sleep(Duration::from_secs(5)).await;
    let parked = usage(&data);
    report("parked", &parked, Some(&idle), agents);

    let node = s.h().node();
    for p in 0..partitions {
        node.snapshot_now(PartitionId(p)).await.expect("snapshot");
        node.retention_pass(PartitionId(p))
            .await
            .expect("retention");
    }
    sleep(Duration::from_secs(5)).await;
    let trimmed = usage(&data);
    report("trimmed", &trimmed, Some(&idle), agents);
}
