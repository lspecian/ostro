//! Payloads far above the old 4 MiB defaults, on a default-configured server (rc.3: the
//! default `[api] max_request_bytes`, `[limits] max_payload_bytes` and `[egress]
//! max_response_bytes` are 16 MiB).
//!
//! - a ~15 MB run input is accepted over REST, travels to the guest as a blob, and the guest
//!   POSTs it to a provider that answers with a ~15 MB body; the run completes with both
//!   lengths;
//! - a body over `max_request_bytes` is still refused with 413;
//! - a 1 MB incompressible run input is stored once (rc.3 input dedup): the blob store grows
//!   by about the input size, not twice it (the RunStarted event at seq 0 is the input's
//!   only copy).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

mod common;

use std::time::Duration;

use common::{BridgeTestOpts, put_egress, start_server_with_bridge, tmpfs_dir};
use ostro_partition::store::values::RunStatus;
use ostro_testkit::mock_provider::MockProvider;
use reqwest::StatusCode;
use serde_json::{Value, json};

const BIG: usize = 15_000_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifteen_mb_input_and_http_response_complete_on_defaults() {
    let mock = MockProvider::start().await;
    let s = start_server_with_bridge(tmpfs_dir(), BridgeTestOpts::default()).await;
    let module = s.deploy_named("p11-limits", "p11-limits", None).await;
    put_egress(&s, &module, &[&mock.base_url()]).await;

    let run = s
        .start_rest(
            "limits-big-http",
            json!({"input": {
                "url": format!("{}/big?bytes={BIG}", mock.base_url()),
                "pad": "a".repeat(BIG),
            }}),
        )
        .await;
    let r = s
        .wait_record(&run, Duration::from_secs(120), |r| r.status.is_terminal())
        .await;
    if r.status != RunStatus::Completed {
        let res = s.result_bytes(&run).await.unwrap_or_default();
        panic!(
            "run ended {:?}: {}",
            r.status,
            String::from_utf8_lossy(&res[..res.len().min(2000)])
        );
    }
    let out: Value =
        serde_json::from_slice(&s.result_bytes(&run).await.expect("result")).expect("json");
    assert_eq!(out, json!({"request": BIG, "response": BIG}));
    assert_eq!(mock.requests_to("/big"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_over_the_default_limit_is_refused() {
    let s = start_server_with_bridge(tmpfs_dir(), BridgeTestOpts::default()).await;
    s.deploy_named("p11-limits", "p11-limits", None).await;
    let over = 17 * 1024 * 1024;
    let (st, v) = s
        .post_start(
            "limits-big-http",
            &json!({"input": {"url": "http://127.0.0.1:9/x", "pad": "a".repeat(over)}}),
        )
        .await;
    assert_eq!(st, StatusCode::PAYLOAD_TOO_LARGE, "{v}");
}

/// Bytes of every file under `dir` (recursive; 0 when missing).
fn dir_bytes(dir: &std::path::Path) -> u64 {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return 0;
    };
    rd.flatten()
        .map(|e| match e.file_type() {
            Ok(t) if t.is_dir() => dir_bytes(&e.path()),
            _ => e.metadata().map(|m| m.len()).unwrap_or(0),
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_mb_incompressible_input_is_stored_once() {
    const INPUT: usize = 1_000_000;
    let s = start_server_with_bridge(tmpfs_dir(), BridgeTestOpts::default()).await;
    s.deploy_named("p11-limits", "p11-limits", None).await;
    let data = s.cfg.node.data_dir.clone();
    let blobs_before = dir_bytes(&data.join("blobs"));
    let total_before = dir_bytes(&data);
    // Pseudo-random base64 alphabet: about 6 bits per byte, so zstd keeps ~75%.
    let mut x: u32 = 0x2545_f491;
    let pad: String = (0..INPUT)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            char::from(
                b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/"
                    [(x % 64) as usize],
            )
        })
        .collect();
    let run = s
        .start_rest("limits-history", json!({"input": {"n": 1, "pad": pad}}))
        .await;
    let r = s
        .wait_record(&run, Duration::from_secs(120), |r| r.status.is_terminal())
        .await;
    assert_eq!(r.status, RunStatus::Completed);
    // The guest saw the identical input, and it reads back from RunStarted.
    let input = s
        .handle_of(&run)
        .run_input(&run)
        .await
        .expect("read")
        .expect("input");
    let v: Value = serde_json::from_slice(&input).expect("json");
    assert_eq!(v["pad"].as_str().map(str::len), Some(INPUT));
    let blobs = dir_bytes(&data.join("blobs")) - blobs_before;
    let total = dir_bytes(&data).saturating_sub(total_before);
    println!("input {INPUT} B: blob store +{blobs} B, data dir +{total} B");
    assert!(
        blobs < INPUT as u64 + INPUT as u64 / 10,
        "the input is stored once: blob store grew by {blobs} B for a {INPUT} B input"
    );
}
