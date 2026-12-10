//! Payloads far above the old 4 MiB defaults, on a default-configured server (rc.3: the
//! default `[api] max_request_bytes`, `[limits] max_payload_bytes` and `[egress]
//! max_response_bytes` are 16 MiB).
//!
//! - a ~15 MB run input is accepted over REST, travels to the guest as a blob, and the guest
//!   POSTs it to a provider that answers with a ~15 MB body; the run completes with both
//!   lengths;
//! - a body over `max_request_bytes` is still refused with 413.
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
