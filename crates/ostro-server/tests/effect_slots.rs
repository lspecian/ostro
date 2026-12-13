//! Executor slots are not held while an activation waits on an in-flight effect
//! (`ostro_engine::exec_slot`, `ostro_server::exec_slot`; the durable-bench agent workload
//! finding: 64 slots × a 4 s LLM call capped a node at 16 calls/s).
//!
//! - **throughput**: with `[executor] slots = 4`, 16 runs each blocked in one 1.5 s HTTP
//!   effect finish in about one effect latency, not `16 / 4 × 1.5 s = 6 s`.
//! - **one send across a yield and a re-activation**: with `slots = 1`, a run parked on a
//!   slow effect yields its slot (another run completes on it meanwhile); pausing it mid-
//!   effect revokes its lease (the parked activation is evicted), resuming re-activates it,
//!   the replay re-issues the effect (the re-drive attaches to the live bridge task) and the
//!   run completes; the target saw exactly one request.
//! - **`max_parked = 0`** keeps the old behaviour (the park keeps its slot).
//! - **no replay per `hot_wait`**: a slot-less park on a 10 s effect with `hot_wait = 1 s`
//!   (and `activation_timeout = 5 s`, which counts slot time only) completes in one
//!   activation: no `hot_wait_elapsed` eviction, no re-activation. A park that keeps its
//!   slot (`max_parked = 0`) is still cut at `hot_wait`.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

mod common;

use std::time::{Duration, Instant};

use common::fx::{configure, deploy_fx, wait_terminal};
use common::{BridgeTestOpts, TestServer, start_server_with_bridge, tmpfs_dir};
use ostro_testkit::mock_provider::MockProvider;
use ostro_types::RunId;
use serde_json::{Value, json};

const RUN_LIMIT: Duration = Duration::from_secs(60);

/// The metrics recorder is process-global: the tests run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn setup(mock: &MockProvider, executor_toml: &str) -> TestServer {
    setup_with(mock, executor_toml, "").await
}

async fn setup_with(mock: &MockProvider, executor_toml: &str, engine_toml: &str) -> TestServer {
    let opts = BridgeTestOpts {
        extra_toml: format!("[executor]\n{executor_toml}\n[engine]\n{engine_toml}\n"),
        ..BridgeTestOpts::default()
    };
    let s = start_server_with_bridge(tmpfs_dir(), opts).await;
    let module = deploy_fx(&s, "fx-http").await;
    configure(&s)
        .egress(&module, &[&mock.base_url()])
        .apply()
        .await;
    s
}

async fn start_get(s: &TestServer, url: String) -> RunId {
    s.start_rest(
        "fx-http",
        json!({ "input": { "requests": [ { "method": "GET", "url": url } ], "parallel": false } }),
    )
    .await
}

async fn completed(s: &TestServer, run: &RunId) -> Value {
    let info = wait_terminal(s, run, RUN_LIMIT).await;
    let st = serde_json::to_value(info.status).expect("status");
    assert_eq!(st, "completed", "run {run}: {info:?}");
    let b = s.result_bytes(run).await.expect("stored result");
    let out: Value = serde_json::from_slice(&b).expect("result json");
    assert_eq!(out["results"][0]["status"], 200, "{out}");
    out
}

/// Sum of the samples of `name` whose label set contains `label` (`""` = all).
async fn metric(s: &TestServer, name: &str, label: &str) -> f64 {
    let text = s
        .http
        .get(s.url("/metrics"))
        .send()
        .await
        .expect("GET /metrics")
        .text()
        .await
        .expect("metrics text");
    text.lines()
        .filter(|l| !l.starts_with('#'))
        .filter(|l| {
            l.strip_prefix(name)
                .is_some_and(|rest| rest.starts_with(' ') || rest.starts_with('{'))
        })
        .filter(|l| label.is_empty() || l.contains(label))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .sum()
}

/// Start `n` runs each blocked in one `GET /slow?ms=<ms>` and return the wall time until
/// all of them completed.
async fn burst(s: &TestServer, mock: &MockProvider, n: usize, ms: u64) -> Duration {
    let t0 = Instant::now();
    let mut runs = Vec::new();
    for _ in 0..n {
        runs.push(start_get(s, format!("{}/slow?ms={ms}", mock.base_url())).await);
    }
    for r in &runs {
        completed(s, r).await;
    }
    let took = t0.elapsed();
    assert_eq!(mock.requests_to("/slow"), n, "one request per run");
    took
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn effect_bound_runs_do_not_hold_slots() {
    let _g = SERIAL.lock().await;
    let mock = MockProvider::start().await;
    let s = setup(&mock, "slots = 4").await;
    // Warm up (module compile, first activation) outside the measurement.
    let w = start_get(&s, format!("{}/echo", mock.base_url())).await;
    completed(&s, &w).await;

    const N: usize = 16;
    const MS: u64 = 1_500;
    let took = burst(&s, &mock, N, MS).await;
    eprintln!("effect_slots: {N} runs x {MS} ms effect on 4 slots took {took:?}");
    // Holding a slot per in-flight effect would take >= N / 4 x 1.5 s = 6 s.
    assert!(
        took < Duration::from_millis(MS * 5 / 2),
        "{N} effect-bound runs on 4 slots took {took:?} (expected about one effect latency)"
    );
    assert!(metric(&s, "ostro_executor_slot_yields_total", "reason=\"park\"").await >= 1.0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_parked_zero_keeps_the_slot() {
    let _g = SERIAL.lock().await;
    let mock = MockProvider::start().await;
    let s = setup(&mock, "slots = 2\nmax_parked = 0").await;
    let w = start_get(&s, format!("{}/echo", mock.base_url())).await;
    completed(&s, &w).await;

    let took = burst(&s, &mock, 4, 1_000).await;
    eprintln!("effect_slots: 4 runs x 1000 ms effect on 2 slots, max_parked = 0, took {took:?}");
    // Two waves of two: the pre-fix arithmetic.
    assert!(took >= Duration::from_millis(1_900), "took {took:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn yield_and_reactivation_send_the_effect_once() {
    let _g = SERIAL.lock().await;
    let mock = MockProvider::start().await;
    let s = setup(&mock, "slots = 1").await;
    let w = start_get(&s, format!("{}/echo", mock.base_url())).await;
    completed(&s, &w).await;
    let external0 = metric(&s, "ostro_activation_evictions_total", "external").await;
    let yields0 = metric(&s, "ostro_executor_slot_yields_total", "reason=\"park\"").await;

    let slow = start_get(&s, format!("{}/slow?ms=6000", mock.base_url())).await;
    // Wait until the slow request is in flight (its activation parked).
    let t0 = Instant::now();
    while mock.requests_to("/slow") == 0 {
        assert!(t0.elapsed() < RUN_LIMIT, "slow request never sent");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The only slot is free while the slow run is parked: another run completes on it.
    let quick = start_get(&s, format!("{}/echo", mock.base_url())).await;
    completed(&s, &quick).await;
    let quick_done = t0.elapsed();
    eprintln!("effect_slots: quick run done {quick_done:?} into a 6 s effect on 1 slot");
    assert!(
        quick_done < Duration::from_millis(3_500),
        "the quick run waited for the slow run's slot ({quick_done:?})"
    );
    assert!(metric(&s, "ostro_executor_slot_yields_total", "reason=\"park\"").await > yields0);

    // Mid-effect: pause (revokes the lease, evicts the parked activation), then resume
    // (re-activation: the replay re-issues the effect while it is still in flight).
    let post = |path: String| {
        let req = s.http.post(s.url(&path)).json(&json!({}));
        async move {
            let r = req.send().await.expect("POST");
            assert!(r.status().is_success(), "{path}: {}", r.status());
        }
    };
    post(format!("/v1/runs/{slow}/pause")).await;
    let t1 = Instant::now();
    while metric(&s, "ostro_activation_evictions_total", "external").await <= external0 {
        assert!(
            t1.elapsed() < RUN_LIMIT,
            "the parked activation was never evicted"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    post(format!("/v1/runs/{slow}/resume")).await;
    assert!(
        t0.elapsed() < Duration::from_secs(6),
        "resumed before the effect completed"
    );
    completed(&s, &slow).await;

    // Exactly one HTTP call at the target, across the yield, the eviction and the
    // re-activation (whose re-issued call attached to the live bridge task).
    assert_eq!(mock.requests_to("/slow"), 1, "the effect was sent once");
    // The journal holds one schedule and one completion of the op.
    let j = s.journal(&slow).await;
    let n =
        |k: fn(&ostro_types::journal::EventBody) -> bool| j.iter().filter(|e| k(&e.body)).count();
    assert_eq!(
        n(|b| matches!(b, ostro_types::journal::EventBody::EffectScheduled(_))),
        1
    );
    assert_eq!(
        n(|b| matches!(b, ostro_types::journal::EventBody::EffectCompleted(_))),
        1
    );
}

/// Activations ended (any outcome) and `hot_wait_elapsed` evictions so far.
async fn activation_counts(s: &TestServer) -> (f64, f64) {
    (
        metric(s, "ostro_activation_outcomes_total", "").await,
        metric(s, "ostro_activation_evictions_total", "hot_wait_elapsed").await,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slotless_park_waits_for_a_long_effect_without_replays() {
    let _g = SERIAL.lock().await;
    let mock = MockProvider::start().await;
    let s = setup_with(
        &mock,
        "slots = 4",
        "hot_wait = \"1s\"\nactivation_timeout = \"5s\"",
    )
    .await;
    let w = start_get(&s, format!("{}/echo", mock.base_url())).await;
    completed(&s, &w).await;
    let (acts0, elapsed0) = activation_counts(&s).await;

    let t0 = Instant::now();
    let run = start_get(&s, format!("{}/slow?ms=10000", mock.base_url())).await;
    completed(&s, &run).await;
    let took = t0.elapsed();
    let (acts1, elapsed1) = activation_counts(&s).await;
    eprintln!(
        "effect_slots: 10 s effect, hot_wait 1 s: {took:?}, activations {}, hot_wait evictions {}",
        acts1 - acts0,
        elapsed1 - elapsed0
    );
    assert_eq!(mock.requests_to("/slow"), 1, "the effect was sent once");
    assert_eq!(
        elapsed1 - elapsed0,
        0.0,
        "no hot_wait eviction while slot-less"
    );
    assert_eq!(
        acts1 - acts0,
        1.0,
        "one activation, no re-activation or replay"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn park_holding_its_slot_keeps_the_hot_wait_window() {
    let _g = SERIAL.lock().await;
    let mock = MockProvider::start().await;
    let s = setup_with(&mock, "max_parked = 0", "hot_wait = \"1s\"").await;
    let w = start_get(&s, format!("{}/echo", mock.base_url())).await;
    completed(&s, &w).await;
    let (acts0, elapsed0) = activation_counts(&s).await;

    let run = start_get(&s, format!("{}/slow?ms=2500", mock.base_url())).await;
    completed(&s, &run).await;
    let (acts1, elapsed1) = activation_counts(&s).await;
    assert_eq!(mock.requests_to("/slow"), 1, "the effect was sent once");
    assert!(
        elapsed1 - elapsed0 >= 1.0,
        "cut at hot_wait while holding the slot"
    );
    assert!(acts1 - acts0 >= 2.0, "re-activated after the cut");
}
