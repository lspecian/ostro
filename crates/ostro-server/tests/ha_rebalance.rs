//! HA fixes (2026-12, durable-bench findings) on a real 3-node static cluster over loopback
//! mTLS (the Phase 12 harness):
//!
//! 1. `leaders_rebalance_promptly_after_a_node_returns`: a node leaves (controlled
//!    shutdown: its partitions move to the survivors) and comes back. Once it is in the ISR
//!    again the preferred-leader balancer hands its partitions back within seconds (the
//!    rejoin burst), not one per `leader_rebalance_interval`, on a static cluster without a
//!    replication policy.
//! 2. `graceful_handoff_drains_in_flight_effects`: N slow HTTP effects (5 s) are in flight
//!    when every partition is handed off gracefully. The old leaders wait for the effects
//!    (`handoff_effect_drain`) before freezing appends, so their completions commit there and
//!    the new leaders replay the recorded results: the target sees exactly N requests (no
//!    re-send) and every run completes.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

#[path = "common/p12_cluster.rs"]
mod p12;

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use ostro_server::ServerHandle;
use ostro_testkit::mock_provider::MockProvider;
use ostro_types::{Epoch, PartitionId};
use p12::*;
use serde_json::{Value, json};

/// Leaders per node in `h`'s meta view.
fn leaders_per_node(h: &ServerHandle) -> BTreeMap<u64, usize> {
    let mut m = BTreeMap::new();
    for (_, _, leader, _, _) in assignments(h) {
        *m.entry(leader).or_default() += 1;
    }
    m
}

async fn all_led(h: &ServerHandle, partitions: u16) {
    assert!(
        eventually(START_T, || {
            let a = assignments(h);
            a.len() == usize::from(partitions) && a.iter().all(|x| x.2 != 0)
        })
        .await,
        "partitions without a leader: {:?}",
        assignments(h)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn leaders_rebalance_promptly_after_a_node_returns() {
    const P: u16 = 6;
    let dir = tmp();
    let cfgs = static_cluster(dir.path(), 3, P, "ha-rebalance");
    let mut hs = start_all(&cfgs).await;
    all_led(&hs[0], P).await;
    let balanced: BTreeMap<u64, usize> = [(1, 2), (2, 2), (3, 2)].into();
    assert!(
        eventually(Duration::from_secs(30), || leaders_per_node(&hs[0])
            == balanced)
        .await,
        "bootstrap placement is balanced: {:?}",
        leaders_per_node(&hs[0])
    );

    // Fresh partitions start with ISR = {leader}; a handoff needs the target in the ISR.
    assert!(
        eventually(Duration::from_secs(60), || {
            assignments(&hs[0]).iter().all(|a| a.4.len() == 3)
        })
        .await,
        "full ISRs: {:?}",
        assignments(&hs[0])
    );

    // Node 3 leaves: its partitions move to 1 and 2 (controlled shutdown handoffs).
    let h3 = hs.pop().expect("node 3");
    h3.shutdown().await.expect("controlled shutdown");
    assert!(
        eventually(Duration::from_secs(30), || {
            let l = leaders_per_node(&hs[0]);
            !l.contains_key(&3) && !l.contains_key(&0)
        })
        .await,
        "node 3's partitions failed over: {:?}",
        assignments(&hs[0])
    );
    let piled = leaders_per_node(&hs[0]);
    println!("leaders with node 3 down: {piled:?}");

    // Node 3 returns.
    let restarted = Instant::now();
    hs.push(start(cfgs[2].clone()).await.expect("restart node 3"));
    assert!(
        eventually(Duration::from_secs(60), || {
            assignments(&hs[0]).iter().all(|a| a.4.contains(&3))
        })
        .await,
        "node 3 back in every ISR: {:?}",
        assignments(&hs[0])
    );
    let in_isr = Instant::now();
    let ok = eventually(Duration::from_secs(30), || {
        leaders_per_node(&hs[0]) == balanced
    })
    .await;
    println!(
        "node 3 in every ISR {:?} after its restart; leaders balanced {:?} later: {:?}",
        in_isr - restarted,
        in_isr.elapsed(),
        leaders_per_node(&hs[0])
    );
    assert!(
        ok,
        "leaders not back to 2/2/2 within 30 s of node 3 rejoining the ISR: {:?}",
        assignments(&hs[0])
    );
    // Every partition is led by its preferred replica again (the placement's first replica).
    for (p, _, leader, replicas, _) in assignments(&hs[0]) {
        assert_eq!(leader, replicas[0], "partition {p}");
    }
    stop_all(hs).await;
}

// ---- graceful handoff with effects in flight ------------------------------------------

struct Api {
    http: reqwest::Client,
    base: String,
}

impl Api {
    fn new(h: &ServerHandle) -> Self {
        Self {
            http: reqwest::Client::new(),
            base: format!("http://{}", h.local_addr()),
        }
    }

    async fn send(&self, rb: reqwest::RequestBuilder) -> (reqwest::StatusCode, Value) {
        let r = tokio::time::timeout(Duration::from_secs(60), rb.send())
            .await
            .expect("request timed out")
            .expect("request");
        let st = r.status();
        let b = r.bytes().await.unwrap_or_default();
        (st, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }

    async fn deploy(&self, guest: &str) {
        use sha2::{Digest, Sha256};
        let wasm = guest_wasm(guest);
        let sha = hex(&Sha256::digest(&wasm));
        let (st, v) = self
            .send(
                self.http
                    .put(format!("{}/v1/modules/{sha}?name={guest}", self.base))
                    .header("content-type", "application/wasm")
                    .body(wasm),
            )
            .await;
        assert!(st.is_success(), "deploy {guest}: {st} {v}");
    }

    async fn egress(&self, module: &str, allow: &[String]) {
        let (st, v) = self
            .send(
                self.http
                    .put(format!("{}/v1/egress/{module}", self.base))
                    .json(&json!({ "allow": allow })),
            )
            .await;
        assert_eq!(st, reqwest::StatusCode::OK, "egress: {v}");
    }

    /// Start fx-http, retrying while a partition is between leaders.
    async fn start(&self, input: &Value) -> String {
        for _ in 0..100 {
            let (st, v) = self
                .send(
                    self.http
                        .post(format!("{}/v1/workflows/fx-http/runs", self.base))
                        .json(&json!({ "input": input })),
                )
                .await;
            if st == reqwest::StatusCode::CREATED {
                return v["run_id"].as_str().expect("run_id").to_owned();
            }
            assert!(
                st == reqwest::StatusCode::SERVICE_UNAVAILABLE
                    || st == reqwest::StatusCode::NOT_FOUND
                    || st == reqwest::StatusCode::CONFLICT,
                "start: {st} {v}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        panic!("no start succeeded");
    }

    async fn status(&self, run: &str) -> Option<String> {
        let (st, v) = self
            .send(self.http.get(format!("{}/v1/runs/{run}", self.base)))
            .await;
        st.is_success()
            .then(|| v["status"].as_str().unwrap_or_default().to_owned())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn graceful_handoff_drains_in_flight_effects() {
    let sent = handoff_with_effects_in_flight(None).await;
    assert_eq!(sent, N, "a graceful handoff re-sent an in-flight effect");
}

/// Negative control (the test bites): with `handoff_effect_drain = 0s` (the behaviour before
/// the fix) the old leader freezes after `handoff_grace` while the effects still run, their
/// completions cannot commit, and the new leaders re-send them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn graceful_handoff_without_drain_resends_in_flight_effects() {
    let sent = handoff_with_effects_in_flight(Some(Duration::ZERO)).await;
    assert!(
        sent > N,
        "expected re-sends without the drain, saw {sent} for {N} effects"
    );
}

const N: usize = 6;

/// N slow effects in flight, every partition handed off gracefully, every run completed;
/// returns the requests the slow target saw.
async fn handoff_with_effects_in_flight(drain: Option<Duration>) -> usize {
    const P: u16 = 3;
    const SLOW_MS: u64 = 5_000;
    let mock = MockProvider::start().await;
    let dir = tmp();
    let mut cfgs = static_cluster(dir.path(), 3, P, "ha-effect-drain");
    for c in &mut cfgs {
        c.egress.allow_private = vec!["127.0.0.0/8".into()];
        if let Some(d) = drain {
            c.cluster.handoff_effect_drain = ostro_server::config::FriendlyDuration::from_millis(
                u64::try_from(d.as_millis()).unwrap_or(0),
            );
        }
    }
    let hs = start_all(&cfgs).await;
    all_led(&hs[0], P).await;
    assert!(
        eventually(Duration::from_secs(60), || {
            assignments(&hs[0]).iter().all(|a| a.4.len() == 3)
        })
        .await,
        "full ISRs: {:?}",
        assignments(&hs[0])
    );
    let apis: Vec<Api> = hs.iter().map(Api::new).collect();
    apis[0].deploy("fx-http").await;
    apis[0].egress("fx-http", &[mock.base_url()]).await;

    // N runs, each one slow GET; started through every node (local placement spreads them
    // over the partitions each node leads).
    let input = json!({
        "requests": [{ "method": "GET", "url": format!("{}/slow?ms={SLOW_MS}", mock.base_url()) }],
        "parallel": false,
    });
    let mut runs = Vec::new();
    for i in 0..N {
        runs.push(apis[i % apis.len()].start(&input).await);
    }
    assert!(
        eventually(Duration::from_secs(60), || mock.requests_to("/slow") == N).await,
        "all {N} effects in flight: {} requests",
        mock.requests_to("/slow")
    );

    // Hand every partition off gracefully while the effects are still running.
    let started = Instant::now();
    let rows = assignments(&hs[0]);
    let client = std::sync::Arc::clone(&hs[0].p13().expect("p13").handoff_client);
    let mut set = tokio::task::JoinSet::new();
    for (p, epoch, leader, _, isr) in &rows {
        let to = *isr
            .iter()
            .find(|n| **n != *leader)
            .expect("another ISR member");
        let client = std::sync::Arc::clone(&client);
        let (p, epoch, leader) = (*p, *epoch, *leader);
        set.spawn(async move {
            let r = client
                .hand_off(leader, PartitionId(p), to, Epoch(epoch))
                .await;
            (p, leader, to, r)
        });
    }
    let results = set.join_all().await;
    println!("handoffs took {:?}: {results:?}", started.elapsed());
    for (p, leader, to, r) in &results {
        let Ok(ostro_cluster::contracts::HandoffOutcome::Moved { new_epoch }) = r else {
            panic!("partition {p} {leader} -> {to}: {r:?}");
        };
        // `Moved` = the election applied on the old leader's node; node 1's metadata view
        // (read below) applies it asynchronously (a 2-of-3 commit need not include it).
        assert!(
            eventually(Duration::from_secs(10), || {
                assignments(&hs[0])
                    .iter()
                    .any(|a| a.0 == *p && a.1 >= new_epoch.0)
            })
            .await,
            "node 1 never applied partition {p}'s election at {new_epoch:?}: {:?}",
            assignments(&hs[0])
        );
    }
    for (p, _, leader, _, _) in assignments(&hs[0]) {
        let before = rows.iter().find(|r| r.0 == p).expect("row").2;
        assert_ne!(leader, before, "partition {p} moved");
    }

    // Every run completes, and the slow target saw each request exactly once.
    let deadline = Instant::now() + Duration::from_secs(90);
    for run in &runs {
        loop {
            let st = apis[0].status(run).await;
            if st.as_deref() == Some("completed") {
                break;
            }
            assert!(
                !matches!(st.as_deref(), Some("failed" | "cancelled" | "terminated")),
                "run {run}: {st:?}"
            );
            assert!(Instant::now() < deadline, "run {run} not completed: {st:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let sent = mock.requests_to("/slow");
    stop_all(hs).await;
    sent
}
