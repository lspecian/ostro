//! 15-05 (tier C, V2-15): a data dir written by the embedded API is served by the real
//! `ostro server` binary with no migration, promoted with `ostro cluster init`, grown to RF 3
//! with two `ostro cluster join`s, and then refused by the embedded API (it is a cluster
//! member). `#[ignore]`:
//!
//! ```text
//! cargo build -p ostro --features failpoints --target-dir target/failpoints --locked
//! cargo test --release -p ostro-repl-conformance --features failpoints --locked \
//!   --test process_embedded_grow -- --ignored --nocapture --test-threads=1
//! ```
//!
//! (`OSTRO_FAILPOINT_BIN=<target dir>/debug/ostro` when the binary lives elsewhere; prints
//! `SKIP:` when it is unavailable.)
//!
//! Steps: (1) embedded: deploy `smoke`, complete 20 runs, close; (2) the dir replaces node 1's
//! data dir of a single-node harness cluster (the node's config loses only the harness's test
//! CA import and cluster id: the server profile default is "use what the dir holds"), the node
//! starts, the 20 runs and their results are readable over REST; (3) `cluster init`, two joins,
//! RF 3 with a full ISR within 120 s, old runs still readable, new runs complete,
//! `final_checks`; (4) node 1 stopped gracefully: `Node::open` on its dir is
//! `Error::ClusterMember` (the multi-voter branch).

use std::path::Path;
use std::time::Duration;

use ostro_embedded::json::json;
use ostro_embedded::{Error, Module, Node, Outcome, StartRun};
use ostro_repl_conformance::harness::inproc::guest_wasm;
use ostro_repl_conformance::harness::p13::{NodeOpts, P13Harness};
use ostro_repl_conformance::harness::process::{ProcCluster, ProcOptions};
use ostro_repl_conformance::harness::{ClusterHarness, ClusterSpec};
use ostro_repl_conformance::scenarios::process::skip_reason;
use ostro_repl_conformance::scenarios::process::tools::{live, published_all, wait_meta_leader};
use ostro_repl_conformance::scenarios::process_p13::{final_checks, get, post};
use serde_json::Value;
use tokio::time::Instant;

const RF_T: Duration = Duration::from_secs(120);
const RUN_T: Duration = Duration::from_secs(120);
const RUNS: usize = 20;

/// `cp -a` of a directory tree without the `LOCK` file.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("mkdir");
    for e in std::fs::read_dir(from).expect("read_dir") {
        let e = e.expect("entry");
        let name = e.file_name();
        if name == "LOCK" {
            continue;
        }
        let dst = to.join(&name);
        let ty = e.file_type().expect("type");
        if ty.is_dir() {
            copy_dir(&e.path(), &dst);
        } else if ty.is_file() {
            std::fs::copy(e.path(), &dst).expect("copy");
        }
    }
}

async fn run_doc(c: &ProcCluster, id: &str) -> Option<Value> {
    let path = format!("/v1/runs/{id}");
    let t0 = Instant::now(); // clock-exempt: test timeout
    loop {
        for n in live(c) {
            if let Some((200, v)) = get(c, n, &path).await {
                return Some(v);
            }
        }
        if t0.elapsed() > RUN_T {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn wait_completed(c: &ProcCluster, id: &str) -> Value {
    let t0 = Instant::now(); // clock-exempt: test timeout
    loop {
        if let Some(v) = run_doc(c, id).await
            && v["status"] == "completed"
        {
            return v;
        }
        assert!(t0.elapsed() < RUN_T, "run {id} did not complete");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn wait_rf3(c: &ProcCluster) -> Result<Duration, String> {
    let t0 = Instant::now(); // clock-exempt: measurement
    let mut last = String::new();
    while t0.elapsed() < RF_T {
        let parts = published_all(c);
        if parts
            .iter()
            .all(|a| a.replicas.len() == 3 && a.isr.len() == 3 && a.leader != 0)
        {
            return Ok(t0.elapsed());
        }
        last = format!(
            "{:?}",
            parts
                .iter()
                .map(|a| (a.partition, a.leader, a.replicas.clone(), a.isr.clone()))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(last)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "tier C: needs the failpoint binary (cargo build -p ostro --features failpoints --target-dir target/failpoints)"]
async fn embedded_dir_served_promoted_and_grown_to_rf3() {
    if let Some(skip) = skip_reason() {
        println!("{skip}");
        return;
    }
    let partitions = 4u16;

    // (1) the embedded dir.
    let tmp = tempfile::tempdir().expect("tmp");
    let emb = tmp.path().join("embedded");
    let node = Node::builder(&emb)
        .partitions(partitions)
        .open()
        .await
        .expect("embedded open");
    node.deploy(Module::new("smoke", guest_wasm("smoke").expect("guest")))
        .await
        .expect("deploy");
    let mut expect: Vec<(String, Value)> = Vec::new();
    for i in 0..RUNS {
        let id = node
            .start_run(StartRun::new("smoke", json!({"i": i})))
            .await
            .expect("start");
        let out = node
            .await_result(&id, Duration::from_secs(60))
            .await
            .expect("await");
        assert_eq!(out, Outcome::Completed(json!({"i": i})));
        expect.push((id.to_string(), json!({"i": i})));
    }
    node.close().await.expect("close");
    let cluster_id = std::fs::read_to_string(emb.join("node.toml"))
        .expect("node.toml")
        .lines()
        .find_map(|l| {
            l.trim().strip_prefix("cluster_id").map(|v| {
                v.trim_start_matches([' ', '='])
                    .trim_matches('"')
                    .to_owned()
            })
        })
        .expect("cluster_id in node.toml");

    // (2) the server profile node opens it.
    let spec = ClusterSpec {
        seed: 15_05,
        partitions,
        ..ClusterSpec::single()
    };
    let mut c = ProcCluster::start_single_with(spec, ProcOptions::default(), None)
        .await
        .expect("start node 1");
    c.adopt_cluster_id(cluster_id.clone());
    c.stop_gracefully(1).await.expect("stop node 1");
    let data = c.config(1).node.data_dir.clone();
    std::fs::remove_dir_all(&data).expect("wipe node 1");
    copy_dir(&emb, &data);
    let cfg_path = c.config_path(1).to_path_buf();
    let mut cfg = c.config(1).clone();
    cfg.cluster.cluster_id = Some(cluster_id.clone());
    cfg.cluster.tls.ca_cert_file = None;
    cfg.cluster.tls.ca_key_file = None;
    std::fs::write(&cfg_path, cfg.to_toml_string()).expect("config");
    c.restart(1).await.expect("node 1 on the embedded dir");
    wait_meta_leader(&c).await.expect("meta leader");
    for (id, result) in &expect {
        let doc = run_doc(&c, id)
            .await
            .unwrap_or_else(|| panic!("run {id} not readable"));
        assert_eq!(doc["status"], "completed", "{doc}");
        assert_eq!(doc["result"], *result, "{doc}");
    }
    println!("step 2: {RUNS} embedded runs readable under ostro server");

    // (3) promote and grow.
    c.cluster_init(1).await.expect("cluster init");
    let t = Instant::now(); // clock-exempt: measurement
    for _ in 0..2 {
        let id = c
            .add_node(NodeOpts {
                level_max: None,
                advertise: true,
            })
            .await
            .expect("cluster join");
        println!("joined node {id}");
    }
    let d = wait_rf3(&c)
        .await
        .unwrap_or_else(|last| panic!("RF 3 not reached within {RF_T:?}: {last}"));
    println!(
        "RF 3 / full ISR {d:?} after the second join ({:?} since init)",
        t.elapsed()
    );
    for (id, result) in &expect {
        let doc = run_doc(&c, id)
            .await
            .unwrap_or_else(|| panic!("run {id} lost after the grow"));
        assert_eq!(doc["result"], *result, "{doc}");
    }
    let mut fresh = Vec::new();
    for i in 0..5 {
        let (st, body) = post(
            &c,
            1,
            "/v1/workflows/smoke/runs",
            &json!({"input": {"new": i}}),
        )
        .await
        .expect("start run");
        assert_eq!(st, 201, "{body}");
        fresh.push((body["run_id"].as_str().expect("run_id").to_owned(), i));
    }
    for (id, i) in &fresh {
        let doc = wait_completed(&c, id).await;
        assert_eq!(doc["result"], json!({"new": i}), "{doc}");
    }
    let nodes = c.node_ids();
    let summary = final_checks(&c, &nodes, &[]).await.expect("final checks");
    println!("final checks: {summary}");

    // (4) embedded refuses the clustered dir.
    c.stop_gracefully(1).await.expect("stop node 1");
    let err = Node::open(&data).await.unwrap_err();
    assert!(matches!(err, Error::ClusterMember(_)), "{err:?}");
    println!("embedded refused the clustered dir: {err}");
    c.stop().await;
}
