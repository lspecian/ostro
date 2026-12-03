//! Phase 15 (15-05), tier A: one data dir, both directions, no migration. A dir written
//! by the embedded API is opened by the real `ostro server` binary (runs and workflow
//! visible, the in-flight run completes, new runs work); the dir the server wrote is then
//! reopened by the embedded API.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

mod common;

use std::time::Duration;

use common::{Api, SERIAL, Spawned, free_addr, guest_wasm, http, server};
use ostro_embedded::json::json;
use ostro_embedded::{Error, Module, Node, Outcome, RunFilter, RunStatus, StartRun};

const T: Duration = Duration::from_secs(60);

#[tokio::test(flavor = "multi_thread")]
async fn embedded_server_embedded_round_trip() {
    let _g = SERIAL.lock().await;
    let tmp = tempfile::tempdir().expect("tmp");
    let data = tmp.path().join("data");

    // Phase 1: embedded writes the dir.
    let node = Node::open(&data).await.expect("open");
    for g in ["smoke", "signals"] {
        node.deploy(Module::new(g, guest_wasm(g)))
            .await
            .expect("deploy");
    }
    let mut done = Vec::new();
    for i in 0..3 {
        let id = node
            .start_run(StartRun::new("smoke", json!({"i": i})))
            .await
            .unwrap();
        assert_eq!(
            node.await_result(&id, T).await.unwrap(),
            Outcome::Completed(json!({"i": i}))
        );
        done.push((id.to_string(), json!({"i": i})));
    }
    let waiting = node
        .start_run(StartRun::new("signals", json!({"mode": "long_wait"})))
        .await
        .unwrap()
        .to_string();
    node.close().await.expect("close");

    // Phase 2: the real server binary opens it.
    let addr = free_addr();
    let data_arg = data.to_str().unwrap().to_owned();
    let mut srv = Spawned::spawn(server(
        tmp.path(),
        &["--data-dir", &data_arg, "--listen", &addr.to_string()],
    ));
    srv.wait_readyz(&http(), addr).await;
    let api = Api::new(addr);
    api.workflow("smoke").await;
    api.workflow("signals").await;
    let listed = api.list("").await;
    for (id, result) in &done {
        assert!(listed.contains(id), "run {id} missing from {listed:?}");
        let r = api.run(id).await;
        assert_eq!(r["status"], "completed", "{r}");
        assert_eq!(r["result"], *result);
    }
    assert!(listed.contains(&waiting));
    // Not terminal yet; the signal completes it.
    let (st, b) = api
        .http
        .post(api.url(&format!("/v1/runs/{waiting}/signals/x")))
        .json(&json!({"payload": 42}))
        .send()
        .await
        .map(|r| (r.status(), r))
        .expect("signal");
    assert!(st.is_success(), "signal: {st} {:?}", b.text().await);
    let r = api.wait_terminal(&waiting, T).await;
    assert_eq!(r["status"], "completed", "{r}");
    assert_eq!(r["result"], json!(42));

    // New runs through the server.
    let n1 = api
        .start_new("smoke", json!({"input": {"via": "rest"}}))
        .await;
    let r = api.wait_terminal(&n1, T).await;
    assert_eq!(r["result"], json!({"via": "rest"}));
    let n2 = api
        .start_new("smoke", json!({"input": {"via": "rest2"}}))
        .await;
    api.wait_terminal(&n2, T).await;

    // Negative: the dir is held by the server.
    let err = Node::open(&data).await.unwrap_err();
    assert!(matches!(err, Error::DirInUse(_)), "{err:?}");

    srv.stop_clean("TERM");

    // Phase 3: embedded again, everything readable, deploy idempotent.
    let node = Node::open(&data).await.expect("reopen");
    let runs = node.list_runs(RunFilter::new().limit(100)).await.unwrap();
    assert_eq!(runs.len(), 6, "{runs:?}");
    for (id, result) in &done {
        let r = runs.iter().find(|r| r.run_id.to_string() == *id).unwrap();
        assert_eq!(r.status, RunStatus::Completed);
        // list entries carry no result; `get_run` does
        let got = node.get_run(&r.run_id).await.unwrap();
        assert_eq!(got.result.as_ref(), Some(result));
    }
    let w = runs
        .iter()
        .find(|r| r.run_id.to_string() == waiting)
        .unwrap();
    let got = node.get_run(&w.run_id).await.unwrap();
    assert_eq!(got.result.as_ref(), Some(&json!(42)));
    for id in [&n1, &n2] {
        let r = runs.iter().find(|r| r.run_id.to_string() == *id).unwrap();
        assert_eq!(r.status, RunStatus::Completed);
    }
    node.deploy(Module::new("smoke", guest_wasm("smoke")))
        .await
        .expect("idempotent deploy");
    node.close().await.unwrap();
}
