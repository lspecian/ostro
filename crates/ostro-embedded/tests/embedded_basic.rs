//! End-to-end tests of the embedded facade: open, deploy, run, await, signal, cancel,
//! list, close and reopen.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

mod common;

use std::time::Duration;

use ostro_embedded::json::json;
use ostro_embedded::{Error, Module, Node, Outcome, RunFilter, RunId, RunStatus, StartRun};

const T: Duration = Duration::from_secs(20);

async fn open(dir: &std::path::Path) -> Node {
    Node::builder(dir).partitions(4).open().await.expect("open")
}

async fn deploy(node: &Node, guest: &str) {
    let w = node
        .deploy(Module::new(guest, common::guest_wasm(guest)))
        .await
        .expect("deploy");
    assert!(!w.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn deploy_run_await_completes_with_echo() {
    let dir = tempfile::tempdir().unwrap();
    let node = open(dir.path()).await;
    deploy(&node, "smoke").await;
    let id = node
        .start_run(StartRun::new("smoke", json!({"hello": "world"})))
        .await
        .unwrap();
    let out = node.await_result(&id, T).await.unwrap();
    assert_eq!(out, Outcome::Completed(json!({"hello": "world"})));
    assert_ne!(node.http_addr().port(), 0);
    node.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn second_open_of_same_dir_is_dir_in_use() {
    let dir = tempfile::tempdir().unwrap();
    let node = open(dir.path()).await;
    let err = Node::builder(dir.path())
        .partitions(4)
        .open()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::DirInUse(_)), "{err:?}");
    node.close().await.unwrap();
    // released after close
    open(dir.path()).await.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn signal_unblocks_a_waiting_run() {
    let dir = tempfile::tempdir().unwrap();
    let node = open(dir.path()).await;
    deploy(&node, "signals").await;
    let id = node
        .start_run(StartRun::new("signals", json!({"mode": "long_wait"})))
        .await
        .unwrap();
    let out = node
        .await_result(&id, Duration::from_millis(500))
        .await
        .unwrap();
    assert!(matches!(out, Outcome::Pending(_)), "{out:?}");
    node.signal(&id, "x", json!(42)).await.unwrap();
    assert_eq!(
        node.await_result(&id, T).await.unwrap(),
        Outcome::Completed(json!(42))
    );
    node.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_ends_a_waiting_run() {
    let dir = tempfile::tempdir().unwrap();
    let node = open(dir.path()).await;
    deploy(&node, "signals").await;
    let id = node
        .start_run(StartRun::new("signals", json!({"mode": "long_wait"})))
        .await
        .unwrap();
    let _ = node
        .await_result(&id, Duration::from_millis(500))
        .await
        .unwrap();
    node.cancel(&id).await.unwrap();
    assert_eq!(node.await_result(&id, T).await.unwrap(), Outcome::Cancelled);
    node.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn get_and_list_runs_and_unknown_id() {
    let dir = tempfile::tempdir().unwrap();
    let node = open(dir.path()).await;
    deploy(&node, "smoke").await;
    let a = node
        .start_run(StartRun::new("smoke", json!(1)))
        .await
        .unwrap();
    let b = node
        .start_run(StartRun::new("smoke", json!(2)))
        .await
        .unwrap();
    for id in [&a, &b] {
        node.await_result(id, T).await.unwrap();
    }
    let got = node.get_run(&a).await.unwrap();
    assert_eq!(got.workflow, "smoke");
    assert_eq!(got.status, RunStatus::Completed);
    assert_eq!(got.result, Some(json!(1)));
    let listed = node
        .list_runs(RunFilter::new().workflow("smoke"))
        .await
        .unwrap();
    let ids: Vec<_> = listed.iter().map(|r| r.run_id.clone()).collect();
    assert!(ids.contains(&a) && ids.contains(&b), "{ids:?}");
    assert_eq!(
        node.list_runs(RunFilter::new().workflow("smoke").limit(1))
            .await
            .unwrap()
            .len(),
        1
    );
    // Malformed id: invalid argument. Well-formed id that does not exist: not found.
    let bad: RunId = "no-such-run".parse().unwrap();
    assert!(matches!(
        node.get_run(&bad).await,
        Err(Error::InvalidArgument(_))
    ));
    let mut s = a.to_string().into_bytes();
    let i = s.len() - 8;
    s[i] = if s[i] == b'a' { b'b' } else { b'a' };
    let missing: RunId = String::from_utf8(s).unwrap().parse().unwrap();
    assert_ne!(missing, a);
    assert!(matches!(
        node.get_run(&missing).await,
        Err(Error::NotFound(_))
    ));
    node.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn close_then_reopen_keeps_runs() {
    let dir = tempfile::tempdir().unwrap();
    let node = open(dir.path()).await;
    deploy(&node, "smoke").await;
    let id = node
        .start_run(StartRun::new("smoke", json!({"k": 7})))
        .await
        .unwrap();
    node.await_result(&id, T).await.unwrap();
    node.close().await.unwrap();

    let node = open(dir.path()).await;
    let got = node.get_run(&id).await.unwrap();
    assert_eq!(got.status, RunStatus::Completed);
    assert_eq!(got.result, Some(json!({"k": 7})));
    assert_eq!(
        node.list_runs(RunFilter::new().workflow("smoke"))
            .await
            .unwrap()
            .len(),
        1
    );
    node.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn join_marker_is_refused_as_cluster_member() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("cluster-seeds.toml"), b"seeds = []\n").unwrap();
    let err = Node::open(dir.path()).await.unwrap_err();
    assert!(matches!(err, Error::ClusterMember(_)), "{err:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn same_idempotency_key_returns_same_run() {
    let dir = tempfile::tempdir().unwrap();
    let node = open(dir.path()).await;
    deploy(&node, "smoke").await;
    let req = || StartRun::new("smoke", json!(1)).with_idempotency_key("k1");
    let a = node.start_run(req()).await.unwrap();
    let b = node.start_run(req()).await.unwrap();
    assert_eq!(a, b);
    node.close().await.unwrap();
}
