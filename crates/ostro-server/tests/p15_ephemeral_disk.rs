//! Phase 15 (15-02): ephemeral-disk node, config level and boot level.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

mod common;

use std::sync::Arc;
use std::time::Duration;
use std::{collections::HashMap, path::PathBuf};

use common::phase8::Phase8Server;
use common::{ServerOpts, TestServer, guest_wasm, server_config, tmpfs_dir};
use ostro_backup::manifest;
use ostro_objstore::{LocalFs, ObjectStore};
use ostro_server::config::FriendlyDuration;
use serde_json::json;
use sha2::{Digest, Sha256};

use ostro_server::config::{DiskMode, EnvSource, Overrides, ServerConfig, load_layered};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

fn load_file(path: &std::path::Path) -> Result<ServerConfig, String> {
    load_layered(
        ServerConfig::server_defaults(),
        Some(path),
        true,
        &EnvSource::Map(HashMap::new()),
        &Overrides::default(),
    )
    .map_err(|e| e.to_string())
}

fn load_str(body: &str) -> Result<ServerConfig, String> {
    let dir = tempfile::tempdir().expect("tempdir");
    let p = dir.path().join("ostro.toml");
    std::fs::write(&p, body).expect("write");
    load_file(&p)
}

const JOIN: &str = "[node]\ndisk = \"ephemeral\"\n[cluster]\nadvertise = [\"a:7701\"]\n[cluster.auto_join]\nseed = \"https://s:7700\"\nca_hash = \"sha256:ab\"\n";

#[test]
fn default_is_persistent_and_unknown_value_is_an_error() {
    assert_eq!(
        ServerConfig::server_defaults().node.disk,
        DiskMode::Persistent
    );
    assert!(load_str("[node]\ndisk = \"floppy\"\n").is_err());
}

#[test]
fn fixtures_load_and_round_trip() {
    for (name, join) in [
        ("ephemeral-disk-join.toml", true),
        ("ephemeral-disk-single.toml", false),
    ] {
        let c = load_file(&fixture(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(c.node.disk, DiskMode::Ephemeral);
        assert_eq!(c.cluster.auto_join.is_some(), join);
        let printed = c.to_toml_string();
        let again = load_str(&printed).unwrap_or_else(|e| panic!("{name} round trip: {e}"));
        assert_eq!(again.node.disk, DiskMode::Ephemeral);
        assert_eq!(again.cluster.auto_join, c.cluster.auto_join);
    }
}

#[test]
fn ephemeral_without_join_or_bucket_is_refused() {
    let e = load_str("[node]\ndisk = \"ephemeral\"\n").unwrap_err();
    assert!(
        e.contains("[cluster.auto_join]") && e.contains("[backup] url"),
        "{e}"
    );
}

#[test]
fn auto_join_rules() {
    load_str(&format!("{JOIN}token = \"sekrit-token\"\n")).expect("valid");
    // not ephemeral
    let e = load_str(
        &format!("{JOIN}token = \"t\"\n").replace("disk = \"ephemeral\"", "disk = \"persistent\""),
    )
    .unwrap_err();
    assert!(e.contains("disk = \"ephemeral\""), "{e}");
    // no advertise
    let e = load_str(&format!("{JOIN}token = \"t\"\n").replace("advertise = [\"a:7701\"]", ""))
        .unwrap_err();
    assert!(e.contains("cluster.advertise"), "{e}");
    // no token / two tokens
    let e = load_str(JOIN).unwrap_err();
    assert!(e.contains("exactly one"), "{e}");
    let e = load_str(&format!("{JOIN}token = \"t\"\ntoken_env = \"X\"\n")).unwrap_err();
    assert!(e.contains("exactly one"), "{e}");
    // with static peers (phase-12 rules are separate; check the ephemeral rule directly)
    let mut c = load_str(&format!("{JOIN}token = \"t\"\n")).expect("valid");
    c.cluster.peers.push(ostro_server::config::PeerConfig {
        id: 2,
        addr: "b:7701".into(),
        repl_addr: None,
    });
    let e = c.validate_ephemeral_disk().unwrap_err().to_string();
    assert!(e.contains("[[cluster.peers]]"), "{e}");
}

#[test]
fn token_is_redacted_and_resolved() {
    let c = load_str(&format!("{JOIN}token = \"sekrit-token\"\n")).expect("valid");
    let printed = c.to_toml_string();
    assert!(!printed.contains("sekrit-token"), "{printed}");
    assert!(printed.contains("<redacted>"), "{printed}");
    assert!(!format!("{c:?}").contains("sekrit-token"));
    let aj = c.cluster.auto_join.as_ref().unwrap();
    assert_eq!(aj.resolve_token().unwrap(), "sekrit-token");

    let c = load_str(&format!(
        "{JOIN}token_env = \"OSTRO_P15_TEST_UNSET_TOKEN_VAR\"\n"
    ))
    .expect("valid");
    let e = c
        .cluster
        .auto_join
        .as_ref()
        .unwrap()
        .resolve_token()
        .unwrap_err()
        .to_string();
    assert!(e.contains("OSTRO_P15_TEST_UNSET_TOKEN_VAR"), "{e}");
}

// ---------------------------------------------------------------------------------
// Boot level
// ---------------------------------------------------------------------------------

const SEAL: Duration = Duration::from_millis(300);

async fn deploy_and_run(s: &TestServer, n: usize) -> Vec<String> {
    let wasm = guest_wasm("sdk-basic");
    let sha: String = Sha256::digest(&wasm)
        .iter()
        .map(|x| format!("{x:02x}"))
        .collect();
    let r = s
        .http
        .put(s.url(&format!("/v1/modules/{sha}")))
        .header("content-type", "application/wasm")
        .body(wasm)
        .send()
        .await
        .expect("PUT module");
    assert!(r.status().is_success(), "deploy: {}", r.status());
    run_more(s, n).await
}

async fn run_more(s: &TestServer, n: usize) -> Vec<String> {
    let mut ids = Vec::new();
    for i in 0..n {
        let r = s
            .http
            .post(s.url("/v1/workflows/sdk-basic/runs"))
            .json(&json!({"input": {"name": format!("r{i}"), "n": 1}}))
            .send()
            .await
            .expect("POST run");
        assert_eq!(r.status(), reqwest::StatusCode::CREATED);
        let body: serde_json::Value = r.json().await.expect("json");
        ids.push(body["run_id"].as_str().expect("run_id").to_owned());
    }
    ids
}

fn wipe(dir: &std::path::Path) {
    for e in std::fs::read_dir(dir).expect("read_dir").flatten() {
        let p = e.path();
        if p.is_dir() {
            std::fs::remove_dir_all(&p).expect("rm dir");
        } else {
            std::fs::remove_file(&p).expect("rm file");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sole_ephemeral_node_restores_from_the_bucket_and_warm_restart_does_not() {
    let remote = tempfile::tempdir().expect("remote");
    let mut s = Phase8Server::builder()
        .partitions(4)
        .with_backup_dir(remote.path())
        .with_config(|c| {
            c.backup.seal_interval = FriendlyDuration(SEAL);
            c.node.disk = ostro_server::config::DiskMode::Ephemeral;
        })
        .start()
        .await;
    s.wait_ready(Duration::from_secs(20)).await;
    let data = s.cfg.node.data_dir.clone();
    assert!(
        !std::fs::read_to_string(data.join("node.toml"))
            .unwrap_or_default()
            .contains("restored_from"),
        "first start of a new node does not restore"
    );
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFs::new(remote.path()).expect("localfs"));
    let ids = deploy_and_run(&s, 8).await;
    let applied: Vec<u64> = (0..4u16)
        .map(|p| {
            s.h()
                .node()
                .applied_state(ostro_types::PartitionId(p))
                .map_or(0, |(o, _)| o.0)
        })
        .collect();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some((b, _)) = store.get(manifest::CURRENT_KEY).await.expect("get")
            && let Ok(m) = manifest::decode(&b)
            && (0..4u16).all(|p| {
                m.partition(p)
                    .is_none_or(|e| e.cut_offset >= applied[p as usize])
            })
            && m.meta_snapshot_key.is_some()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "manifest does not cover the runs"
        );
        tokio::time::sleep(SEAL).await;
    }
    // Warm restart: the dir has an identity, so nothing is restored.
    s.restart().await;
    s.wait_ready(Duration::from_secs(30)).await;
    assert!(
        !std::fs::read_to_string(data.join("node.toml"))
            .unwrap_or_default()
            .contains("restored_from"),
        "a warm restart must not call restore"
    );
    s.shutdown().await;

    // Disk lost: the next start restores the bucket and continues the prefix.
    wipe(&data);
    s.restart().await;
    s.wait_ready(Duration::from_secs(60)).await;
    assert!(
        std::fs::read_to_string(data.join("node.toml"))
            .expect("node.toml")
            .contains("restored_from"),
        "restored from the bucket"
    );
    for id in &ids {
        let r = s
            .http
            .get(s.url(&format!("/v1/runs/{id}")))
            .send()
            .await
            .expect("GET run");
        assert_eq!(
            r.status(),
            reqwest::StatusCode::OK,
            "run {id} survived the lost disk"
        );
    }
    run_more(&s, 2).await;
    s.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unreachable_seed_fails_after_join_timeout_without_the_token() {
    let dir = tmpfs_dir();
    let mut cfg = server_config(dir.path(), &ServerOpts::default());
    cfg.node.disk = ostro_server::config::DiskMode::Ephemeral;
    cfg.cluster.advertise = vec!["127.0.0.1:7701".into()];
    cfg.cluster.join_timeout = FriendlyDuration(Duration::from_secs(3));
    cfg.cluster.auto_join = Some(ostro_server::config::AutoJoinSection {
        seed: "http://127.0.0.1:1".into(),
        ca_hash: format!("sha256:{}", "0".repeat(64)),
        token: Some(ostro_server::config::SecretString::new("sekrit-join-token")),
        ..Default::default()
    });
    let hooks = Arc::new(ostro_server::executor::ExecutorHooks::default());
    let started = std::time::Instant::now();
    let r = tokio::time::timeout(
        Duration::from_secs(30),
        ostro_server::server::start_with_hooks(cfg, hooks),
    )
    .await
    .expect("boot must not hang");
    let e = match r {
        Ok(_) => panic!("boot must fail"),
        Err(e) => e.to_string(),
    };
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
    assert!(e.contains("auto_join") && e.contains("within"), "{e}");
    assert!(!e.contains("sekrit-join-token"), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ephemeral_node_with_peers_never_boots_fresh_on_an_empty_dir() {
    let dir = tmpfs_dir();
    let mut cfg = server_config(dir.path(), &ServerOpts::default());
    cfg.node.disk = ostro_server::config::DiskMode::Ephemeral;
    cfg.cluster.peers = vec![ostro_server::config::PeerConfig {
        id: 2,
        addr: "127.0.0.1:1".into(),
        repl_addr: None,
    }];
    let hooks = Arc::new(ostro_server::executor::ExecutorHooks::default());
    let r = tokio::time::timeout(
        Duration::from_secs(30),
        ostro_server::server::start_with_hooks(cfg, hooks),
    )
    .await
    .expect("boot must not hang");
    let e = match r {
        Ok(_) => panic!("boot must fail"),
        Err(e) => e.to_string(),
    };
    assert!(e.contains("must join"), "{e}");
}

/// Gap closure: two servers started at once on one cold ephemeral dir. The data-dir lock is
/// taken before the restore, so exactly one boots (and restores intact); the other is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_servers_on_one_cold_ephemeral_dir_exactly_one_boots() {
    use ostro_server::ServerError;
    let remote = tempfile::tempdir().expect("remote");
    let mut s = Phase8Server::builder()
        .partitions(4)
        .with_backup_dir(remote.path())
        .with_config(|c| {
            c.backup.seal_interval = FriendlyDuration(SEAL);
            c.node.disk = ostro_server::config::DiskMode::Ephemeral;
        })
        .start()
        .await;
    s.wait_ready(Duration::from_secs(20)).await;
    let data = s.cfg.node.data_dir.clone();
    let ids = deploy_and_run(&s, 8).await;
    let applied: Vec<u64> = (0..4u16)
        .map(|p| {
            s.h()
                .node()
                .applied_state(ostro_types::PartitionId(p))
                .map_or(0, |(o, _)| o.0)
        })
        .collect();
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFs::new(remote.path()).expect("localfs"));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some((b, _)) = store.get(manifest::CURRENT_KEY).await.expect("get")
            && let Ok(m) = manifest::decode(&b)
            && (0..4u16).all(|p| {
                m.partition(p)
                    .is_none_or(|e| e.cut_offset >= applied[p as usize])
            })
            && m.meta_snapshot_key.is_some()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "manifest does not cover the runs"
        );
        tokio::time::sleep(SEAL).await;
    }
    s.shutdown().await;
    wipe(&data);

    let cfg = s.cfg.clone();
    let (a, b) = tokio::join!(
        TestServer::boot(cfg.clone(), Arc::default()),
        TestServer::boot(cfg.clone(), Arc::default())
    );
    let (winner, loser) = match (a, b) {
        (Ok(w), Err(l)) | (Err(l), Ok(w)) => (w, l),
        (Ok(_), Ok(_)) => panic!("both servers booted on one data dir"),
        (Err(a), Err(b)) => panic!("neither server booted: {a:?} / {b:?}"),
    };
    assert!(
        matches!(loser, ServerError::DataDirInUse { .. }),
        "the loser must be refused by the lock: {loser:?}"
    );
    assert!(
        std::fs::read_to_string(data.join("node.toml"))
            .expect("node.toml")
            .contains("restored_from"),
        "the winner restored from the bucket"
    );
    // The restored data is intact: every acked run is readable from the winner.
    let http = reqwest::Client::new();
    for id in &ids {
        let r = http
            .get(format!("http://{}/v1/runs/{id}", winner.local_addr()))
            .send()
            .await
            .expect("GET run");
        assert_eq!(r.status(), reqwest::StatusCode::OK, "run {id} survived");
    }
    winner.shutdown().await.expect("shutdown");
}
