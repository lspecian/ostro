//! 15-03: replace-by-advertised-address join (D-P15-9) on a single seed node: a dead
//! non-Removed member advertising the joiner's cluster address is force-removed and the
//! joiner is admitted under a new id; a live twin is refused (`member_alive`); without the
//! flag nothing changes.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

#[path = "common/p12_cluster.rs"]
mod p12;
#[path = "common/p13_join.rs"]
mod p13;

use ostro_api::phase13::{Advertise, JoinRequest, NodeVersionDto};
use ostro_meta::ext::{MEMBER_REMOVED, get_member_state};
use ostro_meta::{MetaCommand, MetaKey, MetaRecord};
use ostro_server::ServerHandle;
use p12::{start, tmp};
use p13::*;
use serde_json::Value;

fn csr() -> String {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let p = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    p.serialize_request(&key).unwrap().pem().unwrap()
}

fn request(token: &str, cluster: &str, replace: bool) -> JoinRequest {
    JoinRequest {
        token: token.to_owned(),
        csr_pem: csr(),
        advertise: Advertise {
            api: "127.0.0.1:1".into(),
            cluster: cluster.to_owned(),
            repl: None,
        },
        node_version: NodeVersionDto {
            ostro_version: "test".into(),
            level_min: ostro_types::compat::LEVEL_MIN,
            level_max: ostro_types::compat::level_max(),
            wasmtime: "w".into(),
            event_codec_ver: u32::from(ostro_types::journal::EVENT_CODEC_VER),
            wit_lines: vec!["0.1".into()],
        },
        resume_node_id: None,
        replace_same_advertise: replace,
    }
}

async fn raw_join(h: &ServerHandle, r: &JoinRequest) -> (u16, Value) {
    post(h, "/v1/cluster/join", serde_json::to_value(r).unwrap()).await
}

fn reason(v: &Value) -> Option<String> {
    let e = v.get("error").unwrap_or(v);
    e.pointer("/details/reason")
        .and_then(|r| r.as_str())
        .map(str::to_owned)
}

fn member_ids(h: &ServerHandle) -> Vec<u64> {
    h.meta()
        .view()
        .read(|s| s.members().map(|m| m.value.node_id).collect())
}

fn state_of(h: &ServerHandle, id: u64) -> Option<u8> {
    h.meta().view().read(|s| {
        s.member(id)
            .and_then(|m| get_member_state(&m.value.ext).ok().flatten())
            .map(|st| st.state)
    })
}

/// Make sure the seed's own member record carries a cluster address; returns it.
async fn seed_cluster_addr(h: &ServerHandle) -> String {
    let (ver, mut m) = h
        .meta()
        .view()
        .read(|s| s.member(1).map(|m| (m.version, m.value.clone())))
        .expect("seed member");
    if let Some(a) = m.cluster_addr.clone() {
        return a;
    }
    let addr = "127.0.0.1:59999".to_owned();
    m.cluster_addr = Some(addr.clone());
    h.meta()
        .propose(MetaCommand::Put {
            key: MetaKey::Member(1),
            expected_version: Some(ver),
            record: MetaRecord::Member(m),
        })
        .await
        .expect("put member");
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dead_twin_is_replaced_and_live_twin_refused() {
    let root = tmp();
    let seed = start(seed_cfg(root.path())).await.expect("seed");
    let t = token(&seed, None).await;
    let twin = "127.0.0.1:41001";

    // No member advertises the address yet: the flag is a plain join.
    let (st, v) = raw_join(&seed, &request(&t.token, twin, true)).await;
    assert!((200..300).contains(&st), "{st} {v}");
    assert_eq!(v["node_id"], 2);

    // Flag off: the same address joins again as a new member, nothing is removed.
    let (st, v) = raw_join(&seed, &request(&t.token, twin, false)).await;
    assert!((200..300).contains(&st), "{st} {v}");
    assert_eq!(v["node_id"], 3);
    assert_eq!(member_ids(&seed), vec![1, 2, 3]);
    assert_ne!(state_of(&seed, 2), Some(MEMBER_REMOVED));
    assert_ne!(state_of(&seed, 3), Some(MEMBER_REMOVED));

    // Flag on: both dead twins (2, 3) are tombstoned, the joiner is 4.
    let (st, v) = raw_join(&seed, &request(&t.token, twin, true)).await;
    assert!((200..300).contains(&st), "{st} {v}");
    assert_eq!(v["node_id"], 4);
    assert_eq!(state_of(&seed, 2), Some(MEMBER_REMOVED));
    assert_eq!(state_of(&seed, 3), Some(MEMBER_REMOVED));
    assert_ne!(state_of(&seed, 4), Some(MEMBER_REMOVED));

    // Wipe-and-rejoin again: one more tombstone, one live-address member (5).
    let (st, v) = raw_join(&seed, &request(&t.token, twin, true)).await;
    assert!((200..300).contains(&st), "{st} {v}");
    assert_eq!(v["node_id"], 5);
    assert_eq!(state_of(&seed, 4), Some(MEMBER_REMOVED));
    assert_eq!(member_ids(&seed), vec![1, 2, 3, 4, 5]);

    // Live twin: the seed itself (always in contact) is never replaced.
    let seed_addr = seed_cluster_addr(&seed).await;
    let before = member_ids(&seed);
    let (st, v) = raw_join(&seed, &request(&t.token, &seed_addr, true)).await;
    assert_eq!(
        (st, reason(&v).as_deref()),
        (412, Some("member_alive")),
        "{v}"
    );
    assert_eq!(member_ids(&seed), before, "nothing changed");
    assert_ne!(state_of(&seed, 1), Some(MEMBER_REMOVED));
    seed.shutdown().await.unwrap();
}

/// 15-08 (a): the in-process end-to-end of ephemeral-disk auto-join: an empty data dir with
/// `[node] disk = ephemeral` + `[cluster.auto_join]` joins by itself (new id), and after the
/// whole data dir is deleted the same config rejoins under yet another id; the dead
/// predecessor becomes a tombstone and exactly one live member holds the address.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn ephemeral_node_auto_joins_and_rejoins_after_a_wipe() {
    use std::time::Duration;

    use ostro_server::config::{AutoJoinSection, DiskMode, SecretString};

    let root = tmp();
    let seed = start(seed_cfg(root.path())).await.expect("seed");
    let t = token(&seed, Some(3600)).await;
    let j = joiner(root.path(), 2);
    let mut cfg = joined_cfg(&j, 1);
    cfg.node.disk = DiskMode::Ephemeral;
    cfg.cluster.advertise = vec![j.cluster.to_string()];
    cfg.cluster.auto_join = Some(AutoJoinSection {
        seed: api(&seed),
        ca_hash: t.ca_hash.clone(),
        token: Some(SecretString::new(t.token.clone())),
        ..AutoJoinSection::default()
    });
    let boot = |cfg: ostro_server::config::ServerConfig| async move {
        tokio::time::timeout(Duration::from_secs(120), ostro_server::Server::start(cfg))
            .await
            .expect("ephemeral start timed out")
            .expect("ephemeral node starts")
    };

    // Empty dir: auto-join, new id 2, no operator step.
    let first = boot(cfg.clone()).await;
    status_until(&seed, Duration::from_secs(60), |st| {
        member(st, 2).is_some_and(|m| m["state"] == "active")
    })
    .await;
    assert_eq!(member_ids(&seed), vec![1, 2]);

    // Lose the disk: stop, delete everything, boot the same config again.
    first.shutdown().await.expect("shutdown");
    std::fs::remove_dir_all(&j.data_dir).expect("wipe");
    let second = boot(cfg.clone()).await;
    let st = status_until(&seed, Duration::from_secs(60), |st| {
        member(st, 3).is_some_and(|m| m["state"] == "active")
    })
    .await;
    assert_eq!(state_of(&seed, 2), Some(MEMBER_REMOVED), "{st}");
    let at_addr = j.cluster.to_string();
    let live_at_addr = st["members"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["cluster_addr"] == at_addr.as_str() && m["state"] != "removed")
        .count();
    assert_eq!(live_at_addr, 1, "{st}");
    second.shutdown().await.expect("shutdown");
    seed.shutdown().await.expect("seed shutdown");
}
