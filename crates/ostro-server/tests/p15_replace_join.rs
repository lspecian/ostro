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
            event_codec_ver: 1,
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
