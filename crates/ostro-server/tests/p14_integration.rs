//! 14-26: Phase 14 features together on a three-node static cluster with `[auth] mode =
//! "token"` (tier B, in-process over loopback mTLS).
//!
//! 1. `tenant_isolation_through_any_node`: tenant `acme` starts runs through every node;
//!    tenant `beta` sees 404 for them and an empty list through every node, `acme` lists its
//!    own runs (unqualified) through every node.
//! 2. `revoke_mid_traffic`: a token that works everywhere answers 401 on every node shortly
//!    after its record is removed.
//! 3. `suspend_mid_traffic`: a suspended tenant's ingress is 403 `tenant_suspended` on every
//!    node and works again after the resume.
//! 4. `url_encoded_tenant_queue_names`: a tenant principal addressing a queue as `t%2Fq` never
//!    reaches another tenant's queue (4xx, never 5xx); a plain name is served.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

#[path = "common/p12_cluster.rs"]
mod p12;

use std::time::Duration;

use ostro_api::auth::{Scope, ScopeSet};
use ostro_meta::ext::{ClusterVersion, put_cluster_version};
use ostro_meta::{
    ApiToken, ClusterInfo, MetaCommand, MetaHandle, MetaKey, MetaRecord, MetaResult, Tenant,
};
use ostro_server::ServerHandle;
use ostro_server::config::AuthMode;
use ostro_server::p14::tokens;
use p12::{START_T, assignments, eventually, guest_wasm, hex, start_all, static_cluster, tmp};
use reqwest::StatusCode;
use serde_json::{Value, json};

const PARTITIONS: u16 = 4;

async fn propose(meta: &MetaHandle, key: MetaKey, record: MetaRecord, version: Option<u64>) {
    let res = meta
        .propose(MetaCommand::Put {
            key,
            expected_version: version,
            record,
        })
        .await
        .expect("propose");
    assert!(matches!(res, MetaResult::Ok { .. }), "{res:?}");
}

async fn all_nodes(hs: &[ServerHandle], what: &str, f: impl Fn(&ServerHandle) -> bool) {
    assert!(
        eventually(Duration::from_secs(30), || hs.iter().all(&f)).await,
        "{what} never reached every node"
    );
}

/// Finalize the cluster at level 2 and create `ids` as tenants.
async fn tenants(hs: &[ServerHandle], ids: &[&str]) {
    let meta = hs[0].meta();
    let cur = meta
        .view()
        .read(|st| st.cluster().cloned())
        .expect("cluster");
    let mut info: ClusterInfo = cur.value;
    info.ext = put_cluster_version(
        &info.ext,
        &ClusterVersion {
            finalized: 2,
            hold: None,
            finalized_at_ms: 1,
        },
    )
    .expect("ext 98");
    propose(
        meta,
        MetaKey::Cluster,
        MetaRecord::Cluster(info),
        Some(cur.version),
    )
    .await;
    for id in ids {
        propose(
            meta,
            MetaKey::Tenant((*id).into()),
            MetaRecord::Tenant(Tenant {
                id: (*id).into(),
                created_at_ms: 1,
                ..Tenant::default()
            }),
            None,
        )
        .await;
        all_nodes(hs, id, |h| h.meta().view().read(|s| s.tenant(id).is_some())).await;
    }
}

async fn set_suspended(hs: &[ServerHandle], id: &str, suspended: bool) {
    let meta = hs[0].meta();
    let cur = meta
        .view()
        .read(|s| s.tenant(id).cloned())
        .expect("tenant record");
    let mut t = cur.value;
    t.suspended = suspended;
    propose(
        meta,
        MetaKey::Tenant(id.into()),
        MetaRecord::Tenant(t),
        Some(cur.version),
    )
    .await;
    all_nodes(hs, "tenant state", |h| {
        h.meta()
            .view()
            .read(|s| s.tenant(id).is_some_and(|t| t.value.suspended == suspended))
    })
    .await;
}

async fn put_token(
    hs: &[ServerHandle],
    scopes: &[Scope],
    tenant: Option<&str>,
) -> (String, String) {
    let (id, secret, bearer) = tokens::generate_os().expect("generate");
    let rec = ApiToken {
        id: id.as_str().to_owned(),
        hash: tokens::hash(&secret),
        scopes: ScopeSet::of(scopes).to_strings(),
        tenant: tenant.map(str::to_owned),
        created_at_ms: 1,
        expires_at_ms: None,
        ext: Vec::new(),
    };
    propose(
        hs[0].meta(),
        MetaKey::Token(rec.id.clone()),
        MetaRecord::Token(rec),
        None,
    )
    .await;
    let id = id.as_str().to_owned();
    all_nodes(hs, "token", |h| {
        h.meta().view().read(|s| s.token(&id).is_some())
    })
    .await;
    (id, bearer.expose().to_owned())
}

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

    async fn get(&self, bearer: &str, path: &str) -> (StatusCode, Value) {
        let r = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(bearer)
            .send()
            .await
            .expect("GET");
        let st = r.status();
        (st, r.json().await.unwrap_or(Value::Null))
    }

    async fn deploy(&self, bearer: &str, guest: &str) {
        use sha2::{Digest, Sha256};
        let wasm = guest_wasm(guest);
        let sha = hex(&Sha256::digest(&wasm));
        let r = self
            .http
            .put(format!("{}/v1/modules/{sha}", self.base))
            .bearer_auth(bearer)
            .header("content-type", "application/wasm")
            .body(wasm)
            .send()
            .await
            .expect("PUT module");
        assert!(r.status().is_success(), "deploy {guest}: {}", r.status());
    }

    async fn start(&self, bearer: &str, key: &str) -> (StatusCode, Value) {
        let r = self
            .http
            .post(format!("{}/v1/workflows/leaf_echo/runs", self.base))
            .bearer_auth(bearer)
            .json(&json!({ "input": { "k": key }, "idempotency_key": key }))
            .send()
            .await
            .expect("POST start");
        let st = r.status();
        (st, r.json().await.unwrap_or(Value::Null))
    }

    /// A start that retries while a partition between leaders answers 503.
    async fn start_ok(&self, bearer: &str, key: &str) -> String {
        for _ in 0..50 {
            let (st, body) = self.start(bearer, key).await;
            if st.is_success() {
                return body["run_id"].as_str().expect("run_id").to_owned();
            }
            assert!(
                st == StatusCode::SERVICE_UNAVAILABLE || st == StatusCode::CONFLICT,
                "{key}: {st} {body}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        panic!("{key}: no start succeeded");
    }
}

/// A started 3-node token-mode cluster, tenants `acme` and `beta`, an `acme` admin token
/// (with `leaf_echo` deployed) and a `beta` admin token.
struct Fx {
    hs: Vec<ServerHandle>,
    acme: (String, String),
    beta: (String, String),
    _dir: tempfile::TempDir,
}

async fn fixture(cluster_id: &str) -> Fx {
    let dir = tmp();
    let mut cfgs = static_cluster(dir.path(), 3, PARTITIONS, cluster_id);
    for c in &mut cfgs {
        c.auth.mode = AuthMode::Token;
    }
    let hs = start_all(&cfgs).await;
    assert!(
        eventually(START_T, || {
            let a = assignments(&hs[0]);
            a.len() == usize::from(PARTITIONS) && a.iter().all(|x| x.2 != 0)
        })
        .await,
        "partitions without a leader"
    );
    tenants(&hs, &["acme", "beta"]).await;
    let acme = put_token(&hs, &[Scope::Admin], Some("acme")).await;
    let beta = put_token(&hs, &[Scope::Admin], Some("beta")).await;
    Api::new(&hs[0]).deploy(&acme.1, "child-leaf").await;
    Fx {
        hs,
        acme,
        beta,
        _dir: dir,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn tenant_isolation_through_any_node() {
    let fx = fixture("p14-int-isolation").await;
    let mut runs = Vec::new();
    for (i, h) in fx.hs.iter().enumerate() {
        runs.push(Api::new(h).start_ok(&fx.acme.1, &format!("iso-{i}")).await);
    }
    for h in &fx.hs {
        let api = Api::new(h);
        for r in &runs {
            let (st, body) = api.get(&fx.beta.1, &format!("/v1/runs/{r}")).await;
            assert_eq!(st, StatusCode::NOT_FOUND, "beta saw acme's run {r}: {body}");
            let (st, body) = api.get(&fx.acme.1, &format!("/v1/runs/{r}")).await;
            assert_eq!(st, StatusCode::OK, "acme lost its run {r}: {body}");
        }
        let (st, body) = api.get(&fx.beta.1, "/v1/runs").await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert!(
            body["runs"].as_array().is_some_and(Vec::is_empty),
            "beta's list shows acme runs: {body}"
        );
        let (st, body) = api.get(&fx.acme.1, "/v1/runs").await;
        assert_eq!(st, StatusCode::OK, "{body}");
        let listed = body["runs"].as_array().expect("runs");
        for r in &runs {
            assert!(
                listed.iter().any(|x| x["run_id"] == *r),
                "acme's list misses {r}: {body}"
            );
        }
        assert!(
            listed
                .iter()
                .all(|x| !x["workflow"].as_str().unwrap_or("").contains('/')),
            "a tenant sees qualified names: {body}"
        );
    }
    p12::stop_all(fx.hs).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn revoke_mid_traffic() {
    let fx = fixture("p14-int-revoke").await;
    let (id, bearer) = put_token(&fx.hs, &[Scope::Admin], Some("acme")).await;
    for h in &fx.hs {
        let (st, body) = Api::new(h).get(&bearer, "/v1/runs").await;
        assert_eq!(st, StatusCode::OK, "{body}");
    }
    let meta = fx.hs[0].meta();
    let version = meta
        .view()
        .read(|s| s.token(&id).map(|t| t.version))
        .expect("token record");
    let res = meta
        .propose(MetaCommand::Delete {
            key: MetaKey::Token(id.clone()),
            expected_version: version,
        })
        .await
        .expect("delete");
    assert!(matches!(res, MetaResult::Ok { .. }), "{res:?}");
    for h in &fx.hs {
        let api = Api::new(h);
        let mut last = StatusCode::OK;
        for _ in 0..30 {
            last = api.get(&bearer, "/v1/runs").await.0;
            if last == StatusCode::UNAUTHORIZED {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(
            last,
            StatusCode::UNAUTHORIZED,
            "a revoked token still answers {last} on {}",
            api.base
        );
    }
    // Other tokens are unaffected.
    let (st, _) = Api::new(&fx.hs[1]).get(&fx.acme.1, "/v1/runs").await;
    assert_eq!(st, StatusCode::OK);
    p12::stop_all(fx.hs).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn suspend_mid_traffic() {
    let fx = fixture("p14-int-suspend").await;
    let before = Api::new(&fx.hs[0])
        .start_ok(&fx.acme.1, "pre-suspend")
        .await;
    set_suspended(&fx.hs, "acme", true).await;
    for (i, h) in fx.hs.iter().enumerate() {
        let (st, body) = Api::new(h).start(&fx.acme.1, &format!("held-{i}")).await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(
            body["error"]["details"]["reason"], "tenant_suspended",
            "{body}"
        );
        // Reads still work, and beta is unaffected.
        let (st, _) = Api::new(h)
            .get(&fx.acme.1, &format!("/v1/runs/{before}"))
            .await;
        assert_eq!(st, StatusCode::OK);
        let (st, body) = Api::new(h).start(&fx.beta.1, &format!("beta-{i}")).await;
        assert_ne!(st, StatusCode::FORBIDDEN, "{body}");
    }
    set_suspended(&fx.hs, "acme", false).await;
    for (i, h) in fx.hs.iter().enumerate() {
        Api::new(h)
            .start_ok(&fx.acme.1, &format!("resumed-{i}"))
            .await;
    }
    p12::stop_all(fx.hs).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn url_encoded_tenant_queue_names() {
    let fx = fixture("p14-int-queue-names").await;
    let api = Api::new(&fx.hs[0]);
    for name in ["beta%2Fq", "acme%2Fq", "..%2Fbeta%2Fq", "beta%252Fq"] {
        let (st, body) = api
            .get(&fx.acme.1, &format!("/v1/queues/{name}/policy"))
            .await;
        assert!(
            st.is_client_error(),
            "acme addressing {name}: {st} {body} (a tenant never sends qualified names)"
        );
    }
    let (st, body) = api.get(&fx.acme.1, "/v1/queues/q/policy").await;
    assert!(!st.is_server_error(), "{st} {body}");
    p12::stop_all(fx.hs).await;
}
