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
//!
//! 14-26b adds the deferred scenarios:
//!
//! 5. `audit_cluster_view`: 30 audited actions spread over the nodes are each on their ingress
//!    node's journal once and `GET /v1/audit` from every node returns them once, in order;
//!    every journal verifies.
//! 6. `fairness_across_partitions`: weights 1:3 and a concurrency cap hold across partitions
//!    led by different nodes (tolerant bounds, per-node shares).
//! 7. `signed_everywhere`: unsigned uploads are 403 through every node, signed ones work
//!    through any node; `enforcement_during_uploads`: enforcement switched on while uploads
//!    are in flight leaves no unsigned module activatable.
//! 8. `audit_stall_one_node` (failpoints): a stalled audit writer on node 2 fails only node
//!    2's audited requests closed.
//! 9. `audit_full_table`: the D-P14-13 table against the real implementation, one record per
//!    action, none for reads/starts/signals; `audit_records_dev_ephemeral_replacement` for
//!    `details.replaced`.
//! 10. `kafka_tenant_trigger_quota_and_suspension` (feature `kafka`, SKIPs without a broker).
//! 11. `shutdown_under_tenant_traffic`: a controlled shutdown of one node during tenant
//!     traffic does not stall the other partitions.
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
use ostro_server::config::{AuthMode, ServerConfig};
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

    async fn req(
        &self,
        bearer: &str,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut rb = self
            .http
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(bearer);
        if let Some(b) = body {
            rb = rb.json(&b);
        }
        let r = tokio::time::timeout(Duration::from_secs(60), rb.send())
            .await
            .expect("request timed out")
            .expect("request");
        let st = r.status();
        (st, r.json().await.unwrap_or(Value::Null))
    }

    /// Every audit record matching `filter` (all pages).
    async fn audit_records(&self, bearer: &str, filter: &str) -> Vec<Value> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..200 {
            let mut q = format!("/v1/audit?limit=500&{filter}");
            if let Some(c) = &cursor {
                q.push_str(&format!("&cursor={c}"));
            }
            let (st, page) = self.get(bearer, &q).await;
            assert_eq!(st, StatusCode::OK, "{q}: {page}");
            assert_eq!(page["partial_nodes"], json!([]), "{page}");
            out.extend(page["records"].as_array().expect("records").iter().cloned());
            match page["cursor"].as_str() {
                Some(c) => cursor = Some(c.to_owned()),
                None => return out,
            }
        }
        panic!("audit paging does not end");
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
    fixture_with(cluster_id, |_| {}).await
}

async fn fixture_with(cluster_id: &str, tweak: impl Fn(&mut ServerConfig)) -> Fx {
    let dir = tmp();
    let mut cfgs = static_cluster(dir.path(), 3, PARTITIONS, cluster_id);
    for c in &mut cfgs {
        c.auth.mode = AuthMode::Token;
        tweak(c);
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

// ---------------------------------------------------------------------------------
// 14-26b: the deferred scenarios
// ---------------------------------------------------------------------------------

async fn patch_tenant(hs: &[ServerHandle], id: &str, f: impl FnOnce(&mut Tenant)) {
    let meta = hs[0].meta();
    let cur = meta
        .view()
        .read(|s| s.tenant(id).cloned())
        .expect("tenant record");
    let mut t = cur.value;
    f(&mut t);
    let want = t.clone();
    propose(
        meta,
        MetaKey::Tenant(id.into()),
        MetaRecord::Tenant(t),
        Some(cur.version),
    )
    .await;
    all_nodes(hs, "tenant record", |h| {
        h.meta()
            .view()
            .read(|s| s.tenant(id).is_some_and(|t| t.value == want))
    })
    .await;
    // The quota view follows the metadata watch.
    tokio::time::sleep(Duration::from_millis(700)).await;
}

fn audit_dirs(hs: &[ServerHandle]) -> Vec<std::path::PathBuf> {
    hs.iter().map(|h| h.data_dir().join("audit")).collect()
}

fn verify_journals(dirs: &[std::path::PathBuf]) {
    for d in dirs {
        ostro_server::audit::verify::verify_dir(d)
            .unwrap_or_else(|e| panic!("journal {} does not verify: {e:?}", d.display()));
    }
}

fn record_key(r: &Value) -> (u64, u64, u64) {
    (
        r["ts_ms"].as_u64().expect("ts"),
        r["node"].as_u64().expect("node"),
        r["seq"].as_u64().expect("seq"),
    )
}

/// 30 audited actions over three ingress nodes: each is on its ingress node's journal once
/// and every node's `GET /v1/audit` answers the same list, once each, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn audit_cluster_view() {
    let fx = fixture("p14-int-audit-view").await;
    let (sys_id, sys) = put_token(&fx.hs, &[Scope::Admin], None).await;
    let apis: Vec<Api> = fx.hs.iter().map(Api::new).collect();
    let mut targets = Vec::new();
    for i in 0..30usize {
        let name = format!("view-q{i}");
        let verb = if i % 2 == 0 { "pause" } else { "resume" };
        let (st, v) = apis[i % 3]
            .req(
                &sys,
                reqwest::Method::POST,
                &format!("/v1/queues/{name}/{verb}"),
                Some(json!({})),
            )
            .await;
        assert!(
            !st.is_server_error(),
            "{verb} {name} via node {}: {st} {v}",
            i % 3 + 1
        );
        targets.push((name, i % 3 + 1));
    }
    let filter = format!("actor={sys_id}");
    let mut lists = Vec::new();
    for api in &apis {
        let recs = api.audit_records(&sys, &filter).await;
        let keys: Vec<_> = recs.iter().map(record_key).collect();
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(keys, sorted, "merged in (ts_ms, node, seq) order");
        lists.push(recs);
    }
    assert_eq!(lists[0], lists[1]);
    assert_eq!(lists[0], lists[2]);
    let recs = &lists[0];
    assert_eq!(recs.len(), 30, "30 actions, 30 records: {recs:#?}");
    for (name, node) in &targets {
        let hits: Vec<_> = recs
            .iter()
            .filter(|r| r["target"] == name.as_str())
            .collect();
        assert_eq!(hits.len(), 1, "{name} recorded {} times", hits.len());
        assert_eq!(hits[0]["node"], *node as u64, "{name} on its ingress node");
    }
    let dirs = audit_dirs(&fx.hs);
    p12::stop_all(fx.hs).await;
    verify_journals(&dirs);
}

impl Api {
    async fn start_burn(&self, bearer: &str, key: &str, ms: u64) -> String {
        for _ in 0..100 {
            let (st, body) = self
                .req(
                    bearer,
                    reqwest::Method::POST,
                    "/v1/workflows/cpu-burn/runs",
                    Some(json!({ "input": { "ms": ms }, "idempotency_key": key })),
                )
                .await;
            if st.is_success() {
                return body["run_id"].as_str().expect("run_id").to_owned();
            }
            assert!(
                st == StatusCode::SERVICE_UNAVAILABLE || st == StatusCode::CONFLICT,
                "{key}: {st} {body}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("{key}: no start succeeded");
    }

    /// The `started_ms` a completed `cpu-burn` run reports.
    async fn burn_started(&self, bearer: &str, run: &str) -> u64 {
        for _ in 0..1500 {
            let (_, b) = self.get(bearer, &format!("/v1/runs/{run}")).await;
            match b["status"].as_str() {
                Some("completed") => return b["result"]["started_ms"].as_u64().expect("started"),
                Some("failed" | "cancelled" | "terminated" | "timed_out") => {
                    panic!("run {run} ended badly: {b}")
                }
                _ => tokio::time::sleep(Duration::from_millis(40)).await,
            }
        }
        panic!("run {run} did not complete");
    }
}

/// Weights 1:3 for two saturated tenants on partitions led by different nodes (one executor
/// slot per node, 1 s activations so the backlog outlives the start burst): beta's share of
/// the first 80 grants is near 3/4 (tolerant bounds [0.62, 0.9]).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "cross-partition weighted fairness is deferred to 1.x (user decision 2026-12-04); share flakes to 0.60 on hosted runners"]
async fn fairness_across_partitions() {
    let fx = fixture_with("p14-int-fairness", |c| c.executor.slots = 1).await;
    let leaders: std::collections::BTreeSet<u64> =
        assignments(&fx.hs[0]).iter().map(|a| a.2).collect();
    assert!(
        leaders.len() >= 2,
        "partitions led by one node only: {leaders:?}"
    );
    let api0 = Api::new(&fx.hs[0]);
    api0.deploy(&fx.acme.1, "cpu-burn").await;
    api0.deploy(&fx.beta.1, "cpu-burn").await;
    patch_tenant(&fx.hs, "acme", |t| t.weight = Some(1)).await;
    patch_tenant(&fx.hs, "beta", |t| t.weight = Some(3)).await;

    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(12));
    let mut set = tokio::task::JoinSet::new();
    for i in 0..60usize {
        for (t, bearer) in [("acme", &fx.acme.1), ("beta", &fx.beta.1)] {
            let (api, bearer, gate) = (
                Api::new(&fx.hs[i % 3]),
                bearer.clone(),
                std::sync::Arc::clone(&gate),
            );
            set.spawn(async move {
                let _p = gate.acquire().await.expect("permit");
                let id = api
                    .start_burn(&bearer, &format!("fair-{t}-{i}"), 1000)
                    .await;
                (t, bearer, id)
            });
        }
    }
    let mut runs = Vec::new();
    while let Some(r) = set.join_next().await {
        runs.push(r.expect("start task"));
    }
    // The earliest completions are the earliest grants (equal activation lengths).
    let mut done: std::collections::BTreeMap<String, (u64, &str)> =
        std::collections::BTreeMap::new();
    let t0 = std::time::Instant::now();
    while done.len() < 80 {
        assert!(
            t0.elapsed() < Duration::from_secs(120),
            "only {} runs completed",
            done.len()
        );
        for (t, bearer, id) in &runs {
            if done.contains_key(id) {
                continue;
            }
            let (_, b) = api0.get(bearer, &format!("/v1/runs/{id}")).await;
            match b["status"].as_str() {
                Some("completed") => {
                    done.insert(
                        id.clone(),
                        (b["result"]["started_ms"].as_u64().expect("started"), t),
                    );
                }
                Some("failed" | "cancelled" | "terminated" | "timed_out") => {
                    panic!("run {id} ended badly: {b}")
                }
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let mut starts: Vec<(u64, &str)> = done.values().copied().collect();
    starts.sort_unstable();
    // The first ~20 grants alternate (the queues are shallow while the starts still arrive);
    // the weighted selection then repays acme's early share, so the share is judged over the
    // first 80 grants (beta still has a backlog at that point).
    let window = &starts[..80];
    println!(
        "grant order: {}",
        window
            .iter()
            .map(|(_, t)| &t[..1])
            .collect::<Vec<_>>()
            .join("")
    );
    let b = window.iter().filter(|(_, t)| *t == "beta").count() as f64 / window.len() as f64;
    println!("beta share of the first 80 grants: {b:.3} (want 0.75)");
    assert!(
        (0.62..=0.9).contains(&b),
        "beta share {b:.3} outside [0.62, 0.9]"
    );
    p12::stop_all(fx.hs).await;
}

/// A tenant's `max_concurrency` of 2 holds across partitions led by different nodes: the sum
/// of the per-node leased counts stays within the leadership-share rounding (cap + nodes - 1).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cap_across_partitions() {
    let fx = fixture_with("p14-int-cap", |c| c.executor.slots = 4).await;
    let api0 = Api::new(&fx.hs[0]);
    api0.deploy(&fx.acme.1, "cpu-burn").await;
    patch_tenant(&fx.hs, "acme", |t| t.max_concurrency = Some(2)).await;
    let flows: Vec<_> = fx
        .hs
        .iter()
        .map(|h| std::sync::Arc::clone(&h.p7().flow))
        .collect();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sampler = {
        let stop = std::sync::Arc::clone(&stop);
        tokio::spawn(async move {
            let mut max = 0usize;
            while !stop.load(std::sync::atomic::Ordering::Acquire) {
                let n: usize = flows
                    .iter()
                    .map(|f| f.tenants().running("acme") as usize)
                    .sum();
                max = max.max(n);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            max
        })
    };
    let mut ids = Vec::new();
    for i in 0..12usize {
        ids.push(
            Api::new(&fx.hs[i % 3])
                .start_burn(&fx.acme.1, &format!("cap-{i}"), 150)
                .await,
        );
    }
    for id in &ids {
        api0.burn_started(&fx.acme.1, id).await;
    }
    stop.store(true, std::sync::atomic::Ordering::Release);
    let max = sampler.await.expect("sampler");
    println!("max leased activations of acme across the nodes: {max} (cap 2)");
    assert!(max >= 1, "the sampler saw no lease");
    assert!(
        max <= 2 + 2,
        "cap 2 exceeded the per-node share rounding: {max}"
    );
    p12::stop_all(fx.hs).await;
}

// ---- signed modules ----

use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use ostro_meta::ext::get_security_policy;
use sha2::{Digest, Sha256};

/// A minisign (`Ed`) signer.
struct Mini {
    kp: Ed25519KeyPair,
    key_id: [u8; 8],
}

impl Mini {
    fn new(key_id: [u8; 8]) -> Self {
        let doc = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).expect("keygen");
        Self {
            kp: Ed25519KeyPair::from_pkcs8(doc.as_ref()).expect("pkcs8"),
            key_id,
        }
    }

    fn public(&self) -> String {
        let mut bin = b"Ed".to_vec();
        bin.extend_from_slice(&self.key_id);
        bin.extend_from_slice(self.kp.public_key().as_ref());
        B64.encode(bin)
    }

    fn sign(&self, blob: &[u8]) -> String {
        let sig = self.kp.sign(blob);
        let mut bin = b"Ed".to_vec();
        bin.extend_from_slice(&self.key_id);
        bin.extend_from_slice(sig.as_ref());
        let tc = "timestamp:1700000000\tfile:module.wasm";
        let mut global = sig.as_ref().to_vec();
        global.extend_from_slice(tc.as_bytes());
        format!(
            "untrusted comment: ostro test\n{}\ntrusted comment: {tc}\n{}\n",
            B64.encode(bin),
            B64.encode(self.kp.sign(&global).as_ref())
        )
    }
}

fn sha_hex(wasm: &[u8]) -> String {
    hex(&Sha256::digest(wasm))
}

impl Api {
    async fn upload_signed(
        &self,
        bearer: &str,
        wasm: &[u8],
        sigs: &[String],
    ) -> (StatusCode, Value) {
        let mut rb = self
            .http
            .put(format!("{}/v1/modules/{}", self.base, sha_hex(wasm)))
            .bearer_auth(bearer)
            .header("content-type", "application/wasm")
            .body(wasm.to_vec());
        for s in sigs {
            rb = rb.header("ostro-module-signature", B64.encode(s.as_bytes()));
        }
        let r = rb.send().await.expect("PUT module");
        let st = r.status();
        (st, r.json().await.unwrap_or(Value::Null))
    }

    async fn add_key(&self, bearer: &str, public: &str) {
        let (st, v) = self
            .req(
                bearer,
                reqwest::Method::POST,
                "/v1/security/modules/keys",
                Some(json!({"alg": "", "key_id": "auto", "public_key": public, "tenant": null})),
            )
            .await;
        assert_eq!(st, StatusCode::OK, "add key: {v}");
    }

    async fn require_signed(&self, bearer: &str, on: bool) {
        let (st, v) = self
            .req(
                bearer,
                reqwest::Method::PUT,
                "/v1/security/modules/policy",
                Some(json!({"require_signed_modules": on})),
            )
            .await;
        assert_eq!(st, StatusCode::OK, "policy {on}: {v}");
    }

    async fn activate(&self, bearer: &str, wf: &str, version: u32) -> (StatusCode, Value) {
        self.req(
            bearer,
            reqwest::Method::PUT,
            &format!("/v1/workflows/{wf}/active"),
            Some(json!({ "version": version })),
        )
        .await
    }
}

fn reason_of(v: &Value) -> &str {
    v["error"]["details"]["reason"].as_str().unwrap_or("")
}

fn has_module(h: &ServerHandle, wasm: &[u8]) -> bool {
    let s: [u8; 32] = Sha256::digest(wasm).into();
    h.meta().view().read(|m| m.module(&s).is_some())
}

async fn policy_everywhere(hs: &[ServerHandle], on: bool) {
    all_nodes(hs, "module policy", |h| {
        h.meta().view().read(|s| {
            s.cluster()
                .and_then(|c| get_security_policy(&c.value.ext).ok().flatten())
                .is_some_and(|p| p.require_signed_modules == on)
        })
    })
    .await;
}

/// Enforcement on: unsigned uploads are 403 `signature_required` through every node and store
/// nothing; signed uploads through any node are accepted and activatable through any node.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn signed_everywhere() {
    let fx = fixture("p14-int-signed").await;
    let (_, sys) = put_token(&fx.hs, &[Scope::Admin], None).await;
    let apis: Vec<Api> = fx.hs.iter().map(Api::new).collect();
    let m = Mini::new(*b"ostro-m1");
    apis[0].add_key(&sys, &m.public()).await;
    apis[1].require_signed(&sys, true).await;
    policy_everywhere(&fx.hs, true).await;

    let smoke = guest_wasm("smoke");
    for api in &apis {
        let (st, v) = api.upload_signed(&sys, &smoke, &[]).await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "unsigned through {}: {v}",
            api.base
        );
        assert_eq!(reason_of(&v), "signature_required", "{v}");
    }
    for h in &fx.hs {
        assert!(!has_module(h, &smoke), "a rejected upload left a record");
    }
    // Signed through a different node each, then activated through a different node each.
    let versions = ["p10-replay-v1", "p10-replay-v2", "p10-replay-v3"];
    for (i, g) in versions.iter().enumerate() {
        let w = guest_wasm(g);
        let (st, v) = apis[i % 3].upload_signed(&sys, &w, &[m.sign(&w)]).await;
        assert!(
            st.is_success(),
            "signed {g} via node {}: {st} {v}",
            i % 3 + 1
        );
    }
    for (i, version) in [2u32, 3, 1].into_iter().enumerate() {
        let (st, v) = apis[(i + 1) % 3]
            .activate(&sys, "replay_demo", version)
            .await;
        assert_eq!(
            st,
            StatusCode::OK,
            "activate v{version} via node {}: {v}",
            (i + 1) % 3 + 1
        );
    }
    p12::stop_all(fx.hs).await;
}

/// Enforcement switched on while 22 unsigned uploads race through the three nodes: afterwards
/// no module that got in can be activated (non-active versions answer 403), and once the
/// policy is visible everywhere a new unsigned upload is refused through every node.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn enforcement_during_uploads() {
    let fx = fixture("p14-int-enforce-race").await;
    let (_, sys) = put_token(&fx.hs, &[Scope::Admin], None).await;
    let m = Mini::new(*b"ostro-m2");
    Api::new(&fx.hs[0]).add_key(&sys, &m.public()).await;
    let guests = [
        "smoke",
        "signals",
        "trivial-steps",
        "timeouts",
        "tokens",
        "cpu-burn",
        "det-basic",
        "sdk-basic",
        "p10-replay-v1",
        "p10-replay-v2",
        "p10-replay-v3",
    ];
    let mut set = tokio::task::JoinSet::new();
    for (i, g) in guests.iter().chain(guests.iter()).enumerate() {
        let api = Api::new(&fx.hs[i % 3]);
        let (sys, wasm) = (sys.clone(), guest_wasm(g));
        set.spawn(async move {
            tokio::time::sleep(Duration::from_millis(15 * i as u64)).await;
            let (st, v) = api.upload_signed(&sys, &wasm, &[]).await;
            (st, reason_of(&v).to_owned())
        });
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    Api::new(&fx.hs[1]).require_signed(&sys, true).await;
    policy_everywhere(&fx.hs, true).await;
    let mut accepted = 0;
    while let Some(r) = set.join_next().await {
        let (st, reason) = r.expect("upload task");
        match st {
            s if s.is_success() => accepted += 1,
            StatusCode::FORBIDDEN => assert_eq!(reason, "signature_required"),
            other => panic!("upload answered {other}"),
        }
    }
    println!(
        "{accepted} of {} uploads got in before the switch",
        guests.len() * 2
    );
    // Fresh unsigned uploads: refused through every node.
    let fresh = guest_wasm("sdk-basic-v2");
    for h in &fx.hs {
        let (st, v) = Api::new(h).upload_signed(&sys, &fresh, &[]).await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{v}");
    }
    assert!(fx.hs.iter().all(|h| !has_module(h, &fresh)));
    // No unsigned module is activatable: every non-active version of every workflow.
    let (st, list) = Api::new(&fx.hs[2]).get(&sys, "/v1/workflows").await;
    assert_eq!(st, StatusCode::OK, "{list}");
    let mut checked = 0;
    for w in list["workflows"].as_array().expect("workflows") {
        let name = w["name"].as_str().expect("name");
        if name.contains('/') {
            continue; // acme's own fixture workflow
        }
        for v in w["versions"].as_array().expect("versions") {
            let version = v["version"].as_u64().expect("version") as u32;
            if w["active_version"] == version {
                continue;
            }
            for h in &fx.hs {
                let (st, body) = Api::new(h).activate(&sys, name, version).await;
                assert_eq!(
                    st,
                    StatusCode::FORBIDDEN,
                    "{name}@{version} activatable: {body}"
                );
                assert_eq!(reason_of(&body), "signature_required", "{body}");
            }
            checked += 1;
        }
    }
    println!("{checked} non-active unsigned versions checked");
    p12::stop_all(fx.hs).await;
}

// ---- audit stall (failpoints) ----

/// The audit writer of node 2 is stalled (`audit::writer_stall` = `return(/node2/)` matches
/// the writer by its journal path): node 2's audited requests are 503 `audit_unavailable`
/// and do not execute; nodes 1 and 3 and node 2's reads are unaffected; node 2 recovers.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn audit_stall_one_node() {
    let _fs = fail::FailScenario::setup();
    let fx = fixture_with("p14-int-audit-stall", |c| {
        c.audit.reserve_timeout = Duration::from_millis(300).into();
    })
    .await;
    let (sys_id, sys) = put_token(&fx.hs, &[Scope::Admin], None).await;
    let apis: Vec<Api> = fx.hs.iter().map(Api::new).collect();
    let pause = |q: &str| (reqwest::Method::POST, format!("/v1/queues/{q}/pause"));
    fail::cfg("audit::writer_stall", "return(/node2/)").expect("cfg");
    tokio::time::sleep(Duration::from_millis(300)).await;
    for (i, api) in apis.iter().enumerate() {
        let (m, path) = pause(&format!("stall-{}", i + 1));
        let (st, v) = api.req(&sys, m, &path, Some(json!({}))).await;
        if i == 1 {
            assert_eq!(
                st,
                StatusCode::SERVICE_UNAVAILABLE,
                "node 2 must fail closed: {v}"
            );
            assert_eq!(reason_of(&v), "audit_unavailable", "{v}");
        } else {
            assert!(st.is_success(), "node {} unaffected: {st} {v}", i + 1);
        }
    }
    let (st, _) = apis[1].get(&sys, "/v1/runs?limit=5").await;
    assert_eq!(st, StatusCode::OK, "reads on the stalled node still answer");
    fail::remove("audit::writer_stall");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (m, path) = pause("stall-after");
    let (st, v) = apis[1].req(&sys, m, &path, Some(json!({}))).await;
    assert!(st.is_success(), "node 2 recovers: {st} {v}");
    let recs = apis[0]
        .audit_records(&sys, &format!("actor={sys_id}"))
        .await;
    let mut targets: Vec<&str> = recs.iter().filter_map(|r| r["target"].as_str()).collect();
    targets.sort_unstable();
    assert_eq!(
        targets,
        ["stall-1", "stall-3", "stall-after"],
        "the refused request was not executed or recorded: {recs:#?}"
    );
    p12::stop_all(fx.hs).await;
}

// ---- the D-P14-13 table, shutdown ----

impl Mini {
    fn id(&self) -> String {
        self.key_id
            .iter()
            .rev()
            .map(|b| format!("{b:02X}"))
            .collect()
    }
}

/// One step of `audit_full_table`: the call must not be a server error, and (unless
/// `record` is false) exactly one record of `action` is expected for it.
fn step(exp: &mut Vec<String>, action: &str, r: &(StatusCode, Value)) {
    assert!(!r.0.is_server_error(), "{action}: {} {}", r.0, r.1);
    println!("{action}: {}", r.0);
    exp.push(action.to_owned());
}

/// D-P14-13 against the real implementation on a cluster node: every audited action in the
/// table leaves exactly one record on its ingress node (in call order), and reads, starts and
/// signals leave none. (The dev-ephemeral `details.replaced` record is
/// `p14_regressions::audit_records_a_dev_ephemeral_replacement`; worker, cluster-admin and
/// backup actions are covered by the guard sweep `audit_log::every_audited_method_*`.)
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn audit_full_table() {
    use reqwest::Method as M;
    let fx = fixture("p14-int-audit-table").await;
    let (sys_id, sys) = put_token(&fx.hs, &[Scope::Admin], None).await;
    let api = Api::new(&fx.hs[0]);
    let mut exp: Vec<String> = Vec::new();
    let leaf = guest_wasm("child-leaf");
    let smoke = guest_wasm("smoke");
    let m = Mini::new(*b"ostro-m3");

    // deploy / upload (incl. rejected signatures), attach signatures, activate.
    let r = api.upload_signed(&sys, &leaf, &[]).await;
    step(&mut exp, "module.upload", &r);
    let r = api
        .req(
            &sys,
            M::PUT,
            "/v1/workflows/leaf_echo/active",
            Some(json!({"version": 1})),
        )
        .await;
    step(&mut exp, "workflow.activate", &r);
    let r = api
        .req(
            &sys,
            M::POST,
            "/v1/security/modules/keys",
            Some(json!({"alg": "", "key_id": "auto", "public_key": m.public(), "tenant": null})),
        )
        .await;
    step(&mut exp, "security.key.add", &r);
    let r = api
        .req(
            &sys,
            M::PUT,
            "/v1/security/modules/policy",
            Some(json!({"require_signed_modules": true})),
        )
        .await;
    step(&mut exp, "security.policy.set", &r);
    let r = api.upload_signed(&sys, &smoke, &[]).await;
    assert_eq!(r.0, StatusCode::FORBIDDEN, "{}", r.1);
    step(&mut exp, "module.upload", &r);
    let r = api.upload_signed(&sys, &smoke, &[m.sign(&smoke)]).await;
    step(&mut exp, "module.upload", &r);
    let r = api
        .req(
            &sys,
            M::POST,
            &format!("/v1/modules/{}/signatures", sha_hex(&leaf)),
            Some(json!({"signatures": [B64.encode(m.sign(&leaf).as_bytes())]})),
        )
        .await;
    step(&mut exp, "module.signatures.attach", &r);
    let r = api
        .req(
            &sys,
            M::DELETE,
            &format!("/v1/security/modules/keys/{}", m.id()),
            None,
        )
        .await;
    step(&mut exp, "security.key.remove", &r);
    let r = api
        .req(
            &sys,
            M::PUT,
            "/v1/security/modules/policy",
            Some(json!({"require_signed_modules": false})),
        )
        .await;
    step(&mut exp, "security.policy.set", &r);

    // tenants.
    let r = api
        .req(&sys, M::POST, "/v1/tenants", Some(json!({"id": "t1"})))
        .await;
    step(&mut exp, "tenant.create", &r);
    let r = api
        .req(&sys, M::PATCH, "/v1/tenants/t1", Some(json!({"weight": 2})))
        .await;
    step(&mut exp, "tenant.update", &r);
    let r = api
        .req(&sys, M::POST, "/v1/tenants/t1/suspend", Some(json!({})))
        .await;
    step(&mut exp, "tenant.suspend", &r);
    let r = api
        .req(&sys, M::POST, "/v1/tenants/t1/resume", Some(json!({})))
        .await;
    step(&mut exp, "tenant.resume", &r);
    let r = api
        .req(&sys, M::POST, "/v1/tenants/t1/suspend", Some(json!({})))
        .await;
    step(&mut exp, "tenant.suspend", &r);
    let r = api.req(&sys, M::DELETE, "/v1/tenants/t1", None).await;
    step(&mut exp, "tenant.delete", &r);

    // tokens.
    let r = api
        .req(
            &sys,
            M::POST,
            "/v1/auth/tokens",
            Some(json!({"name": "ci", "scopes": ["deploy"], "tenant": "acme"})),
        )
        .await;
    let tok = r.1["info"]["id"].as_str().expect("token id").to_owned();
    step(&mut exp, "token.create", &r);
    let r = api
        .req(
            &sys,
            M::POST,
            &format!("/v1/auth/tokens/{tok}/rotate"),
            Some(json!({})),
        )
        .await;
    let tok = r.1["info"]["id"].as_str().unwrap_or(&tok).to_owned();
    step(&mut exp, "token.rotate", &r);
    let r = api
        .req(&sys, M::DELETE, &format!("/v1/auth/tokens/{tok}"), None)
        .await;
    step(&mut exp, "token.revoke", &r);

    // secrets, policies, queue / workflow controls.
    let r = api
        .req(
            &sys,
            M::PUT,
            "/v1/secrets/db-pass",
            Some(json!({"value": "x"})),
        )
        .await;
    step(&mut exp, "secret.set", &r);
    let r = api.req(&sys, M::DELETE, "/v1/secrets/db-pass", None).await;
    step(&mut exp, "secret.delete", &r);
    let r = api
        .req(&sys, M::PUT, "/v1/queues/tq/policy", Some(json!({})))
        .await;
    step(&mut exp, "queue.policy.set", &r);
    let r = api
        .req(
            &sys,
            M::PUT,
            "/v1/workflows/leaf_echo/policy",
            Some(json!({})),
        )
        .await;
    step(&mut exp, "workflow.policy.set", &r);
    for (verb, action) in [("pause", "queue.pause"), ("resume", "queue.resume")] {
        let r = api
            .req(
                &sys,
                M::POST,
                &format!("/v1/queues/tq/{verb}"),
                Some(json!({})),
            )
            .await;
        step(&mut exp, action, &r);
    }
    for (verb, action) in [("pause", "workflow.pause"), ("resume", "workflow.resume")] {
        let r = api
            .req(
                &sys,
                M::POST,
                &format!("/v1/workflows/leaf_echo/{verb}"),
                Some(json!({})),
            )
            .await;
        step(&mut exp, action, &r);
    }

    // Reads, starts and signals: no records. (acme's token; its run is then cancelled etc.
    // by the system token, each one record.)
    let run = Api::new(&fx.hs[1]).start_ok(&fx.acme.1, "table-run").await;
    for path in [
        "/v1/runs",
        "/v1/tenants",
        "/v1/auth/whoami",
        "/v1/security/modules/policy",
    ] {
        let (st, v) = api.get(&sys, path).await;
        assert_eq!(st, StatusCode::OK, "{path}: {v}");
    }
    let (st, _) = api.get(&fx.acme.1, &format!("/v1/runs/{run}")).await;
    assert_eq!(st, StatusCode::OK);
    let _ = Api::new(&fx.hs[2])
        .req(
            &fx.acme.1,
            M::POST,
            &format!("/v1/runs/{run}/signals/ping"),
            Some(json!({})),
        )
        .await;
    for (verb, action) in [
        ("cancel", "run.cancel"),
        ("terminate", "run.terminate"),
        ("retry", "run.retry"),
        ("pause", "run.pause"),
        ("resume", "run.resume"),
    ] {
        let r = api
            .req(
                &sys,
                M::POST,
                &format!("/v1/runs/{run}/{verb}"),
                Some(json!({})),
            )
            .await;
        step(&mut exp, action, &r);
    }

    let recs = api.audit_records(&sys, &format!("actor={sys_id}")).await;
    let got: Vec<&str> = recs.iter().filter_map(|r| r["action"].as_str()).collect();
    assert_eq!(
        got, exp,
        "one record per audited action, in order: {recs:#?}"
    );
    // The rejected upload is a denial, the others carry an outcome and the method.
    let denied: Vec<_> = recs
        .iter()
        .filter(|r| {
            r["outcome"]
                .as_str()
                .is_some_and(|o| o.starts_with("denied"))
        })
        .collect();
    assert_eq!(denied.len(), 1, "{denied:#?}");
    assert_eq!(denied[0]["action"], "module.upload");
    assert!(
        recs.iter()
            .all(|r| r["node"] == 1 && r["details"]["method"].is_string()),
        "{recs:#?}"
    );
    assert_eq!(
        recs.iter()
            .find(|r| r["action"] == "tenant.create")
            .map(|r| &r["target"]),
        Some(&json!("t1"))
    );
    let dirs = audit_dirs(&fx.hs);
    p12::stop_all(fx.hs).await;
    verify_journals(&dirs);
}

/// A controlled shutdown of node 3 during tenant traffic through nodes 1 and 2: no start
/// attempt hangs (every one answers within 2.5 s, below `replica_lag_max`), and the traffic
/// succeeds again on the two remaining nodes once the handoff is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn shutdown_under_tenant_traffic() {
    let fx = fixture("p14-int-shutdown").await;
    let mut hs = fx.hs;
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut tasks = Vec::new();
    for (n, node) in hs.iter().take(2).enumerate() {
        let (api, bearer, stop) = (
            Api::new(node),
            fx.acme.1.clone(),
            std::sync::Arc::clone(&stop),
        );
        tasks.push(tokio::spawn(async move {
            let mut log: Vec<(std::time::Instant, Duration, StatusCode)> = Vec::new();
            let mut i = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Acquire) {
                let t0 = std::time::Instant::now();
                let (st, _) = api.start(&bearer, &format!("shut-{n}-{i}")).await;
                log.push((t0, t0.elapsed(), st));
                i += 1;
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            log
        }));
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let h3 = hs.pop().expect("node 3");
    h3.shutdown().await.expect("controlled shutdown");
    let done = std::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(8)).await;
    stop.store(true, std::sync::atomic::Ordering::Release);
    let mut late_ok = 0;
    let mut worst = Duration::ZERO;
    for t in tasks {
        for (at, took, st) in t.await.expect("traffic task") {
            worst = worst.max(took);
            assert!(
                took < Duration::from_millis(2500),
                "a start attempt hung for {took:?} (status {st})"
            );
            assert!(
                st.is_success()
                    || st == StatusCode::SERVICE_UNAVAILABLE
                    || st == StatusCode::CONFLICT,
                "unexpected {st}"
            );
            if at > done + Duration::from_secs(5) {
                assert!(
                    st.is_success(),
                    "start still refused 5 s after the shutdown: {st}"
                );
                late_ok += 1;
            }
        }
    }
    println!("worst start attempt {worst:?}; {late_ok} successful starts after the handoff");
    assert!(late_ok >= 10, "traffic did not resume ({late_ok})");
    p12::stop_all(hs).await;
}
