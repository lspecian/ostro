//! 14-26: regression tests for the fixes made while integrating Phase 14.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

mod common;

use ostro_api::auth::{self, Principal, ScopeSet};
use ostro_api::phase8::validate_resource_name;
use ostro_api::phase14::TenantPatch;

/// 14-02/14-01 DTO: an absent field must not serialize as `null` (the server reads `null` as
/// "clear the quota").
#[test]
fn tenant_patch_omits_absent_fields() {
    let v = serde_json::to_value(TenantPatch::default()).expect("json");
    assert_eq!(v, serde_json::json!({}));
    let p = TenantPatch {
        weight: Some(Some(3)),
        max_concurrency: Some(None),
        ..TenantPatch::default()
    };
    let v = serde_json::to_value(&p).expect("json");
    assert_eq!(v, serde_json::json!({"weight": 3, "max_concurrency": null}));
    let back: TenantPatch = serde_json::from_value(v).expect("round trip");
    assert_eq!(back, p);
}

/// 14-15/14-26: a system principal addresses tenant schedules and webhooks by `<t>/<name>`;
/// a tenant principal (and everyone for other kinds) never may.
#[tokio::test]
async fn qualified_schedule_and_webhook_names_for_system_principals_only() {
    let system = Principal::token("otk_bbbbbbbbbbbbbbbb", None, ScopeSet::admin());
    for kind in ["schedule", "webhook"] {
        let ok = auth::scope(system.clone(), async {
            validate_resource_name(kind, "acme/nightly")
        })
        .await;
        assert!(ok.is_ok(), "{kind}: {ok:?}");
        for bad in ["a/b/c", "/x", "x/", "acme/we ird"] {
            let r = auth::scope(system.clone(), async { validate_resource_name(kind, bad) }).await;
            assert!(r.is_err(), "{kind} {bad}");
        }
        let tenant = Principal::token(
            "otk_aaaaaaaaaaaaaaaa",
            Some("acme".into()),
            ScopeSet::admin(),
        );
        let r = auth::scope(tenant, async {
            validate_resource_name(kind, "acme/nightly")
        })
        .await;
        assert!(
            r.is_err(),
            "{kind}: a tenant principal sent a qualified name"
        );
        assert!(
            validate_resource_name(kind, "acme/nightly").is_err(),
            "{kind}: no principal"
        );
    }
    // The server's own principal (public `/hooks/{name}`) never takes a '/'.
    let r = auth::scope(Principal::system(), async {
        validate_resource_name("webhook", "a/b")
    })
    .await;
    assert!(r.is_err());
    // Other kinds never take a '/'.
    let r = auth::scope(system, async { validate_resource_name("queue", "a/b") }).await;
    assert!(r.is_err());
}

/// 14-26b (D-P14-48 x D-P14-13): an upload that replaces a module under `ostro dev
/// --ephemeral` is audited as `module.upload` with `details.replaced = "true"` and the
/// previous module; a plain upload carries neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn audit_records_a_dev_ephemeral_replacement() {
    use common::{TestServer, guest_wasm};
    use ostro_server::config::ServerConfig;
    use sha2::{Digest, Sha256};
    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
    let dir = common::tmpfs_dir();
    let mut cfg = ServerConfig::dev_defaults();
    cfg.api.listen = "127.0.0.1:0".parse().expect("addr");
    cfg.node.data_dir = dir.path().to_path_buf();
    cfg.node.ephemeral = true;
    cfg.node.partitions = 4;
    let mut s = TestServer::start_cfg(cfg, Some(dir)).await;
    s.wait_ready(std::time::Duration::from_secs(30)).await;
    let (a, b) = (guest_wasm("conf-rust"), guest_wasm("conf-rust-v2"));
    let mut shas = Vec::new();
    for w in [&a, &b] {
        let sha = hex(&Sha256::digest(w));
        let r = s
            .http
            .put(s.url(&format!("/v1/modules/{sha}?language=rust")))
            .header("content-type", "application/wasm")
            .body(w.clone())
            .send()
            .await
            .expect("PUT module");
        assert!(r.status().is_success(), "{}", r.status());
        shas.push(sha);
    }
    let (st, v) = s.get_json("/v1/audit?action=module.upload&limit=100").await;
    assert_eq!(st, 200, "{v}");
    let recs = v["records"].as_array().expect("records");
    assert_eq!(recs.len(), 2, "{v}");
    let (first, second) = (&recs[0], &recs[1]);
    assert!(first["details"].get("replaced").is_none(), "{first}");
    assert_eq!(second["details"]["replaced"], "true", "{second}");
    assert_eq!(
        second["details"]["previous_module"],
        shas[0].as_str(),
        "{second}"
    );
    s.shutdown().await;
}
