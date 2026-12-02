//! 14-26: regression tests for the fixes made while integrating Phase 14.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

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
