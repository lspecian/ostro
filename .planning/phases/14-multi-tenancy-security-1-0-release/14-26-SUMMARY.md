---
phase: 14-multi-tenancy-security-1-0-release
plan: 26
subsystem: integration, fixes
tags: [integration, regressions, docs-check]
requirements: [SEC-02, SEC-03, SEC-04, DISP-06, TRIG-04, BACK-05]
key-files:
  created: [crates/ostro-server/tests/p14_integration.rs, crates/ostro-server/tests/p14_regressions.rs]
  modified: [crates/ostro-api/src/phase8.rs, crates/ostro-api/src/phase14.rs, crates/ostro-ui/src/auth.rs, crates/ostro-ui/src/pages.rs, crates/ostro-server/src/p13/join.rs, crates/ostro-server/src/p13/membership.rs, scripts/check-links.py, docs/security/auth-matrix.md]
completed: 2026-12-02
---

# Phase 14 Plan 26: Integration and fixes Summary

Reduced-scope integration plan: the queued fixups landed with regression tests, full-tree docs-check passes, the auth matrix is generated on dell-4, and four cross-feature scenarios run on a 3-node token-mode cluster. The consolidated full gate (lane `gate`) and the "3 consecutive full suites" criterion are the orchestrator's: this plan ran only the targeted suites below, each 3x where new.

## Commits

- 98e27c8 fix: qualified schedule/webhook names for system tokens (ostro-api phase8, owner 14-01/14-15; docs/tenancy-and-auth.md updated), `TenantPatch` skips absent fields (owner 14-17/14-01), UI error pages reuse the request CSRF cookie (owner 14-21), boot-time CA mismatch check (owner 14-15/14-30), doc-link fixes (p14/mod.rs ui_auth, server.rs, control/modules.rs, ostro-ui).
- 60f1a2f test: `p14_integration.rs` (ostro-server, 3-node in-process loopback mTLS cluster), `p14_regressions.rs`.
- f636a10 docs: docs-check markers, exemption of docs/archive and the numbered design docs 01-05, sealed-secret AAD finding in the threat model.
- 991f032 docs: auth matrix regenerated on dell-4 (`auth_scopes`).

## Scenarios (p14_integration, 4 tests, 3x on dell-4 lane p14-26: all pass)

`tenant_isolation_through_any_node` (acme starts runs through each node; beta gets 404 and an empty list through each node; acme sees its own, unqualified), `revoke_mid_traffic` (401 on every node within 6 s), `suspend_mid_traffic` (ingress 403 `tenant_suspended` on every node, reads and other tenants unaffected, resume restores), `url_encoded_tenant_queue_names` (`t%2Fq`, `..%2F`, double-encoded: 4xx for a tenant principal, never 5xx). Placed in `ostro-server/tests` on the `common/p12_cluster.rs` harness (like auth_forwarding.rs) instead of `ostro-repl-conformance`/`P13Harness`.

## Fixes and regression tests

- System tokens address `<t>/<name>` schedules/webhooks: `p14_regressions::qualified_schedule_and_webhook_names_for_system_principals_only`. First attempt (any system-scope principal) broke the public `/hooks/a%2Fb` 400 test (`p14_routes`) and the legacy dev-principal schedule test (`phase8_surface`); now only `PrincipalKind::Token` with `tenant = None`.
- `TenantPatch` serialization: `p14_regressions::tenant_patch_omits_absent_fields`.
- UI error-page CSRF: assertion added to `ostro-ui/tests/p14_ui_auth.rs` (reader 403 page carries the token).
- URL-encoded tenant queue names: verified (4xx, `url_encoded_tenant_queue_names`); no bug.
- Sealed-secret AAD: confirmed the AAD is the record's secret name plus key id (`sealed.rs`), but readers do not compare the meta key to the record name, so a metadata writer could re-key a record; recorded as a residual risk in threat-model.md (metadata write already implies system admin).
- docs-check: 24 marker failures. 16 non-archive blocks got `<!-- ostro:illustrative pseudo (...) -->` (config examples, not compiled; deliberately not tied to tested files, which would need byte-exact copies); docs/archive and docs/0[1-5]-*.md are exempt in `scripts/check-links.py` (orchestrator call). Full-tree docs-check PASS (71 files).
- Auth matrix: regenerated on dell-4 (`bash scripts/security-packet.sh --update-docs`), 123 REST + 122 gRPC routes.
- clippy `-D warnings` (ostro-server, ostro-api, ostro-ui, all targets) clean; ostro-api full tests, p14_authn, auth_forwarding, p14_tokens, p14_admin_api, p14_ui_auth pass.

## Deferrals

- 401 body reason: it already comes from `reason::UNAUTHENTICATED` (the constant) and p14_authn asserts it; a per-cause reason (missing/invalid/expired) would change a tested contract, left for the orchestrator to decide.
- CA-mismatch check has no automated test: it needs a process-level two-CA cluster (ostro-repl-conformance process harness); the logic is a fingerprint compare in `p13::join::check_configured_ca`, run from the membership loop once the stored CA is readable (`ctx.fatal`).
- `cargo doc -D warnings` on ostro-server: the assigned two items fixed, but ~30 older broken intra-doc links remain across ostro-server (control/*, executor, rerun, route, sink, tls, workers, p14/kafka, guard, audit_api). CI does not run cargo doc; not touched.
- UI scope denials are not audited (needs a `UiAuth` hook trait change across ostro-ui and the server, > 50 lines); sign-in rate limit not done.
- `ostro deploy` printing `replaced`: already done (crates/ostro-cli/src/commands/deploy.rs).
- Not done (not run here): the plan's other scenarios (audit_cluster_view, fairness, signed_everywhere, audit_stall, kafka/restore/shutdown, audit_full_table), the Phase 12/13 tier-B x3 runs, Kafka/S3 legs, jepsen/fuzz/helm/release smokes, and the three full suites: the orchestrator's gate covers these.

## Self-Check: PASSED
