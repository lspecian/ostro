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

## 14-26b addendum (deferred scenarios)

Added to `crates/ostro-server/tests/p14_integration.rs` (3-node token-mode cluster, `common/p12_cluster.rs`), plus one in `kafka_trigger.rs` and one in `p14_regressions.rs`. All run on dell-4 lane `p14-26b`; the p14_integration suite (11 tests) passed 3x in a row, p14_regressions 3x, `audit_stall_one_node` (failpoints) 3x, clippy `-D warnings` clean for ostro-server `--all-targets` with default, `kafka` and `failpoints` features.

- `audit_cluster_view`: 30 audited actions (queue pause/resume) over the three ingress nodes: each recorded once on its ingress node (`node` field), `GET /v1/audit` from every node returns the identical list in `(ts_ms, node, seq)` order, all three journals verify (`verify_dir`).
- `fairness_across_partitions`: weights 1:3, one executor slot per node, 1 s `cpu-burn` activations (partitions led by >= 2 nodes asserted). Observed beta share of the first 80 grants 0.637 / 0.650 / 0.637 (ideal 0.75, assertion band [0.62, 0.9]). The first ~20 grants alternate a/b because the queues are shallow while the starts still arrive, and acme's early share is repaid later (`...abbbabab...bbbbbb`); judging a shorter window was flaky (1 of 3 runs). Not a defect, but the steady-state ratio looks nearer 2:1 than 3:1 across three nodes; worth a look if exact cluster-wide weights matter (D-P14-15 only promises per-node shares).
- `cap_across_partitions`: `max_concurrency = 2` across nodes: the summed per-node leased counts peaked at 3 in all runs (bound: cap + nodes - 1 = 4).
- `signed_everywhere`: unsigned upload = 403 `signature_required` through every node and nothing stored; signed uploads through different nodes are accepted and `replay_demo` v1..v3 are activated through different nodes.
- `enforcement_during_uploads`: 22 unsigned uploads race through the three nodes while enforcement is switched on (17-18 got in before the switch); afterwards every non-active unsigned version answers 403 on activation through every node, and fresh unsigned uploads are refused through every node and store nothing.
- `audit_stall_one_node` (feature `failpoints`, run with `--test-threads=1`): node 2's writer is stalled; only node 2's audited request is 503 `audit_unavailable`, it is neither executed nor recorded, nodes 1 and 3 and node 2's reads are unaffected, node 2 recovers after the failpoint is removed. Needed a small hook change (below).
- `audit_full_table`: the D-P14-13 table against the real implementation through REST on node 1: module upload (accepted, signature-rejected recorded as `denied`), signature attach, workflow activate, workflow/queue/failure-policy set, queue/workflow pause/resume, token create/rotate/revoke, tenant create/update/suspend/resume/delete, secret set/delete (400/404 from the inner call are still one record each), security policy/key add/remove, run cancel/terminate/retry/pause/resume (409 on a completed run, still one record each); reads, a start and a signal leave no record; records are in call order, all on the ingress node, each carries `details.method`, and the journals verify. Not in this test (covered by the guard sweep `audit_log::every_audited_method_records_exactly_once` over the fakes): schedule/webhook/grant/connection/egress CRUD, bulk and DLQ, worker and cluster-admin actions, backup download.
- `p14_regressions::audit_records_a_dev_ephemeral_replacement`: see Bug below.
- `shutdown_under_tenant_traffic`: controlled shutdown of node 3 while two clients start tenant runs through nodes 1 and 2 every 25 ms: no attempt took longer than 0.63 s (bound 2.5 s, below `replica_lag_max` 3 s), and every start more than 5 s after the shutdown succeeded (167-176 per run).
- `kafka_trigger::tenant_quota_and_suspension_pause_never_skip` (feature `kafka`): tenant `a`'s trigger under `event_rate` 5/s burst 2 with 30 records must lag (< 30 runs after 1.5 s), then start exactly one run per offset 0..29, none visible to tenant `b`; while `a` is suspended 5 more records start nothing; after the resume all 35 offsets have a run and the group's committed offset reaches 35. It uses the existing `OSTRO_TEST_KAFKA_BOOTSTRAP` convention: dell-4 has no docker/broker, so the lane run printed `SKIP:` (passes as skipped). NOT executed against a broker; run it in the Kafka CI job (`scripts/test-services.sh start kafka`).

### Bug found and fixed (with regression test)

D-P14-48 says a dev-ephemeral module replacement is audited with `details.replaced = true`; the guard recorded only `details.method`. `guard.rs` now derives extra details from a successful `UploadModuleResult` (`replaced = "true"` and `previous_module`) and passes them through `audit_hooks::after` (new `extra` parameter). Regression: `p14_regressions::audit_records_a_dev_ephemeral_replacement` (first upload carries no `replaced`, the replacing one carries `replaced = "true"` and the previous sha).

### Test hook change

`audit::writer_stall` (failpoints builds only) accepts an argument: `return(<substr>)` stalls only the writers whose journal directory path contains `<substr>`; a bare `return` still stalls all (existing `audit_log` test unchanged). In-process clusters share one global failpoint table, so this is the only way to stall one node.

### Remaining deferrals

- Whole-cluster restore with auth on (`restore_with_auth`): not done. It needs the process harness (`process_cluster_restore.rs`, 780 lines, failpoint binary, SeaweedFS via `fetch-tools.sh weed` and `test-services.sh start s3`, SIGKILL of three nodes); adding auth, tokens, a signed-module policy and the post-restore audit assertions is well over the 300-line budget. The shutdown leg was implemented instead (in-process).
- The Kafka test has not run against a broker (see above).
- Fairness is asserted tolerantly (band above); an exact 1:3 cluster-wide ratio is not shown (see observation).
- Schedule/webhook/grant/connection/egress/bulk/DLQ/worker/cluster-admin audit records are only covered by the fake-backed sweep, not by a real-implementation table test.
