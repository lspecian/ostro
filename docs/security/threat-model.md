# Threat model

Scope: Ostro 1.0 (single binary, one or more nodes, Wasm workflow guests). This is the
document an external reviewer starts from (SEC-05). Every mitigation names the code and a test
that exercises it; anything we cannot point a test at is listed as a residual risk, not as a
mitigation. Operator-facing summary: [security-model.md](../security-model.md). Route-by-scope
matrix: [auth-matrix.md](auth-matrix.md). Fuzzing: [fuzzing.md](fuzzing.md). Findings and the
acceptance rule: [review-findings.md](review-findings.md).

## 1. System overview and data flow

```text
 clients (CLI, SDK, UI, curl) --HTTPS/gRPC, bearer--> client listener :7700
 webhook senders ------------HTTPS, HMAC------------> client listener  /hooks/<tenant>/<name>
 Kafka brokers <--consume (TLS/SASL, sealed creds)--- leader of the trigger's owner partition
 workers (remote guests) --mTLS control stream------> cluster listener :7701
 peer nodes <-----------mTLS replication/meta--------> cluster listener :7701

 client listener -> bearer layer -> guard (authz scope, tenant scope, quotas, audit permit)
                 -> services -> routed control plane -> partition leader
                 -> raft-replicated journal/WAL -> state machine (deterministic apply)
 partition leader -> executor -> Wasm guest (wasmtime, fuel + epoch + memory limits)
                  -> bridge (egress guard, secret resolution) -> outside world
 partitions -> bottomless uploader -> object store (S3/local): chain of segments + snapshots
```

Components and where to read them: bearer layer [`crates/ostro-api/src/authn_layer.rs`](../../crates/ostro-api/src/authn_layer.rs); guard
[`crates/ostro-server/src/p14/guard.rs`](../../crates/ostro-server/src/p14/guard.rs); scopes [`crates/ostro-server/src/p14/authz.rs`](../../crates/ostro-server/src/p14/authz.rs); tenant
scoping [`crates/ostro-server/src/p14/tenant_scope.rs`](../../crates/ostro-server/src/p14/tenant_scope.rs); audit [`crates/ostro-server/src/p14/audit_hooks.rs`](../../crates/ostro-server/src/p14/audit_hooks.rs)
and `crates/ostro-server/src/audit/`; engine `crates/ostro-engine/`; bridge `crates/ostro-bridge/`.

## 2. Assets

| Asset | Why it matters |
|---|---|
| Run state and journals (WAL, snapshots, bottomless chain) | Tenant business data; integrity defines workflow correctness |
| Module bytes | Executable code that runs inside the node's process |
| Secrets (sealed values, provider connections, Kafka SASL passwords) | Credentials for third systems |
| Sealing key (`OSTRO_SEALING_KEY` / `[secrets] sealing_key_file`) | Decrypts every sealed secret |
| Cluster CA key and node/worker certificates | Identity of every node and worker |
| API tokens (`otk_`), join tokens (`wkr_`, `njt_`), webhook secrets | Bearer credentials |
| Audit journal | Evidence of who did what |
| Tenant boundaries (names, quotas, suspension state) | Isolation between customers sharing a cluster |
| Release artifacts (binaries, images, charts) | Supply chain |

## 3. Trust boundaries

1. Client API (REST and gRPC, bearer tokens).
2. UI (`/ui`, session cookie in token mode).
3. Webhooks (`/hooks/*`, HMAC per webhook).
4. Kafka topic consumption (external brokers).
5. Worker listener (join, mTLS control stream).
6. Cluster and replication listener (node-to-node).
7. Guest sandbox (Wasm modules).
8. Bridge and egress (outbound HTTP, SQL, object stores).
9. Secrets and sealing.
10. Storage and backups, including whole-cluster restore.
11. Audit.
12. Release supply chain.

Cross-cutting controls are in section 16. Severity estimates are our own (see
[review-findings.md](review-findings.md) for the bands) and are inputs for the reviewer, not
conclusions.

Test paths below are relative to the repository root.

## 4. Client API (REST and gRPC)

Entry points: every OpenAPI operation and gRPC method (123 REST, 122 gRPC; counts from the
14-15 matrix test). Unauthenticated routes are enumerated in [auth-matrix.md](auth-matrix.md).

| STRIDE | Threat and scenario | Mitigation (code, test) | Residual risk | Sev. |
|---|---|---|---|---|
| Spoofing | Forged or guessed bearer; stolen token | Tokens are `ostro_otk_<16 base32>_<52 base32>`; only a hash is stored; constant-time compare ([`crates/ostro-server/src/p14/tokens.rs`](../../crates/ostro-server/src/p14/tokens.rs); [`crates/ostro-server/tests/p14_tokens.rs`](../../crates/ostro-server/tests/p14_tokens.rs), [`crates/ostro-server/tests/p14_authn.rs`](../../crates/ostro-server/tests/p14_authn.rs)). Expiry and revocation take effect on the next request ([`crates/ostro-server/tests/p14_admin_api.rs`](../../crates/ostro-server/tests/p14_admin_api.rs)) | A stolen live token is valid until expiry or revocation; no IP binding | Med |
| Spoofing | Join tokens or node tokens used as API credentials | Rejected by every API route; API tokens rejected by join routes ([`crates/ostro-server/tests/auth_scopes.rs`](../../crates/ostro-server/tests/auth_scopes.rs)) | none known | Low |
| Tampering | Caller exceeds scope (e.g. read token mutating) | Exhaustive `Method -> Requirement` table, no wildcard arm ([`crates/ostro-server/src/p14/authz.rs::required`](../../crates/ostro-server/src/p14/authz.rs)); full route x token matrix ([`crates/ostro-server/tests/auth_scopes.rs`](../../crates/ostro-server/tests/auth_scopes.rs)) | A new route added without a table entry fails to compile; reviewer should check the table against intent | Med |
| Repudiation | Admin action with no record | Every audited method commits a chained record before it answers ([`crates/ostro-server/tests/audit_log.rs`](../../crates/ostro-server/tests/audit_log.rs), [`crates/ostro-server/tests/audit_crash.rs`](../../crates/ostro-server/tests/audit_crash.rs)) | See section 12 | Med |
| Information disclosure | Cross-tenant read via ids, lists or errors | Qualified names, 404 rule, list filters ([`crates/ostro-server/src/p14/tenant_scope.rs`](../../crates/ostro-server/src/p14/tenant_scope.rs); [`crates/ostro-server/tests/tenant_isolation.rs`](../../crates/ostro-server/tests/tenant_isolation.rs)) | Error timing differences between "absent" and "foreign" are not measured | Low |
| Information disclosure | Secret values in responses, logs or audit | Never serialised back; audit records carry names only ([`crates/ostro-server/tests/audit_log.rs`](../../crates/ostro-server/tests/audit_log.rs); [`crates/ostro-server/tests/p14_system_sealing.rs`](../../crates/ostro-server/tests/p14_system_sealing.rs)) | Guest code that prints a resolved secret into its own logs is the module author's responsibility | Med |
| Denial of service | Request floods, oversized bodies | Per-tenant `event_rate` and suspension on all ingress paths ([`crates/ostro-server/src/p14/ingress.rs`](../../crates/ostro-server/src/p14/ingress.rs); [`crates/ostro-server/tests/tenant_ingress.rs`](../../crates/ostro-server/tests/tenant_ingress.rs)), per-tenant resource quotas ([`crates/ostro-server/tests/tenant_quotas.rs`](../../crates/ostro-server/tests/tenant_quotas.rs)) | Quotas are per-node shares of a cluster limit (D-P14-15); there is no global connection-level limiter and no per-IP limit | Med |
| Denial of service | Auth-failure storm filling the audit journal | Failures coalesce per `[audit] auth_failure_coalesce` ([`crates/ostro-server/tests/audit_log.rs`](../../crates/ostro-server/tests/audit_log.rs)) | Coalescing window is an assumption to challenge (section 17) | Low |
| Elevation of privilege | Tenant admin minting broader tokens or touching another tenant | Creation rules matrix ([`crates/ostro-server/tests/p14_admin_api.rs::token_creation_rules`](../../crates/ostro-server/tests/p14_admin_api.rs)); tenant hook ([`crates/ostro-server/tests/tenancy_api.rs`](../../crates/ostro-server/tests/tenancy_api.rs)) | Bootstrap admin token is system admin by design; protect the bootstrap file | High if leaked |
| Elevation of privilege | Forwarded call (node to leader) acting as the wrong principal | Principal forwarded under node-SAN trust only ([`crates/ostro-server/src/p14/principal_fwd.rs`](../../crates/ostro-server/src/p14/principal_fwd.rs); [`crates/ostro-server/tests/auth_forwarding.rs`](../../crates/ostro-server/tests/auth_forwarding.rs)) | Any holder of a node certificate is trusted to assert a principal (see section 8) | High if a node is compromised |

Routes that are intentionally not behind a bearer: `/healthz`, `/readyz`, `/metrics`, `GET /`,
`/ui`, `/ui/*`, `/hooks/*` (HMAC), `/v1/objects/*` (presigned: the query signature is the
credential), `/v1/workers/join` and gRPC `ostro.api.v1.Workers/JoinWorker` (join token),
`/v1/cluster/join` and gRPC `ostro.api.v1.Cluster/Join` (node join token), the gRPC health
services `grpc.health.v1.Health/*` and `ostro.health.v1.Health/*`. The list is the single
`UNAUTHENTICATED` table in [`crates/ostro-api/src/authn_layer.rs`](../../crates/ostro-api/src/authn_layer.rs), and
[`crates/ostro-server/tests/auth_scopes.rs`](../../crates/ostro-server/tests/auth_scopes.rs) asserts the documented set equals the layer's list.
Residual risk: presigned URLs are bearer-by-possession until they expire; `/metrics` is open.

## 5. UI

| STRIDE | Threat | Mitigation | Residual risk | Sev. |
|---|---|---|---|---|
| Spoofing, EoP | Session riding, forged session | Session key is a system-sealed secret ([`crates/ostro-server/src/p14/ui_auth.rs`](../../crates/ostro-server/src/p14/ui_auth.rs); [`crates/ostro-server/tests/p14_ui_e2e.rs`](../../crates/ostro-server/tests/p14_ui_e2e.rs), [`crates/ostro-server/tests/p14_reseal.rs`](../../crates/ostro-server/tests/p14_reseal.rs)) | The UI is served on the same origin as the API; CSP and cookie flags should be challenged by the reviewer | Med |
| Information disclosure | Tenant data shown to the wrong session | UI calls the same guarded API with the session's token ([`crates/ostro-server/tests/p14_ui_e2e.rs`](../../crates/ostro-server/tests/p14_ui_e2e.rs)) | none known | Low |

## 6. Webhooks

| STRIDE | Threat | Mitigation | Residual risk | Sev. |
|---|---|---|---|---|
| Spoofing | Forged delivery | HMAC verification with constant-time compare, per-webhook secret ([`crates/ostro-server/tests/webhooks.rs`](../../crates/ostro-server/tests/webhooks.rs)); parser fuzzed ([`fuzz/fuzz_targets/webhook_verify.rs`](../../fuzz/fuzz_targets/webhook_verify.rs)) | Replay of a captured delivery inside `[triggers] webhook_tolerance` (default 300 s); generic HMAC with tolerance unset, GitHub and `none` have no replay window; idempotency keys limit the effect | Med |
| DoS | Delivery flood | Tenant `event_rate` charged per delivery, suspended tenants refused ([`crates/ostro-server/tests/tenant_ingress.rs`](../../crates/ostro-server/tests/tenant_ingress.rs)) | Unauthenticated callers can still make the node compute HMACs | Low |
| Information disclosure | Webhook of tenant A starting tenant B's workflow | Action workflow qualified into the webhook's tenant ([`crates/ostro-server/tests/tenant_triggers.rs`](../../crates/ostro-server/tests/tenant_triggers.rs)) | none known | Low |

## 7. Kafka topic consumption

Entry point: `[[triggers.kafka]]` ([`crates/ostro-server/src/p14/kafka.rs`](../../crates/ostro-server/src/p14/kafka.rs),
`crates/ostro-triggers`), documented in [../kafka-triggers.md](../kafka-triggers.md).

| STRIDE | Threat | Mitigation | Residual risk | Sev. |
|---|---|---|---|---|
| Spoofing | Rogue broker | TLS on by default for configured triggers, optional `ca_file`, `server_name` ([`crates/ostro-server/tests/kafka_trigger.rs`](../../crates/ostro-server/tests/kafka_trigger.rs)) | Plaintext brokers are possible when the operator disables TLS | Med |
| Information disclosure | SASL password in config or logs | `password_secret` names a sealed secret; the value is resolved at connect ([`crates/ostro-server/tests/kafka_trigger.rs`](../../crates/ostro-server/tests/kafka_trigger.rs)) | Credentials are held in node memory while connected | Low |
| Tampering | Untrusted record bytes become run input | Records are input data only; `value_json` rejects non-JSON per `on_invalid` (`pause` or `skip`); start goes through the same guarded, quota-charged path as the API ([`crates/ostro-server/tests/kafka_trigger.rs`](../../crates/ostro-server/tests/kafka_trigger.rs), [`crates/ostro-server/tests/tenant_ingress.rs`](../../crates/ostro-server/tests/tenant_ingress.rs)) | A guest that trusts its input is the author's responsibility | Med |
| DoS | Poison record loops the consumer | `on_invalid = pause` stops the partition visibly; `skip` records and moves on; offsets commit only behind a contiguous watermark ([`crates/ostro-server/tests/kafka_trigger.rs`](../../crates/ostro-server/tests/kafka_trigger.rs)) | `pause` needs an operator | Low |
| DoS | Decompression bomb or giant record | `max_in_flight` bounds queued records ([`crates/ostro-server/tests/kafka_trigger.rs`](../../crates/ostro-server/tests/kafka_trigger.rs)) | Fetch-size and decompression limits are inherited from the Kafka client library; no Ostro test feeds a decompression bomb, so this is an unmitigated residual risk to review | Med |
| Repudiation, DoS | Duplicate starts after crash | `__kafka/` idempotency key with `ReturnExisting` ([`crates/ostro/tests/kafka_crash.rs`](../../crates/ostro/tests/kafka_crash.rs)) | none known | Low |

## 8. Worker listener and cluster/replication listener

Entry points: `POST /v1/workers/join`, `Workers/JoinWorker`, `Execute.Session` (mTLS), the
`ostro.cluster.v1` node-to-node methods, replication streams. See [../workers.md](../workers.md),
[../tls.md](../tls.md), [../cluster-operations.md](../cluster-operations.md).

| STRIDE | Threat | Mitigation | Residual risk | Sev. |
|---|---|---|---|---|
| Spoofing | Stolen or guessed worker join token | `wkr_` token, only its hash stored, constant-time compare, `worker:join` scope, expiry and revocation; refusal is indistinguishable (`join_token_invalid`) ([`crates/ostro-server/src/workers/join.rs`](../../crates/ostro-server/src/workers/join.rs); [`crates/ostro-server/tests/worker_session.rs`](../../crates/ostro-server/tests/worker_session.rs), [`crates/ostro-server/tests/p13_join.rs`](../../crates/ostro-server/tests/p13_join.rs)) | A leaked unexpired join token lets its holder obtain a worker certificate | High if leaked |
| Spoofing | MITM during join | CA pinning with `--ca-hash` enforced in the handshake ([`crates/ostro-server/tests/worker_remote.rs`](../../crates/ostro-server/tests/worker_remote.rs), [`crates/ostro-server/tests/tls_ca.rs`](../../crates/ostro-server/tests/tls_ca.rs)) | Pinning is optional on the worker CLI | Med |
| Tampering, EoP | A worker acting as another worker or tenant | Certificate SAN carries token and worker id; sessions closed when the token is revoked ([`crates/ostro-server/tests/worker_session.rs`](../../crates/ostro-server/tests/worker_session.rs)) | A compromised worker sees the activations it is given (run input, resolved secrets for those runs) | Med |
| Spoofing, EoP | Peer impersonation, forged forwarded principal | Cluster listener requires mTLS against the cluster CA; forwarded principals honoured only from a node SAN ([`crates/ostro-server/tests/auth_forwarding.rs`](../../crates/ostro-server/tests/auth_forwarding.rs), [`crates/ostro-server/tests/tls_listener.rs`](../../crates/ostro-server/tests/tls_listener.rs)) | One compromised node certificate is cluster-wide trust (nodes are in the TCB) | High |
| Info. disclosure | Replication traffic sniffed | mTLS on the cluster listener ([`crates/ostro-server/tests/tls_listener.rs`](../../crates/ostro-server/tests/tls_listener.rs)) | The client listener is plaintext on loopback by default (`auto`); non-loopback `ostro server` refuses to start without `files`/`acme` or `allow_self_signed` | Med |
| DoS | Join floods, stream floods | Join is token-gated and audited as `worker.join`; fd limits ([`crates/ostro-server/tests/p14_fd_limits.rs`](../../crates/ostro-server/tests/p14_fd_limits.rs)) | No rate limit on unauthenticated join attempts beyond the token check | Low |

## 9. Guest sandbox

Entry: any deployed module. Attacker: a module author. See [../determinism.md](../determinism.md),
[../limits.md](../limits.md).

| STRIDE | Threat | Mitigation | Residual risk | Sev. |
|---|---|---|---|---|
| EoP | Guest escapes wasmtime | Component model with only the `ostro:runtime@0.1.0` imports; no WASI filesystem or network ([`crates/ostro-engine/tests/sandbox.rs`](../../crates/ostro-engine/tests/sandbox.rs), [`crates/ostro-engine/tests/linker_set.rs`](../../crates/ostro-engine/tests/linker_set.rs)) | A wasmtime/Cranelift bug is an upstream risk; patched by dependency updates under `cargo deny` | High (upstream) |
| DoS | CPU spin, memory growth, deep stacks | Fuel, epoch deadline, memory and stack limits ([`crates/ostro-engine/tests/core_budget.rs`](../../crates/ostro-engine/tests/core_budget.rs), [`crates/ostro-engine/tests/stack_depth.rs`](../../crates/ostro-engine/tests/stack_depth.rs), [`crates/ostro-engine/tests/run_limits.rs`](../../crates/ostro-engine/tests/run_limits.rs)) | Wall-clock enforcement relies on the epoch ticker thread | Med |
| DoS | Looping `_initialize` hangs admission | Fixed under SEC-05 (a06df60): calibration now bounded by `activation_fuel` and `activation_timeout`; regression `evil_spinning_initialize_is_bounded` and fuzz regression [`fuzz/regressions/evil_guest/spinning_initialize`](../../fuzz/regressions/evil_guest/spinning_initialize) | none known | fixed |
| Tampering | Malformed WIT values through imports | `evil_guest` fuzz target and [`crates/ostro-fuzz-targets/tests/wasm_targets.rs`](../../crates/ostro-fuzz-targets/tests/wasm_targets.rs) | Fuzzing found one bug; absence of more is not proof | Med |
| Tampering | Non-determinism makes replay diverge | Determinism harness and divergence detection ([`crates/ostro-engine/tests/determinism.rs`](../../crates/ostro-engine/tests/determinism.rs), [`crates/ostro-engine/tests/replay_check.rs`](../../crates/ostro-engine/tests/replay_check.rs)) | Host-function nondeterminism added later is caught only if covered | Med |
| Info. disclosure | One guest reads another's memory or state | Separate store per activation; no shared linear memory ([`crates/ostro-engine/tests/pool.rs`](../../crates/ostro-engine/tests/pool.rs)) | Side channels (timing, cache) are out of scope | Low |
| EoP | Unsigned or untrusted module deployed | Optional signed-module enforcement, cluster or tenant ([`crates/ostro-server/tests/signed_modules.rs`](../../crates/ostro-server/tests/signed_modules.rs), [`crates/ostro-server/tests/p14_signing.rs`](../../crates/ostro-server/tests/p14_signing.rs)); see [../signed-modules.md](../signed-modules.md) | Default is off (an assumption, section 17) | Med |

## 10. Bridge and egress

Documented in [../security-egress.md](../security-egress.md).

| STRIDE | Threat | Mitigation | Residual risk | Sev. |
|---|---|---|---|---|
| Info. disclosure, EoP | SSRF to metadata, loopback or private network | URL gate, DNS answer classification and connect-time check, redirect re-check ([`crates/ostro-bridge/tests/ssrf_table.rs`](../../crates/ostro-bridge/tests/ssrf_table.rs), [`crates/ostro-server/tests/fx_ssrf_e2e.rs`](../../crates/ostro-server/tests/fx_ssrf_e2e.rs)) | Operators who set `allow_private` open it deliberately | High if misconfigured |
| Info. disclosure | Secret sent to the wrong destination | Grants bind a secret to module and destination ([`crates/ostro-bridge/tests/secrets.rs`](../../crates/ostro-bridge/tests/secrets.rs), [`crates/ostro-bridge/tests/egress_client.rs`](../../crates/ostro-bridge/tests/egress_client.rs)) | none known | Med |
| Tampering | Template injection in secret templates | `secret_template` fuzz target; parser tests ([`crates/ostro-bridge/tests/secrets.rs`](../../crates/ostro-bridge/tests/secrets.rs)) | none known | Low |
| DoS | Guest-driven outbound floods | Bridge rate limiting ([`crates/ostro-bridge/tests/ratelimit.rs`](../../crates/ostro-bridge/tests/ratelimit.rs)) | Per-node limits | Low |

## 11. Secrets and sealing

See [../secrets.md](../secrets.md).

| STRIDE | Threat | Mitigation | Residual risk | Sev. |
|---|---|---|---|---|
| Info. disclosure | Secret at rest in the meta log or snapshots | AEAD sealing with the operator key; the leader re-seals on key rotation ([`crates/ostro-server/tests/p14_key_rotation.rs`](../../crates/ostro-server/tests/p14_key_rotation.rs), [`crates/ostro-server/tests/p14_reseal.rs`](../../crates/ostro-server/tests/p14_reseal.rs)) | Dev profile auto-generates a key file next to the data (documented, dev only) | Med |
| Info. disclosure | System secrets (UI session key, CA) stored in clear | System-secret sealing ([`crates/ostro-server/tests/p14_system_sealing.rs`](../../crates/ostro-server/tests/p14_system_sealing.rs)) | The sealing key lives in the node's environment or a file: root on the node reads everything | High (by design) |
| Tampering | Substituting sealed values | AEAD envelope ([`crates/ostro-bridge/src/secrets/sealed.rs`](../../crates/ostro-bridge/src/secrets/sealed.rs); [`crates/ostro-server/tests/p14_key_rotation.rs`](../../crates/ostro-server/tests/p14_key_rotation.rs)) | The AEAD associated data is the record's own secret name plus the key id (confirmed in `sealed.rs`; a record with a rewritten name or key id fails to open). Readers open the record found under the meta key without comparing the key to the record's name, so a party able to write metadata could copy a sealed record under another key and have it read as the original secret; metadata writes already imply system admin, so this is recorded as a residual risk (bind the lookup key as a reviewer follow-up) | Med | Low |

## 12. Audit

See [../audit.md](../audit.md).

| STRIDE | Threat | Mitigation | Residual risk | Sev. |
|---|---|---|---|---|
| Repudiation, Tampering | Rewriting history | Hash-chained records replicated through raft ([`crates/ostro-server/tests/audit_journal.rs`](../../crates/ostro-server/tests/audit_journal.rs), [`crates/ostro-server/tests/audit_cluster.rs`](../../crates/ostro-server/tests/audit_cluster.rs)) | **Tamper evidence is relative to the last exported chain head.** A node-local attacker with disk write access can rewrite records written since that export | Med |
| Repudiation | Action executed, audit commit fails | Fail-closed before the action (503 `audit_unavailable` when no journal permit) ([`crates/ostro-server/tests/audit_log.rs`](../../crates/ostro-server/tests/audit_log.rs)) | **After execution, a commit failure returns 500 `audit_commit_failed` with `executed = true`**: the action happened and the record may be missing | Med |
| Info. disclosure | Audit query across tenants | Tenant admins see only their tenant ([`crates/ostro-server/tests/audit_cluster.rs`](../../crates/ostro-server/tests/audit_cluster.rs)) | none known | Low |
| DoS | Journal exhaustion | Coalescing of failures and secret access ([`crates/ostro-server/tests/audit_log.rs`](../../crates/ostro-server/tests/audit_log.rs)) | Retention is operator-managed | Low |

## 13. Storage and backups, whole-cluster restore

See [../storage-format.md](../storage-format.md), [../bottomless.md](../bottomless.md),
[../cluster-restore.md](../cluster-restore.md).

| STRIDE | Threat | Mitigation | Residual risk | Sev. |
|---|---|---|---|---|
| Tampering | Corrupt or crafted WAL or segment bytes | CRC and bounded decoding; recovery fuzzed ([`fuzz/fuzz_targets/wal_recovery_scan.rs`](../../fuzz/fuzz_targets/wal_recovery_scan.rs), [`crates/ostro-fuzz-targets/tests/corpus_replay.rs`](../../crates/ostro-fuzz-targets/tests/corpus_replay.rs)). SEC-05 bug found and fixed: the WAL record decoder trusted claimed lengths and allocated up to 3 GiB (e05f986, ed98015; regression in [`vendor/ostro-wal/src/record.rs`](../../vendor/ostro-wal/src/record.rs) and `fuzz/regressions/wal_recovery_scan/`) | Fuzz coverage is time-boxed | Med |
| Tampering | Tampered bucket contents on restore | Bucket contents are trusted only after sha, chain and state-hash verification; snapshot applied offset and recorded state hash are checked, then cross-partition consistency ([`crates/ostro-backup/tests/cluster_restore.rs`](../../crates/ostro-backup/tests/cluster_restore.rs), [`crates/ostro-repl-conformance/tests/process_cluster_restore.rs`](../../crates/ostro-repl-conformance/tests/process_cluster_restore.rs)) | An attacker who controls the bucket can withhold or roll back to an older consistent cut (no freshness proof) | Med |
| Spoofing | Two clusters writing one bucket (restored cluster while the old one lives) | `cluster_id` and CA are kept on restore, so the old cluster must stay down; documented as an operator rule ([../cluster-restore.md](../cluster-restore.md)) | **Not enforced technically**: a still-running old cluster can write to the same bucket | Med |
| Info. disclosure | Bucket readable by others | Segment contents are not encrypted by Ostro; bucket access control is the operator's | Use bucket encryption and IAM | Med |
| DoS | Downloading `GET /v1/backup` repeatedly | System admin only and audited as `backup.download` ([`crates/ostro-server/tests/auth_scopes.rs`](../../crates/ostro-server/tests/auth_scopes.rs)) | none known | Low |

## 14. Release supply chain

| STRIDE | Threat | Mitigation | Residual risk | Sev. |
|---|---|---|---|---|
| Tampering | Malicious or vulnerable dependency | `cargo deny` (advisories, licenses, bans, sources) in CI ([`deny.toml`](../../deny.toml), [`scripts/check-deny-fixtures.sh`](../../scripts/check-deny-fixtures.sh)); vendored crates tracked in [`VENDORED.md`](../../VENDORED.md) ([`scripts/check-vendored.sh`](../../scripts/check-vendored.sh)) | Advisory DB freshness depends on CI runs | Med |
| Tampering | Compromised build tools | Tools fetched pinned with sha256 ([`scripts/fetch-tools.sh`](../../scripts/fetch-tools.sh)) | none known | Low |
| Tampering | Artifact swapped after build | Reproducible tarballs, sha256 sums, minisign signature ([`scripts/release-dry-run.sh`](../../scripts/release-dry-run.sh)) | macOS notarization pending; keyless cosign out of scope | Med |
| Spoofing | Typosquat / forbidden crates | [`scripts/forbidden-crates.sh`](../../scripts/forbidden-crates.sh) | none known | Low |

## 15. Harness limits (what the tests do not prove)

The Jepsen-style and nemesis harnesses skew only the node's injected logical clock
(`ostro_partition::clock::Clock`). They do not skew kernel timers: tokio sleeps, TCP keepalives
and OS timeouts keep real time. **The harness therefore does not test lease safety under real
clock drift**; if any lease path reads a clock other than the injected one it is not exercised
either. The leader-lease drift bound is a design assumption (section 17), reviewed on paper.

## 16. Cross-cutting

- **Multi-tenant isolation.** Qualified names `<tenant>/<name>`, the 404 rule for foreign run ids,
  filtered lists, per-tenant quotas ([`crates/ostro-server/tests/tenant_isolation.rs`](../../crates/ostro-server/tests/tenant_isolation.rs),
  [`crates/ostro-server/tests/tenant_quotas.rs`](../../crates/ostro-server/tests/tenant_quotas.rs), [`crates/ostro-server/tests/tenant_triggers.rs`](../../crates/ostro-server/tests/tenant_triggers.rs)).
- **Forwarded principals.** Honoured only from a node SAN ([`crates/ostro-server/tests/auth_forwarding.rs`](../../crates/ostro-server/tests/auth_forwarding.rs)).
- **Test-only knobs absent in release builds.** `p14_test_hooks` and failpoints compile out; the
  skeleton test asserts their absence ([`crates/ostro-server/tests/p14_skeleton.rs`](../../crates/ostro-server/tests/p14_skeleton.rs),
  [`crates/ostro-server/tests/p14_test_hooks.rs`](../../crates/ostro-server/tests/p14_test_hooks.rs)).
- **Deterministic replay and divergence detection.** [`crates/ostro-engine/tests/replay_check.rs`](../../crates/ostro-engine/tests/replay_check.rs).
- **Metrics labels.** Tenant ids appear in the unauthenticated `/metrics` only when
  `[tenants] metrics_tenant_labels = true`; the default is off. When on, tenant names are
  visible to anyone who can reach the metrics port.
- **Out of scope for 1.0:** keyless cosign verification, per-tenant sealing keys, multi-region.

## 17. Assumptions a reviewer should challenge

1. Leader-lease clock-drift bound (section 15): safety depends on bounded drift between nodes.
2. Per-node quota shares: a tenant's cluster-wide limit is divided by leadership share (D-P14-15),
   so uneven leadership gives uneven limits.
3. Audit coalescing window (`auth_failure_coalesce`, `secret_coalesce`): bursts collapse into one
   record with a count.
4. Bearer format and entropy: 16 + 52 base32 characters, hash-only storage.
5. Signed modules default off: unsigned modules run unless a cluster or tenant enables enforcement.
6. Nodes are in the trusted computing base: a node certificate is cluster-wide trust.

## 18. Residual risks (summary)

Residual risk list, in the order a reviewer should look at it:

1. Audit tamper evidence is relative to the last exported chain head; post-execution audit
   commit failure returns 500 with the action executed.
2. Clock skew harness covers only the injected clock; lease safety under real drift is untested.
3. A compromised node certificate or sealing key compromises the cluster.
4. Whole-cluster restore does not technically prevent the old cluster from writing to the bucket.
5. Bucket rollback to an older consistent cut is undetectable.
6. Tenant ids in `/metrics` when `metrics_tenant_labels = true`.
7. Unsigned modules allowed by default.
8. Presigned object URLs and join tokens are bearer credentials until expiry.
