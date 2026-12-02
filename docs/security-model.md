# Security model

What Ostro protects, how, and what it does not. This is the operator view. The reviewer's view
(assets, trust boundaries, STRIDE tables, residual risks) is [security/threat-model.md](security/threat-model.md).

## Tenancy and scopes

- Tenants isolate names, runs, secrets, schedules, webhooks, quotas and audit. A foreign resource
  answers 404, never 403. See [tenancy-and-auth.md](tenancy-and-auth.md).
- A token has one tenant (or none, for a system token) and scopes: `read`, `deploy`, `operate`,
  `trigger`, `admin`. The exact route by scope outcome is generated from the test suite:
  [security/auth-matrix.md](security/auth-matrix.md).
- `[auth] mode = "token"` is the default for `ostro server`; `none` is for `ostro dev` only.

## Token lifecycle

Bearer tokens look like `ostro_otk_<id>_<secret>`. Only a hash is stored. The secret is shown once.
Tokens expire (default TTL 90 days, `[tenants] default_token_ttl`), can be rotated and are revoked
immediately. Worker (`wkr_`) and node (`njt_`) join tokens are a different kind and are refused
by every API route. The first admin token comes from the bootstrap step in
[tenancy-and-auth.md](tenancy-and-auth.md): protect that file.

## TLS and mTLS

Non-loopback `ostro server` refuses plaintext unless you choose `files`, `acme` or
`allow_self_signed`. Nodes and workers talk over mTLS against the cluster CA. Workers should
join with `--ca-hash`. See [tls.md](tls.md) and [workers.md](workers.md).

## Sealing

Secrets are sealed with an operator key (`OSTRO_SEALING_KEY` or `[secrets] sealing_key_file`).
Use an operator key in token mode; the auto-generated key is for dev. Key rotation re-seals
in place. See [secrets.md](secrets.md).

## Egress and SSRF guard

Guest HTTP requests pass a URL gate, DNS answer classification and a connect-time check, and
every redirect is re-checked. Metadata services, loopback and private ranges are blocked unless
an operator allow-lists them. See [security-egress.md](security-egress.md).

## Signed modules

`[security.modules]` seeds a cluster policy that can require a minisign or cosign-keyed
signature on every upload. Default off. Tenants can tighten but not relax it.
See [signed-modules.md](signed-modules.md).

## Audit

`[audit]` controls the chained audit journal: every mutating admin action, authentication
failures and secret access. It fails closed before an action (503 `audit_unavailable`) but an
action whose audit commit fails afterwards answers 500 `audit_commit_failed` with the action done.
Export the chain head regularly: tamper evidence is relative to it. See [audit.md](audit.md).

## Quotas as DoS controls

Per-tenant `event_rate`, resource quotas and suspension apply on every ingress path (API,
webhooks, Kafka, schedules). They are per-node shares of a cluster limit.
See [tenancy-and-auth.md](tenancy-and-auth.md) and [limits.md](limits.md).

## Known limitations

- Nodes are trusted: a node certificate or the sealing key is cluster-wide trust.
- Tenant ids appear in `/metrics` only when `[tenants] metrics_tenant_labels = true`.
- `/metrics`, `/healthz` and `/readyz` are unauthenticated; bind them to a trusted network.
- Whole-cluster restore requires the old cluster to stay down (not enforced).
- No keyless cosign, per-tenant sealing keys or multi-region in 1.0.
- The test harness does not exercise lease safety under real clock drift
  (see [security/threat-model.md](security/threat-model.md)).

## Hardening checklist

1. `[auth] mode = "token"`; never `allow_insecure_none` outside dev.
2. TLS on the client listener (`files` or `acme`); `--ca-hash` on workers.
3. An operator sealing key outside the data directory, mode 0600.
4. Bootstrap admin token stored in a secret manager, then revoked or rotated.
5. `[security.modules]` with `require_signed_modules = true` if you control who builds modules.
6. Per-tenant quotas set; suspended state understood.
7. Audit exported on a schedule and the chain head recorded elsewhere.
8. Bucket encryption and IAM on the backup bucket; old cluster down before a restore.
9. Metrics port on a trusted network; leave `metrics_tenant_labels` off unless tenant names are public.
10. `cargo deny` and release signature verification in your deployment pipeline.
