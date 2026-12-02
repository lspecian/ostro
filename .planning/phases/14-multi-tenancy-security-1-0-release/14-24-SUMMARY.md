---
phase: 14-multi-tenancy-security-1-0-release
plan: 24
subsystem: security docs, review packet
tags: [security, threat-model, review-packet, sec-05]
requirements: [SEC-05]
key-files:
  created: [docs/security-model.md, docs/security/threat-model.md, docs/security/review-packet.md, docs/security/review-findings.md, docs/security/auth-matrix.md, docs/security/fuzzing.md, scripts/security-packet.sh]
completed: 2026-12-02
---

# Phase 14 Plan 24: Threat model, security model, review packet Summary

STRIDE threat model over 12 trust boundaries (every mitigation cites a file and a test), operator security model, fuzzing summary, a findings tracker with the acceptance rule, and `scripts/security-packet.sh` that assembles a secret-scanned review tarball. SEC-05 is not ticked (human_needed until the reviewer signs off; 14-27 ticks requirements).

## What landed

- `docs/security/threat-model.md`: overview and data flow, assets, boundaries (client API, UI, webhooks, Kafka consumption, worker and cluster listeners, guest sandbox, bridge/egress, secrets and sealing, storage and backups incl. whole-cluster restore, audit, supply chain), harness limits, cross-cutting controls, assumptions to challenge, residual-risk list. Code spans that name existing files are links.
- `docs/security-model.md`: operator view with a 10-point hardening checklist.
- `docs/security/fuzzing.md`: targets and invariants, how to run, CI policy, findings.
- `docs/security/review-findings.md`: empty tracker, severity bands, workflow, acceptance rule, `Booking: user action (not yet booked)`.
- `docs/security/review-packet.md`: contents, regeneration, scope, rules of engagement.
- `docs/security/auth-matrix.md`: PLACEHOLDER (see below) plus the known scope table and the full list of unauthenticated routes with their own credentials.
- `scripts/security-packet.sh` (mode 755; `--out`, `--update-docs`, `--no-build`, `OSTRO_FUZZ_SUMMARY`).
- docs-check passes on `docs/security` and `docs/security-model.md` (no code fences with markers needed; 147 links resolve).

## Flags

- **Worker join credential: confirmed.** `POST /v1/workers/join` and gRPC `Workers/JoinWorker` are unauthenticated at the bearer layer (System class) and protected by their own credential: the `wkr_` join token (hash only stored, constant-time compare, `worker:join` scope, expiry, revocation; refusal is `join_token_invalid`, `crates/ostro-server/src/workers/join.rs`). `/v1/cluster/join` and `Cluster/Join` use the node join token `njt_`. Presign `/v1/objects/*` is protected by its query signature (bearer by possession until expiry). Worker CLI `--ca-hash` pinning is optional (listed as residual risk).
- Bearer format is `ostro_otk_<16 base32>_<52 base32>` (the plan text elides the prefix); the packet secret scan uses that exact shape.
- Unverified claims were turned into residual risks: Kafka decompression bombs (no Ostro test), whether sealed-secret AEAD binds the secret id as associated data, no technical enforcement that the old cluster stays down after a restore.
- The threat model states the harness skews only the injected clock, so lease safety under real drift is untested.
- SEC-05 fuzz bugs are recorded: WAL record decoder unchecked lengths (e05f986, ed98015) and unbounded `_initialize` in calibrate (a06df60).

## Deviations from Plan

**1. [Rule 3 - Blocker] No full build available (dell-4 offline), so the packet was not generated end to end.**
- `docs/security/auth-matrix.md` is a placeholder stating "not generated" with the exact command. It does not contain a `| Route | Method |` header, so `--no-build` correctly reports it as not generated.
- `scripts/security-packet.sh --no-build` was run locally: cargo deny (advisories ok, bans ok, licenses ok), 681 dependencies, 68 unsafe lines, fuzz inventory, secret scan clean, tarball produced (sha256 `c4a4b83187cc814c89d99e3858035f1bee87a4b9011078f8ce04a41c2712b796` at commit 5b80ced; the packet directory was deleted, not committed). The packet at the final commit will have a different sha.
- The plan's `Task 2` verify (full run with the `auth_scopes` test) and the plan-level `ci-local` gate did not run.

## Queued for dell-4

1. `bash scripts/security-packet.sh --update-docs` (runs `auth_scopes`, regenerates `docs/security/auth-matrix.md`); commit the refreshed matrix and record the packet sha256.
2. `bash scripts/fuzz-smoke.sh | tee smoke.txt`, then `OSTRO_FUZZ_SUMMARY=smoke.txt bash scripts/security-packet.sh` for the smoke stats in the packet.
3. Long `evil_guest` and `smith_component` runs (14-08 queue).

## Residual-risk list (threat model section 18)

Audit tamper evidence relative to the last exported chain head and post-execution `audit_commit_failed`; injected-clock-only skew; node certificate or sealing key compromise; restore does not enforce old cluster down; bucket rollback undetectable; tenant ids in `/metrics` only with `metrics_tenant_labels = true`; unsigned modules allowed by default; presigned URLs and join tokens as bearers.

## Assumptions flagged for the reviewer

Leader-lease clock-drift bound, per-node quota shares, audit coalescing window, bearer format, signed-module default off, nodes inside the trusted computing base.

## Self-Check: PASSED (files exist; docs-check PASS; `bash -n` clean on the script; shellcheck not installed)
