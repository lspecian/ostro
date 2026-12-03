---
phase: 15-embedded-mode-ephemeral-disk
plan: 07
subsystem: docs
tags: [docs, embedded, ephemeral-disk, V2-15, V2-14]
requires: [15-02, 15-05, 15-06]
key-files:
  created: [docs/embedded.md, docs/ephemeral-disk.md]
  modified: [docs/README.md, docs/cluster-operations.md, docs/bottomless.md]
requirements-completed: []
completed: 2026-12-03
---

# Phase 15 Plan 07: Embedded and ephemeral-disk docs Summary

Two pages, snippet-checked: `docs/embedded.md` (API, loopback listener, data-dir compatibility both ways, grow to cluster, semver gate, limits) and `docs/ephemeral-disk.md` (model, recovery modes, config fixtures, token TTL, Kubernetes, failure modes, whole-cluster loss stays manual).

## Verification
`bash scripts/docs-check.sh` (no build, run locally in the worktree): PASS, 74 files, 32 snippets verified. No remote lane used.

## Facts recorded
RunSummary.result only via get_run; embedded node binds loopback HTTP and cluster ports (no-port option future work); ephemeral node needs auto_join or [backup] url; replace by advertised address (StatefulSet DNS, not DHCP); whole-cluster loss = manual `ostro restore`; empty-dir ephemeral node never boots as a fresh voter. Embedded quotable block is main.rs 16-24; the single-node fixture is quoted as lines 1-6.

## Deviations
- The `BootError::EphemeralMustJoin` message text is not quoted (not read from code); the failure table describes it.
- Time-to-RF-3 after a wipe is deferred to the 15-08 tier-C report (no number invented; 15-08 SUMMARY was not available).
- The `cargo add ... --git` URL and `--ttl 8760h` in the examples are illustrative shell, not checked by docs-check.

## Self-Check: PASSED
