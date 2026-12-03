---
phase: 15-embedded-mode-ephemeral-disk
plan: 09
subsystem: ci-gate
tags: [ci-local, gate, embedded, ephemeral-disk]
requires: [15-01, 15-02, 15-03, 15-04, 15-05, 15-06, 15-07, 15-08]
provides: ["ci-local steps for Phase 15", "15-VALIDATION.md evidence", "V2-15 (a,b) and V2-14 (a) ticks"]
key-files:
  modified: [scripts/ci-local.sh, CHANGELOG.md, .planning/RESERVATIONS.md, .planning/REQUIREMENTS.md, .planning/ROADMAP.md, .planning/STATE.md]
  created: [.planning/phases/15-embedded-mode-ephemeral-disk/15-VALIDATION.md]
metrics:
  completed: 2026-12-03
---

# Phase 15 Plan 09: Phase 15 gate Summary

Five new permanent ci-local steps (embedded crash + round trip, embedded grow tier C, ephemeral-disk wipe tier C, embedded api surface, embedded example) all PASS in a full ci-local gate on the cluster; CHANGELOG, RESERVATIONS, REQUIREMENTS ticks (V2-15 a,b; V2-14 a) and ROADMAP applied.

## What was done
- `scripts/ci-local.sh`: `check_embedded_api`, `check_embedded_example`, `check_embedded_crash` (crash_kill9 + embedded_basic + surface, then `embedded_roundtrip` expecting 1 passed), `check_embedded_grow` (1 passed), `check_ephemeral_disk` (3 passed); steps after "Phase 13 tier C" and after "docs check". No SKIP allowed in the tier C steps. FAILPOINT_CRATES unchanged (no failpoint crate added).
- `CHANGELOG.md` Unreleased (1.1) entry; RESERVATIONS rows for crate `ostro-embedded` and `JoinRequest.replace_same_advertise` / `--replace-same-advertise` (config keys row already existed).
- `15-VALIDATION.md`: evidence, workflow hunks, failures and reruns.
- ci.yml: commit on branch `wip/15-09-workflows` (never main); hunks are in 15-VALIDATION.md under "Workflow hunks" (also below by reference).

## Gate result (full ci-local, lane gate, base 9e7ec240 + diff)
All steps PASS except three; each passed when rerun alone on lane 15-09:
1. `cargo test`: `triggers_e2e::cron_cli_policies` "no target dir (CACHEDIR.TAG)" in the gate lane's target dir (environment). Rerun with CACHEDIR.TAG present: 3 passed. Load-only/environmental.
2. `failpoint suites`: `ostro-repl-conformance ryw::ryw_through_failover`: 1 stale read (policy failover2-q5, read 943200000 after 1580400000 written). Not in the known-flake list. 3/3 reruns alone passed (11 passed each). Oracle untouched. Not reproduced; recorded as unexplained one-off, needs the orchestrator's judgement.
3. `musl zigbuild test`: `p14_integration::enforcement_during_uploads` AddrInUse bind race. Rerun alone: 11 passed. Load-only.
Phase 15 steps, p15_replace_join, p15_ephemeral_disk, cluster_boot/cluster_api/bottomless_service, whole-cluster restore, jepsen smoke, campaign smoke, docs/workflow checks: PASS.

## Deviations from Plan
- The plan said not to run the full gate here; the orchestrator's task instructions overrode that (full gate on lane gate was requested). Tier-C steps ran as part of it rather than in separate lane runs.
- Lane `gate` could not be dropped (`ostro-k8s-ci` refuses: "gate cannot be dropped"); its 196 GB dir on dell-3 stays for the orchestrator. Lane 15-09 dropped.

## Open items
- ryw_through_failover stale read (above).
- USER REVIEW decisions D4, D5, D7, D8, D9 in 15-DECISIONS: not changed, await user.
- V2-15 (c), V2-14 (b, c) remain open.
- Apply ci.yml hunks from `wip/15-09-workflows`.
- V2-14/V2-15 lines were absent from REQUIREMENTS.md; added to the v2 list with ticks.
