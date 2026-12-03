---
phase: 15-embedded-mode-ephemeral-disk
plan: 03
subsystem: cluster-membership
tags: [join, replace, ephemeral-disk, V2-14]
requires: []
provides:
  - "JoinRequest.replace_same_advertise (REST serde default false; proto field 6, additive)"
  - "handle_join replace-by-advertised-address step (dead twin force-removed, live twin refused member_alive)"
  - "ostro cluster join --replace-same-advertise"
affects: [15-02, 15-08]
key-files:
  modified:
    - crates/ostro-api/src/phase13.rs
    - crates/ostro-api/src/phase13_adapters.rs
    - crates/ostro-proto/proto/ostro/api/v1/cluster.proto
    - crates/ostro-server/src/p13/join.rs
    - crates/ostro-server/src/p13/membership.rs
    - crates/ostro-server/src/p13/joiner.rs
    - crates/ostro-server/src/p13/mod.rs
    - crates/ostro-cli/src/commands/cluster.rs
    - crates/ostro/src/main.rs
  created:
    - crates/ostro-server/tests/p15_replace_join.rs
decisions:
  - "D9 (user, 2026-12-03): match the replacement by advertised cluster address"
  - "D8 (user, 2026-12-03): whole-cluster loss stays the manual `ostro restore` runbook"
metrics:
  completed: 2026-12-03
---

# Phase 15 Plan 03: Replace-join Summary

A joiner with `replace_same_advertise = true` makes the seed force-remove every dead non-Removed member advertising the same cluster address (via `request_remove(.., true)`, quorum guard unchanged) before allocating a new id; a twin that still has contact is refused with 412 `member_alive`.

## What changed
- `JoinRequest.replace_same_advertise` (`#[serde(default)]`; proto `JoinClusterRequest` field 6, bool); every JoinRequest/JoinArgs/JoinPlan site gets the field, `false` everywhere except the new CLI flag.
- `membership::member_is_live` wraps the existing `live_now` probe; `join::replace_same_address` runs after CSR validation and before `allocate`, skipped for resumes and flag-off requests.
- OpenAPI snapshot updated by adding exactly the new property.

## Tests
- `p15_replace_join`: no twin -> plain join; flag off -> twin address joins again, nothing removed; flag on -> both dead twins tombstoned, joiner gets max+1; repeat wipe/rejoin -> further tombstone, one live member at the address; live twin (the seed) -> 412 `member_alive`, members unchanged.
- ostro-api / ostro-proto suites, Phase 13 join tests, CLI tests, clippy: see report.

## Deviations from Plan
- The quorum-breaking-replacement case is not exercised in-process: it needs a multi-voter cluster with a dead voter, which p13_join's single-seed helpers cannot build. The path returns the unchanged `request_remove` error via `?` (existing remove-quorum tests cover the guard); Tier C (15-08) exercises a real 3-node wipe.
- A "live" twin is the seed itself (always in contact), since single-seed helpers cannot hold a second live member.
- Joiner flag is plumbed through `JoinArgs`/`JoinPlan`; the automatic caller is 15-02.
