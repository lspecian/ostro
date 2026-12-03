---
phase: 15-embedded-mode-ephemeral-disk
plan: 02
subsystem: server-boot
tags: [ephemeral-disk, auto-join, restore, config, V2-14]
requires: [15-03]
provides:
  - "[node] disk = persistent|ephemeral, [cluster.auto_join] config + validate_ephemeral_disk (D7)"
  - "p13::joiner::auto_join (empty-dir join with replace_same_advertise, retry until join_timeout)"
  - "server::ephemeral_restore (sole node restores from bucket into an empty dir, takeover forced)"
  - "BootError::EphemeralMustJoin"
affects: [15-07, 15-08]
key-files:
  modified:
    - crates/ostro-server/src/config.rs
    - crates/ostro-server/src/p13/joiner.rs
    - crates/ostro-server/src/cluster.rs
    - crates/ostro-server/src/server.rs
    - crates/ostro-cluster/src/identity.rs
    - .planning/RESERVATIONS.md
  created:
    - crates/ostro-server/tests/p15_ephemeral_disk.rs
    - crates/ostro-server/tests/fixtures/ephemeral-disk-join.toml
    - crates/ostro-server/tests/fixtures/ephemeral-disk-single.toml
decisions:
  - "D7: ephemeral needs [cluster.auto_join] or [backup] url, enforced at config validation"
  - "Restore runs before lock_data_dir (restore requires an empty dir; the LOCK file would break that)"
metrics:
  completed: 2026-12-03
---

# Phase 15 Plan 02: Ephemeral-disk boot Summary

An ephemeral-disk node on an empty data dir joins its cluster by itself (auto_join, new node id, replace-by-advertised-address) or, as a sole node, restores the bucket and continues the prefix with takeover; warm restarts boot unchanged.

## What changed
- Config: `NodeSection.disk` (`DiskMode`), `ClusterSection.auto_join` (`AutoJoinSection`, token inline/file/env, redacted by `--print-config`), `validate_ephemeral_disk` wired into `validate()`.
- `joiner::auto_join` runs at the top of `ClusterServices::start`; it leaves the marker, so the existing marker-first path (BootMode::Joiner) takes over. Transient refusals retry every 2 s until `join_timeout`; 400/401/403/404, CA/pin/level mismatches fail at once; the token is scrubbed from errors.
- `boot_mode`: ephemeral + (peers or auto_join) + would-be Fresh gives `BootError::EphemeralMustJoin`.
- `server::ephemeral_restore`: cold dir + no peers/auto_join + backup on: restore, force `takeover`; no manifest = fresh node; failure is fatal and empties the half-written (previously cold) dir.
- `dir_is_cold` (marker, node.toml, meta, state/wal all absent) shared by both branches.

## Tests (lane 15-02, dell-3, all green, clippy -D warnings clean)
- config unit + `tests/config.rs`; `p15_ephemeral_disk` (7 config/boot tests): defaults, fixtures round trip, validation rules, redaction/token resolve, restore after disk loss (runs survive, new runs accepted, `restored_from` present; warm restart has none), unreachable seed fails within bound without the token, peers + empty dir refused.
- `cluster_boot`, `bottomless_service`, `ostro-cluster` identity lib tests unchanged and passing.

## Deviations from Plan
- [Rule 3] The restore runs before `lock_data_dir` rather than after, because `restore` refuses a non-empty dir and the lock file lives in the data dir. Exclusion in that tiny window relies on restore's own NotEmpty check.
- No in-process auto_join success test: p13_join helpers do not make a 2-node cluster cheap; the end-to-end proof is 15-08.
- `ephemeral-disk-single.toml` fixture has no cluster_id/credentials (minimal for docs).

## Self-Check: PASSED
