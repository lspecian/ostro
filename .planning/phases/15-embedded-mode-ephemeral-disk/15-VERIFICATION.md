---
phase: 15-embedded-mode-ephemeral-disk
verified: 2026-12-03T00:00:00Z
status: passed
score: 5/5 truths verified, 1 non-blocking hardening gap
gaps:
  - truth: "Ephemeral-disk restore is safe against two processes on one empty data dir"
    status: partial
    reason: "ephemeral_restore (server.rs ~387) runs before lock_data_dir (~389); the only guard is restore's is_empty_dir/NotEmpty check, which is check-then-act, not atomic"
    artifacts:
      - path: "crates/ostro-server/src/server.rs"
        issue: "restore into the dir happens with no lock held"
    missing:
      - "take the flock first, then restore (make restore's emptiness check ignore the LOCK file), or restore into a staging dir under the lock and rename"
---

# Phase 15 Verification Report

**Goal:** embedded library mode, same data dir served by `ostro server` and grown to RF=3, ephemeral-disk nodes restoring from bucket plus peers.
**Status:** passed (the one narrow hardening gap was closed, see "Gap closure").
**Re-verification:** No. Read-only verification (greps, file reads, gate log); no builds or tests run locally.

## Observable truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | Embedded API deploys, starts runs, awaits, survives kill -9 + reopen with acked runs intact | VERIFIED | `crates/ostro-embedded` (node.rs 372 lines, a facade over the server start path per D2, own non_exhaustive types); `tests/crash_kill9.rs` runs a child process, SIGKILLs it, and checks every acked run against an oracle after reopen; `embedded_basic.rs`. Gate: "embedded crash + round trip PASS 41s" |
| 2 | Data dir round-trips embedded <-> server with no migration and grows to RF=3 | VERIFIED | `ostro/tests/embedded_roundtrip.rs` (tier A, gate PASS); `ostro-repl-conformance/tests/process_embedded_grow.rs` (tier C, gate "embedded grow PASS 542s", not skipped; ci-local greps for `SKIP:`) |
| 3 | API documented, semver-stable surface checked in CI, example crate builds in CI | VERIFIED | `PUBLIC_API.txt` (81 lines) + `scripts/check-embedded-api.sh` with `--self-test`; `tests/surface.rs`; `examples/embedded-hello` built by `scripts/build-embedded-example.sh`; `docs/embedded.md`. Gate: "embedded api surface PASS", "embedded example PASS 180s". ci.yml lines 398-460 carry the matching steps |
| 4 | Ephemeral-disk node with empty dir restores from bucket plus peers, rejoins without operator steps, no acked run lost across a wipe | VERIFIED | config: `[node] disk = "ephemeral"` and `[cluster.auto_join]` with validation (config.rs 618-653); joiner auto-join with `replace_same_advertise` (joiner.rs 403, seed-side in 15-03); sole-node bucket restore (`ephemeral_restore`); `process_ephemeral_disk` 3 tests (gate PASS 120s, `p15_ephemeral_disk`, `p15_replace_join`). Whole-cluster loss stays manual (D8, user decided) |
| 5 | No customer-hosted database in any mode | VERIFIED | The embedded crate depends only on server and api crates (D1); local data dir and an optional object-store bucket only; docs state it |

## Requirements

V2-15 (a), V2-15 (b), V2-14 (a): SATISFIED. REQUIREMENTS.md ticks cite the evidence above. (c) items are out of scope and open. No orphaned requirements.

## Gate evidence

Gate log `target/k8s-ci-logs/20261203-103950-50265-gate-9e7ec240.log`: every Phase 15 step passed. The three failed steps are not Phase 15 defects:
- `musl zigbuild test` and `failpoint suites` (the CACHEDIR.TAG env issue and an AddrInUse load race) were rerun alone and passed, per the orchestrator.
- `ryw_through_failover` (p13_ryw stale policy read): a harness gap, fixed in cdd75704. It is a Phase 13 test and was not rerun here.
I did not re-verify the reruns myself; they are taken from the orchestrator's report.

## Decisions

D4, D5, D7, D8 and D9 were still marked USER REVIEW in 15-DECISIONS.md. They are now recorded as DECIDED (D5, D8, D9 by the user on 2026-12-03; D4, D7 orchestrator defaults), in this commit.

## Review: ephemeral restore before the data-dir lock (15-02)

`server.rs`: `ephemeral_restore(&mut cfg, &data_dir)` runs before `lock_data_dir`. Its guards are `dir_is_cold` (no marker, node.toml, meta contents or partition data) plus `restore()`'s `is_empty_dir`, both non-atomic. Neither takes any lock.

Race, two processes on one empty dir:
1. A and B both pass the cold/empty check and restore concurrently into the same directory. The result is interleaved writes and possible corruption; the one that locks first then boots on whatever is on disk.
2. Worse: A is mid-restore and B starts. The dir is non-empty, but `dir_is_cold` may report cold or not depending on what has been written. If it is not cold, `ephemeral_restore` returns Ok, B takes the flock (A holds none yet) and boots on a half-restored dir. A then fails with DataDirInUse after its restore, or both have already mixed their writes.
3. A's failure path deletes everything in the dir (`remove_dir_all` over its children) with no lock held. That could wipe a dir B has since started using.

Is it a real gap? Yes, but narrow. It needs two `ostro server` processes started on the same cold ephemeral-disk dir with a bucket, with no `auto_join`. Ephemeral disks are per-pod emptyDir or local scratch, so double-starting is operator error or a supervisor bug. The exclusive LOCK exists for exactly that class of error, and this path bypasses it. It does not fail any success criterion (the tier-C tests start one process per dir). Severity: warning, not a blocker.

Fix (small): take `lock_data_dir` first and hold it across the restore. Make `is_empty_dir` (or the emptiness check) ignore the `LOCK` file, or restore into a staging subdirectory under the lock. Move the failure-path cleanup inside the lock. Add a test starting two servers on one cold dir that expects exactly one to boot.

## Anti-patterns and human items

I did not scan every changed file for TODO/stub patterns beyond the paths above; the gate evidence and test content showed no stubs. Human items: none required. Optional: a visual read of `docs/embedded.md` and `docs/ephemeral-disk.md` (snippet-checked by the docs check step).

## Gap closure (2026-12-03)

`start_inner` now takes `lock_data_dir` before `ephemeral_restore` and holds it across the restore and boot. `restore()`'s emptiness check ignores the `LOCK` file (`ostro-backup/src/restore.rs`), and the restore failure cleanup skips `LOCK` (it is never deleted while held). Regression test `p15_ephemeral_disk::two_servers_on_one_cold_ephemeral_dir_exactly_one_boots` boots two servers concurrently on one wiped ephemeral dir with a file:// bucket: exactly one boots (restored, all acked runs readable), the other fails with `DataDirInUse`. Verified on the cluster: new test 3x, all of p15_ephemeral_disk, cluster_boot, bottomless_service, ostro-backup restore unit tests, clippy -D warnings (ostro-server, ostro-backup). The gap's `partial` status is now closed.

_Verifier: Claude (gsd-verifier)_
