---
phase: 15-embedded-mode-ephemeral-disk
plan: 05
subsystem: embedded
tags: [embedded, data-dir, round-trip, grow, rf3, V2-15]
requires: [15-01]
provides:
  - "tier A: embedded -> `ostro server` -> embedded round trip with the real binary (no migration)"
  - "tier C (#[ignore]): embedded dir -> ostro server -> cluster init -> two joins -> RF 3 -> embedded refuses (ClusterMember, multi-voter branch)"
  - "ProcCluster::adopt_cluster_id (harness helper)"
affects: [15-09]
key-files:
  created:
    - crates/ostro/tests/embedded_roundtrip.rs
    - crates/ostro-repl-conformance/tests/process_embedded_grow.rs
  modified:
    - crates/ostro/Cargo.toml
    - crates/ostro-repl-conformance/Cargo.toml
    - crates/ostro-repl-conformance/src/harness/process.rs
    - Cargo.lock
decisions:
  - "No cluster.rs fix: `ClusterCa::load_or_issue_node_cert` already reissues the node certificate when its SAN set differs from the advertise set (`load_or_issue` compares exact SANs), and the tier-C test confirms init and joins work on the embedded dir."
requirements-completed: []
completed: 2026-12-03
---

# Phase 15 Plan 05: Server <-> embedded data-dir round trip and grow to RF 3 Summary

The same data dir is used by the embedded API and the real `ostro server` in both directions with no migration, and an embedded-written dir becomes a working RF 3 cluster.

## Commits
- see `git log` (single commit `feat(15-05)`).

## Verification (ostro-k8s-ci lane 15-05, dell-3)
- Tier A `cargo test -p ostro --locked --test embedded_roundtrip`: 1 passed (6 s warm). Embedded writes (3 completed runs + 1 waiting on a signal), the server binary (`--data-dir`, server profile) lists the workflow and runs with results, the signal completes the waiting run over REST, 2 new REST runs complete, `Node::open` while the server holds the dir is `DirInUse`, SIGTERM exits clean, embedded reopens: 6 runs, results equal (`get_run`), idempotent redeploy.
- Tier C `process_embedded_grow`: 1 passed, no SKIP. 20 embedded runs readable under the server; `cluster init` + two joins reached RF 3 / full ISR 1.8 s after the second join; old runs readable after the grow; 5 new runs complete; `final_checks` clean (replica identity, LA rule, ISR-only elections); after node 1 stops, `Node::open` returns `Error::ClusterMember` ("the metadata group has 3 voters"): this covers the multi-voter branch 15-01 left untested.
- `cargo clippy -p ostro -p ostro-repl-conformance --all-targets --locked -D warnings`: clean. `cargo fmt`: clean.

## Findings
- `RunSummary.result` is None for entries from `list_runs` (list rows carry no result); `get_run` returns it. The tests use `get_run`. 15-06/15-07 docs should say so (the field doc in types.rs could be tightened).
- The embedded dir's cluster id is a generated uuid, so the harness's `conf-<seed>` id (in node 1's and the joiners' configs) conflicted; the test reads `node.toml` and calls the new `ProcCluster::adopt_cluster_id`, and node 1's config loses the harness test-CA import (the server profile default uses the CA the dir holds). No data-dir edit.
- Embedded partitions: the test uses 4 (the harness spec); the embedded default 16 equals the server default, covered by tier A (default dir).

## Deviations from Plan
- [Rule 3] Added `ProcCluster::adopt_cluster_id` (harness helper, additive, not an oracle) in `crates/ostro-repl-conformance/src/harness/process.rs` so joiners accept an externally created cluster id.
- Tier A uses `common::server` (auth none, loopback) as the existing server-profile tests do; no auth weakening.
- Cargo.lock regenerated with `cargo metadata --offline` (two dev-dependency edges). `cargo deny` not run locally (no new third-party crate).

## ci-local hunk
Tier A needs no new step if `cargo test -p ostro --locked` runs in the existing ostro test step; otherwise:
```bash
check_embedded_roundtrip() {
  local out rc=0
  out="$(cargo test -p ostro --locked --test embedded_roundtrip -- --test-threads=1 --nocapture 2>&1)" || rc=$?
  echo "$out"; [[ "$rc" -eq 0 ]] || return 1
  grep -Eq 'test result: ok\. 1 passed' <<<"$out" || { echo "embedded_roundtrip: expected 1 passed"; return 1; }
}
check_embedded_grow() {
  local out rc=0
  cargo build -p ostro --features failpoints --target-dir target/failpoints --locked || return 1
  out="$(OSTRO_P13_REPORT_DIR="${OSTRO_P13_REPORT_DIR:-$ROOT/target/p13-reports}" \
    cargo test --release -p ostro-repl-conformance --features failpoints --locked \
      --test process_embedded_grow -- --ignored --test-threads=1 --nocapture 2>&1)" || rc=$?
  echo "$out"
  [[ "$rc" -eq 0 ]] || return 1
  grep -Eq 'test result: ok\. 1 passed' <<<"$out" || { echo "process_embedded_grow: expected 1 passed"; return 1; }
  if grep -q 'SKIP:' <<<"$out"; then echo "process_embedded_grow skipped"; return 1; fi
}
# steps (next to the other tier-C steps; no test services needed):
step "embedded <-> server round trip (tier A)" check_embedded_roundtrip
step "embedded dir grows to RF 3 (tier C)" check_embedded_grow
```
No ci.yml change beyond mirroring these two steps (no S3 needed).

## Issues
None.

## Self-Check: PASSED
