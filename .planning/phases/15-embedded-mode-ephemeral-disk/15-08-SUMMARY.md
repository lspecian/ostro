---
phase: 15-embedded-mode-ephemeral-disk
plan: 08
subsystem: tier-c-tests
tags: [ephemeral-disk, auto-join, tier-c, V2-14]
requires: [15-02, 15-03]
provides:
  - "ProcCluster::make_ephemeral_disk / wipe_data_dir_and_restart harness helpers"
  - "tier-C process_ephemeral_disk (3 variants), in-process auto-join success test"
key-files:
  modified:
    - crates/ostro-repl-conformance/src/harness/process.rs
    - crates/ostro-server/tests/p15_replace_join.rs
  created:
    - crates/ostro-repl-conformance/tests/process_ephemeral_disk.rs
metrics:
  completed: 2026-12-03
---

# Phase 15 Plan 08: Ephemeral-disk wipe, tier C Summary

In a real 3-process cluster under the continuous workload, a joiner is SIGKILLed, its whole data dir deleted and restarted with `[node] disk = ephemeral` + `[cluster.auto_join]`: it rejoins by itself under a new id, the old id becomes a Removed tombstone, RF 3 returns in about a second, and no acknowledged run is lost.

## What changed
- Harness (`process.rs`, inherent methods on `ProcCluster`): `make_ephemeral_disk(i, seed)` mints a 24 h node token on the seed, writes it 0600 to `<root>/join-token-<i>`, sets `disk = ephemeral`, `cluster.advertise = [listen addr with port]`, `auto_join` (seed API url, ca_hash, token_file), rewrites the config. `wipe_data_dir_and_restart(i)` kills if running, deletes the data dir, restarts, reads the new id from the `cluster-seeds.toml` marker (auto-join prints no `joined cluster` line) and re-keys the node.
- `tests/process_ephemeral_disk.rs` (3 ignored tier-C tests; setup = seed + `cluster init` + 2 joins, load until 200 acked): `wipe_follower_only_node` (+ negative control), `wipe_leader_of_partitions` (POST /v1/cluster/rebalance until a joiner leads, victim leads partition 0; ISR-only election audit), `double_wipe_same_address` (2 -> 4 -> 5, two tombstones, one live member at the address). Checks: new id != old, old `removed`, RF 3 / full ISR without the old id, >= 20 new acks after the wipe, then the unchanged `final_checks` + `outcomes` over all acked runs.
- Extra (a): `ephemeral_node_auto_joins_and_rejoins_after_a_wipe` in `p15_replace_join.rs`: in-process seed + ephemeral auto_join node boots from an empty dir (id 2), data dir deleted, same config boots again (id 3), 2 tombstoned, exactly one live member at the address. Green.

## Results (lane 15-08, dell-2; green twice in a row, 6 of 6 passes, clippy -D warnings clean)
Report excerpt (wipe_leader_of_partitions): `victim: joiner 2, leads partitions [0]`; `wipe: node 2 -> 4; restart to joined+ready 407 ms; tombstone 1.3 ms after; RF 3 810 ms after; acked since the kill 57`; `325 acknowledged runs checked: completed 325; lost 0; duplicate journal entries 0`; `final checks ... pass`.
Across passes: restart to joined+ready 0.4-0.9 s, RF 3 / full ISR 0.2-0.8 s after, 0 lost acked runs in every variant (236-325 runs), `wipe_follower_only_node` negative control: `412 member alive: still has contact`, members unchanged `{1,3,4 active; 2 removed}`. Each test about 12-15 s.

## Deviations from Plan
- [Rule 1 - Bug in own helper] First runs failed: the harness joiner config advertised the bare ip (`[cluster] advertise = [ip]`), so the auto-joined node was recorded without a port and the cluster could not reach it ("metadata raft did not elect a leader"). `make_ephemeral_disk` now advertises `listen` with its port (the same string `add_node --advertise-cluster` uses). Not a product bug: operators set `advertise` host:port (see the fixtures); worth a docs sentence (15-07 fixtures already show host:port).
- Negative control asserts on the CLI text (`HTTP 412` and `still has contact`): the `ostro cluster join` CLI prints the message, not the `member_alive` code. The REST-level `member_alive` code is asserted in `p15_replace_join` (15-03).
- Leader variant needs `POST /v1/cluster/rebalance`: placement starts with the seed leading every partition, so without it the victim leads nothing. Precondition failures are explicit (`precondition` oracle).
- Extra (b), replacement refused by the quorum guard: NOT tested. Reaching the guard needs two of three voters dead, and then the surviving seed has no meta quorum or leader, so the join stalls before `request_remove` runs; a 5-node harness cluster is not cheap. The guard path is the unchanged `request_remove` (`?`), covered by the existing remove-quorum tests.
- Tier C seed is never the wiped node (the auto-join goes through it); a whole-cluster loss stays the D8 manual restore runbook.
- Test commands pass `OSTRO_P13_REPORT_DIR` as an absolute path (the harness requires it).

## ci-local hunk (scripts/ci-local.sh, after check_cluster_restore; apply in 15-09)
```bash
# 15-08 (V2-14): ephemeral-disk wipe, tier C (no SeaweedFS needed).
# Keep in sync with the "ephemeral-disk wipe" step of .github/workflows/ci.yml.
check_ephemeral_disk() {
  local out rc=0
  cargo build -p ostro --features failpoints --target-dir target/failpoints --locked || return 1
  out="$(OSTRO_P13_REPORT_DIR="${OSTRO_P13_REPORT_DIR:-$ROOT/target/p13-reports}" \
    cargo test --release -p ostro-repl-conformance --features failpoints --locked \
      --test process_ephemeral_disk -- --ignored --test-threads=1 --nocapture 2>&1)" || rc=$?
  echo "$out"
  [[ "$rc" -eq 0 ]] || return 1
  grep -Eq 'test result: ok\. 3 passed' <<<"$out" || { echo "process_ephemeral_disk: expected 3 passed"; return 1; }
  if grep -q 'SKIP:' <<<"$out"; then echo "process_ephemeral_disk skipped"; return 1; fi
}
```
and next to `step "whole-cluster restore (tier C)" check_cluster_restore`:
```bash
  step "ephemeral-disk wipe (tier C)" check_ephemeral_disk
```

## ci.yml hunk (after the "whole-cluster restore" step; orchestrator applies)
```yaml
      - if: matrix.name == 'linux-x86_64-gnu'
        name: ephemeral-disk wipe (tier C)
        # 15-08 V2-14: 3 nodes under load -> SIGKILL a joiner, delete its data dir, restart with
        # disk = ephemeral + auto_join: new id, tombstone, RF 3, no lost acked runs. Keep in sync
        # with check_ephemeral_disk in scripts/ci-local.sh.
        env:
          OSTRO_P13_REPORT_DIR: ${{ runner.temp }}/ostro-p13-reports
        run: |
          cargo build -p ostro --features failpoints --target-dir target/failpoints --locked
          out="$(cargo test --release -p ostro-repl-conformance --features failpoints --locked --test process_ephemeral_disk -- --ignored --test-threads=1 --nocapture 2>&1)" || { echo "$out"; exit 1; }
          echo "$out"
          grep -Eq 'test result: ok\. 3 passed' <<<"$out"
          if grep -q 'SKIP:' <<<"$out"; then echo "process_ephemeral_disk skipped"; exit 1; fi
```

## Self-Check: PASSED
