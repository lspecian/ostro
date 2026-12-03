# Phase 15 Validation (gate 15-09)

## Gate commit
Gate run on base commit 9e7ec240 plus the 15-09 working-tree diff (ci-local steps, CHANGELOG, RESERVATIONS, and the wip ci.yml hunks so `workflow validation` and `failpoint list sync` ran against them). Lane `gate` on the microk8s cluster (dell-3), 2026-12-03, log `target/k8s-ci-logs/20261203-103950-50265-gate-9e7ec240.log`. The final 15-09 commit contains the same ci-local.sh; only ci.yml differs (applied by the orchestrator from branch `wip/15-09-workflows`).

## Evidence table
| Suite / step | Command | Result | Report |
|---|---|---|---|
| embedded crash + round trip (tier A) | `check_embedded_crash`: ostro-embedded `crash_kill9`, `embedded_basic`, `surface`; ostro `embedded_roundtrip` | PASS 41 s (gate) | gate log |
| embedded grow (tier C) | `process_embedded_grow` (1 passed, no SKIP) | PASS 542 s | gate log |
| ephemeral-disk wipe (tier C) | `process_ephemeral_disk` (3 passed, no SKIP) | PASS 120 s | gate log |
| embedded api surface | `check-embedded-api.sh` + `--self-test` | PASS | gate log |
| embedded example | `build-embedded-example.sh` | PASS 180 s | gate log |
| seed replace-join, ephemeral boot | `p15_replace_join`, `p15_ephemeral_disk` (inside `cargo test`) | PASS | gate log |
| Regression: cluster_boot, cluster_api, bottomless_service | inside `cargo test` | PASS | gate log |
| Regression: whole-cluster restore (tier C, SeaweedFS) | `process_cluster_restore` (2 passed) | PASS 112 s | gate log |
| docs check, helm check, workflow validation, failpoint list sync, P12/P13/P14 gates | ci-local | PASS | gate log |
| Phase 13 tier C, mutant matrices, campaign smoke, jepsen smoke, kafka legs | ci-local | PASS | gate log |
| musl release, size limit, release dry run, image | ci-local | PASS | gate log |

`FAILPOINT_CRATES` is unchanged (Phase 15 adds no failpoint crate); `failpoint list sync (ci.yml)` PASS.

## Full gate result
Full ci-local on lane `gate` ran the whole script (all steps incl. SeaweedFS/Kafka). 3 steps FAILED, all passed when the failing test was rerun alone on lane 15-09:
- `cargo test`: `triggers_e2e::cron_cli_policies` panicked "no target dir (CACHEDIR.TAG) above .../lanes/gate/src/target/..." (gate lane target dir lacks CACHEDIR.TAG; environment, not code). Rerun with `touch target/CACHEDIR.TAG`: 3 passed (128 s).
- `failpoint suites`: `ostro-repl-conformance --test ryw::ryw_through_failover`: "1 stale reads ... policy failover2-q5: 1580400000 written (#855) but read 943200000". NOT in the known-flake list. Passed in the same gate's earlier plain `cargo test` run and 3/3 on rerun alone (ryw 11 passed each, 300-372 s). Treated as an unexplained one-off; flagged for the orchestrator (see SUMMARY open items). Oracle untouched.
- `musl zigbuild test`: `p14_integration::enforcement_during_uploads` "server start: Bind AddrInUse 127.0.0.1:35505" (port race under load). Rerun alone (glibc): 11 passed.
Skips (pre-existing, human_needed): `OSTRO_TEST_PG_URL` / `OSTRO_TEST_MYSQL_URL` unset.

## Workflow hunks
Branch `wip/15-09-workflows` (one commit on top of main at gate time) holds the ci.yml change; hunks below for the orchestrator.

```yaml
# after whole-cluster restore step:
      - if: matrix.name == 'linux-x86_64-gnu'
        name: embedded crash + round trip (tier A)
        # 15-04/15-05 V2-15: kill -9 + reopen with an acked-run oracle, public surface test, and
        # the embedded <-> server data-dir round trip. Keep in sync with check_embedded_crash.
        run: |
          cargo test -p ostro-embedded --locked --test crash_kill9 --test embedded_basic --test surface
          out="$(cargo test -p ostro --locked --test embedded_roundtrip -- --test-threads=1 --nocapture 2>&1)" || { echo "$out"; exit 1; }
          echo "$out"
          grep -Eq 'test result: ok\. 1 passed' <<<"$out"
      - if: matrix.name == 'linux-x86_64-gnu'
        name: embedded grow (tier C)
        # 15-05 V2-15: embedded data dir served by ostro and grown to RF 3. Keep in sync with check_embedded_grow in scripts/ci-local.sh.
        env:
          OSTRO_P13_REPORT_DIR: ${{ runner.temp }}/ostro-p13-reports
        run: |
          cargo build -p ostro --features failpoints --target-dir target/failpoints --locked
          out="$(cargo test --release -p ostro-repl-conformance --features failpoints --locked --test process_embedded_grow -- --ignored --test-threads=1 --nocapture 2>&1)" || { echo "$out"; exit 1; }
          echo "$out"
          grep -Eq 'test result: ok\. 1 passed' <<<"$out"
          if grep -q 'SKIP:' <<<"$out"; then echo "process_embedded_grow skipped"; exit 1; fi
      - if: matrix.name == 'linux-x86_64-gnu'
        name: ephemeral-disk wipe (tier C)
        # 15-08 V2-14: SIGKILL a joiner, delete its data dir, restart with disk = ephemeral + auto_join: new id, RF 3, no lost acked runs. Keep in sync with check_ephemeral_disk in scripts/ci-local.sh.
        env:
          OSTRO_P13_REPORT_DIR: ${{ runner.temp }}/ostro-p13-reports
        run: |
          cargo build -p ostro --features failpoints --target-dir target/failpoints --locked
          out="$(cargo test --release -p ostro-repl-conformance --features failpoints --locked --test process_ephemeral_disk -- --ignored --test-threads=1 --nocapture 2>&1)" || { echo "$out"; exit 1; }
          echo "$out"
          grep -Eq 'test result: ok\. 3 passed' <<<"$out"
          if grep -q 'SKIP:' <<<"$out"; then echo "process_ephemeral_disk skipped"; exit 1; fi

# after order-saga example step:
      - if: matrix.name == 'linux-x86_64-gnu'
        name: ostro-embedded public surface + embedded-hello example
        # keep in sync with check_embedded_api / check_embedded_example in scripts/ci-local.sh
        run: |
          bash scripts/check-embedded-api.sh
          bash scripts/check-embedded-api.sh --self-test
          bash scripts/build-embedded-example.sh
```

## Full gate
The full `ci-local` was run by 15-09 itself on lane `gate` (as the orchestrator requested); the result is above. Re-run on the final main commit if the orchestrator wants a clean all-PASS gate.

## USER REVIEW decisions (15-DECISIONS D4, D5, D7, D8, D9)
Unchanged by this plan; still awaiting the user's confirmation.
