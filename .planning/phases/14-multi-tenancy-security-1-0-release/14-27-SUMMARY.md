---
phase: 14-multi-tenancy-security-1-0-release
plan: 27
subsystem: release gate
tags: [ci, gate, release-candidate, kafka, clock-gate]
requires: [14-01..14-34]
provides: [permanent Phase 14 CI steps, 1.0.0-rc.1 (local tag), release checklist]
affects: [scripts/ci-local.sh, .github/workflows (wip branch), Cargo manifests, docs]
key-files:
  created: [scripts/p14-grep-gates.sh, docs/release-checklist.md, CHANGELOG.md]
  modified: [scripts/ci-local.sh, scripts/forbidden-crates.sh, Cargo.toml, Cargo.lock, docs/install.md, README.md, docs/02-prd.md]
metrics:
  completed: 2026-12-03
---

# Phase 14 Plan 27: Phase 14 gate and 1.0.0-rc.1 Summary

Phase 14 checks are permanent in ci-local (and ci.yml on a wip branch); the full gate ran on dell-4 and found three real issues (a Kafka quota retry stall, un-annotated clock sites, a yanked crate), all fixed; the workspace is 1.0.0-rc.1 and the local annotated tag `v1.0.0-rc.1` exists.

**rc tag: pending-user** (the push decision is the user's; nothing was pushed).

## Commits (main)

- 60d83f3 ci(14-27): Phase 14 checks required in ci-local (new steps, `scripts/p14-grep-gates.sh`, forbidden crates extended, `<owner>` = lspecian, NFR-2.1 annotated)
- 5aa7ef2 release(14-27): 1.0.0-rc.1 (workspace + ostro-client version, Cargo.lock, OpenAPI snapshot, release checklist, CHANGELOG)
- 9ebf060 fix(14-27): Kafka trigger retries a quota refusal at its retry_after_ms
- 00de57a fix(14-27): strict clock gate annotations (comment-only) for Phase 6-13 sites
- 1434977 chore(14-27): pin-project-lite 0.2.17 -> 0.2.19 (yanked)
- 5be8f35 docs(14-27): release checklist, install scope, tracking files
- workflow branch `wip/14-27-workflows` (c3ffffe): ci.yml steps and release.yml without the macOS job (not on main)

## Gate report (dell-4 lane gate, load: two crash campaigns on the other cores)

Runs: gate 1 at 5aa7ef2 (killed by my own 4 h timeout inside the jepsen smoke; the ci-local summary never printed; per-step results read from the log), the remaining steps at 5aa7ef2, then the final full gate at 1434977 (11,547 s). Details and the per-step table are in 14-VALIDATION.md "Gate evidence".

Final gate at 1434977, all PASS except three steps that are load-only (below): fmt, clippy, build, sdk, guests, polyglot, clients, failpoint list sync, replication mutant matrix, P13 mutant matrix (9 bites incl. readd_stale_progress), wit-next-fixture, P13 tier C (incl. controlled_shutdown_followed_partition_stall), kafka legs (broker_auth, broker, kafka_trigger, kafka_failover, kafka_crash x5), whole-cluster restore (file + SeaweedFS), campaign smoke, phase 7 legs, fuzz smoke 30 s x 15, jepsen smoke, cargo deny, vendored, deny fixtures, forbidden crates, P12/P13/P14 grep gates incl. strict clock gate, docs check, helm check, workflow validation, musl release, musl size 62,585,520 B (limit 70,000,000), release dry run + install tests, image build + verify.

Red steps at 1434977 and what was done (all load-only, state explicitly; no test was edited):
- `cargo test`: `backup_cli::bucket_online_and_offline_round_trips` (PUT module / readyz timeout under load; listed known flake). ci-local's cargo test aborts at the first red binary, so `cargo test --workspace --locked --no-fail-fast` was run at the final HEAD with test services: no failure. `backup_cli` alone: passes in 8.8 s (gnu) and 8.5 s (musl).
- `failpoint suites`: `ostro-repl-conformance routing::internal_consumers_route` got a `schedule_overlap` 409 under load; 3 of 3 alone PASS (35-41 s). The 11 entries after it in FAILPOINT_CRATES (children_failpoints .. p14_test_hooks) were run separately: all PASS.
- `musl zigbuild test`: same `backup_cli` flake first; `cargo-zigbuild test --workspace --no-fail-fast` (musl) had no failure at 5aa7ef2; at the final HEAD one `fd_exhaustion` /readyz 60 s timeout (readyz 60 s timeout while the gnu workspace run shared the box; alone it passes in 10 s).

### Real issues the gate found

1. **Kafka tenant test (real bug, fixed 9ebf060).** `kafka_trigger::tenant_quota_and_suspension_pause_never_skip` (it SKIPs without a broker and had never run on dell-4) stalled at 18 of 30 runs, 3 of 3 times. Each refused start retried on its own doubling 1..30 s schedule, so retries clustered and an event-rate burst of 2 let two through per step. Now a quota 429 retries at its `retry_after_ms` (50 ms..30 s). Unit test added; kafka_trigger 6/6 three times in a row, clippy clean. The test now runs in ci-local (`kafka legs`) and in the GitHub Kafka job (broker from `scripts/test-services.sh`).
2. **Strict CLOCK_GATE (with ostro-bridge)**: 25 pre-existing un-annotated sites (the grep is per line); annotated inline (comment-only, two loops rewritten to a closure/let so rustfmt keeps the comment on the line). More than the plan's 10-line guideline, but comments only (00de57a).
3. **cargo deny**: pin-project-lite 0.2.17 yanked; Cargo.lock only to 0.2.19 (1434977).

## Deviations from Plan

- [Scope, orchestrator] Task 1 final measurements are not run (Jepsen gate, 60 s fuzz, benchmarks enforced, soak >= 2 h, 20-iteration Kafka crash, podman check, security packet): P12/P13 campaigns occupy dell-4 (D-P14-40). Recorded as pending with exact commands (14-VALIDATION.md, docs/release-checklist.md item 3). Per the user decision of 2026-12-03 they are before 1.0.0 final, not rc blockers.
- [User decision 2026-12-03] macOS dropped from 1.0: the macOS/notarization legs are removed from release.yml (wip branch); docs/install.md says build from source; the macOS acceptance item (spctl, stapler, codesign) is gone from the checklist, so the plan's Task 2 verify grep for `spctl` and `stapler` no longer applies. External review deferred to 1.x: SEC-05 stays unticked with that note; no "review pending" wording in README, install.md or security-model.md; `docs/security/review-findings.md` is unchanged. The LAN benchmark is listed as "before 1.0.0 final, user's three machines".
- [Plan verify] Task 1 verify mentions `build-image.sh`/`apache/kafka` greps: ci.yml starts Kafka through `scripts/test-services.sh` (stock `apache/kafka` has no SASL/SSL listeners; `broker_auth` would SKIP); the string `apache/kafka` appears in the step comment.
- [Rule 3] The ci-local `workflow validation` and `failpoint list sync` steps read the worktree ci.yml; on main they pass only after the orchestrator applies the workflow hunks (ci.yml's Failpoint suites list gains `p14_test_hooks`, in ci-local already).
- [Rule 1] `deploy/helm/ostro/examples/keda/trigger-auth.yaml` comment reworded (the plan's kubectl grep over chart YAML).
- cargo fmt for 14-29 files: already clean at the gate.
- Task 3 "re-run the 14-01 reservations script": the script is not in the tree; the ext constants and name rows were checked by grep against the code (RESERVATIONS "Phase 14 end" note).
- Task 4 not asked (orchestrator): `rc tag: pending-user`.

## Requirements (D-P14-35)

Ticked: SEC-02, SEC-03, SEC-04, DISP-06, DIST-02 (live install human_needed), DIST-03, TRIG-04, BACK-05, each with the evidence in REQUIREMENTS.md. Pending: SEC-05 (external review deferred to 1.x; fuzzing + threat model + packet done), QA-04, QA-05, DIST-01 (checklist items 5, 3+4, 2+6).

## Known limitations / open items

- Fairness: the 3-node test measured about 0.64 for a 3:1 weight against an ideal 0.75 (D-P14-15 per-node shares are approximate; test band [0.62, 0.9]); user decision pending on investigating before 1.0. Open.
- Pending before 1.0.0 final: the quiet-machine measurements, P12/P13 campaign results (`campaign-status.sh`), 7-day soak, LAN benchmark on the user's three machines, remote CI incl. scheduled fuzz, image/chart push, publishing.
- Restore-with-auth is not covered by the process harness; cron fires during a tenant suspension are dropped (documented).

## Workflow hunks

Branch `wip/14-27-workflows` (c3ffffe, on top of 5be8f35) holds the full files. The diff against main (5be8f35):

```diff
diff --git a/.github/workflows/ci.yml b/.github/workflows/ci.yml
index 59a8b59b..6e71a84d 100644
--- a/.github/workflows/ci.yml
+++ b/.github/workflows/ci.yml
@@ -63,8 +63,8 @@ jobs:
           bash scripts/check-vendored.sh
       - name: cargo-deny negative fixtures
         run: bash scripts/check-deny-fixtures.sh
-      - name: No chronik / tokio-uring / prometheus in the tree
-        # shared with ci-local.sh (P8-D17): anchored match, self-tested
+      - name: No chronik / tokio-uring / prometheus / sigstore / openssl / rdkafka / lz4-sys / zstd-sys / notify / chrono / bincode in the tree
+        # shared with ci-local.sh (P8-D17, extended by 14-27): anchored match, self-tested
         run: bash scripts/forbidden-crates.sh --self-test && bash scripts/forbidden-crates.sh
       - name: Phase 12 grep gates
         # shared with ci-local.sh (12-08, 12-18): one log path, no SetPartitionLeader,
@@ -75,6 +75,58 @@ jobs:
         # engine host, no Chronik text in the vendored driver, no InitCluster in the joiner,
         # clock gate over crates/ostro-server/src/{route,p13}
         run: bash scripts/p13-grep-gates.sh
+      - name: Phase 14 grep gates
+        # shared with check_p14_gates in ci-local.sh (14-27): no CC0/notify exception, no S3
+        # test server other than SeaweedFS, test endpoints only behind failpoints, no cluster
+        # CLI in scripts or chart files
+        run: bash scripts/p14-grep-gates.sh
+      - name: Strict clock gate (Phase 10 CLOCK_GATE + ostro-bridge)
+        # keep in sync with check_p14_gates in scripts/ci-local.sh
+        run: |
+          hits=$(grep -rnE "SystemTime::now\(|SystemClock\b|Instant::now\(" crates/ostro-server/src crates/ostro-partition/src crates/ostro-bridge/src $(ls -d crates/ostro-backup/src crates/ostro-triggers/src crates/ostro-objstore/src 2>/dev/null) | grep -v "crates/ostro-partition/src/clock.rs" | grep -v "crates/ostro-server/src/devclock.rs" | grep -v "clock-exempt:" || true)
+          test -z "$hits" || { echo "$hits"; exit 1; }
+      - name: Docs check (snippets + links, offline)
+        # 14-25 / 14-27: docs-check.sh, same as the "docs check" step of ci-local.sh
+        run: bash scripts/docs-check.sh
+
+  helm-chart:
+    name: helm chart (lint + kubeconform)
+    runs-on: ubuntu-24.04
+    steps:
+      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
+      - name: Offline Helm chart validation (lint + kubeconform)
+        # 14-13: helm lint --strict + kubeconform on the rendered chart; the pinned tools come
+        # from scripts/fetch-tools.sh. Same as the "helm check" step of ci-local.sh.
+        run: bash scripts/helm-check.sh
+
+  fuzz-smoke:
+    name: fuzz smoke (30 s per target)
+    runs-on: ubuntu-24.04
+    timeout-minutes: 60
+    steps:
+      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
+      - name: Install the fuzz nightly (fuzz/rust-toolchain.toml)
+        run: |
+          NIGHTLY=$(sed -n 's/^channel *= *"\(.*\)"/\1/p' fuzz/rust-toolchain.toml)
+          rustup toolchain install "$NIGHTLY" --profile minimal
+          rustup run "$NIGHTLY" rustc --version
+      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2.9.3
+        with:
+          key: fuzz-smoke
+          workspaces: fuzz -> target
+      - name: Fuzz smoke (cargo-fuzz 0.13.2 via scripts/fetch-tools.sh)
+        # 14-27: the PR-time smoke (the nightly 30-minute runs live in fuzz.yml); same as the
+        # "fuzz smoke" step of ci-local.sh
+        env:
+          OSTRO_FUZZ_SECS: "30"
+        run: bash scripts/fuzz-smoke.sh
+      - name: Upload crash inputs
+        if: failure()
+        uses: actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9 # v7.0.2
+        with:
+          name: fuzz-smoke-artifacts
+          path: fuzz/artifacts
+          if-no-files-found: ignore
 
   test:
     name: test (${{ matrix.name }})
@@ -203,6 +255,26 @@ jobs:
           echo "$info"
           grep -q 'allocator=mimalloc' <<<"$info"
           grep -q "target=$T" <<<"$info"
+      - if: matrix.name == 'linux-x86_64-musl'
+        name: musl binary size limit (NFR-2.1, scripts/binary-size-limit)
+        # 14-27: same limit as check_musl_size in scripts/ci-local.sh and the release dry run
+        run: |
+          source scripts/lib/binary-size.sh
+          limit=$(ostro_max_binary_bytes)
+          bytes=$(stat -c %s "target/$T/release/ostro")
+          echo "size=$bytes limit=$limit"
+          test "$bytes" -lt "$limit"
+      - if: matrix.name == 'linux-x86_64-musl'
+        name: Release dry run + install tests (DIST-01)
+        # 14-11 + 14-27: reproducible tarballs, SHA256SUMS, ephemeral signature, install.sh
+        # against a local server; same as "release dry run + install tests" in ci-local.sh
+        run: |
+          bash scripts/release-dry-run.sh --target "$T"
+          bash scripts/test-install.sh
+      - if: matrix.name == 'linux-x86_64-musl'
+        name: Image build + verify (FROM scratch, no Docker)
+        # 14-12 + 14-27: same as "image build + verify" in ci-local.sh
+        run: bash scripts/build-image.sh
 
       # --- native legs: macOS arm64, linux gnu (fast feedback) ---
       - if: matrix.name == 'linux-x86_64-gnu'
@@ -235,6 +307,23 @@ jobs:
             echo "OSTRO_TEST_S3_SECRET_KEY=ostroseaweed"
             echo "OSTRO_TEST_S3_BUCKET=ostro-test"
           } >> "$GITHUB_ENV"
+      - if: matrix.name == 'linux-x86_64-gnu'
+        name: Start the Kafka test broker (scripts/test-services.sh)
+        # D-P14-44/46 + 14-31: the stock apache/kafka image has only a PLAINTEXT listener, so
+        # broker_auth (SASL PLAIN/SCRAM + TLS) would SKIP. scripts/test-services.sh starts the
+        # pinned Apache Kafka 4.1 (KRaft, Temurin JRE, checksum-verified) with PLAINTEXT, SASL
+        # and SSL listeners on loopback, the same broker ci-local uses. Exports the
+        # OSTRO_TEST_KAFKA_* env to the later steps of this leg (before `cargo test`, so the
+        # workspace run exercises the broker legs too, incl. the tenant quota/suspension
+        # pause test of kafka_trigger, which SKIPs without a broker).
+        run: |
+          bash scripts/fetch-tools.sh kafka jre
+          bash scripts/test-services.sh start kafka
+          eval "$(bash scripts/test-services.sh env)"
+          for v in $(compgen -v OSTRO_TEST_KAFKA_); do
+            printf '%s<<OSTRO_EOF\n%s\nOSTRO_EOF\n' "$v" "${!v}" >> "$GITHUB_ENV"
+          done
+          test -n "${OSTRO_TEST_KAFKA_BOOTSTRAP:-}"
       - if: matrix.name == 'linux-x86_64-gnu'
         name: Export Phase 6 DB service URLs
         # 06-18: the postgres / mysql service containers above (healthy before the first
@@ -267,6 +356,50 @@ jobs:
         run: |
           test -n "${OSTRO_TEST_S3_URL:-}"
           cargo test -p ostro --test bottomless_s3 --locked -- --nocapture
+      - if: matrix.name == 'linux-x86_64-gnu'
+        name: Kafka legs (broker)
+        # 14-31/14-32/14-34 TRIG-04: keep in sync with check_kafka_legs in scripts/ci-local.sh.
+        # broker_auth + the read-path suite against the test broker, the Kafka trigger incl.
+        # kafka_trigger::tenant_quota_and_suspension_pause_never_skip, leader failover and
+        # the crash loop. A SKIP fails the step: the broker must be up.
+        env:
+          OSTRO_KAFKA_CRASH_ITERS: "5"
+        run: |
+          set -euo pipefail
+          test -n "${OSTRO_TEST_KAFKA_BOOTSTRAP:-}"
+          leg() {
+            local out; out="$("$@" 2>&1)" || { echo "$out"; exit 1; }
+            tail -n 6 <<<"$out"
+            grep -Eq 'test result: ok\. [1-9][0-9]* passed' <<<"$out"
+            if grep -q 'SKIP:' <<<"$out"; then echo "a Kafka test skipped"; exit 1; fi
+          }
+          leg cargo test -p ostro-kafka --locked --test broker_auth -- --test-threads=1 --nocapture
+          leg cargo test -p ostro-kafka --locked --features testkit --test broker -- --test-threads=1 --nocapture
+          leg cargo test -p ostro-server --locked --features kafka --test kafka_trigger -- --test-threads=1 --nocapture
+          cargo build -p ostro --features failpoints --target-dir target/failpoints --locked
+          OSTRO_FAILPOINT_BIN="$PWD/target/failpoints/debug/ostro" leg cargo test -p ostro-repl-conformance --locked --test kafka_failover -- --test-threads=1
+          leg cargo test -p ostro --locked --features failpoints --test kafka_crash -- --ignored --test-threads=1
+      - if: matrix.name == 'linux-x86_64-gnu'
+        name: whole-cluster restore (tier C, file:// + SeaweedFS)
+        # 14-30 BACK-05: 3 nodes -> SIGKILL -> ostro restore (seed) -> init + 2 joins -> RF 3,
+        # acked runs below the cut intact, above it absent. The s3_bucket variant uses this
+        # leg's SeaweedFS and must not SKIP. Keep in sync with check_cluster_restore in
+        # scripts/ci-local.sh.
+        env:
+          OSTRO_P13_REPORT_DIR: ${{ runner.temp }}/ostro-p13-reports
+        run: |
+          test -n "${OSTRO_TEST_S3_URL:-}"
+          cargo build -p ostro --features failpoints --target-dir target/failpoints --locked
+          out="$(cargo test --release -p ostro-repl-conformance --features failpoints --locked --test process_cluster_restore -- --ignored --test-threads=1 --nocapture 2>&1)" || { echo "$out"; exit 1; }
+          echo "$out"
+          grep -Eq 'test result: ok\. 2 passed' <<<"$out"
+          if grep -q 'SKIP:' <<<"$out"; then echo "process_cluster_restore skipped"; exit 1; fi
+      - if: matrix.name == 'linux-x86_64-gnu'
+        name: Jepsen smoke (180 s)
+        # 14-22 QA-05: 3 real processes behind the chaos proxy, auth + audit on, every fault
+        # class; same as the "jepsen smoke" step of ci-local.sh (the 2 x 30 min gate is run on
+        # a quiet machine, scripts/jepsen-run.sh gate).
+        run: bash scripts/jepsen-run.sh smoke
       - if: ${{ !matrix.zig }}
         name: semantics sleepers (serial)
         # WF-04 1,000-sleeper test: #[ignore]d in the parallel run, own process, one
@@ -320,6 +453,7 @@ jobs:
           cargo test -p ostro-server --features failpoints --test p13_promote --locked -- --test-threads=1
           cargo test -p ostro-server --features failpoints --test audit_journal --locked -- --test-threads=1
           cargo test -p ostro-server --features failpoints --test audit_log --locked -- --test-threads=1
+          cargo test -p ostro-server --features failpoints --test p14_test_hooks --locked -- --test-threads=1
       - if: matrix.name == 'linux-x86_64-gnu'
         name: Replication mutant matrix
         # keep in sync with check_repl_mutants in scripts/ci-local.sh (12-18): every
@@ -332,13 +466,13 @@ jobs:
           ! grep -q 'SKIP (pending)' <<<"$out"
       - if: matrix.name == 'linux-x86_64-gnu'
         name: Phase 13 mutant matrix
-        # keep in sync with check_p13_mutants in scripts/ci-local.sh (13-18): all eight
+        # keep in sync with check_p13_mutants in scripts/ci-local.sh (13-18, 14-33): all nine
         # Phase 13 mutants must bite and none may be skipped
         run: |
           out="$(OSTRO_P13_REQUIRE_ALL=1 cargo test -p ostro-repl-conformance --features failpoints --locked --test mutants_p13 -- --test-threads=1 --nocapture 2>&1)" || { echo "$out"; exit 1; }
           grep -E 'MUTANT |test result' <<<"$out" || true
           grep -Eq 'test result: ok\. [1-9][0-9]* passed' <<<"$out"
-          test "$(grep -c 'FAILED as expected' <<<"$out")" -ge 8
+          test "$(grep -c 'FAILED as expected' <<<"$out")" -ge 9
           ! grep -q 'SKIP' <<<"$out"
       - if: matrix.name == 'linux-x86_64-gnu'
         name: WIT fixture lines (13-07, ENG-10)
diff --git a/.github/workflows/release.yml b/.github/workflows/release.yml
index 30ffb500..0b74439b 100644
--- a/.github/workflows/release.yml
+++ b/.github/workflows/release.yml
@@ -1,13 +1,13 @@
 # Ostro release pipeline (Phase 14, 14-11; DIST-01, D-P14-23/24).
 # Tag v* = real release (draft GitHub release); workflow_dispatch defaults to a dry run that
-# builds, signs and notarizes but publishes nothing (image, chart and release jobs skipped).
+# builds and signs but publishes nothing (image, chart and release jobs skipped).
 # Third-party actions are pinned to full commit SHAs (ci.yml pins; artifact actions resolved
 # with git ls-remote on 2026-11-27). Versions are derived in shell from env, never by
 # interpolating expressions into scripts.
 #
 # Secrets (user_setup in 14-11-PLAN; each referenced only in its own job):
-#   macos:     Developer ID Application/Installer .p12 (base64) + password, App Store Connect
-#              API key (id, issuer, .p8 base64) for notarytool
+# macOS is not part of 1.0 (user decision 2026-12-03): no prebuilt macOS binary or .pkg; build
+# from source with `cargo install` for development.
 #   checksums: OSTRO_RELEASE_MINISIGN_KEY = base64 of a password-less minisign secret key
 #              (`rsign generate -W`; rsign reads passwords only from a terminal)
 # Repository variable: OSTRO_RELEASE_MINISIGN_PUBKEY = the public key line (stamped into
@@ -20,7 +20,7 @@ on:
   workflow_dispatch:
     inputs:
       dry_run:
-        description: "Build, sign and notarize only; publish nothing"
+        description: "Build and sign only; publish nothing"
         type: boolean
         default: true
 
@@ -101,130 +101,9 @@ jobs:
           path: dist/ostro-*.tar.gz
           if-no-files-found: error
 
-  macos:
-    name: macos (signed, notarized)
-    needs: version
-    runs-on: macos-14
-    env:
-      VERSION: ${{ needs.version.outputs.version }}
-    steps:
-      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
-      - name: Install Rust toolchain (rust-toolchain.toml) + darwin targets
-        run: |
-          rustup toolchain install
-          rustup target add aarch64-apple-darwin x86_64-apple-darwin
-          rustup show
-      - name: Build ostro (aarch64 + x86_64)
-        run: |
-          set -euo pipefail
-          for t in aarch64-apple-darwin x86_64-apple-darwin; do
-            cargo build --release --locked -p ostro --target "$t"
-          done
-          mkdir -p out
-          cp target/aarch64-apple-darwin/release/ostro out/ostro-aarch64
-          cp target/x86_64-apple-darwin/release/ostro out/ostro-x86_64
-          lipo -create -output out/ostro-universal out/ostro-aarch64 out/ostro-x86_64
-          test "$(out/ostro-aarch64 --version)" = "ostro $VERSION"
-      - name: Import the Developer ID certificates into a temporary keychain
-        env:
-          APP_P12: ${{ secrets.APPLE_DEVELOPER_ID_APP_P12_BASE64 }}
-          INSTALLER_P12: ${{ secrets.APPLE_DEVELOPER_ID_INSTALLER_P12_BASE64 }}
-          P12_PASSWORD: ${{ secrets.APPLE_P12_PASSWORD }}
-        run: |
-          set -euo pipefail
-          KEYCHAIN="$RUNNER_TEMP/ostro-signing.keychain-db"
-          KEYCHAIN_PASSWORD="$(openssl rand -hex 24)"
-          security create-keychain -p "$KEYCHAIN_PASSWORD" "$KEYCHAIN"
-          security set-keychain-settings -lut 21600 "$KEYCHAIN"
-          security unlock-keychain -p "$KEYCHAIN_PASSWORD" "$KEYCHAIN"
-          printf '%s' "$APP_P12" | base64 --decode > "$RUNNER_TEMP/app.p12"
-          printf '%s' "$INSTALLER_P12" | base64 --decode > "$RUNNER_TEMP/installer.p12"
-          security import "$RUNNER_TEMP/app.p12" -k "$KEYCHAIN" -P "$P12_PASSWORD" -f pkcs12 \
-            -T /usr/bin/codesign -T /usr/bin/productsign
-          security import "$RUNNER_TEMP/installer.p12" -k "$KEYCHAIN" -P "$P12_PASSWORD" -f pkcs12 \
-            -T /usr/bin/codesign -T /usr/bin/productsign
-          rm -f "$RUNNER_TEMP/app.p12" "$RUNNER_TEMP/installer.p12"
-          security set-key-partition-list -S apple-tool:,apple: -s -k "$KEYCHAIN_PASSWORD" "$KEYCHAIN" >/dev/null
-          # put the temporary keychain first in the search list (keep the existing ones)
-          existing=()
-          while IFS= read -r k; do existing+=("$(echo "$k" | tr -d ' "')"); done < <(security list-keychains -d user)
-          security list-keychains -d user -s "$KEYCHAIN" "${existing[@]}"
-          APP_ID="$(security find-identity -v -p codesigning "$KEYCHAIN" | awk '/Developer ID Application/ { print $2; exit }')"
-          INSTALLER_ID="$(security find-identity -v "$KEYCHAIN" | awk '/Developer ID Installer/ { print $2; exit }')"
-          test -n "$APP_ID" && test -n "$INSTALLER_ID"
-          {
-            echo "KEYCHAIN=$KEYCHAIN"
-            echo "APP_ID=$APP_ID"
-            echo "INSTALLER_ID=$INSTALLER_ID"
-          } >> "$GITHUB_ENV"
-      - name: codesign (hardened runtime, secure timestamp)
-        run: |
-          set -euo pipefail
-          for b in out/ostro-aarch64 out/ostro-x86_64 out/ostro-universal; do
-            codesign --force --options runtime --timestamp --keychain "$KEYCHAIN" \
-              --identifier dev.ostro.cli --sign "$APP_ID" "$b"
-            codesign --verify --strict --verbose=2 "$b"
-          done
-      - name: Build and sign the .pkg (installs /usr/local/bin/ostro)
-        run: |
-          set -euo pipefail
-          mkdir -p pkgroot
-          cp out/ostro-universal pkgroot/ostro
-          pkgbuild --root pkgroot --install-location /usr/local/bin --identifier dev.ostro.cli \
-            --version "$VERSION" out/ostro-unsigned.pkg
-          productsign --sign "$INSTALLER_ID" --keychain "$KEYCHAIN" --timestamp \
-            out/ostro-unsigned.pkg "out/ostro-$VERSION-macos-universal.pkg"
-          pkgutil --check-signature "out/ostro-$VERSION-macos-universal.pkg"
-      - name: Notarize (notarytool --wait), staple and assess
-        env:
-          NOTARY_KEY_ID: ${{ secrets.APPLE_NOTARY_KEY_ID }}
-          NOTARY_ISSUER_ID: ${{ secrets.APPLE_NOTARY_ISSUER_ID }}
-          NOTARY_KEY_P8: ${{ secrets.APPLE_NOTARY_KEY_P8_BASE64 }}
-        run: |
-          set -euo pipefail
-          key="$RUNNER_TEMP/notary.p8"
-          printf '%s' "$NOTARY_KEY_P8" | base64 --decode > "$key"
-          pkg="out/ostro-$VERSION-macos-universal.pkg"
-          xcrun notarytool submit "$pkg" --key "$key" --key-id "$NOTARY_KEY_ID" \
-            --issuer "$NOTARY_ISSUER_ID" --wait
-          # bare binaries cannot be stapled; notarizing them puts their ticket online
-          ditto -c -k --keepParent out/ostro-aarch64 out/bare-aarch64.zip
-          ditto -c -k --keepParent out/ostro-x86_64 out/bare-x86_64.zip
-          for z in out/bare-aarch64.zip out/bare-x86_64.zip; do
-            xcrun notarytool submit "$z" --key "$key" --key-id "$NOTARY_KEY_ID" \
-              --issuer "$NOTARY_ISSUER_ID" --wait
-          done
-          rm -f "$key"
-          xcrun stapler staple "$pkg"
-          xcrun stapler validate "$pkg"
-          spctl -a -vv -t install "$pkg"
-          codesign --verify --strict --verbose=2 out/ostro-aarch64
-          codesign --verify --strict --verbose=2 out/ostro-x86_64
-      - name: Package the signed bare binaries for curl installs
-        run: |
-          set -euo pipefail
-          for a in aarch64 x86_64; do
-            stage="$RUNNER_TEMP/stage-$a"
-            mkdir -p "$stage"
-            cp "out/ostro-$a" "$stage/ostro"
-            cp LICENSE NOTICE README.md "$stage/"
-            tar -C "$stage" -czf "out/ostro-$VERSION-$a-apple-darwin.tar.gz" ostro LICENSE NOTICE README.md
-          done
-      - name: Remove the temporary keychain
-        if: always()
-        run: |
-          if [ -n "${KEYCHAIN:-}" ]; then security delete-keychain "$KEYCHAIN"; fi
-      - uses: actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9 # v7.0.2
-        with:
-          name: macos
-          path: |
-            out/ostro-*-apple-darwin.tar.gz
-            out/ostro-*-macos-universal.pkg
-          if-no-files-found: error
-
   checksums:
     name: checksums (SHA256SUMS + minisign)
-    needs: [version, linux, macos]
+    needs: [version, linux]
     runs-on: ubuntu-24.04
     env:
       VERSION: ${{ needs.version.outputs.version }}
```


Self-Check: PASSED (files and commits verified).
