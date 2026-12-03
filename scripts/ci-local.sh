#!/usr/bin/env bash
# Local CI gate: mirrors .github/workflows/ci.yml (lint job + linux-x86_64-musl leg).
#
# Usage: bash scripts/ci-local.sh [--no-musl] [--no-musl-test] [--no-polyglot] [--no-go]
#                                [--no-fuzz] [--no-jepsen] [--no-test-services]
#   --no-musl       skip the cargo-zigbuild x86_64 musl leg entirely
#   --no-musl-test  build the musl release binary but skip `cargo-zigbuild test`
#   --no-polyglot   skip the Python/TypeScript SDK + polyglot conformance block (SKIP rows)
#                   (also the Python/TS client tests and the ostro-build polyglot step, 10-02)
#   --no-go         skip the Go client tests (clients/go, 10-02); otherwise Go must be on PATH
#   --no-fuzz       skip the fuzz smoke step (14-07; 30 s per target on the pinned nightly)
#   --no-jepsen     skip the Jepsen smoke step (14-22; 180 s)
#   --no-test-services  do not start the loopback SeaweedFS + Kafka (scripts/test-services.sh);
#                   the legs that need them are recorded as SKIP rows (14-27, D-P14-44/46)
#
# Requires: rustup toolchain from rust-toolchain.toml, cargo-deny 0.21.0, jq,
# cargo-zigbuild 0.24.1 + zig 0.17.1 (on PATH or via `pip install ziglang`).
# Polyglot block (09-17): Node 24 + npm, uv 0.7.15 and a Python 3.12 that `uv python find`
# sees (skip only with --no-polyglot).
# Clients (10-02): Go 1.23+ for clients/go (skip only with --no-go).
#
# Step selection (for running groups of steps in parallel, e.g. `ostro-k8s-ci --parallel`).
# Each variable is an extended regex (bash =~, unanchored: anchor it yourself); unset or
# empty means "everything". A unit runs when it matches *_ONLY (if set) and does not match
# *_SKIP (if set). Nothing set = the full gate, unchanged.
#   CI_LOCAL_ONLY / CI_LOCAL_SKIP              step names as printed in the summary; an
#       unselected step is recorded as SKIP with time "- (not in group)". The "Phase 6
#       external services" banner is selected under that name.
#   CI_LOCAL_TARGETS_ONLY / CI_LOCAL_TARGETS_SKIP   work units of "cargo test" and "musl
#       zigbuild test": "unit" (--lib --bins --examples of every workspace member), "doc"
#       (--doc) and "test:<name>" per integration test target (`--test <name>`; targets with
#       required-features are not run by `cargo test --workspace` and are not units). The
#       selected units run as `cargo test --workspace --locked <units>` (features unified
#       over the whole workspace, exactly as the unsharded step).
#   CI_LOCAL_FAILPOINT_ONLY / CI_LOCAL_FAILPOINT_SKIP   work units of "failpoint suites":
#       "lint" (the clippy pass over every failpoint crate) and each FAILPOINT_CRATES entry
#       (e.g. "ostro-partition", "ostro-server:dlq_api").
# Every step builds what it needs, except "musl binary size limit", which reads the binary
# "musl release (static, mimalloc)" builds: select both together.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

RUN_MUSL=1
RUN_MUSL_TEST=1
RUN_POLYGLOT=1
RUN_GO=1
RUN_FUZZ=1
RUN_JEPSEN=1
RUN_TEST_SERVICES=1
for arg in "$@"; do
  case "$arg" in
    --no-musl) RUN_MUSL=0 ;;
    --no-musl-test) RUN_MUSL_TEST=0 ;;
    --no-polyglot) RUN_POLYGLOT=0 ;;
    --no-go) RUN_GO=0 ;;
    --no-fuzz) RUN_FUZZ=0 ;;
    --no-jepsen) RUN_JEPSEN=0 ;;
    --no-test-services) RUN_TEST_SERVICES=0 ;;
    -h|--help) sed -n '2,20p' "$0"; exit 0 ;;
    *) echo "unknown argument: $arg" >&2; exit 2 ;;
  esac
done

MUSL_TARGET="x86_64-unknown-linux-musl"
# Crates with a `failpoints` feature whose fault-injection suites run in the
# "failpoint suites" step (single-threaded: the fail registry is global).
# Keep in sync with the "Failpoint suites" step of .github/workflows/ci.yml (the
# "failpoint list sync" step checks it): each entry runs
#   cargo test -p <crate> --features failpoints [--test <target>] --locked -- --test-threads=1
# `<crate>:<target>` restricts a crate whose full suite would take over 5 min single-threaded
# to its failpoint test target (plan 05-18); the whole crate is still linted with the feature.
# `ostro:<target>` entries are the spawned-binary Phase 6 crash tests (06-17 fx_redrive,
# 06-18 fx_sql_crash); the crate is linted once (check_failpoints de-duplicates).
# Phase 12 (12-01): ostro-cluster (repl::/fetch::/isr::/install:: sites) and ostro-repl-conformance
# (mutant matrix, fault legs) are appended last. 09-17 appends ostro-server:children_failpoints
# (09-08's child:: failpoints). 13-20 appends the Phase 13 server failpoint targets:
# p13_boot_modes (13-09 member:: crash points), p13_module_gc (13-15 gc::mutant::single_scan
# bites) and p13_promote (13-16 member::init_after_ca).
FAILPOINT_CRATES=(ostro-wal ostro-blob ostro-log ostro-partition ostro-crashtest ostro-meta ostro-engine:aot_failpoints ostro-server:failpoints_phase5 ostro-backup ostro-bridge ostro:fx_redrive ostro:fx_sql_crash ostro-worker ostro-cluster ostro-repl-conformance ostro-server:children_failpoints ostro-server:rerun_rearm ostro-server:dlq_api ostro-server:bulk_ops ostro:ops_kill ostro-server:p13_boot_modes ostro-server:p13_module_gc ostro-server:p13_promote ostro-server:audit_journal ostro-server:audit_log ostro-server:p14_test_hooks)
# Crates linted with `--features failpoints` that have no failpoint suite of their own
# (the `ostro` binary forwards the feature to ostro-server; plan 05-18).
FAILPOINT_LINT_ONLY=(ostro)
# ostro-crashtest's crash loops are #[ignore] (slow, spawn processes), so this gate only
# lints them and runs the crate's unit tests. Run them explicitly (02-VALIDATION.md):
#   OSTRO_CRASH_ITERS=50 cargo test --release -p ostro-crashtest --test crash_loop \
#     -- --ignored --nocapture
#   OSTRO_CRASH_ITERS=50 cargo test --release -p ostro-crashtest --features failpoints \
#     --test crash_loop -- --ignored --nocapture crash_loop_io_errors
#   PROPTEST_CASES=1000 cargo test --release -p ostro-partition --test rebuild_digest
# Phase gate: OSTRO_CRASH_ITERS=500 (crash_loop_kill9) + PROPTEST_CASES=1000 rebuild_digest.
# Measurements (plan 02-16, #[ignore], print tables, run on a quiet machine):
#   cargo test --release -p ostro-crashtest --test reopen_time -- --ignored --nocapture \
#     --test-threads=1
#   cargo test --release -p ostro-crashtest --test apply_throughput -- --ignored --nocapture \
#     --test-threads=1
# Whole-server crash campaign (plan 05-19, QA-01): it drives the real binary built with
# every failpoint compiled in (meta::, aot::, executor::, dispatcher:: from plan 05-18, plus
# wal::, state::, blob::), configured through the FAILPOINTS env var. Build it out of the
# way of target/release:
#   cargo build --release -p ostro --features failpoints --target-dir target/failpoints
# (`target/failpoints/release/ostro build-info` then ends in `failpoints=on`; the campaign
# test builds it itself when it is missing). The "server campaign smoke" step below runs 20
# kills from a wiped target/campaign-smoke; the timing run uses target/campaign-timing and
# the 05-20 gate target/campaign-gate (never share a state dir: the runner refuses to resume
# a shard file from another SHARDS/FAULTS/seed). Commands: crates/ostro-crashtest/tests/
# server_campaign.rs.
WORKFLOW=".github/workflows/ci.yml"

# Phase 6 external services (06-18, D-FX5). The DB / S3 legs read these variables and SKIP
# loudly when they are unset; ci.yml sets them on the linux-x86_64-gnu leg (postgres:17 and
# mysql:8.4 service containers, SeaweedFS via docker run).
#   OSTRO_TEST_PG_URL     postgres://<user>:<password>@127.0.0.1:5432/postgres[?sslmode=disable]
#   OSTRO_TEST_MYSQL_URL  mysql://<user>:<password>@127.0.0.1:3306/<db>?ssl-mode=REQUIRED
#   OSTRO_TEST_S3_URL, OSTRO_TEST_S3_ACCESS_KEY, OSTRO_TEST_S3_SECRET_KEY, OSTRO_TEST_S3_BUCKET
# A password in a URL must be at least 8 bytes (it travels as a sealed secret).
#
# Local credentials live in an untracked `.ostro-test-env` at the repo root (gitignored),
# one `KEY=value` per line, `#` comments and blank lines ignored, no quoting, no shell
# expansion (the value is everything after the first `=`), e.g.
#   OSTRO_TEST_PG_URL=postgres://ostro:<password>@127.0.0.1:5432/postgres?sslmode=disable
# Only OSTRO_TEST_* keys are read and exported. ci-local refuses to run if the file is
# tracked by git.
TEST_ENV_FILE=".ostro-test-env"
if git ls-files --error-unmatch "$TEST_ENV_FILE" >/dev/null 2>&1; then
  echo "error: $TEST_ENV_FILE is tracked by git; it holds local credentials." >&2
  echo "       git rm --cached $TEST_ENV_FILE (it is in .gitignore)" >&2
  exit 1
fi
if [[ -f "$TEST_ENV_FILE" ]]; then
  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line%$'\r'}"
    [[ -z "${line//[[:space:]]/}" || "$line" =~ ^[[:space:]]*# ]] && continue
    if [[ "$line" =~ ^(OSTRO_TEST_[A-Z0-9_]+)=(.*)$ ]]; then
      export "${BASH_REMATCH[1]}=${BASH_REMATCH[2]}"
    else
      echo "warning: $TEST_ENV_FILE: ignoring a line that is not OSTRO_TEST_<NAME>=value" >&2
    fi
  done < "$TEST_ENV_FILE"
  echo "loaded $TEST_ENV_FILE (values not shown)"
fi

declare -a NAMES=() RESULTS=() TIMES=()

record() { NAMES+=("$1"); RESULTS+=("$2"); TIMES+=("$3"); }

# selected <unit> <only-ERE> <skip-ERE>: is the unit selected (see "Step selection" above)?
selected() {
  [[ -z "$2" || "$1" =~ $2 ]] && [[ -z "$3" || ! "$1" =~ $3 ]]
}

step_selected() { selected "$1" "${CI_LOCAL_ONLY:-}" "${CI_LOCAL_SKIP:-}"; }

not_in_group() {
  echo
  echo "==> $1 (SKIP: not in group)"
  record "$1" SKIP "- (not in group)"
}

# step <name> <command...>: runs the command, records PASS/FAIL and duration.
step() {
  local name="$1"; shift
  step_selected "$name" || { not_in_group "$name"; return 0; }
  echo
  echo "==> ${name}"
  local start=$SECONDS
  if "$@"; then
    record "$name" PASS "$((SECONDS - start))s"
  else
    record "$name" FAIL "$((SECONDS - start))s"
  fi
}

skip() {
  step_selected "$1" || { not_in_group "$1"; return 0; }
  echo
  echo "==> $1 (SKIP: $2)"
  record "$1" SKIP "-"
}

check_toolchain() {
  local v
  v="$(rustc --version)"
  echo "$v"
  [[ "$v" == *"1.100.0"* ]] || { echo "expected rustc 1.100.0"; return 1; }
}

check_clippy() {
  cargo clippy --workspace --all-targets --locked \
    --exclude ostro-raft-rs --exclude ostro-raft-proto \
    --exclude ostro-raft-driver --exclude ostro-wal \
    -- -D warnings
}

check_build() {
  local out
  out="$(cargo build --workspace --locked 2>&1)" || { echo "$out"; return 1; }
  echo "$out" | tail -n 3
  # Warning-free build, including workspace-manifest warnings (unused pins).
  if grep -q '^warning' <<<"$out"; then
    echo "$out" | grep -A5 '^warning'
    echo "build produced warnings"
    return 1
  fi
}

# The failpoint test command of one FAILPOINT_CRATES entry (`crate` or `crate:target`),
# word per line; the "Failpoint suites" step of ci.yml must run exactly these.
failpoint_test_cmd() {
  local crate="${1%%:*}" target=""
  [[ "$1" == *:* ]] && target="${1#*:}"
  printf '%s\n' cargo test -p "$crate" --features failpoints
  [[ -n "$target" ]] && printf '%s\n' --test "$target"
  printf '%s\n' --locked -- --test-threads=1
}

# FAILPOINT_CRATES and the ci.yml "Failpoint suites" step list the same commands, in order.
check_failpoint_sync() {
  local want got c
  want="$(for c in "${FAILPOINT_CRATES[@]}"; do failpoint_test_cmd "$c" | paste -sd' '; done)"
  got="$(awk '
    /name: Failpoint suites/ { in_step = 1; next }
    in_step && /^ *- / { exit }
    in_step && /^ *cargo test / { sub(/^ +/, ""); print }
  ' "$WORKFLOW")"
  if [[ "$want" != "$got" ]]; then
    echo "FAILPOINT_CRATES and the ci.yml Failpoint suites step differ:"
    diff <(echo "$want") <(echo "$got") || true
    return 1
  fi
  echo "$want"
}

# QA-01 whole-server kill campaign smoke (plan 05-19): 20 kill -9 faults against the
# failpoint binary from a freshly wiped state dir, then the aggregate report (fails on any
# lost acked run / duplicate journal entry / wrong result). Keep in sync with the "Server
# campaign smoke" step of .github/workflows/ci.yml.
check_campaign_smoke() {
  rm -rf target/campaign-smoke
  OSTRO_CAMPAIGN_STATE_DIR=target/campaign-smoke OSTRO_CAMPAIGN_FAULTS=20 \
    cargo test --release -p ostro-crashtest --features failpoints --test server_campaign --locked -- --ignored --nocapture campaign || return 1
  OSTRO_CAMPAIGN_STATE_DIR=target/campaign-smoke OSTRO_CAMPAIGN_FAULTS=20 \
    cargo test --release -p ostro-crashtest --features failpoints --test server_campaign --locked -- --ignored --nocapture report
}

# Phase 7 (07-22): the spawned-binary suites worker_smoke, worker_e2e, worker_failover,
# flow_e2e, keda_sim and cli_p7 are not #[ignore]d, so the "cargo test" step runs them
# (each binary serialises its own tests). What it misses are the failpoint-only legs (the
# SIGSTOP zombie and the 100-run QA-03 chaos smoke, both need the failpoint `ostro` binary)
# and the offline manifest check. Keep in sync with the "Phase 7 failpoint legs +
# manifests" step of .github/workflows/ci.yml. The 10,000-run QA-03 campaign is
# `OSTRO_CHAOS_RUNS=10000 OSTRO_CHAOS_SHARDS=20 bash scripts/fencing-chaos.sh` (gate only).
check_phase7() {
  local out
  out="$(cargo test -p ostro --features failpoints --test worker_failover --test fencing_chaos --locked -- --test-threads=1 sigstop_zombie chaos_smoke 2>&1)" || { echo "$out"; return 1; }
  sed -n -E '/^test |test result/p' <<<"$out"
  # Both targets must run their leg (a renamed test would otherwise pass vacuously).
  [[ "$(grep -Ec 'test result: ok\. [1-9][0-9]* passed' <<<"$out")" -eq 2 ]] || { echo "a Phase 7 failpoint leg ran no test"; return 1; }
  bash deploy/check-manifests.sh
}

fp_selected() { selected "$1" "${CI_LOCAL_FAILPOINT_ONLY:-}" "${CI_LOCAL_FAILPOINT_SKIP:-}"; }

check_failpoints() {
  local c crate cmd
  local -A linted=()
  if fp_selected lint; then
    for c in "${FAILPOINT_CRATES[@]}" "${FAILPOINT_LINT_ONLY[@]}"; do
      crate="${c%%:*}"
      # A crate listed more than once (`crate:target` entries) is linted once.
      [[ -n "${linted[$crate]:-}" ]] && continue
      linted[$crate]=1
      # ostro-wal is vendored and excluded from workspace clippy; lint the rest.
      if [[ "$crate" != "ostro-wal" ]]; then
        cargo clippy -p "$crate" --features failpoints --all-targets --locked -- -D warnings || return 1
      fi
    done
  else
    echo "failpoint lint: not in group"
  fi
  # 12-18: a pending or non-biting replication mutant fails the suites (CLUS-01).
  for c in "${FAILPOINT_CRATES[@]}"; do
    fp_selected "$c" || { echo "failpoint suite $c: not in group"; continue; }
    # The ostro-repl-conformance suite runs the tier-C process tests (process_smoke) against
    # target/failpoints/debug/ostro whenever that file exists (`failpoint_bin()` checks
    # existence only). On a warm checkout it is the binary of an earlier commit until the
    # "Phase 13 tier C" step rebuilds it, so a config field added since then fails the
    # node start with `unknown field`. Rebuild it first (a no-op when it is current).
    if [[ "$c" == "ostro-repl-conformance" ]]; then
      cargo build -p ostro --features failpoints --target-dir target/failpoints --locked || return 1
    fi
    mapfile -t cmd < <(failpoint_test_cmd "$c")
    OSTRO_REPL_REQUIRE_ALL=1 "${cmd[@]}" || return 1
  done
}

# Phase 12 (12-18, CLUS-01): the replication mutant matrix is mandatory. Every tier-B
# mutant must bite (>= 11 "FAILED as expected" lines) and none may be skipped as pending.
# Keep in sync with the "Replication mutant matrix" step of .github/workflows/ci.yml.
check_repl_mutants() {
  local out bites
  out="$(OSTRO_REPL_REQUIRE_ALL=1 cargo test -p ostro-repl-conformance --features failpoints --locked --test mutants -- --test-threads=1 --nocapture 2>&1)" || { echo "$out"; return 1; }
  grep -E 'MUTANT |test result' <<<"$out" || true
  grep -Eq 'test result: ok\. [1-9][0-9]* passed' <<<"$out" || { echo "the mutant matrix ran no test"; return 1; }
  bites="$(grep -c 'FAILED as expected' <<<"$out" || true)"
  if [[ "$bites" -lt 11 ]]; then echo "only ${bites} mutant bites (need >= 11)"; return 1; fi
  if grep -q 'SKIP (pending)' <<<"$out"; then echo "a mutant scenario is still pending"; return 1; fi
  echo "${bites} mutant bites, none pending"
}

# Phase 13 mutant matrix (13-18, D-P13-25; + 14-33 readd_stale_progress): every one of the
# nine mutants must bite (>= 9 "FAILED as expected" lines) and none may be skipped.
# Keep in sync with the "Phase 13 mutant matrix" step of .github/workflows/ci.yml.
check_p13_mutants() {
  local out bites
  out="$(OSTRO_P13_REQUIRE_ALL=1 cargo test -p ostro-repl-conformance --features failpoints --locked --test mutants_p13 -- --test-threads=1 --nocapture 2>&1)" || { echo "$out"; return 1; }
  grep -E 'MUTANT |test result' <<<"$out" || true
  grep -Eq 'test result: ok\. [1-9][0-9]* passed' <<<"$out" || { echo "the P13 mutant matrix ran no test"; return 1; }
  bites="$(grep -c 'FAILED as expected' <<<"$out" || true)"
  if [[ "$bites" -lt 9 ]]; then echo "only ${bites} P13 mutant bites (need >= 9)"; return 1; fi
  if grep -q 'SKIP' <<<"$out"; then echo "a P13 mutant was skipped"; return 1; fi
  echo "${bites} P13 mutant bites, none skipped"
}

# ENG-10 (13-07): the engine with the `wit-next-fixture` feature (the 0.1.N and 0.2 fixture
# WIT lines, incl. tests/linker_set) must test and lint clean. Keep in sync with the "WIT
# fixture lines" step of .github/workflows/ci.yml.
check_wit_next_fixture() {
  local out
  out="$(cargo test -p ostro-engine --features wit-next-fixture --locked 2>&1)" || { echo "$out"; return 1; }
  grep -E '^test result|Running' <<<"$out" || true
  grep -Eq 'test result: ok\. [1-9][0-9]* passed' <<<"$out" || { echo "the wit-next-fixture suite ran no test"; return 1; }
  cargo clippy -p ostro-engine --features wit-next-fixture --all-targets --locked -- -D warnings
}

# Phase 13 grep gates (13-20), shared with the "Phase 13 grep gates" step of the lint job in
# .github/workflows/ci.yml (see scripts/p13-grep-gates.sh).
check_p13_gates() {
  bash scripts/p13-grep-gates.sh
}

# Phase 13 tier C (13-19): the multi-process promotion, rolling upgrade (3 iterations), RYW,
# downgrade fences, controlled-shutdown timing, previous-binary hook (SKIP without
# OSTRO_PREV_BIN) and a 50-fault Phase 13 campaign, on real `ostro` failpoint processes.
# Keep in sync with the "Phase 13 tier C (multi-process)" step of .github/workflows/ci.yml.
# The gate campaign (>= 10,000 faults, 4 h time box) is run by hand: OSTRO_CAMPAIGN_FAULTS=10000.
# 14-33: `--test process_shutdown -- --ignored` also runs controlled_shutdown_followed_partition_stall
# (OSTRO_SHUTDOWN_STALL_REPEATS, default 20; ~3.5 min).
P13_TIER_C_TESTS=(process_promotion process_rolling_upgrade process_ryw process_downgrade process_shutdown upgrade_from_prev cluster_campaign_p13)
check_p13_tier_c() {
  local t
  cargo build -p ostro --features failpoints --target-dir target/failpoints --locked || return 1
  for t in "${P13_TIER_C_TESTS[@]}"; do
    OSTRO_P13_REPORT_DIR="${OSTRO_P13_REPORT_DIR:-$ROOT/target/p13-reports}" OSTRO_UPGRADE_ITERS=3 OSTRO_CAMPAIGN_FAULTS=50 \
      cargo test --release -p ostro-repl-conformance --features failpoints --locked --test "$t" -- --ignored --test-threads=1 --nocapture || return 1
  done
}

# ---- Phase 14 gate (14-27) -------------------------------------------------------------
# Phase 14 grep gates (scripts/p14-grep-gates.sh: no CC0/notify exception, no S3 test server
# other than SeaweedFS, test endpoints only behind failpoints, no cluster CLI in scripts or
# chart files), the forbidden crates (check_forbidden_crates: sigstore, openssl, rdkafka,
# lz4-sys, zstd-sys, notify, chrono, bincode ...) and the strict clock gate (the Phase 10
# CLOCK_GATE plus crates/ostro-bridge/src). Shared with the "Phase 14 grep gates" step of the
# lint job in .github/workflows/ci.yml.
check_p14_gates() {
  bash scripts/p14-grep-gates.sh || return 1
  local hits
  hits=$(grep -rnE "SystemTime::now\(|SystemClock\b|Instant::now\(" crates/ostro-server/src crates/ostro-partition/src crates/ostro-bridge/src $(ls -d crates/ostro-backup/src crates/ostro-triggers/src crates/ostro-objstore/src 2>/dev/null) | grep -v "crates/ostro-partition/src/clock.rs" | grep -v "crates/ostro-server/src/devclock.rs" | grep -v "clock-exempt:" || true)
  if [[ -n "$hits" ]]; then echo "strict clock gate:"; echo "$hits"; return 1; fi
  echo "strict clock gate: clean"
}

# Fuzz smoke (14-07): 30 s per target on the dated nightly of fuzz/rust-toolchain.toml. A
# missing nightly is a visible SKIP row with the install command, never a silent pass.
check_fuzz_smoke() {
  OSTRO_FUZZ_SECS=30 bash scripts/fuzz-smoke.sh
}
fuzz_nightly_present() {
  local ch
  ch="$(sed -n 's/^channel *= *"\(.*\)"/\1/p' fuzz/rust-toolchain.toml)"
  [[ -n "$ch" ]] && rustup toolchain list 2>/dev/null | grep -q "^${ch}"
}

check_helm() { bash scripts/helm-check.sh; }
check_docs() { bash scripts/docs-check.sh; }
check_embedded_api() { bash scripts/check-embedded-api.sh && bash scripts/check-embedded-api.sh --self-test; }
check_embedded_example() { bash scripts/build-embedded-example.sh; }

# 15-04/15-05 (V2-15): embedded kill -9 + reopen, public surface test, and the embedded <->
# server data-dir round trip (tier A). Keep in sync with ci.yml.
check_embedded_crash() {
  local out rc=0
  timeout 2700 cargo test -p ostro-embedded --locked --test crash_kill9 --test embedded_basic --test surface || return 1
  out="$(cargo test -p ostro --locked --test embedded_roundtrip -- --test-threads=1 --nocapture 2>&1)" || rc=$?
  echo "$out"; [[ "$rc" -eq 0 ]] || return 1
  grep -Eq 'test result: ok\. 1 passed' <<<"$out" || { echo "embedded_roundtrip: expected 1 passed"; return 1; }
}

# 15-05 (V2-15): embedded data dir served by ostro and grown to RF 3, tier C (no test services).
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


# 14-11/14-12 (DIST-01): reproducible release tarballs + install.sh against a local server,
# then the FROM scratch image (OCI layout, verified). musl leg only: the musl release build
# of the step above is shared through the cargo target dir.
check_release_dry_run() {
  bash scripts/release-dry-run.sh --target "$MUSL_TARGET" && bash scripts/test-install.sh
}
check_image() { bash scripts/build-image.sh; }

# 14-22 (QA-05): 3 real processes behind the chaos proxy, auth + audit on, every fault class.
check_jepsen_smoke() { bash scripts/jepsen-run.sh smoke; }

# Loopback SeaweedFS + Apache Kafka (14-01b, D-P14-44/46) without Docker. Started once, before
# `cargo test`, so the Phase 6/8 S3 legs and the Kafka legs run; stopped by the EXIT trap. A
# failed start is a FAIL row. Nothing is started when OSTRO_TEST_S3_URL and
# OSTRO_TEST_KAFKA_BOOTSTRAP are both already set (CI exports them, or .ostro-test-env).
TEST_SERVICES_STARTED=0
stop_test_services() {
  if [[ "$TEST_SERVICES_STARTED" -eq 1 ]]; then
    TEST_SERVICES_STARTED=0
    bash "$ROOT/scripts/test-services.sh" stop || true
  fi
}
trap stop_test_services EXIT
start_test_services() {
  if [[ -n "${OSTRO_TEST_S3_URL:-}" && -n "${OSTRO_TEST_KAFKA_BOOTSTRAP:-}" ]]; then
    echo "OSTRO_TEST_S3_URL and OSTRO_TEST_KAFKA_BOOTSTRAP already set: not starting services"
    return 0
  fi
  bash scripts/fetch-tools.sh weed kafka jre >/dev/null || return 1
  TEST_SERVICES_STARTED=1
  bash scripts/test-services.sh start s3 kafka || return 1
  eval "$(bash scripts/test-services.sh env)"
  [[ -n "${OSTRO_TEST_S3_URL:-}" && -n "${OSTRO_TEST_KAFKA_BOOTSTRAP:-}" ]] || { echo "test services did not export their endpoints"; return 1; }
}

# run_no_skip <label> <cmd...>: the command must pass with at least one passed test and
# without a "SKIP:" line (a leg that needs the test services must really run).
run_no_skip() {
  local label="$1" out rc=0; shift
  echo "-- ${label}"
  out="$("$@" 2>&1)" || rc=$?
  tail -n 6 <<<"$out"
  if [[ "$rc" -ne 0 ]]; then echo "$out"; echo "${label}: FAILED (${rc})"; return 1; fi
  grep -Eq 'test result: ok\. [1-9][0-9]* passed' <<<"$out" || { echo "${label}: ran no test"; return 1; }
  if grep -q 'SKIP:' <<<"$out"; then grep 'SKIP:' <<<"$out"; echo "${label}: skipped (the test service must be up)"; return 1; fi
}

# 14-31/14-32/14-34 (TRIG-04): the Kafka client against the Kafka 4.1 test broker (TLS + SASL,
# read path), the Kafka trigger (including the tenant quota/suspension pause test), the leader
# failover leg and the crash loop (5 iterations; the gate runs 20).
# Keep in sync with the "Kafka legs" step of .github/workflows/ci.yml.
check_kafka_legs() {
  local rc=0 fpbin="$ROOT/target/failpoints/debug/ostro"
  [[ -n "${OSTRO_TEST_KAFKA_BOOTSTRAP:-}" ]] || { echo "OSTRO_TEST_KAFKA_BOOTSTRAP unset"; return 1; }
  run_no_skip "ostro-kafka broker_auth" cargo test -p ostro-kafka --locked --test broker_auth -- --test-threads=1 --nocapture || rc=1
  run_no_skip "ostro-kafka broker" cargo test -p ostro-kafka --locked --features testkit --test broker -- --test-threads=1 --nocapture || rc=1
  run_no_skip "ostro-server kafka_trigger" cargo test -p ostro-server --locked --features kafka --test kafka_trigger -- --test-threads=1 --nocapture || rc=1
  cargo build -p ostro --features failpoints --target-dir target/failpoints --locked || return 1
  run_no_skip "kafka_failover" env OSTRO_FAILPOINT_BIN="$fpbin" cargo test -p ostro-repl-conformance --locked --test kafka_failover -- --test-threads=1 || rc=1
  run_no_skip "kafka_crash (5 iterations)" env OSTRO_KAFKA_CRASH_ITERS=5 cargo test -p ostro --locked --features failpoints --test kafka_crash -- --ignored --test-threads=1 || rc=1
  return $rc
}

# 14-30 (BACK-05): whole-cluster restore, tier C, file:// + SeaweedFS (test-services.sh).
# Keep in sync with the "whole-cluster restore" step of .github/workflows/ci.yml.
check_cluster_restore() {
  local out rc=0
  [[ -n "${OSTRO_TEST_S3_URL:-}" ]] || { echo "OSTRO_TEST_S3_URL unset"; return 1; }
  cargo build -p ostro --features failpoints --target-dir target/failpoints --locked || return 1
  out="$(OSTRO_P13_REPORT_DIR="${OSTRO_P13_REPORT_DIR:-$ROOT/target/p13-reports}" \
    cargo test --release -p ostro-repl-conformance --features failpoints --locked \
      --test process_cluster_restore -- --ignored --test-threads=1 --nocapture 2>&1)" || rc=$?
  echo "$out"
  [[ "$rc" -eq 0 ]] || return 1
  grep -Eq 'test result: ok\. 2 passed' <<<"$out" || { echo "process_cluster_restore: expected 2 passed"; return 1; }
  if grep -q 'SKIP:' <<<"$out"; then echo "process_cluster_restore skipped"; return 1; fi
}

# 15-08 (V2-14): ephemeral-disk wipe, tier C (no SeaweedFS needed).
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

# Rust guest SDK (plan 04-20): a separate cargo workspace (sdks/rust, no committed lock,
# so no --locked). Host tests include the trybuild macro diagnostics; the runtime crate
# must build and lint clean for wasm32-wasip2. Keep in sync with the SDK steps of
# .github/workflows/ci.yml (lint job + linux-x86_64-gnu leg).
SDK_MANIFEST="sdks/rust/Cargo.toml"

check_sdk_lint() {
  cargo fmt --manifest-path "$SDK_MANIFEST" --all --check || return 1
  cargo clippy --manifest-path "$SDK_MANIFEST" --all-targets -- -D warnings || return 1
  cargo clippy --manifest-path "$SDK_MANIFEST" --target wasm32-wasip2 -- -D warnings
}

check_sdk_test() {
  cargo test --manifest-path "$SDK_MANIFEST" || return 1
  cargo build --manifest-path "$SDK_MANIFEST" --target wasm32-wasip2
}

# Test guests (guests/, incl. the SDK-built sdk-*): the same build the integration
# tests' guest_wasm() helper runs, made an explicit step so a broken guest fails here
# with the compiler output instead of inside a test panic.
check_guests() {
  cargo build --release --target wasm32-wasip2 \
    --manifest-path guests/Cargo.toml --target-dir target/guests
}

# Example workflow project (plan 05-10): examples/order-saga is a standalone cargo project
# (own [workspace], path dependency on sdks/rust/ostro-sdk, no committed lock, so no
# --locked). It must stay fmt-clean and build/lint warning-free for wasm32-wasip2. Keep in
# sync with the "order-saga example" step of .github/workflows/ci.yml.
ORDER_SAGA_MANIFEST="examples/order-saga/Cargo.toml"

# WF-04 1,000-sleeper suite (plan 05-15): #[ignore]d in the parallel workspace run, own
# process, one thread (it measures process RSS). Keep in sync with ci.yml.
check_sleepers() {
  cargo test -p ostro-server --test semantics_sleepers --locked -- --ignored --test-threads=1 || return 1
}

check_order_saga() {
  cargo fmt --manifest-path "$ORDER_SAGA_MANIFEST" --check || return 1
  cargo build --release --target wasm32-wasip2 \
    --manifest-path "$ORDER_SAGA_MANIFEST" --target-dir target/order-saga || return 1
  cargo clippy --target wasm32-wasip2 \
    --manifest-path "$ORDER_SAGA_MANIFEST" --target-dir target/order-saga -- -D warnings
}

# Shared with the ci.yml "No chronik / tokio-uring / prometheus in the tree" step (P8-D17): an
# anchored crate-name match, so metrics-exporter-prometheus passes and prometheus fails.
check_forbidden_crates() {
  bash scripts/forbidden-crates.sh --self-test && bash scripts/forbidden-crates.sh
}

# Phase 12 (12-08, D5 / docs/04 §4 rule 1; extended by 12-18): one partition log
# implementation plus the Phase 12 grep gates, shared with the "Phase 12 grep gates" step of
# .github/workflows/ci.yml (see scripts/p12-grep-gates.sh).
check_one_log_path() {
  bash scripts/p12-grep-gates.sh
}

check_workflow() {
  if command -v actionlint >/dev/null 2>&1; then
    actionlint "$WORKFLOW"
  elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    docker run --rm -v "$ROOT":/repo -w /repo rhysd/actionlint:latest "$WORKFLOW"
  else
    echo "actionlint unavailable (no binary, docker not running); YAML parse fallback"
    local py=(python3)
    if ! python3 -c 'import yaml' >/dev/null 2>&1; then
      command -v uv >/dev/null 2>&1 || { echo "need PyYAML or uv"; return 1; }
      py=(uv run --quiet --no-project --with pyyaml python3)
    fi
    "${py[@]}" - "$WORKFLOW" <<'PY'
import re, sys, yaml
path = sys.argv[1]
doc = yaml.safe_load(open(path))
assert isinstance(doc, dict) and "jobs" in doc, "workflow has no jobs"
bad = []
for job, spec in doc["jobs"].items():
    for st in spec.get("steps", []):
        uses = st.get("uses")
        if uses and not uses.startswith("./") and not re.search(r"@[0-9a-f]{40}$", uses):
            bad.append(f"{job}: {uses}")
if bad:
    sys.exit("actions not pinned to a 40-hex SHA:\n  " + "\n  ".join(bad))
print(f"{path}: YAML ok, {len(doc['jobs'])} jobs, all actions SHA-pinned")
PY
  fi
}

# cargo-zigbuild finds `python3 -m ziglang` on its own when zig is not on PATH.
check_zig() {
  if command -v zig >/dev/null 2>&1; then
    echo "zig $(zig version)"
  elif python3 -m ziglang version >/dev/null 2>&1; then
    echo "zig $(python3 -m ziglang version) (python3 -m ziglang)"
  else
    echo "zig not found (install zig 0.17.1 or: pip install --user ziglang==0.17.1)"
    return 1
  fi
  command -v cargo-zigbuild >/dev/null 2>&1 || { echo "cargo-zigbuild not found"; return 1; }
  cargo-zigbuild --version
}

check_musl_release() {
  cargo zigbuild --release --locked -p ostro --target "$MUSL_TARGET" || return 1
  local bin="${CARGO_TARGET_DIR:-target}/${MUSL_TARGET}/release/ostro" desc info
  desc="$(file "$bin")"
  echo "$desc"
  if ! grep -Eq 'statically linked|static-pie linked' <<<"$desc"; then
    echo "binary is not statically linked"
    return 1
  fi
  info="$("$bin" build-info)" || return 1
  echo "$info"
  grep -q 'allocator=mimalloc' <<<"$info" || { echo "allocator is not mimalloc"; return 1; }
  grep -q "target=${MUSL_TARGET}" <<<"$info" || { echo "unexpected target"; return 1; }
}

# NFR-2.1 (plan 10-19): the static musl binary stays under the shared limit (D-P14-54:
# scripts/binary-size-limit via scripts/lib/binary-size.sh, 60 MB). Prints the size, the limit
# and the delta against the Phase 4 baseline (22.7 MB, 04-20). Gate-only commands (not run here):
#   cargo test -p ostro --test clean_machine -- --ignored --test-threads=1 local_all
#     (SC1: scripts/clean-machine.sh all --local --no-cc; network, ~1 GB per language)
#   bash scripts/clean-machine.sh all --image ubuntu:24.04 --ostro <musl ostro>   (Docker)
#   cargo test -p ostro-server --locked --test time_skipping_auto -- --ignored race_gate_1000
#   (the 1000-iteration time-skipping race gate, 10-13) and the hermetic Rust build
#   (cargo test -p ostro-build --test build_rust_hermetic -- --ignored)
check_musl_size() {
  local bin="${CARGO_TARGET_DIR:-target}/${MUSL_TARGET}/release/ostro" bytes limit limit_mb
  # shellcheck source=lib/binary-size.sh
  source "$ROOT/scripts/lib/binary-size.sh"
  limit=$(ostro_max_binary_bytes) || return 1
  limit_mb=$(ostro_max_binary_mb) || return 1
  [[ -f "$bin" ]] || { echo "musl binary missing: $bin"; return 1; }
  bytes=$(stat -c %s "$bin")
  awk -v b="$bytes" -v l="$limit" -v lmb="$limit_mb" 'BEGIN {
    mb = b / 1000000; d = mb - 22.7
    printf "size=%.1f MB (%d bytes) limit=%s MB delta_vs_P4=%+.1f MB (baseline 22.7 MB)\n", mb, b, lmb, d
    exit (b >= l) ? 1 : 0
  }' || { echo "musl binary is ${limit_mb} MB or more (NFR-2.1, scripts/binary-size-limit)"; return 1; }
}

check_musl_test() {
  # `cargo zigbuild test` is not a subcommand; the test runner is `cargo-zigbuild test`.
  workspace_test cargo-zigbuild test --target "$MUSL_TARGET"
}

# workspace_test <test command...>: `<cmd> --workspace --locked`, or only the units selected
# by CI_LOCAL_TARGETS_ONLY / CI_LOCAL_TARGETS_SKIP (see "Step selection" at the top).
workspace_test() {
  if [[ -z "${CI_LOCAL_TARGETS_ONLY:-}${CI_LOCAL_TARGETS_SKIP:-}" ]]; then
    "$@" --workspace --locked
    return
  fi
  local only="${CI_LOCAL_TARGETS_ONLY:-}" skip="${CI_LOCAL_TARGETS_SKIP:-}" t rc=0 doc=0
  local -a names=() sel=()
  mapfile -t names < <(cargo metadata --no-deps --format-version 1 --locked | jq -r '
    [.packages[].targets[] | select(.kind == ["test"] and .test != false
      and ((."required-features" // []) | length) == 0) | .name] | unique[]') || return 1
  [[ "${#names[@]}" -gt 0 ]] || { echo "cargo metadata listed no test targets"; return 1; }
  selected unit "$only" "$skip" && sel+=(--lib --bins --examples)
  selected doc "$only" "$skip" && doc=1
  for t in "${names[@]}"; do
    selected "test:$t" "$only" "$skip" && sel+=(--test "$t")
  done
  echo "units in this group: $( ((${#sel[@]})) && printf '%s ' "${sel[@]}")$( ((doc)) && echo --doc)"
  if [[ "${#sel[@]}" -gt 0 ]]; then
    "$@" --workspace --locked "${sel[@]}" || rc=1
  fi
  if [[ "$doc" -eq 1 ]]; then
    "$@" --workspace --locked --doc || rc=1
  fi
  return "$rc"
}

# Polyglot block (plan 09-17, D-P9-12/D-P9-28): Python and TypeScript SDK host tests plus
# the polyglot conformance suites. Keep in sync with the `polyglot` job of
# .github/workflows/ci.yml. `cargo test -p ostro-conformance --features polyglot` runs every
# test target of the crate, i.e. polyglot_smoke, polyglot_engine, py_sdk_build,
# ts_sdk_build, polyglot_python (09-14), polyglot_ts (09-15), polyglot_cross (09-16, whose
# full_table re-runs every py/ts scenario; kept although it overlaps the two per-language
# targets, for the cross-language table) and rebuild (C-REBUILD-01, 09-17). The crash leg
# (09-18) and the resource measurements (09-19) stay #[ignore]. Gate-only commands:
#   bash sdks/scripts/repro-check.sh all          # 3 builds per language, sha256 (ci.yml runs it)
#   OSTRO_COMPONENTIZE_PY="$(bash sdks/scripts/build-componentize-py-fork.sh --print)" \
#     bash sdks/scripts/repro-check.sh py         # after building the D-P9-3 fork (docs/sdk-builds.md)
#   cargo test -p ostro-conformance --features polyglot -- --ignored   # crash leg + resources
check_polyglot_toolchains() {
  local v ok=0
  if command -v node >/dev/null 2>&1; then
    v="$(node --version)"; echo "node $v"
    [[ "$v" == v24.* ]] || { echo "need Node 24 (found $v)"; ok=1; }
  else
    echo "node not found (need Node 24)"; ok=1
  fi
  if command -v npm >/dev/null 2>&1; then echo "npm $(npm --version)"; else echo "npm not found"; ok=1; fi
  if command -v uv >/dev/null 2>&1; then
    v="$(uv --version | awk '{print $2}')"; echo "uv $v"
    [[ "$v" == "0.7.15" ]] || { echo "need uv 0.7.15 exactly (D-P9-28, found $v)"; ok=1; }
    uv python find 3.12 || { echo "uv finds no Python 3.12 (uv python install 3.12)"; ok=1; }
  else
    echo "uv not found (need uv 0.7.15)"; ok=1
  fi
  return "$ok"
}

check_python_sdk() {
  (cd sdks/python && PYTHONDONTWRITEBYTECODE=1 uv run --no-project --python 3.12 --with pytest==8.4.2 python -m pytest tests -q)
}

# Node 24's default reporter prints "ℹ pass N"; the TAP reporter prints "# pass N".
check_ts_sdk() {
  local out
  # sdks/ts has no dependencies (nothing to install); the pinned build toolchain is
  # installed when missing or older than its lock (as build-guest.sh does).
  local stamp="sdks/scripts/toolchain/node_modules/.package-lock.json"
  if [[ ! -f "$stamp" || "sdks/scripts/toolchain/package-lock.json" -nt "$stamp" ]]; then
    (cd sdks/scripts/toolchain && npm ci --silent --no-audit --no-fund) || return 1
  fi
  out="$(node --test --test-reporter=tap sdks/ts/test/ 2>&1)" || { echo "$out"; return 1; }
  grep -E '^# (tests|pass|fail)' <<<"$out"
  grep -Eq '^# pass [1-9][0-9]*$' <<<"$out" && grep -Eq '^# fail 0$' <<<"$out"
}

check_polyglot_conformance() {
  cargo test -p ostro-conformance --features polyglot --locked -- --test-threads=2
}

check_polyglot_clippy() {
  cargo clippy -p ostro-conformance --features polyglot --all-targets --locked -- -D warnings
}

# Phase 10 clients + ostro-build polyglot (plan 10-02). Keep in sync with the "Clients ..." and
# "ostro-build polyglot" steps of the `polyglot` job in .github/workflows/ci.yml. Until 10-04
# lands a client directory its step records a visible SKIP "scaffold pending (10-04)"; 10-20
# asserts no such SKIP remains. The client tests spawn the debug `ostro` binary (OSTRO_BIN).
ostro_debug_bin() {
  local dir="${CARGO_TARGET_DIR:-target}"
  [[ "$dir" == /* ]] || dir="$ROOT/$dir"
  cargo build -p ostro --locked >&2 || return 1
  echo "$dir/debug/ostro"
}

check_clients_python() {
  local bin
  bin="$(ostro_debug_bin)" || return 1
  (cd clients/python && OSTRO_BIN="$bin" PYTHONDONTWRITEBYTECODE=1 \
    uv run --no-project --python 3.12 --with pytest==8.4.2 python -m pytest tests -q)
}

check_clients_ts() {
  local bin out v
  v="$(node --version 2>/dev/null)" || { echo "node not found (need Node 24)"; return 1; }
  [[ "$v" == v24.* ]] || { echo "need Node 24 (found $v)"; return 1; }
  bin="$(ostro_debug_bin)" || return 1
  # A directory argument only works with a test/index.js (as sdks/ts has); the glob does not
  # need one (Node expands it itself).
  out="$(OSTRO_BIN="$bin" node --test --test-reporter=tap 'clients/ts/test/**/*.test.js' 2>&1)" || { echo "$out"; return 1; }
  grep -E '^# (tests|pass|fail)' <<<"$out"
  grep -Eq '^# pass [1-9][0-9]*$' <<<"$out" && grep -Eq '^# fail 0$' <<<"$out"
}

check_clients_go() {
  local bin
  if ! command -v go >/dev/null 2>&1; then
    echo "###################################################################"
    echo "go not found: clients/go needs Go 1.23+ (or pass --no-go)"
    echo "###################################################################"
    return 1
  fi
  go version
  bin="$(ostro_debug_bin)" || return 1
  (cd clients/go && go vet ./... && OSTRO_BIN="$bin" go test ./...)
}

# `cargo test -p ostro --features polyglot` would re-run every spawned-binary suite of the
# `ostro` crate single-threaded, so only its polyglot targets run here (parity, replay_cli,
# template_tests, added by later Phase 10 plans); a target not yet present is reported.
OSTRO_POLYGLOT_TESTS=(parity replay_cli template_tests)

check_ostro_build_polyglot() {
  local t
  local -a targets=()
  cargo clippy -p ostro-build --features polyglot --all-targets --locked -- -D warnings || return 1
  cargo clippy -p ostro --features polyglot --all-targets --locked -- -D warnings || return 1
  cargo test -p ostro-build --features polyglot --locked -- --test-threads=2 || return 1
  for t in "${OSTRO_POLYGLOT_TESTS[@]}"; do
    if [[ -f "crates/ostro/tests/$t.rs" ]]; then
      targets+=(--test "$t")
    else
      echo "ostro polyglot target $t: not present yet"
    fi
  done
  if [[ "${#targets[@]}" -gt 0 ]]; then
    cargo test -p ostro --features polyglot "${targets[@]}" --locked -- --test-threads=1 || return 1
  fi
}

# client_step <name> <marker file> <fn>: the step, or the 10-04 pending SKIP.
client_step() {
  if [[ -f "$2" ]]; then
    step "$1" "$3"
  else
    skip "$1" "scaffold pending (10-04)"
  fi
}

# "Phase 6 external services" banner (06-18): one loud SKIP line per unset variable, each
# also recorded as a SKIP row in the summary. Variable names match ci.yml.
external_services_banner() {
  local var legs any=0
  local -a vars=(OSTRO_TEST_PG_URL OSTRO_TEST_MYSQL_URL OSTRO_TEST_S3_URL)
  local -A what=(
    [OSTRO_TEST_PG_URL]="ostro-bridge sql_pg, ostro fx_sql_crash pg_after_commit/pg_before_user_stmt"
    [OSTRO_TEST_MYSQL_URL]="ostro-bridge sql_mysql, ostro fx_sql_crash mysql_after_commit/mysql_before_user_stmt"
    [OSTRO_TEST_S3_URL]="ostro-objstore s3, ostro-bridge object S3 legs, ostro-server fx_object_e2e S3 legs"
  )
  echo
  echo "==> Phase 6 external services"
  for var in "${vars[@]}"; do
    legs="${what[$var]}"
    if [[ -n "${!var:-}" ]]; then
      echo "    set: ${var} (${legs})"
    else
      any=1
      echo "    ###################################################################"
      echo "    SKIP (human_needed): ${var} unset — ${legs}"
      echo "    ###################################################################"
      record "external: ${var}" SKIP "-"
    fi
  done
  if [[ "$any" -eq 1 ]]; then
    echo "    (set them in ${TEST_ENV_FILE} or the environment; see the comment at the top)"
  fi
}

external_services() {
  local var
  if step_selected "Phase 6 external services"; then
    external_services_banner
  else
    for var in OSTRO_TEST_PG_URL OSTRO_TEST_MYSQL_URL OSTRO_TEST_S3_URL; do
      [[ -n "${!var:-}" ]] || record "external: ${var}" SKIP "- (not in group)"
    done
  fi
}

step "toolchain 1.100.0" check_toolchain
step "cargo fmt --check" cargo fmt --all --check
if [[ "$RUN_TEST_SERVICES" -eq 1 ]]; then
  step "test services (SeaweedFS + Kafka)" start_test_services
else
  skip "test services (SeaweedFS + Kafka)" "--no-test-services"
fi
step "cargo clippy -D warnings" check_clippy
step "cargo build (warning-free)" check_build
step "sdk workspace fmt + clippy" check_sdk_lint
step "sdk workspace test + wasm build" check_sdk_test
step "guests build (wasm32-wasip2)" check_guests
step "order-saga example" check_order_saga
external_services
step "cargo test" workspace_test cargo test
if [[ "$RUN_POLYGLOT" -eq 1 ]]; then
  step "polyglot toolchains present" check_polyglot_toolchains
  step "python sdk tests" check_python_sdk
  step "ts sdk tests" check_ts_sdk
  step "polyglot conformance" check_polyglot_conformance
  step "clippy (polyglot feature)" check_polyglot_clippy
else
  skip "polyglot toolchains present" "--no-polyglot"
  skip "python sdk tests" "--no-polyglot"
  skip "ts sdk tests" "--no-polyglot"
  skip "polyglot conformance" "--no-polyglot"
  skip "clippy (polyglot feature)" "--no-polyglot"
fi
# Phase 10 (10-02): client test kits and the ostro-build polyglot tests.
if [[ "$RUN_POLYGLOT" -eq 1 ]]; then
  client_step "clients python" clients/python/pyproject.toml check_clients_python
  client_step "clients ts" clients/ts/package.json check_clients_ts
  step "ostro-build polyglot" check_ostro_build_polyglot
else
  skip "clients python" "--no-polyglot"
  skip "clients ts" "--no-polyglot"
  skip "ostro-build polyglot" "--no-polyglot"
fi
if [[ "$RUN_GO" -eq 1 ]]; then
  client_step "clients go" clients/go/go.mod check_clients_go
else
  skip "clients go" "--no-go"
fi
step "semantics sleepers (serial)" check_sleepers
step "failpoint list sync (ci.yml)" check_failpoint_sync
step "failpoint suites" check_failpoints
step "replication mutant matrix" check_repl_mutants
step "Phase 13 mutant matrix" check_p13_mutants
step "engine wit-next-fixture suite" check_wit_next_fixture
step "Phase 13 tier C (multi-process)" check_p13_tier_c
step "embedded crash + round trip" check_embedded_crash
step "embedded grow (tier C)" check_embedded_grow
step "ephemeral-disk wipe (tier C)" check_ephemeral_disk
if [[ "$RUN_TEST_SERVICES" -eq 1 ]]; then
  step "kafka legs (broker)" check_kafka_legs
  step "whole-cluster restore (tier C)" check_cluster_restore
else
  skip "kafka legs (broker)" "--no-test-services"
  skip "whole-cluster restore (tier C)" "--no-test-services"
fi
step "server campaign smoke (20 kills)" check_campaign_smoke
step "phase 7 failpoint legs + manifests" check_phase7
if [[ "$RUN_FUZZ" -eq 0 ]]; then
  skip "fuzz smoke (30 s/target)" "--no-fuzz"
elif fuzz_nightly_present; then
  step "fuzz smoke (30 s/target)" check_fuzz_smoke
else
  skip "fuzz smoke (30 s/target)" "pinned nightly missing: rustup toolchain install $(sed -n 's/^channel *= *"\(.*\)"/\1/p' fuzz/rust-toolchain.toml) --profile minimal"
fi
if [[ "$RUN_JEPSEN" -eq 1 ]]; then
  step "jepsen smoke (180 s)" check_jepsen_smoke
else
  skip "jepsen smoke (180 s)" "--no-jepsen"
fi
step "cargo deny check" cargo deny check
step "check-vendored.sh" bash scripts/check-vendored.sh
step "check-deny-fixtures.sh" bash scripts/check-deny-fixtures.sh
step "no chronik/tokio-uring/prometheus" check_forbidden_crates
step "one log path + P12 grep gates" check_one_log_path
step "P13 grep gates" check_p13_gates
step "P14 grep gates" check_p14_gates
step "docs check" check_docs
step "embedded api surface" check_embedded_api
step "embedded example" check_embedded_example
step "helm check" check_helm
if [[ -f "$WORKFLOW" ]]; then
  step "workflow validation" check_workflow
else
  skip "workflow validation" "$WORKFLOW not present"
fi
if [[ "$RUN_MUSL" -eq 1 ]]; then
  step "zig + cargo-zigbuild present" check_zig
  step "musl release (static, mimalloc)" check_musl_release
  step "musl binary size limit" check_musl_size
  step "release dry run + install tests" check_release_dry_run
  step "image build + verify" check_image
  if [[ "$RUN_MUSL_TEST" -eq 1 ]]; then
    step "musl zigbuild test" check_musl_test
  else
    skip "musl zigbuild test" "--no-musl-test"
  fi
else
  skip "zig + cargo-zigbuild present" "--no-musl"
  skip "musl release (static, mimalloc)" "--no-musl"
  skip "musl binary size limit" "--no-musl"
  skip "release dry run + install tests" "--no-musl"
  skip "image build + verify" "--no-musl"
  skip "musl zigbuild test" "--no-musl"
fi

echo
echo "================ ci-local summary ================"
fails=0
for i in "${!NAMES[@]}"; do
  printf '%-36s %-5s %s\n' "${NAMES[$i]}" "${RESULTS[$i]}" "${TIMES[$i]}"
  [[ "${RESULTS[$i]}" == FAIL ]] && fails=$((fails + 1))
done
echo "=================================================="
if [[ "$fails" -gt 0 ]]; then
  echo "${fails} step(s) FAILED"
  exit 1
fi
echo "all steps passed"
