#!/usr/bin/env bash
# Phase 14 grep gates (14-27), shared by scripts/ci-local.sh (check_p14_gates, step "P14 grep
# gates") and the "Phase 14 grep gates" step of the lint job in .github/workflows/ci.yml.
# They add to scripts/p12-grep-gates.sh and scripts/p13-grep-gates.sh and loosen none of it:
#   1. deny.toml carries no license exception (`exceptions = []`, so no CC0) and no `notify`.
#   2. The forbidden S3 test server name (see below) appears nowhere in scripts, crates or
#      .github; SeaweedFS is the S3 test service.
#   3. The `/v1/admin/test/` routes are mounted only inside the failpoints-only
#      `mod endpoints` of crates/ostro-server/src/p14/test_hooks.rs; no other source file
#      outside ostro-jepsen (the client side) names the path in code.
#   4. No cluster CLI (the kube control tool, Helm's install and upgrade verbs, a context flag) in scripts/, in
#      executable files under deploy/ or in chart YAML/templates (chart README.md and
#      templates/NOTES.txt may document install commands for operators).
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

rc=0
fail() { echo "P14 grep gate: $*"; rc=1; }

# 1. deny.toml
if ! grep -Eq '^exceptions = \[\]' deny.toml; then fail "deny.toml has a license exception"; fi
if grep -Eq '^[^#]*CC0' deny.toml; then fail "deny.toml allows CC0"; fi
if grep -Eq '^[^#]*crate = "notify"' deny.toml; then fail "deny.toml has a notify entry"; fi

# 2. the object store test service name (assembled so this file does not contain it)
needle="$(printf '%s%s' mini o)"
hits="$(grep -rniI -- "$needle" scripts crates .github || true)"
if [[ -n "$hits" ]]; then fail "forbidden object store name:"; echo "$hits"; fi

# 3. test endpoints only behind the failpoints feature
hits="$(grep -rnE '/v1/admin/test/' crates/*/src --include='*.rs' \
  | grep -vE '^crates/ostro-(jepsen|server)/' \
  | grep -vE '^[^:]+:[0-9]+:[[:space:]]*//' || true)"
if [[ -n "$hits" ]]; then fail "test endpoint outside ostro-server/ostro-jepsen:"; echo "$hits"; fi
hits="$(grep -rnE '/v1/admin/test/' crates/ostro-server/src --include='*.rs' \
  | grep -v 'crates/ostro-server/src/p14/test_hooks.rs' \
  | grep -vE '^[^:]+:[0-9]+:[[:space:]]*//' || true)"
if [[ -n "$hits" ]]; then fail "test endpoint outside p14/test_hooks.rs:"; echo "$hits"; fi
hits="$(awk '
  /^#\[cfg\(feature = "failpoints"\)\]/ { cfgfp = 1; next }
  /^mod endpoints/ { if (cfgfp) in_ep = 1; cfgfp = 0; next }
  { cfgfp = 0 }
  /^}/ { in_ep = 0 }
  /\.route\(/ && !in_ep && !/any\(absent\)/ { print FILENAME ":" FNR ":" $0 }
' crates/ostro-server/src/p14/test_hooks.rs)"
if [[ -n "$hits" ]]; then fail "a test route is mounted outside the failpoints-only endpoints module:"; echo "$hits"; fi
if ! grep -Eq '^mod endpoints' crates/ostro-server/src/p14/test_hooks.rs; then fail "test_hooks.rs has no endpoints module"; fi

# 4. no cluster tooling in scripts, executables or chart files
kc="kube"; pat="${kc}ctl|helm (install|upgrade)|--${kc}-context"
hits="$(grep -rnE -- "$pat" scripts || true)"
if [[ -n "$hits" ]]; then fail "cluster tooling in scripts/:"; echo "$hits"; fi
hits="$(find deploy -type f -perm -u+x -print0 | xargs -0 -r grep -nE -- "$pat" || true)"
if [[ -n "$hits" ]]; then fail "cluster tooling in an executable under deploy/:"; echo "$hits"; fi
hits="$(grep -rnE --include='*.yaml' --include='*.tpl' --include='*.sh' -- "${kc}ctl|--${kc}-context" deploy | grep -v '/templates/NOTES.txt' || true)"
if [[ -n "$hits" ]]; then fail "cluster tooling in chart files:"; echo "$hits"; fi

if [[ $rc -eq 0 ]]; then echo "P14 grep gates: clean"; fi
exit $rc
