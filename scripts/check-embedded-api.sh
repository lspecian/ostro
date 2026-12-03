#!/usr/bin/env bash
# Public-surface gate for crates/ostro-embedded (15-06, D4).
#   bash scripts/check-embedded-api.sh             fail when src/ differs from PUBLIC_API.txt
#   bash scripts/check-embedded-api.sh --update    regenerate PUBLIC_API.txt
#   bash scripts/check-embedded-api.sh --self-test prove the gate fails on a surface change
# The surface is a grep/awk snapshot of every `pub` item (signatures joined up to the first
# `{` or `;`, `#[non_exhaustive]` markers, public struct fields, enum variants). Everything
# after a `#[cfg(test)]` line in a file is ignored (test modules are last).
set -euo pipefail
export LC_ALL=C
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SNAP="$ROOT/crates/ostro-embedded/PUBLIC_API.txt"

extract() { # extract <src-dir>
    local dir="$1" f
    for f in "$dir"/*.rs; do
        awk -v file="$(basename "$f")" '
        function norm(s) { gsub(/[ \t]+/, " ", s); sub(/^ /, "", s); sub(/ $/, "", s); return s }
        function count(s,   t, o, c) { t = s; o = gsub(/\{/, "", t); t = s; c = gsub(/\}/, "", t); return o - c }
        BEGIN { depth = 0; inenum = 0; collecting = 0; attr = ""; ctx = ""; ename = ""; isuse = 0 }
        /^[ \t]*#\[cfg\(test\)\]/ { exit }
        {
            line = $0
            before = depth
            if (collecting) {
                acc = acc " " line
                if (match(acc, isuse ? ";" : "[{;]")) { print file ": " ctx norm(attr substr(acc, 1, RSTART - 1)); collecting = 0; attr = "" }
            } else if (line ~ /^impl[ <]/) {
                c = line; sub(/[ \t]*(where.*)?[{].*$/, "", c); ctx = "[" norm(c) "] "
            } else if (line ~ /^[ \t]*#\[non_exhaustive\]/) {
                attr = "#[non_exhaustive] "
            } else if (line ~ /^[ \t]*pub (async )?(unsafe )?(fn|struct|enum|trait|type|const|mod|use)[ \t(<]/ || line ~ /^[ \t]*pub (async )?(unsafe )?(fn|struct|enum|trait|type|const|mod|use)$/) {
                acc = line
                isuse = (line ~ /^[ \t]*pub use/)
                if (before == 0) ctx = ""
                if (match(acc, isuse ? ";" : "[{;]")) { print file ": " ctx norm(attr substr(acc, 1, RSTART - 1)); attr = "" }
                else collecting = 1
                if (line ~ /^[ \t]*pub enum /) { inenum = 1; enumdepth = before; ename = line; sub(/^[ \t]*pub enum /, "", ename); sub(/[^A-Za-z0-9_].*$/, "", ename) }
            } else if (line ~ /^[ \t]*pub [a-z_][a-z_0-9]*:/ && !inenum) {
                sub(/,[ \t]*$/, "", line); print file ": field " ctx norm(line)
            } else if (inenum && before == enumdepth + 1 && line ~ /^[ \t]*[A-Z][A-Za-z0-9_]*/) {
                v = line; sub(/\/\/.*/, "", v); sub(/,[ \t]*$/, "", v); sub(/[ \t]*[{(][ \t]*$/, "", v)
                print file ": variant " ename "::" norm(v)
            } else if (line !~ /^[ \t]*(\/\/|#\[)/ && line !~ /^[ \t]*$/) { attr = "" }
            depth += count(line)
            if (inenum && depth <= enumdepth && !(line ~ /^[ \t]*pub enum / && depth > enumdepth)) inenum = 0
        }' "$f"
    done | sort -u
}

check_leaks() { # check_leaks <src-dir>
    if grep -nE '^[[:space:]]*pub use ostro_' "$1"/*.rs; then
        echo "check-embedded-api: 'pub use ostro_*' re-exports an internal type" >&2
        return 1
    fi
    if extract "$1" | grep -E 'ostro_(server|api|types|partition|engine|cluster|meta)'; then
        echo "check-embedded-api: a public signature mentions an internal ostro_* type" >&2
        return 1
    fi
}

check() { # check <src-dir> <snapshot>
    check_leaks "$1" || return 1
    if ! diff -u "$2" <(extract "$1"); then
        echo "check-embedded-api: public surface differs from PUBLIC_API.txt; if intended run: bash scripts/check-embedded-api.sh --update (removals/signature changes need a major bump)" >&2
        return 1
    fi
}

case "${1:-}" in
    --update)
        check_leaks "$ROOT/crates/ostro-embedded/src"
        extract "$ROOT/crates/ostro-embedded/src" >"$SNAP"
        echo "wrote $SNAP ($(wc -l <"$SNAP") items)"
        ;;
    --self-test)
        tmp="$(mktemp -d)"
        trap 'rm -rf "$tmp"' EXIT
        cp -R "$ROOT/crates/ostro-embedded/src" "$tmp/src"
        check "$tmp/src" "$SNAP" # pristine copy passes
        printf '\npub fn x() {}\n' >>"$tmp/src/node.rs"
        if check "$tmp/src" "$SNAP" >/dev/null 2>&1; then
            echo "self-test FAILED: added pub fn not detected" >&2
            exit 1
        fi
        cp "$ROOT/crates/ostro-embedded/src/node.rs" "$tmp/src/node.rs"
        sed -i.bak 's/pub fn partitions(mut self, partitions: u16)/pub fn partitions(mut self, partitions: u32)/' "$tmp/src/node.rs"
        if check "$tmp/src" "$SNAP" >/dev/null 2>&1; then
            echo "self-test FAILED: signature change not detected" >&2
            exit 1
        fi
        cp "$ROOT/crates/ostro-embedded/src/node.rs" "$tmp/src/node.rs"
        printf '\npub use ostro_api::Foo;\n' >>"$tmp/src/lib.rs"
        if check "$tmp/src" "$SNAP" >/dev/null 2>&1; then
            echo "self-test FAILED: internal re-export not detected" >&2
            exit 1
        fi
        echo "self-test ok: the gate fails on added item, changed signature and internal re-export"
        ;;
    "")
        check "$ROOT/crates/ostro-embedded/src" "$SNAP"
        echo "embedded api surface ok"
        ;;
    *) echo "usage: $0 [--update|--self-test]" >&2; exit 2 ;;
esac
