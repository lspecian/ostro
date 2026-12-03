---
phase: 15-embedded-mode-ephemeral-disk
plan: 06
subsystem: embedded
tags: [embedded, public-api, semver-gate, example, V2-15]
requires: [15-01]
provides:
  - "scripts/check-embedded-api.sh: grep/awk public-surface snapshot gate (--update, --self-test)"
  - "crates/ostro-embedded/PUBLIC_API.txt (81 items) and tests/surface.rs compile-shape test"
  - "examples/embedded-hello (standalone) + scripts/build-embedded-example.sh"
affects: [15-07, 15-09]
key-files:
  created:
    - scripts/check-embedded-api.sh
    - scripts/build-embedded-example.sh
    - crates/ostro-embedded/PUBLIC_API.txt
    - crates/ostro-embedded/tests/surface.rs
    - examples/embedded-hello/{Cargo.toml,.gitignore,README.md,src/main.rs}
  modified: [crates/ostro-embedded/src/{lib,node,types}.rs]
key-decisions:
  - "D4: grep-snapshot gate, no cargo-public-api dependency."
  - "list_runs rows carry no result cheaply (the list API has none), so RunSummary.result and list_runs docs now say it is filled by get_run only."
requirements-completed: [V2-15]
completed: 2026-12-03
---

# Phase 15 Plan 06: Public-API gate and example Summary

A semver-visible, CI-checkable public surface for ostro-embedded, plus an example that builds as an external consumer and runs end to end.

## Commits
- see git log (`feat(15-06)`), one commit for both tasks.

## What was built
- `check-embedded-api.sh` extracts, per src file, every `pub fn/struct/enum/trait/type/const/mod/use` (signatures joined to the first `{`/`;`, `pub use` to `;`), `#[non_exhaustive]` markers, public fields and enum variants, with `[impl X]` context for methods; skips everything after `#[cfg(test)]`; rejects `pub use ostro_*` and any `ostro_(server|api|types|partition|engine|cluster|meta)` in the surface. `--self-test` proves the gate fails on an added `pub fn`, a changed signature and an internal re-export.
- `tests/surface.rs`: never-executed `shape()` calls every public method with documented types; one test asserts the semver policy keywords exist in lib.rs. lib.rs docs gained the major-bump rule, PUBLIC_API.txt regeneration rule and MSRV (= workspace `rust-version`).
- Finding from 15-05 resolved: `RunSummary.result` / `list_runs` docs state the result is only filled by `get_run` (list rows have none). Snapshot unchanged by this (docs only).
- `examples/embedded-hello`: `Node::open`, `deploy`, `start_run`, `await_result`, `list_runs`, `close`; prints `{"completed":<result>,"runs":<n>}`. Quotable block (for 15-07 ostro:snippet): `examples/embedded-hello/src/main.rs` lines 16-24 (open through close); whole fn body 11-29.
- `build-embedded-example.sh`: builds the example with `--target-dir examples/embedded-hello/target` (CARGO_TARGET_DIR-independent), builds guests (smoke) to target/guests, runs twice on a mktemp dir, asserts `runs` 1 then 2.

## Verification (ostro-k8s-ci lane 15-06, dell-3)
`cargo fmt --check`, gate, `--self-test`, `cargo clippy -p ostro-embedded --all-targets --locked -D warnings`, `cargo test -p ostro-embedded --test surface` and `bash scripts/build-embedded-example.sh` all green.

## Deviations
- [Rule 1] First script draft used regex literals in awk ternaries (matched `$0`); fixed with string patterns. Example build initially failed to find its binary when `CARGO_TARGET_DIR` is set on the runner; script now passes `--target-dir`.
- Surface gate is textual: struct fields lack a struct prefix (field names of different structs can share a line), accepted.

## ci-local hunk
In scripts/ci-local.sh, next to `check_docs`:
```bash
check_embedded_api() { bash scripts/check-embedded-api.sh && bash scripts/check-embedded-api.sh --self-test; }
check_embedded_example() { bash scripts/build-embedded-example.sh; }
...
step "embedded api surface" check_embedded_api
step "embedded example" check_embedded_example
```
(needs the wasm32-wasip2 target, like the guests step).

## Workflow hunk
In `.github/workflows/ci.yml`, after the "order-saga example" step (linux-x86_64-gnu leg, wasm32-wasip2 already installed):
```yaml
      - if: matrix.name == 'linux-x86_64-gnu'
        name: ostro-embedded public surface + embedded-hello example
        # keep in sync with check_embedded_api / check_embedded_example in scripts/ci-local.sh
        run: |
          bash scripts/check-embedded-api.sh
          bash scripts/check-embedded-api.sh --self-test
          bash scripts/build-embedded-example.sh
```

## Self-Check: PASSED
