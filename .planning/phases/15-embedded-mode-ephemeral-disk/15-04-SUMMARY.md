---
phase: 15-embedded-mode-ephemeral-disk
plan: 04
subsystem: embedded
tags: [embedded, crash, kill-9, durability]
requires: [15-01]
provides:
  - crates/ostro-embedded/examples/crash_child.rs
  - crates/ostro-embedded/tests/crash_kill9.rs
key-decisions:
  - "The test builds the crash_child example itself (`cargo build --example`, executable path read from --message-format=json) because `cargo test --test crash_kill9` does not build examples."
  - "Echo guest `smoke` with a 1.5 s delay on every third run keeps runs in flight across the kill (no custom guest needed)."
requirements-completed: [V2-15]
duration: ~40min
completed: 2026-12-03
---

# Phase 15 Plan 04: Embedded kill -9 crash test Summary

A child process hosts the embedded node and starts runs, printing `ACK <run_id> <i>` only after `start_run` returned. The parent SIGKILLs it (asserts the exit was by signal 9) after 1.5 s / 0.3 s / 3 s / 0.8 s / 2 s on ONE data dir, reopens in-process and applies the oracle `check_acked`: every acked run exists, Completed ones carry the echoed input, in-flight ones (delayed runs) finish Completed with the right result via `await_result(60 s)`; the same idempotency key after reopen returns the acked run id (no duplicate); new runs start and complete. Asserts >= 5 acks per iteration and >= 50 in total. A separate test feeds `check_acked` a missing and a wrong-result run (negative control).

## Verification (ostro-k8s-ci lane 15-04)
- `crash_kill9`: 2 passed. Runs: 2456 acked (first run), then 1961 and 2711 in the two full-crate runs; zero missing acked runs, every iteration >= 8 acks.
- `cargo test -p ostro-embedded --locked` (all) green twice in a row (8 + 2 + doctest); clippy `-D warnings` and fmt clean.
- No flake observed; the oracle was not touched.

## Deviations
- [Rule 3] Cargo.lock gained the `libc` dev-dependency edge (cargo metadata --offline).
- [Rule 1] The first attempt located the example next to the test exe, which fails under `--test`; replaced by the explicit build described above.

## ci-local hunk
`step "embedded crash test" check_embedded_crash` where `check_embedded_crash() { timeout 2700 cargo test -p ostro-embedded --locked --test crash_kill9; }`. No ci.yml hunk beyond that.

## Self-Check: PASSED
