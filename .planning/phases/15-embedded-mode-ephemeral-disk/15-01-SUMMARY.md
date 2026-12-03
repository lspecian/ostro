---
phase: 15-embedded-mode-ephemeral-disk
plan: 01
subsystem: embedded
tags: [embedded, facade, ostro-server, tokio]
requires: []
provides:
  - crate ostro-embedded (Node, NodeBuilder, Module, StartRun, RunId, Outcome, RunSummary, RunStatus, RunFilter, DeployedWorkflow, Error)
affects: [15-04, 15-05, 15-06, 15-07]
tech-stack:
  added: []
  patterns: [facade over start_with_options + ServerHandle::control(), non_exhaustive public types]
key-files:
  created:
    - crates/ostro-embedded/Cargo.toml
    - crates/ostro-embedded/src/{lib,node,types,error}.rs
    - crates/ostro-embedded/tests/embedded_basic.rs
    - crates/ostro-embedded/tests/common/mod.rs
  modified: [Cargo.lock]
key-decisions:
  - "D5 as planned: the embedded node still binds loopback HTTP and cluster ports; Node::http_addr() exposes the HTTP one. Binding is isolated in NodeBuilder::server_config (one place to change for a future no-TCP-port option). Pending user decision."
  - "deploy returns Vec<DeployedWorkflow> (one per exported workflow) and activates only workflows with no active version."
  - "Malformed run ids map to Error::InvalidArgument; well-formed unknown ids to Error::NotFound."
requirements-completed: []
duration: ~1h
completed: 2026-12-03
---

# Phase 15 Plan 01: ostro-embedded crate Summary

A curated async facade runs a full Ostro node in-process from a data directory: `Node::open(dir)` is `start_with_options` with an embedded `ServerConfig` (loopback :0 API and cluster listeners, UI off, auth none, auto sealing key, metrics off, 16 partitions), operations go through `ServerHandle::control()`.

## Commits
- 11e36c31 feat(15-01): ostro-embedded crate (Tasks 1 and 2 landed as one commit; the stub step was skipped since the crate compiled only once complete)

## Verification (ostro-k8s-ci lane 15-01)
- `cargo clippy -p ostro-embedded --all-targets --locked -- -D warnings`: clean; `cargo fmt --check`: clean.
- Internal-type leak grep (`pub .*ostro_(server|api|types|partition|engine)` in src): empty.
- `cargo test -p ostro-embedded --locked`: 8 integration tests + 1 doctest pass (5.4 s warm): deploy/run/await echo, DirInUse (and release after close), signal, cancel, get/list/limit/unknown id, close then reopen keeps runs, join-marker refused as ClusterMember, idempotency key returns same run.

## Final public item list (for 15-06)
- `Node`: `builder(dir)`, `open(dir)`, `data_dir()`, `http_addr()`, `close(self)`, `deploy(Module) -> Vec<DeployedWorkflow>`, `start_run(StartRun) -> RunId`, `await_result(&RunId, Duration) -> Outcome`, `signal(&RunId, &str, Value)`, `cancel(&RunId)`, `get_run(&RunId) -> RunSummary`, `list_runs(RunFilter) -> Vec<RunSummary>`
- `NodeBuilder` (non_exhaustive): `partitions(u16)`, `retention(Duration)`, `http_listen(SocketAddr)`, `open()`
- `Module::new`; `StartRun::new` + `with_idempotency_key/queue/delay/tag`; `RunFilter::new/workflow/status/limit`
- `RunId` (Display, FromStr, AsRef<str>, Eq, Hash, Ord); `RunStatus` (Scheduled, Ready, Running, Completed, Failed, Cancelled, Terminated, TimedOut, ContinuedAsNew; `is_terminal`); `Outcome` (Completed, Failed, Cancelled, Terminated, Pending(RunStatus)); `RunSummary` (run_id, workflow, version, status, created_at_ms, tags, result); `DeployedWorkflow`; `Error` (DirInUse, ClusterMember, Config, NotFound, InvalidArgument, Timeout, Closed, Internal)
- `pub use serde_json as json` (the macro is `ostro_embedded::json::json`)

## Deviations from Plan
- [Rule 3] Added `ostro-cluster` and `bytes` dependencies (needed for `probe_meta` and `UploadModule.wasm`); no new third-party crate.
- The multi-voter ClusterMember branch is implemented (`probe_meta().conf.voters.len() > 1`) but not covered by a test (building a multi-voter meta dir is a cluster fixture; the join-marker branch is tested). 15-05 (grow to RF=3) exercises a real dir.
- `RunSummary` also carries `result` (from `RunInfo.result_json`) so reopen tests and callers can read it without a second call.
- Cargo.lock regenerated with `cargo metadata --offline` (resolution only, no build).

## Issues
None. No ci.yml hunks.

## Self-Check: PASSED
