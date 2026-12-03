# Phase 15 Decisions (D-P15-*)

Locked for the plans unless the user overrides. Items marked **USER REVIEW** need a call before
or during execution; the stated default is what the plans implement.

| ID | Decision |
|----|----------|
| D1 | New crate `crates/ostro-embedded` (lib `ostro_embedded`), not `ostro::embedded`: the `ostro` crate is the CLI binary with the full CLI dependency tree; the facade depends only on `ostro-server` + `ostro-api`. Roadmap's `ostro::embedded::Node::open(dir)` was an "e.g." |
| D2 | The embedded node is a facade over `ostro_server::server::start_with_options` + `ServerHandle::control()`. No second assembly of meta/partitions/engine: data-dir format, crash behaviour and LOCK are by construction identical to `ostro server`. |
| D3 | The facade owns its types (`Node`, `NodeBuilder`, `Module`, `StartRun`, `RunId`, `Outcome`, `RunSummary`, `RunStatus`, `RunFilter`, `Error`), all `#[non_exhaustive]`; no `ostro_*` internal type appears in a signature (only `serde_json::Value`). Async API; the host supplies a tokio runtime (multi-thread). |
| D4 | Public surface checked by a curated facade + committed `PUBLIC_API.txt` snapshot (`scripts/check-embedded-api.sh`) + a compile test + an out-of-workspace example crate. `cargo-public-api` (nightly rustdoc JSON) is NOT a CI dependency. **USER REVIEW (low):** say so if you want it mandatory. |
| D5 | Embedded still binds a loopback HTTP port (`127.0.0.1:0`) and a loopback cluster port, because `start_inner` always binds both; a "no listener" mode would touch the server core (frozen-ish, Phase 4-14 wiring). `Node::http_addr()` exposes it (bonus: the `ostro` CLI/UI can attach to a live embedded node). No customer-hosted database either way. **USER REVIEW:** if "no TCP port at all" is a hard requirement of V2-15, say so; it becomes a follow-up plan in `server.rs` (listener optional). |
| D6 | Embedded `auth.mode = none` (loopback only). Partitions default 16 = `ostro server` default, so no migration is needed either way. Embedded refuses (Error::ClusterMember) a dir that is a member of a multi-voter cluster or has a join marker. |
| D7 | Ephemeral-disk is a per-node mode: `[node] disk = "persistent"` (default) or `"ephemeral"`. Not named `ephemeral` (taken by `--ephemeral` temp dirs). With `ephemeral`, `ostro server` requires `[backup] url` (safety net) unless `[cluster.auto_join]` is set (peers are the safety net). **USER REVIEW (medium):** requiring a bucket for ephemeral nodes. |
| D8 | Recovery matrix for an empty data dir under `disk = "ephemeral"`: (1) warm dir (identity present) boots normally; (2) `[cluster.auto_join]` set: join the cluster through the existing `run_join` (new node id, rebuild from the leader through the proven join/snapshot-install path); (3) no peers, no auto_join, bucket has a manifest: `ostro_backup::restore::restore` then continue the same prefix with takeover; (4) otherwise fail loudly. **Whole-cluster loss stays the manual `ostro restore` runbook (docs/cluster-restore.md); automating it is deferred** because it must never run while any old node may be alive. **USER REVIEW (medium):** confirm deferring automatic whole-cluster restore (roadmap criterion 4 reads "bucket plus its peers": peers for cluster nodes, bucket for sole-node loss and as the DR copy). |
| D9 | Node identity after a wipe: a NEW node id (Raft forbids reusing a voter id after its log is lost). The predecessor is replaced by **advertised cluster address match**: additive `JoinRequest.replace_same_advertise` (serde default false). The seed force-removes a DEAD member with the same advertised cluster address before allocating the new id (reuses `membership::request_remove(force)` incl. quorum guard); a live twin gets 412 `member_alive`. **USER REVIEW (medium):** address as identity (right for StatefulSet DNS names, wrong for DHCP pods); alternative is an explicit `[node] name` stored in a new Member ext tag (118-143 are spare) at the cost of a meta format addition. |
| D10 | Tombstones: one `Removed` record + one id per wipe, kept forever (existing design). Documented, not compacted in this phase. A zombie old disk refuses to start (existing rule). |
| D11 | Join tokens are reusable until TTL: ephemeral deployments mint one long-TTL node token and give it to nodes via env/file reference (`token_env`/`token_file`); never printed in `--print-config` (SecretString). |
| D12 | Joiners rebuild from the leader, not the bucket (the bucket-assisted rebuild to unload the leader is an optimisation, deferred). |
| D13 | Frozen formats untouched: storage v0.1, WIT 0.1.0. Additive only: `JoinRequest` field, two config sections. RESERVATIONS section 11 rows added for the new config names. |
| D14 | Tests: embedded kill -9 reopen (tier A, subprocess child + SIGKILL), server<->embedded round trip + grow to RF=3 (tier C, real binaries), tier-C wipe test in `ostro-repl-conformance` (never changes an oracle). New CI steps are named as hunks in SUMMARYs; `.github/workflows` is edited only by the orchestrator. |

## Plan map

| Plan | Wave | Delivers |
|------|------|----------|
| 15-01 | 1 | `ostro-embedded` crate: Node/NodeBuilder/types/errors + open/deploy/run/await/signal/list tests |
| 15-03 | 1 | Seed-side `replace_same_advertise` in `/v1/cluster/join` |
| 15-02 | 2 | `[node] disk = ephemeral` + `[cluster.auto_join]` + boot rules + single-node bucket restore |
| 15-04 | 2 | Embedded crash test (kill -9, reopen, acked runs intact) |
| 15-05 | 2 | Server<->embedded data-dir round trip and grow to RF=3 |
| 15-06 | 2 | Public-API gate + example crate + CI hunks |
| 15-07 | 3 | docs/embedded.md, docs/ephemeral-disk.md |
| 15-08 | 3 | Tier-C: wipe one node's disk in a 3-node cluster |
| 15-09 | 4 | Gate: ci-local steps, CHANGELOG, requirement ticks, validation evidence |
