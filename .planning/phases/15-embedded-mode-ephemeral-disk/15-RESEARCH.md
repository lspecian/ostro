# Phase 15 Research: Embedded Mode and Ephemeral-Disk Nodes (1.1)

Scope: V2-15 (a) embedded Rust API, (b) same on-disk format / grow into a cluster; V2-14 (a)
ephemeral-disk nodes. Out of scope: Python/TS bindings, object-storage WAL, Iceberg.
Researched 2026-12-03 against main `ac4f3b51` (read-only).

## 1. How the node is assembled today

`ostro dev` and `ostro server` are the same code path with two config profiles
(`crates/ostro/src/main.rs`: `ServerConfig::dev_defaults()` line ~197, `server_defaults()` ~223,
both into `run_server` ~451, which calls
`ostro_server::server::start_with_options(cfg, ServerOptions::default().with_tls_profile(p))`
then waits for a signal and calls `handle.shutdown()`).

**The server is already a library.** `ostro_server::server::start_inner`
(`crates/ostro-server/src/server.rs` ~345-880) does everything in one async function and returns
a `ServerHandle` (~1066). Order:

1. `Telemetry::init` (only spawns a metrics-upkeep task unless an OTLP endpoint is set; it
   installs no global tracing subscriber; `init_tracing` is in the binary, not the library).
2. Validate config (`validate_time_skipping`, `validate_auth`), wrap the clock (DevClock only
   with `[dev] time_skipping`).
3. `resolve_data_dir` + `lock_data_dir` (`<data>/LOCK`, flock, `ServerError::DataDirInUse`;
   `LOCK_FILE` re-exported from `ostro_server`). The lock is released by the kernel on
   `kill -9`, so the embedded node gets the same crash behaviour as the server.
4. Bind `cfg.api.listen` (one port: HTTP + gRPC). **A TCP listener is always bound**; there is
   no "no listener" mode today.
5. `ClusterServices::start` (`crates/ostro-server/src/cluster.rs` ~440+): join marker, node id
   bind (`node.toml`), boot rule, TLS (cluster CA under `<data>/tls`), cluster listener
   (always bound, `[cluster] listen`, dev = `127.0.0.1:0`), **meta raft** (`ostro-meta`,
   single voter when `[[cluster.peers]]` is empty), `InitCluster` (`init_cluster`, ~935),
   controller.
6. Effects bridge (`BridgeServices`), engine `Runtime`, Phase 7 seam (`p7`), `Node::open`
   (`ostro_partition::Node`: P partitions, WAL + fjall state, each partition's role from meta;
   RF=1 included) with the `EngineExecutor` dispatcher, blob store + AOT cache under the data dir.
7. Phase 8/11/12/13/14 seams (`services`, `p11`, `p13`, `p14`), API router (`ostro-api`
   `ControlPlane` = `control::ServerControlPlane`), serve.

So an embedded `Node` does NOT need to re-assemble anything: it is a facade over
`Server::start` with an embedded `ServerConfig` and a `ControlPlane` handle. Everything the
brief lists (meta single voter, partitions, engine, executor, bridge, LOCK) is owned by the
`ServerHandle` and torn down by `ServerHandle::shutdown(self)` (~1254; it runs the controlled
shutdown, stops services, closes the node and the lock).

Embedded defaults (derived from `dev_defaults`, `config.rs` ~476, with these overrides):
`api.listen = 127.0.0.1:0` (ephemeral loopback, never collides), `cluster.listen = 127.0.0.1:0`,
`ui.enabled = false`, `auth.mode = none` (loopback only; `validate_auth` allows it),
`secrets.auto_sealing_key = true`, `telemetry.metrics = false`, `node.data_dir = <dir>`,
`node.partitions` default 16 (frozen once the dir exists: `bind_node_id`/partition count check),
retention = server default (168 h; a builder knob).

Public control surface already exists: `ostro_api::domain::ControlPlane`
(`crates/ostro-api/src/domain.rs` 16-100): `upload_module(UploadModule{sha256,wasm,..})`,
`activate_workflow`, `start_run(StartRunRequest{workflow,input_json,..})`, `get_run`,
`list_runs(ListRunsRequest)`, `signal_run`, `cancel_run`, `terminate_run`, `await_result
(AwaitResultRequest{run_id,wait_ms,follow_continuations})`, `ready()`.
`ServerHandle::control()` returns `&Arc<ServerControlPlane>`. These types are internal
(`ostro-api` is not a stable surface; many fields, Phase 5-14 churn), so the embedded facade
must define its own small types and convert.

Test guests: `guests/` workspace (wasm32-wasip2), built by `ostro-server/tests/common/mod.rs::
guest_wasm(name)` into `target/guests`. `examples/order-saga` is a standalone project with
its own `[workspace]` (pattern for the example crate).

## 2. Smallest stable public API (decision in 15-DECISIONS D1-D4)

New crate `crates/ostro-embedded` (lib `ostro_embedded`), async, requires a tokio runtime.

```rust
pub struct Node;                       // open handle; Clone-free, Send + Sync
impl Node {
    pub fn builder(dir: impl Into<PathBuf>) -> NodeBuilder;
    pub async fn open(dir: impl Into<PathBuf>) -> Result<Node, Error>;   // = builder(dir).open()
    pub async fn close(self) -> Result<(), Error>;                       // graceful; Drop = abort-safe, no fsync promise
    pub async fn deploy(&self, module: Module) -> Result<DeployedWorkflow, Error>;
    pub async fn start_run(&self, req: StartRun) -> Result<RunId, Error>;
    pub async fn await_result(&self, id: &RunId, timeout: Duration) -> Result<Outcome, Error>;
    pub async fn signal(&self, id: &RunId, name: &str, payload: serde_json::Value) -> Result<(), Error>;
    pub async fn cancel(&self, id: &RunId) -> Result<(), Error>;
    pub async fn get_run(&self, id: &RunId) -> Result<RunSummary, Error>;
    pub async fn list_runs(&self, filter: RunFilter) -> Result<Vec<RunSummary>, Error>;
    pub fn data_dir(&self) -> &Path;
}
pub struct NodeBuilder { partitions, retention, executor_concurrency, durability?, http_listen: Option<SocketAddr> }
pub struct Module { pub name: String, pub wasm: Vec<u8> }   // sha256 computed internally
pub struct StartRun { pub workflow: String, pub input: serde_json::Value, pub idempotency_key: Option<String>, ... }
pub enum Outcome { Completed(serde_json::Value), Failed(serde_json::Value), Cancelled, Terminated, Pending }
pub enum RunStatus { ... }  pub struct RunId(String);  #[non_exhaustive] pub enum Error { ... }
```

All structs `#[non_exhaustive]` with constructors/builders so fields can be added in 1.x;
enums `#[non_exhaustive]`. `RunId` is an opaque string newtype (Display/FromStr/Eq/Hash).
No `ostro_*` types in any signature except `serde_json::Value` (re-exported as
`ostro_embedded::json`). The optional `http_listen` lets the host expose the REST/gRPC/UI port
for debugging (default: loopback ephemeral, address available via `Node::http_addr()` so
`ostro` CLI can attach to a live embedded node: free feature of the facade design).

Mapping: `deploy` = `upload_module` then `activate_workflow` (look at
`ostro-cli` `commands/deploy` for the exact two-step and the workflow-name discovery:
`UploadModuleResult` lists workflows); `start_run` = `StartRunRequest` (`input_json` bytes);
`await_result` = `ControlPlane::await_result` (long-poll, loops until timeout);
list = `list_runs` paging collapsed with a `limit`.

## 3. Keeping the public surface checked

`cargo-public-api` needs a pinned nightly (rustdoc JSON) and a new CI tool; the repo already
carries a pinned nightly only for fuzz. Chosen, dependency-free and Linux/macOS-neutral:

1. **Curated facade**: `ostro-embedded` has no `pub use` of internal crates; everything public
   is defined in `crates/ostro-embedded/src/{lib,node,types,error}.rs`.
2. **Snapshot gate** `scripts/check-embedded-api.sh`: extracts every `pub` item line
   (`pub fn|struct|enum|trait|type|const|mod|use`, with the signature up to `{`/`;`, plus
   `#[non_exhaustive]` markers) from `crates/ostro-embedded/src`, sorted, and diffs against the
   committed `crates/ostro-embedded/PUBLIC_API.txt`. A change fails CI until the file is
   regenerated (`--update`) and reviewed, so a surface change is always a visible diff.
3. **Compile test** `crates/ostro-embedded/tests/surface.rs`: binds each method to an explicit
   fn-pointer-style type, and an `examples/embedded-hello` crate (outside the workspace, only
   `ostro-embedded` as a dependency) must compile and run, proving the surface is
   self-sufficient. Semver policy written in `docs/embedded.md`.
4. `cargo-public-api --diff` is documented as the maintainer's optional deeper check; not a
   CI dependency (USER REVIEW D4 only if the user wants it mandatory).

## 4. Data-dir compatibility with `ostro server`

The embedded node writes through `Server::start`, i.e. exactly the server's layout
(`meta/`, `wal/`, `state/`, `blobs/`, `aot/`, `node.toml`, `tls/`, `LOCK`, `sealing.key`);
frozen storage format v0.1 applies unchanged. Facts to verify in tests (15-05):

- `node.toml` pins `node_id`, `cluster_id` (`ostro_partition::bind_node_id/bind_cluster_id`);
  `ostro server` default `node.node_id = 1` matches the embedded node (always 1).
- Partition count is fixed by the existing dir; `ostro server` default is 16 and the embedded
  builder default must also be 16 (mismatch fails loudly at open today: keep that).
- `[cluster] listen` / advertise: the embedded node used `127.0.0.1:0` and issued its node cert
  under `<data>/tls` with SANs from `advertise` (empty). `ostro server` binds `0.0.0.0:7701`;
  check `ClusterCa::load_or_issue_node_cert(node_id, advertise)` reissues when SANs change
  (cluster.rs ~540). If it does not, 15-05 fixes it (small, additive) because
  `ostro cluster init` + `join` need correct SANs.
- Auth: embedded runs `auth.mode = none`; `ostro server` uses `token` and generates
  `<data>/admin.token` at first start (14-03, `bootstrap_token_file`). No data migration needed:
  tokens live in meta and are absent. A dir written by `ostro dev` already opens under
  `ostro server`, so this is the existing path; the new test pins it for embedded.
- Reverse (server -> embedded): embedded must open a server dir that already has
  `[[cluster.peers]]`/join marker as a **single-node** only; if the meta configuration has more
  than one voter or a join marker exists the embedded open must refuse with
  `Error::ClusterMember` (a multi-voter meta cannot elect alone; today it would hang waiting
  for a leader). 15-01 detects via `ostro_cluster::identity::probe_meta(<data>/meta).conf` and
  `p13::join_identity`.
- Grow: `ostro server --data-dir <dir>` then `ostro cluster init`, `ostro cluster token create
  --node`, `ostro cluster join` (docs/cluster-operations.md 1.1/1.2; tier-C flow in
  `ostro-repl-conformance/tests/process_cluster_restore.rs` 555-600: `cluster_init`, `add_node`,
  `wait_rf3`).

## 5. Ephemeral-disk nodes: what already works and what is missing

### Works today (evidence)

- **Replica rebuild from peers for an empty data dir.** `ostro cluster join` on a blank data dir
  (`p13/joiner.rs::run_join` -> marker, joined TLS, node.toml) boots as `BootMode::Joiner`
  (`joiner::boot_mode`), gets a **new node id** (`join.rs::allocate`: max id + 1), becomes a
  learner/voter, the placement controller adds it to partition replica sets (reassign / expand
  rule) and `ostro-cluster` installs a snapshot + tail from the leader (`install::` failpoints,
  fetchers in `cluster.rs`). This is exactly what the whole-cluster restore test relies on:
  `process_cluster_restore` joins two EMPTY nodes and asserts RF 3 + full ISR within 120 s
  (14-30). `reassign::rf_raised_on_join` covers it at tier B. So no new data-plane protocol is
  needed.
- **Whole-cluster restore from the bucket**: `ostro restore` (`ostro-backup`
  `cluster_restore.rs::restore_cluster` ~834 builds one seed at a consistent cut; other old
  members tombstoned `Removed`) then joins, 14-29/14-30. Single node: `restore.rs::restore`
  (~768).
- Join tokens (`njt_`) are reusable until their TTL (`join.rs::verify_token`; no use counter),
  so a restarting ephemeral node can re-use one long-TTL token.

### Missing (the Phase 15 work)

1. **Automation.** Today a wiped node needs an operator: `ostro cluster remove <id> --force`,
   wipe, `ostro cluster join` (docs/cluster-operations.md section 2, "Wiped node remedy").
   Nothing runs `run_join` from inside `ostro server` startup.
2. **A wiped node must not boot as a Fresh voter.** `boot_mode` (`joiner.rs`): blank meta + no
   partition data + no marker = `Fresh` ("configured peers alone never make a joiner"). A static
   `[[cluster.peers]]` node that lost its whole disk would bootstrap an empty meta raft state
   and could vote after amnesia. For `[node] disk = "ephemeral"` an empty data dir with
   `peers` or an identity configured must instead refuse (Fresh only for a true single node
   with no peers and no auto-join).
3. **Identity.** Raft safety forbids reusing a voter id after its log was lost, so the
   replacement gets a NEW id (existing join path). The predecessor (old id) stays a member
   forever as a dead voter and holds replica slots: the controller re-places its replicas only
   once it is `Removed` (`membership.rs::request_remove(ctx, id, force)` ~372, force only for a
   node `!live_now`). Missing: link the new incarnation to the old member.
   Decision (D6): match by **advertised cluster address** (`Member.cluster_addr`,
   `Member.addr` already stored by `join.rs::allocate`), the stable DNS name of a StatefulSet
   pod. New additive `JoinRequest.replace_same_advertise: bool` (`serde(default)`,
   `ostro-api/src/phase13.rs` ~91, `phase13_adapters.rs` mapping and the OpenAPI snapshot);
   `join.rs::handle_join` then, before `allocate`, finds a non-Removed member with equal
   `cluster_addr` and calls `membership::request_remove(ctx, old, true)` which already requires
   the old node to be dead and a surviving quorum (`voter_guards`, `check_remove`). A live
   twin is refused (`412 member_alive`), so a duplicate start cannot evict a healthy node.
4. **Tombstones.** `Removed` is kept forever (by design, "tombstones kept forever"). Each wipe
   adds one tombstone and one id: bounded by number of wipes, tiny records; documented, not
   changed. A node whose own id is Removed refuses to start (voter_check), which is correct for
   a zombie old disk coming back: it must be wiped (docs).
5. **Config + boot seam.** `[node] disk = "persistent" | "ephemeral"` (default persistent;
   `NodeSection` ~161) and `[cluster.auto_join] {seed, token | token_file | token_env,
   ca_hash, advertise_*}`; `p13::joiner::auto_join(cfg, data_dir)` invoked at the top of
   `cluster.rs` boot (before `p13::join_identity`, ~440) when the dir has no marker and no
   `node.toml`; it builds `JoinArgs` (`p13/mod.rs` 168) and calls `run_join`, retrying until
   `[cluster] join_timeout` (D-P13-9 semantic: fail loudly, exit non-zero, orchestrator
   restarts). RESERVATIONS section 11 name rows must be added for the new config names.
6. **Bucket role.** Cluster joiners rebuild from the leader (above); the bucket is the safety
   net: (a) **single node / RF=1 ephemeral** (no peers, no auto-join, `[backup] url` set and
   containing a manifest): `ostro_backup::restore::restore` into the empty data dir at boot,
   then `takeover = true` for the continued prefix (the previous incarnation is gone by
   definition; fencing protects against a surviving old one). (b) **total loss of every node**:
   the existing manual `ostro restore` cluster runbook (docs/cluster-restore.md); automating it
   is deferred (D8, USER REVIEW) because it must never run while any old node may be alive.
   Validation: `disk = "ephemeral"` with a bucket-less single node is allowed but warns "a
   disk wipe loses everything" (and `ostro server` refuses it unless `[backup] url` is set:
   D7).
7. **Acked-run safety.** Acknowledged = committed to `min_insync` replicas (RF=3 default
   min_insync 2), so one wiped node cannot lose an acked run; the tier-C test asserts it with
   the Phase 12 oracle (`final_checks`, `outcomes`).

### Test harness facts for the tier-C test

`ostro-repl-conformance/src/harness/p13.rs` `P13Harness::add_node(NodeOpts{level_max,advertise})`
creates a joiner through the real `ostro cluster join`; `cluster_init`, `wait_rf3`,
`kill9`, `restart` exist (`process.rs` ~792-860). Needed additions: `NodeOpts.ephemeral_disk`
(writes `[node] disk` + `[cluster.auto_join]` with a long-TTL node token, advertise on) and
`wipe_data_dir(i)` (kill -9, remove the data dir, restart the same config). Follow
`tests/process_cluster_restore.rs` for load (`process_p13::Load`), report and ci-local step
shape (`check_cluster_restore`, scripts/ci-local.sh ~454).

## 6. CI and docs plumbing facts

- `ci-local.sh` steps are `step "<name>" <fn>`; hunks for new steps go in SUMMARYs and the
  orchestrator applies `.github/workflows/ci.yml` (executors never edit workflows).
- `scripts/docs-check.sh` requires every ```rust/```toml block in `docs/` to carry
  `<!-- ostro:snippet path=<file> lines=a-b -->` pointing at a file CI builds/tests, so docs
  snippets are lifted from `examples/embedded-hello/src/main.rs` and from TOML fixtures that a
  config test loads (`crates/ostro-server/tests/fixtures/ephemeral-disk*.toml`).
- `cargo test --workspace` builds `--examples` of members; the standalone
  `examples/embedded-hello` needs its own `cargo build --manifest-path` step (like the
  order-saga / SDK steps).
- Lanes: at most 2 `ostro-k8s-ci` lanes at once (exec-brief). Waves below are logical; the
  orchestrator throttles.

## 7. Risks

| Risk | Mitigation |
|------|-----------|
| Embedded facade leaks internal types | own types + `PUBLIC_API.txt` gate |
| Loopback listener surprises embedders | documented, `http_addr()`, builder `http_listen` |
| Node cert SANs differ between embedded and server profile | 15-05 test; fix in `cluster.rs` if not reissued |
| `replace_same_advertise` evicting a live node | dead-only (`live_now`) + quorum guard; test with a live twin |
| Auto-join loops on wrong token | bounded by `join_timeout`, loud exit |
| Kill -9 test flakiness | reuse the 05-19 kill-campaign conventions, nonzero acked count asserted |
