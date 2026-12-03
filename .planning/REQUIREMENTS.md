# Requirements: Ostro

**Defined:** 2026-11-18
**Core Value:** Download one binary, deploy a Wasm workflow, and it runs durably. Accepted runs are never lost, survive crashes, and replay deterministically, with nothing else to install or operate.

Sources: `docs/02-prd.md` (FR/NFR IDs in brackets) amended by `.planning/research/SUMMARY.md`. **v1 = everything required for Ostro 1.0.**

## v1 Requirements

### Foundation & Toolchain

- [x] **FOUND-01**: Cargo workspace builds on pinned Rust 1.100 with crate layout per research (ostro-types, ostro-log, ostro-partition, ostro-meta, ostro-engine, ostro-bridge, ostro-proto, ostro-api, ostro-blob, ostro, ostro-cli)
- [x] **FOUND-02**: Needed Chronik code (raft driver + log store + vendored raft/raft-proto, WAL group commit/segment/index/truncate) is vendored with Apache-2.0 attribution, source commit and a `VENDORED.md` listing local modifications; no dependency on the Chronik repo
- [x] **FOUND-03**: Vendored code is modernised: no unused chronik-common/monitoring deps, `metrics` facade instead of MetricsRecorder, no tokio-uring, raft crates renamed so no `[patch]` is required
- [x] **FOUND-04**: cargo-deny bans duplicate tonic/prost/hyper/axum/opentelemetry versions and disallowed licences in CI
- [ ] **FOUND-05**: CI matrix builds and tests on linux x86_64 + aarch64 (musl via cargo-zigbuild, mimalloc) and macOS
- [x] **FOUND-06**: Spike results recorded: guest toolchain size/memory/cold-start + pre-init randomness behaviour (S2), redb durability-tier throughput (S3); decisions (resource vs u64 step handle, redb vs fjall, Wasmtime pin policy) logged in PROJECT.md

### Storage & Log

- [x] **STOR-01**: Each partition has an append-only journal on the vendored WAL with group commit; every batch carries the envelope `{epoch, codec_ver, crc32c, cmds}`
- [x] **STOR-02**: Every journal read verifies CRC; a corrupt record outside a torn tail fails the partition open instead of being skipped
- [x] **STOR-03**: On restart the log end is recovered by scanning segments; a torn tail is truncated
- [x] **STOR-04**: An Ostro-owned `ReplicatedLog` trait (append, HW, epoch cache, ISR) exists from day one; single node runs it with RF=1, ISR={self}
- [x] **STOR-05**: Partition state machine applies committed commands deterministically into redb (`Durability::None` + periodic `Immediate` checkpoint of `applied_offset`); apply never passes HW. *Superseded engine (Phase 1 S3 decision): fjall 3.1.13 with one `WriteBatch` per apply batch + `persist(SyncAll)` checkpoint every 100 ms/256 batches; recovery replays the WAL from the state's `applied_offset`. See PROJECT.md Key Decisions.*
- [x] **STOR-06**: Deleting a partition's state store and restarting rebuilds byte-identical state (rolling state hash matches)
- [x] **STOR-07**: fsync/write errors (EIO, ENOSPC) are fatal for the affected partition and are never retried or reported as success
- [x] **STOR-08**: WAL segments are deleted only below the last durable state checkpoint, and no GC/retention task runs before startup recovery has completed (readiness barrier)
- [x] **STOR-09**: Fixed partition count configured at creation (default 16 single-node, 64 cluster); run ids embed their partition so any node routes without lookup
- [x] **STOR-10**: Each new leadership term begins with a `LeaderAnnounced{epoch}` log entry; executors receive `(epoch, attempt)` fencing tokens validated at apply time
- [x] **STOR-11**: Validation of appended commands happens at apply time; `AppendAck` is sent only after apply
- [x] **STOR-12**: Cross-partition messages (child start/complete, signals to other runs, cancel cascades, cron starts) go through a per-partition outbox and shuffler with `(src_partition, seq)` deduplication
- [x] **STOR-13**: Timers are loaded lazily in a time window; `TimerFired` is idempotent
- [x] **STOR-14**: Large payloads (> 256 KiB inline limit) are stored in the blob store and referenced from the journal

### Metadata

- [x] **META-01**: Metadata state machine runs on the vendored Raft driver with Ostro's own transport; single voter on a single node
- [x] **META-02**: Metadata holds membership, partition map (leader, epoch, ISR), modules, workflows and active versions, queues, schedules, tokens, tenants, sealed secrets, grants, connections, egress policies
- [x] **META-03**: Every replicated metadata record type carries a version field so stale records never overwrite newer state

### Engine, Determinism & Sandbox

- [x] **ENG-01**: Wasmtime 50.x component host with NaN canonicalisation, deterministic relaxed SIMD, threads/GC disabled
- [x] **ENG-02**: Host provides deterministic implementations of WASI imports runtimes pull in (journaled clocks, ChaCha20 random seeded per run, empty env, stdout/stderr → log, no FS/sockets/http); deploy-time validation rejects components importing anything else
- [x] **ENG-03**: Replay compares every guest command (kind + canonical command hash) with the journal; a mismatch fails the run into the DLQ with reason `nondeterminism`, the sequence number, expected vs actual
- [x] **ENG-04**: Recorded results are returned to the guest as the exact canonical bytes that were journaled
- [x] **ENG-05**: Per-instance memory caps, fuel budgets per step/run, and epoch-based time slicing and deadlines; a breach fails only that attempt
- [x] **ENG-06**: A guest at maximum Wasm stack depth calling a host function cannot overflow the native stack or abort the node
- [x] **ENG-07**: Modules are AOT-compiled at deploy in a bounded compile pool; artefacts cached on disk keyed by sha256 + Wasmtime compatibility hash + Ostro version, HMAC-verified before load
- [x] **ENG-08**: `InstancePre` + pooling allocator instantiate warm modules within NFR targets; pool sizing is configurable and fails clearly under address-space limits
- [x] **ENG-09**: Activation model: hot-wait for short effects, otherwise evict (drop Store) and replay on re-dispatch; resident Wasm memory is bounded by a node budget with LRU eviction
- [x] **ENG-10**: The host links WIT `0.1.x` (and later `0.2.x`) side by side, selected by the component's imports

### WIT Contract (ostro:runtime@0.1.0)

- [x] **WIT-01**: Synchronous WIT world with context (info, now, random, uuid, is-replaying, patched), journal (begin-step / complete), effects (op handles + deterministic `wait`), log, and `workflows` export (describe, run)
- [x] **WIT-02**: Guest-visible cancellation: a workflow can observe a cancel request and run cleanup; hard terminate is a separate operation
- [x] **WIT-03**: First-class `continue-as-new` operation
- [x] **WIT-04**: Callback/await tokens: a workflow obtains an opaque token (embedding partition and run) that an external caller completes without knowing the run id
- [x] **WIT-05**: `set-status` publishes a JSON status readable via the API (instead of query handlers)
- [x] **WIT-06**: Non-retryable error kind and per-run timeouts are expressible in the contract
- [x] **WIT-07**: WIT 0.1 is frozen at the end of the single-node core phase; later changes are additive only

### Workflow Semantics

- [x] **WF-01**: Developer can define a workflow with stable name + version and typed JSON input/output [FR-1.1]
- [x] **WF-02**: Developer can define steps with retry policy (max attempts, initial/max interval, backoff coefficient, non-retryable kinds), timeout and fuel budget; replay returns recorded results without re-executing [FR-1.2]
- [x] **WF-03**: Developer can await effects concurrently (gather/all/join) and race them, with completion order journaled and replayed identically [FR-1.3]
- [x] **WF-04**: Developer can sleep for a duration or until a time; a sleeping run holds no memory [FR-1.4]
- [x] **WF-05**: Developer can wait for a named signal with timeout; callers can send signals via API [FR-1.5]
- [x] **WF-06**: Developer can start, await or detach child workflows in any language; cancellation propagates [FR-1.6]
- [x] **WF-07**: Native time/random APIs (`time.time()`, `Date.now()`, `Math.random()`, `HashMap`) behave deterministically under replay [FR-1.7]
- [x] **WF-08**: Developer can evolve in-flight code with `patched(id)` markers; runs stay pinned to their module sha [FR-1.8]
- [x] **WF-09**: Run timeout and schedule-to-start (max queue wait) timeout are enforced
- [x] **WF-10**: Saga/compensation helper runs registered compensations in reverse on failure [FR-1.11]

### Dispatch & Flow Control

- [x] **DISP-01**: Per-partition leader dispatcher with in-memory ready queues rebuilt from state on leadership; no polling
- [x] **DISP-02**: Ready-queue entries carry a concurrency key from day one
- [x] **DISP-03**: Operator can configure per-queue concurrency, priority and rate limits [FR-3.8]
- [x] **DISP-04**: Operator can configure keyed concurrency (e.g. per customer) with fair scheduling across keys
- [x] **DISP-05**: Throttle (queue the excess) and rate limit (reject the excess) are distinct policies
- [x] **DISP-06**: Per-tenant concurrency, fuel/s, memory and event-rate quotas with weighted fair dispatch *(evidence: 14-06 fair_tenant + tenant_quotas, 14-20 ingress quotas and cron gate, 14-32 Kafka quota pause (kafka_trigger::tenant_quota_and_suspension_pause_never_skip, fixed at the gate, fix(14-27) 9ebf060); fairness steady state measured 0.64 vs ideal 0.75 for 3:1 weights on 3 nodes (D-P14-15 approximate; user decision pending); 14-27)*
- [x] **DISP-07**: Soft leases with re-dispatch after `lease_ttl`; zombie executors are fenced by `(epoch, attempt)` and self-fence after losing their lease

### Control-Plane API

- [x] **API-01**: One client port serves HTTP/1.1, HTTP/2 and gRPC (tonic Routes into axum) with identical semantics; OpenAPI published [FR-0.3]
- [x] **API-02**: Client can upload a module by sha256 (idempotent) and activate a workflow version [FR-3.1]
- [x] **API-03**: Client can start a run with queue, delay, priority, tags, version, traceparent, tenant and idempotency key with a conflict policy (return existing run or reject) [FR-3.2]
- [x] **API-04**: Client can get run status (incl. published status), history, and list/filter runs [FR-3.3]
- [x] **API-05**: Client can signal, cancel (graceful), terminate, and retry runs [FR-3.4]
- [x] **API-06**: Client can long-poll a run result [FR-3.5]
- [x] **API-07**: Client can complete a callback/await token [WIT-04]
- [x] **API-08**: Any node forwards requests to the owning partition leader; reads observe the caller's prior writes

### Triggers

- [ ] **TRIG-01**: Operator can map `POST /hooks/{name}` to a workflow with signature verification (Stripe, GitHub, Slack, generic HMAC) and idempotency key extraction [FR-3.6]
- [ ] **TRIG-02**: Operator can create cron schedules with timezone; each `(schedule, fire_time)` starts exactly once [FR-3.7]
- [ ] **TRIG-03**: Cron schedules support overlap policy, catch-up after downtime, pause and trigger-now
- [x] **TRIG-04**: Kafka-protocol topic-consumer trigger: at-least-once consumption starts runs idempotently (keyed by topic/partition/offset or message key); consumer-group offsets are committed only after the run start is durable; pure-Rust client (no librdkafka/openssl); Chronik supported over the Kafka protocol [FR-3.10; added 2026-11-26, user decision P8-D11 changed] *(evidence: 14-31 broker_auth, 14-34 broker suite, 14-32 kafka_trigger + kafka_failover + kafka_crash (5 iterations in ci-local; 20-iteration run pending on a quiet machine); Chronik validation optional, user (release checklist item 8); 14-27)*

### Effects, Connectors & Secrets

- [x] **FX-01**: HTTP effect: request intent committed before I/O; timeouts, response size cap, redirect policy, retries per policy [FR-4.1]
- [x] **FX-02**: Every HTTP effect carries a stable idempotency key (run, op, name), overridable by the user
- [x] **FX-03**: In-flight effects are re-driven by replay with the same key; if the provider's idempotency window has elapsed, the effect fails with `effect_outcome_unknown` instead of resending
- [ ] **FX-04**: SQL connector (Postgres, MySQL) with named connections; `exactly-once` mode wraps statements in a transaction with an `ostro_effects` idempotency token [FR-4.2]
- [ ] **FX-05**: Object store connector through the shared `ostro-objstore` crate: S3-compatible backends (AWS S3, SeaweedFS, R2, Ceph; GCS via S3-interoperability HMAC keys) and the local filesystem, with get/put/delete/head/presign. Azure Blob is deferred until a native backend exists [FR-4.3]
- [x] **FX-06**: Secrets are referenced as `{{secret:name}}`, resolved only in the host bridge, zeroized after use, never journaled or logged, and never visible to guests
- [x] **FX-07**: Secret grants are bound to (module, secret, destination origins); templated requests do not auto-follow redirects; responses are scrubbed of secret values
- [x] **FX-08**: Per-module egress allow-lists; SSRF guard blocks private/link-local/metadata ranges incl. IPv4-mapped IPv6, NAT64, decimal/octal literals, cloud metadata IPv6, redirects and env proxies (resolve once, pin address, no proxy) [FR-4.4]
- [x] **FX-09**: Per-target rate limits for connectors [FR-4.5]
- [x] **FX-10**: Pluggable secret providers: built-in sealed store, env/file, HashiCorp Vault, Kubernetes Secrets

### Workers & Placement

- [x] **WORK-01**: `ostro worker --join` connects over an mTLS gRPC Execute stream with credits, heartbeats, blob fetch and per-(run, attempt) secret resolution
- [x] **WORK-02**: Journals are paged to workers (no single message exceeds gRPC limits)
- [x] **WORK-03**: Queue placement policies `embedded`, `workers`, `auto`; `auto` spills to workers on CPU/slots/memory/lag thresholds with hysteresis [FR-5.1/5.2]
- [x] **WORK-04**: Worker labels and queue selectors control placement [FR-5.3]
- [ ] **WORK-05**: Each node exposes `ostro_queue_worker_demand{queue}` and a demand endpoint usable by KEDA; workers scale to zero [FR-5.4]
- [x] **WORK-06**: Workers fetch modules by sha256 and cache AOT artefacts locally [FR-5.5]

### Backup & Bottomless

- [ ] **BACK-01**: Sealed segments (leader-only, below HW, keyed by partition/epoch/base offset), state snapshots, metadata snapshots and blobs stream to object storage [FR-6.2]
- [ ] **BACK-02**: `ostro restore --from <bucket>` rebuilds a node with RPO ≤ segment seal interval; restored state hash matches
- [ ] **BACK-03**: `ostro backup` / `ostro restore` to/from a local file [FR-2.8]
- [ ] **BACK-04**: One snapshot format serves restore and (later) follower installation; journal trim rule coordinates with snapshots
- [x] **BACK-05**: `ostro restore` rebuilds a whole multi-node cluster (metadata + all partitions) from bottomless backups to a cross-partition consistent cut, then grows back with `ostro cluster join` [added 2026-11-26, user decision D-P12-3 changed] *(evidence: 14-29 cluster_cut/meta_head, 14-30 cluster_restore + process_cluster_restore (file:// and SeaweedFS, 2 passed in ci-local); 14-27)*

### Run Operations & Retention

- [x] **OPS-01**: Operator can pause and resume a run, a workflow or a queue; runs can auto-pause when retries are exhausted
- [x] **OPS-02**: Operator can rerun a run from a chosen step (journal prefix copied into a new run)
- [x] **OPS-03**: Operator can bulk cancel/retry/rerun runs matching a filter, rate-spread
- [x] **OPS-04**: Failed runs land in a DLQ with reason; an optional `on_failure` workflow hook runs; DLQ entries can be requeued
- [x] **OPS-05**: Runs carry tags with bounded indexed search
- [x] **OPS-06**: Terminal runs and journals are deleted after a per-workflow/queue TTL; dedupe entries have retention [FR-6.3]
- [x] **OPS-07**: Published limits (payload sizes, history length, children per run) are documented and enforced with clear errors

### SDKs & Conformance

- [x] **SDK-01**: Rust SDK: `#[workflow]`, `#[step]`, ctx, effects, `join!`/`select!`, built with `cargo build --target wasm32-wasip2` + wit-bindgen
- [x] **SDK-02**: Python SDK: `@workflow`, `@step`, ctx, effects, SDK-owned asyncio loop with gather/race; built with pinned componentize-py (`--stub-wasi`)
- [x] **SDK-03**: TypeScript SDK: `workflow()`, `step()`, ctx, effects, SDK-owned job loop with Promise.all/race; built with pinned jco (no WASI imports)
- [ ] **SDK-04**: SDKs reseed randomness after pre-init: two runs get different `ctx.random`, a replay reproduces the same values; builds are reproducible (same source → same sha)
- [x] **SDK-05**: Language-neutral conformance suite (steps, retries, timers, signals, concurrency/race, cancellation, children, continue-as-new, await tokens, patching, non-determinism detection) passes for Rust, Python and TS
- [x] **SDK-06**: Per-language test harness with time-skipping against `ostro dev --ephemeral` [FR-1.10]
- [x] **SDK-07**: Thin client libraries (TS, Python, Go, Rust) for the control-plane API

### CLI

- [x] **CLI-01**: `ostro dev` starts server + executor + UI with zero config in < 1 s; `--ephemeral` keeps state in memory [FR-0]
- [x] **CLI-02**: `ostro server` runs a single node with zero-config defaults; TOML + env overrides [FR-0.2]
- [x] **CLI-03**: `ostro init --lang {rust,python,ts}` scaffolds a project with pinned toolchains [FR-2.1]
- [x] **CLI-04**: `ostro build` produces a validated component + manifest for Rust, Python and TS with hermetic toolchains (cached downloads or `--docker`) [FR-2.2/2.3]
- [x] **CLI-05**: `ostro deploy [--activate]` builds if needed and uploads idempotently [FR-2.4]
- [x] **CLI-06**: `ostro run/ls/inspect/history/signal/cancel/retry` with `--json` and `--dry-run` where applicable [FR-2.5]
- [x] **CLI-07**: `ostro replay <run|--sample N> --module new.wasm` detects non-determinism before deploy (CI gate) [FR-2.6]
- [x] **CLI-08**: `ostro dev --watch` rebuilds and redeploys on save [FR-2.7]

### UI

- [x] **UI-01**: Embedded web UI served from the binary: run list/filter/tags, history timeline with replay markers, published status [FR-0.5]
- [x] **UI-02**: UI actions: cancel, terminate, retry, rerun-from-step, pause/resume, DLQ requeue, bulk operations
- [x] **UI-03**: UI views for modules, workflows/versions, queues, schedules, workers and cluster/partition health

### Observability

- [ ] **OBS-01**: OpenTelemetry traces: run → activation → step/effect spans, `traceparent` accepted at start and propagated on outbound HTTP; replayed spans not re-emitted [NFR-4]
- [ ] **OBS-02**: Prometheus `/metrics` on every node via the `metrics` facade (queues, lag, steps, replay, fuel, memory, DLQ, HW lag, ISR size, Raft)
- [ ] **OBS-03**: Guest logs are structured, rate-limited, bounded per run and forwarded to node logs/OTLP

### Security & Multi-tenancy

- [ ] **SEC-01**: TLS on the client listener (self-signed in dev, provided certs or ACME in production); mTLS on cluster and worker connections with a cluster CA
- [x] **SEC-02**: Scoped API tokens (`admin`, `deploy`, `operate`, `trigger`, `read`) and per-tenant tokens; tenants see only their own resources [FR-3.9] *(evidence: 14-02/14-03/14-15/14-16/14-17: p14_authn, p14_guard, auth_scopes, tenant scoping and tenants/tokens admin tests; 14-26 cross-feature scenarios; 14-21 UI auth; gate 14-27; 14-27)*
- [x] **SEC-03**: Optional enforcement of signed modules (minisign/cosign) *(evidence: 14-05 p14_signing (minisign + cosign vectors), 14-19 signed-module policy and upload gate, 14-26; 14-27)*
- [x] **SEC-04**: Audit log of deploy, activate, secret access, cancel/terminate, token changes *(evidence: 14-04 audit_journal/audit_crash (chain, tamper, fail closed), 14-18 capture, 14-26; gate 14-27; 14-27)*
- [ ] **SEC-05**: Fuzzing (wasm-smith components, malformed WIT values) runs continuously; external security review has no open critical/high findings before 1.0

### Cluster

- [x] **CLUS-01**: Replication conformance suite (placement, ISR honesty from measured LEOs, divergence/truncation, failover, min-insync) exists and fails on a deliberately broken build before replication is integrated
- [x] **CLUS-02**: Partition logs replicate by follower-pull Fetch over the cluster listener; HW = min(LEO over ISR); leader epochs validated on every fetch; divergent tails truncated (incl. in object storage)
- [x] **CLUS-03**: Partition leaders are elected only from the published ISR; writes stop when ISR < `min_insync_replicas`
- [x] **CLUS-04**: Followers apply committed entries (hot standby) and can bootstrap from a snapshot; leader failover p99 < 10 s
- [x] **CLUS-05**: Multi-voter metadata Raft (3/5 nodes) with membership changes; `ostro cluster init/join/remove`; a single node is promoted to a cluster without export [FR-0.4]
- [x] **CLUS-06**: Rolling upgrade across one minor version without draining runs; workers advertise WIT/engine versions and receive compatible activations only [FR-6.5]
- [x] **CLUS-07**: Module GC is reference-counted against non-terminal runs; `ostro migrate-runs` re-pins runs only after a passing dry-run replay

### Distribution

- [ ] **DIST-01**: Release artefacts: static linux x86_64/aarch64 binaries, signed and notarized macOS binaries, `FROM scratch` container image, install script [FR-0.1]
- [x] **DIST-02**: Helm chart (StatefulSet servers, Deployment workers), KEDA ScaledObject examples, NetworkPolicies *(evidence: 14-13 helm-check (lint + kubeconform, 0 invalid) in ci-local and ci.yml; live install is human_needed (never installed on a cluster); 14-27)*
- [x] **DIST-03**: Docs: getting started per language, determinism guide, connectors, operations/sizing, migrations from cron/queue tables, Temporal and Restate *(evidence: 14-14 migration guides, 14-25 docs set + docs-check (full tree PASS at the gate, in ci-local and ci.yml); 14-27)*

### Quality & Verification

- [x] **QA-01**: Crash-injection harness (failpoints + `kill -9` + EIO/ENOSPC) proves 0 lost accepted runs and 0 duplicate journal entries over ≥ 10,000 injected faults per phase gate
- [ ] **QA-02**: Replay corpus replayed in CI across Ostro versions and across x86_64/aarch64
- [x] **QA-03**: Fencing chaos test: external mock observes exactly one call per idempotency key despite zombie executors and failovers
- [ ] **QA-04**: Benchmarks verify acknowledged work and bytes on disk (not just rates); single node ≥ 10,000 steps/s, 3-node RF=3 ≥ 5,000 steps/s with p99 commit < 20 ms on LAN [NFR-2]
- [ ] **QA-05**: Jepsen-style test (partitions, clock skew, kill -9, disk stalls) on 3 nodes: 0 lost acknowledged runs; 7-day soak at 70% rated load is stable

## v2 Requirements

Deferred to 1.x / later. Tracked, not in the current roadmap.

- **V2-01**: Debounce and singleton runs
- **V2-02**: Streaming progress output from runs
- **V2-03**: Temporal-style updates and signal-with-start
- **V2-04**: Query handlers (re-activating replay)
- **V2-05**: Event bus / produce connector [FR-4.6] (the Kafka/Chronik topic-consumer trigger moved to v1 as TRIG-04 on 2026-11-26)
- **V2-06**: Polyglot connector components composed at build time [FR-4.7]
- **V2-07**: Step-level placement hints [FR-5.6]
- **V2-08**: WIT 0.2 on WASI 0.3 native async
- **V2-09**: MCP server, SSO
- **V2-10**: gRPC connector
- **V2-11**: Kubernetes operator
- **V2-12**: Native worker protocol (non-Wasm SDKs) for native dependencies
- **V2-13**: Partition splitting / re-sharding
- **V2-14**: Ephemeral-disk nodes. (a) [x] a node's local disk is only a cache: empty data dir restores from the bucket + peers and rejoins without operator steps, acked runs never lost (15-02/15-03/15-08; evidence: `process_ephemeral_disk` 3 passed in the 15-09 full gate at 9e7ec240 + `p15_replace_join`/`p15_ephemeral_disk`, see `.planning/phases/15-embedded-mode-ephemeral-disk/15-VALIDATION.md`). (b), (c) open.
- **V2-15**: Embedded mode. (a) [x] Ostro as a Rust library (`ostro-embedded`) with no external database, durable across `kill -9` + reopen (15-01/15-04; `crash_kill9`, public surface gate, example crate, docs). (b) [x] the same data dir is served by `ostro server` and grown to RF 3 with no migration (15-05; `embedded_roundtrip`, `process_embedded_grow`). (c) open.

## Out of Scope

| Feature | Reason |
|---------|--------|
| Running inside Postgres / Postgres as required store | Superseded pgflow design: managed PG can't load it; crash blast radius |
| Option A: reusing Chronik's Kafka-Fetch fetcher | Drags in ~10k lines of Kafka handlers and can't be the RF=1 path (research) |
| Raw `wasi:http` / `wasi:sockets` for guests | Breaks determinism, egress control and idempotency |
| Linear-memory snapshots for durability | Huge for CPython, not portable across module versions |
| Visual workflow designer | Code-first product |
| General-purpose FaaS / HTTP serving | Not durable execution |
| Activity heartbeats, event batching, DSL/CEL trigger language | Anti-features per research |
| Restate-style virtual objects (per-key state) | Different product; 2.0+ at the earliest |
| Multi-region active-active | Far beyond 1.0 needs |
| Modifying the Chronik Stream repo | User decision: vendor instead |

## Traceability

| Requirement | Phase | Status |
|-------------|-------|--------|
| FOUND-01 | Phase 1 | Complete |
| FOUND-02 | Phase 1 | Complete |
| FOUND-03 | Phase 1 | Complete |
| FOUND-04 | Phase 1 | Complete |
| FOUND-05 | Phase 1 | Partial (local x86_64 musl green; remote aarch64/macOS legs human_needed) |
| FOUND-06 | Phase 1 | Complete |
| STOR-01 | Phase 2 | Complete |
| STOR-02 | Phase 2 | Complete |
| STOR-03 | Phase 2 | Complete |
| STOR-04 | Phase 2 | Complete |
| STOR-05 | Phase 2 | Complete |
| STOR-06 | Phase 2 | Complete |
| STOR-07 | Phase 2 | Complete |
| STOR-08 | Phase 2 | Complete |
| STOR-09 | Phase 2 | Complete |
| STOR-10 | Phase 2 | Complete |
| STOR-11 | Phase 2 | Complete |
| STOR-12 | Phase 2 | Complete |
| STOR-13 | Phase 2 | Complete |
| STOR-14 | Phase 2 | Complete |
| META-01 | Phase 4 | Complete |
| META-02 | Phase 4 | Complete |
| META-03 | Phase 4 | Complete |
| ENG-01 | Phase 3 | Complete |
| ENG-02 | Phase 3 | Complete |
| ENG-03 | Phase 3 | Complete |
| ENG-04 | Phase 3 | Complete |
| ENG-05 | Phase 3 | Complete |
| ENG-06 | Phase 3 | Complete |
| ENG-07 | Phase 3 | Complete |
| ENG-08 | Phase 3 | Complete |
| ENG-09 | Phase 3 | Complete |
| ENG-10 | Phase 13 | Complete (13-07 d665ecd/41557c7: LinkerSet by WIT major line, WIT_0_1_LATEST, tests/linker_set incl. the test-only 0.2 line and a 0.1.0 guest on a 0.1.N host; 13-14: upload gate 409 feature_not_enabled + ext 101 (p13_upload_gate, version_gate gated_upload_refused_before_finalize); 13-20 9055589: `cargo test -p ostro-engine --features wit-next-fixture` + clippy and the journal@0.1.0 grep gate required in ci-local + ci.yml; plan check step 'engine wit-next-fixture suite' PASS (target/k8s-ci-logs/20261126-065142-par-9055589a-lint.log)) |
| WIT-01 | Phase 3 | Complete |
| WIT-02 | Phase 3 | Complete |
| WIT-03 | Phase 3 | Complete |
| WIT-04 | Phase 3 | Complete |
| WIT-05 | Phase 3 | Complete |
| WIT-06 | Phase 3 | Complete |
| WIT-07 | Phase 5 | Complete (frozen at fc47569, tag wit/ostro-runtime-v0.1.0) |
| WF-01 | Phase 4 | Complete |
| WF-02 | Phase 4 | Complete |
| WF-03 | Phase 5 | Complete (server e2e: race-fuzz x 5 seeds, concurrent signals + restart, fresh-Runtime replay identical: 05-15 semantics_e2e gather_race) |
| WF-04 | Phase 5 | Complete (1,000 sleepers hold no activation/parked/budget/lease, 11.4 KiB RSS each: 05-15 semantics_sleepers, serial CI step) |
| WF-05 | Phase 5 | Complete (server proven over REST + gRPC: 05-13 lifecycle_api; approval signal via `ostro signal` incl. across kill -9: 05-17 order_saga; semantics documented in docs/workflow-semantics.md) |
| WF-06 | Phase 9 | Complete (09-20 gate: C-CHILD-01..11 + C-CRASH-01/02 in Rust/Python/TS) |
| WF-07 | Phase 4 (Rust) / Phase 9 (Py, TS) | Complete (Rust Phase 4; Python 09-14 + TS 09-15: C-NATIVE-01 + C-RAND-02, re-run green at the 09-20 gate) |
| WF-08 | Phase 5 | Complete (in-flight v1 run re-pinned to v2 keeps the old path, fresh v2 run one PatchMarker, v3 control diverges: 05-15 patched_in_flight) |
| WF-09 | Phase 5 | Complete (run timeout sleeping + running, schedule-to-start via the API with no capacity, never with capacity/delayed start: 05-15 semantics_e2e) |
| WF-10 | Phase 9 | Complete (C-SAGA-01..03 in Rust/Python/TS) |
| DISP-01 | Phase 4 | Complete |
| DISP-02 | Phase 4 | Complete |
| DISP-03 | Phase 7 | Complete |
| DISP-04 | Phase 7 | Complete |
| DISP-05 | Phase 7 | Complete |
| DISP-06 | Phase 14 | Complete (14-27: 14-06 fair_tenant + tenant_quotas, 14-20 ingress quotas and cron gate, 14-32 Kafka quota pause (kafka_trigger::tenant_quota_and_suspension_pause_never_skip, fixed at the gate, fix(14-27) 9ebf060)) |
| DISP-07 | Phase 4 | Complete |
| API-01 | Phase 4 | Complete |
| API-02 | Phase 4 | Complete |
| API-03 | Phase 4 | Complete |
| API-04 | Phase 4 | Complete |
| API-05 | Phase 5 | Complete (server proven over REST + gRPC: 05-13 lifecycle_api) |
| API-06 | Phase 5 | Complete (server proven over REST + gRPC: 05-13 lifecycle_api) |
| API-07 | Phase 5 | Complete (server proven over REST + gRPC: 05-13 lifecycle_api) |
| API-08 | Phase 13 | Complete (13-12 0522ca1/883b132: routing parity through every node, hop limit, 503 Retry-After (routing scenarios); 13-13: lease reads, ReadIndex meta barrier, tokens, strict_reads, 0 stale reads over ~8,800 tier-B ops; p13-follow 5a0c246 keyed restarts on the target leader; p13-bugs2 767d3ee cross-node child delivery; tier C process_ryw 9000 ops, 0 RYW violations through a SIGTERM move, kill -9 failover and a proxy zombie at 478e54d, 9055589 and 7942813 (target/k8s-ci-logs/20261126-065142-par-9055589a-lint.log); route::mutant::serve_without_lease bites in the required P13 matrix (8/8, 13-20)) |
| TRIG-01 | Phase 8 | Complete |
| TRIG-02 | Phase 8 | Complete |
| TRIG-03 | Phase 8 | Complete |
| TRIG-04 | Phase 14 | Complete (14-27: 14-31 broker_auth, 14-34 broker suite, 14-32 kafka_trigger + kafka_failover + kafka_crash (5 iterations in ci-local) |
| FX-01 | Phase 6 | Complete |
| FX-02 | Phase 6 | Complete |
| FX-03 | Phase 6 | Complete |
| FX-04 | Phase 6 | Partial (PG legs verified locally; MySQL 8.4 legs human_needed until first CI push) |
| FX-05 | Phase 6 | Partial (LocalFs + in-process S3 verified; SeaweedFS legs human_needed until first CI push) |
| FX-06 | Phase 6 | Complete |
| FX-07 | Phase 6 | Complete |
| FX-08 | Phase 6 | Complete |
| FX-09 | Phase 6 | Complete |
| FX-10 | Phase 6 | Complete |
| WORK-01 | Phase 7 | Complete |
| WORK-02 | Phase 7 | Complete |
| WORK-03 | Phase 7 | Complete |
| WORK-04 | Phase 7 | Complete |
| WORK-05 | Phase 7 | Partial (KEDA simulator 0→N→0 verified locally; real KEDA human_needed) |
| WORK-06 | Phase 7 | Complete |
| BACK-01 | Phase 8 | Complete |
| BACK-02 | Phase 8 | Complete |
| BACK-03 | Phase 8 | Complete |
| BACK-04 | Phase 8 | Complete |
| BACK-05 | Phase 14 | Complete (14-27: 14-29 cluster_cut/meta_head, 14-30 cluster_restore + process_cluster_restore (file:// and SeaweedFS, 2 passed in ci-local)) |
| OPS-01 | Phase 7 | Complete |
| OPS-02 | Phase 11 | Complete (11-18 ops_e2e SC1: fix-and-rerun from s3 through the spawned binary, one completion per step, prefix identical; UI rerun preview + submit in ui_e2e; kill test rerun::before_rearm; rerun_api / rerun_rearm / apply_rerun; corpus rerun-fixed-from-step + rerun-rearmed-timer) |
| OPS-03 | Phase 11 | Complete (11-18 ops_e2e SC2: ostro bulk retry + bulk rerun over a tag at rate 20, snapshot bound = exactly one op per matched run, ops spread after the burst; kill test bulk::after_op resumes without duplicate cancels; bulk_ops 13; UI bulk create/cancel in ui_e2e) |
| OPS-04 | Phase 11 | Complete (11-18 ops_e2e SC1: DLQ entry with reason, on_failure hook exactly once, requeue restart; SC3 requeue resume; kill test dlq::hook_after_start; dlq_api 11; UI DLQ requeue in ui_e2e) |
| OPS-05 | Phase 11 | Complete (11-18 ops_e2e SC2: tags=batch&order=newest&limit=25 pages bounded, newest first, complete; ostro ls --tag --newest; search_api, run_index proptest) |
| OPS-06 | Phase 5 | Complete (1 s policy retention: GET/history/list gone, idempotency key reused, resumed run survives the old timer, expiry after restart: 05-15 retention; 50,000-event expiry blocks apply 34-45 ms in release: 05-16 perf expiry) |
| OPS-07 | Phase 11 | Complete (11-18 ops_e2e SC3: lowered [limits] on ostro server: resumable limit_exceeded history/children failures, 413 payload_bytes and rerun_prefix_too_large details, retry/requeue resume after raising; GET /v1/limits == docs/limits.md; run_limits, limits_run, limits_api, limits_doc) |
| SDK-01 | Phase 4 | Complete |
| SDK-02 | Phase 9 | Complete (PyPI publishing human_needed, D-P9-19) |
| SDK-03 | Phase 9 | Complete (npm publishing human_needed, D-P9-19) |
| SDK-04 | Phase 9 | Partial (reseeding verified: C-RAND-01/02, C-VAL-01; Rust builds bit-reproducible; Python/TS build residual accepted per D-P9-3, human_needed until upstream fixes) |
| SDK-05 | Phase 9 | Complete (09-20 gate: 135/135 scenario x language cells) |
| SDK-06 | Phase 10 | Complete (10-10 time_skipping, 10-13 time_skipping_auto + race_gate_1000 (1000 iterations x2, zero leases after every skip), 10-17 kits: Rust kit 3-day sleep_for in 59 ms, pytest/node/go kits, template_tests rust/python/ts; strict CLOCK_GATE 0 hits at 10-20) |
| SDK-07 | Phase 10 | Complete (10-09 ostro-client + contract/typed, 10-14 Python/TS/Go clients + e2e; 10-20: OSTRO_REQUIRE_ALL_CLIENTS=1 contract green, 4 clients, 0 missing routes, publishing human_needed) |
| CLI-01 | Phase 4 | Complete |
| CLI-02 | Phase 4 | Complete |
| CLI-03 | Phase 10 | Complete (10-08 init snapshots (cargo test -p ostro-cli --test init) + 10-15 templates_build + 10-17 template_tests; local no-toolchain run passed (10-19 clean_machine local_all, re-run at 10-20); container + macOS runs human_needed) |
| CLI-04 | Phase 10 | Complete (10-07 toolchain_cache, 10-12 build_rust + build_rust_hermetic (--no-cc, zig), 10-15 build_polyglot + parity + OSTRO_POLYGLOT_BUILDER=ostro conformance; local no-toolchain run passed (10-19 clean_machine local_all, re-run at 10-20); container + macOS runs human_needed) |
| CLI-05 | Phase 10 | Complete (10-16 deploy_build: build if stale, idempotent upload/activation, .wasm form unchanged; local no-toolchain run passed (10-19 clean_machine local_all, re-run at 10-20); container + macOS runs human_needed) |
| CLI-06 | Phase 5 | Complete (spawned-binary cli_verbs suite + --json snapshots: 05-14; order-saga happy/compensated/cancelled/kill -9 driven only by the CLI: 05-17 order_saga) |
| CLI-07 | Phase 10 | Complete (10-11 replay_cli: rust/python/ts replay gates exit 4 on v2 and 0 on v3, corpus_offline; replay_corpus + replay_check) |
| CLI-08 | Phase 10 | Complete (10-16 dev_watch: edit -> new version, broken edit keeps the old one, ignore list; 10-13 watch + time skipping) |
| UI-01 | Phase 11 | Complete (11-18 ui_e2e: run list/filter, run detail, timeline/logs/status fragments, DLQ, published-status pages over HTTP on real runs with the D-P11-15 headers; ostro-ui pages/hardening/security; real-browser checks human_needed, 11-VALIDATION Manual-Only) |
| UI-02 | Phase 11 | Complete (11-18 ui_e2e: terminate, cancel, retry, pause/resume run + queue, rerun preview + submit, DLQ requeue, bulk create + cancel change real state via same-origin CSRF requests; cross-site / foreign Host 403; ostro-ui actions; browser checks human_needed) |
| UI-03 | Phase 11 | Complete (11-18 ui_e2e: modules, workflows, queues, schedules, workers and partition health with live data on a TLS ostro server with a real worker and a schedule; ostro-ui inventory; browser checks human_needed) |
| OBS-01 | Phase 8 | Complete |
| OBS-02 | Phase 8 | Complete |
| OBS-03 | Phase 8 | Complete |
| SEC-01 | Phase 7 | Partial (self-signed/files/ACME-Pebble verified locally; Let's Encrypt staging human_needed) |
| SEC-02 | Phase 14 | Complete (14-27: 14-02/14-03/14-15/14-16/14-17: p14_authn, p14_guard, auth_scopes, tenant scoping and tenants/tokens admin tests) |
| SEC-03 | Phase 14 | Complete (14-27: 14-05 p14_signing (minisign + cosign vectors), 14-19 signed-module policy and upload gate, 14-26) |
| SEC-04 | Phase 14 | Complete (14-27: 14-04 audit_journal/audit_crash (chain, tamper, fail closed), 14-18 capture, 14-26) |
| SEC-05 | Phase 14 | Pending: external review deferred to 1.x (user decision 2026-12-03); fuzzing + threat model + packet done (15 fuzz targets, corpus replay + 30 s smoke in CI, scheduled fuzz run on remote CI pending: docs/release-checklist.md item 1; 60 s x 15 run pending: item 3) |
| CLUS-01 | Phase 12 | Complete (12-06 6b69f20/cf9e801 + 12-07 4ef0c25/32b3d72: red-run tables before integration, RF>1 red / RF=1 green; 12-16 3519eb6/543a8ed: 11/11 tier-B mutant pairs bite on their target oracle; 12-17 f5c281b: tier-C count_nondurable_leo bites 5/5; 12-18 5782db7/141954f: mutant matrix mandatory in ci-local (OSTRO_REPL_REQUIRE_ALL=1 in the failpoint suites + "replication mutant matrix" step), gate run 11 bites / 0 pending (target/p12-gate/mutant-matrix.log); ci.yml half handed to the coordinator in 12-18-SUMMARY) |
| CLUS-02 | Phase 12 | Complete (12-16 red run 29/29 green, 0 pending: hw_is_min_over_isr, isr_slow_follower_shrinks, fetch_with_stale_epoch_fenced (12-18 aaa5eab harness fix), leader_dies_with_unreplicated_writes, isolated_leader_rejoin_truncates, two_quick_leader_changes_truncate, remote_chain_equals_committed_prefix, remote_chain_never_above_hw; 12-15 fdb8bb8 cluster_repair; 12-17 f5c281b process_leader_dies_with_unreplicated_writes, 12-18 gate 10/10 (target/p12-gate/12-18-process_divergence.log); 12-18 campaign: see 12-18-SUMMARY) |
| CLUS-03 | Phase 12 | Complete (12-05 46928ae elect_leader apply tables; 12-10 65db628 controller tests; 12-16 failover_elects_isr_member, whole_isr_dead_goes_offline, writes_stop_below_min_insync green with the election::isr_only audit of every proposed ElectLeader; unclean_election and ignore_min_insync mutants bite (12-18 gate log)) |
| CLUS-04 | Phase 12 | Complete (12-16 followers_are_hot_standbys, empty_node_bootstraps_from_snapshot, node_behind_log_start_reinstalls, install_stream_cut_resumes; 12-12 e95c298 install_crash 3 x 20 iterations; 12-18 failover_p99 200 iterations incl. 67 controller faults: p99 5.44 s < 10 s, every run resumed (target/failover-p99/report.txt); RF=1 one path: one_path_rf1_hw_through_tracker + rf1_bypass mutant + grep gates; native-Linux p99/benchmark human_needed (12-VALIDATION)) |
| CLUS-05 | Phase 13 | Complete (13-05 driver membership tests (TransferLeader, ReadIndex, FatalApply); 13-06 reconcile_model; 13-09 membership scenarios + p13_boot_modes crash tests (a required failpoint suite since 13-20); 13-10 reassign scenarios; 13-16 promotion + p13_promote; tier C process_promotion PASS at 478e54d, 9055589 and 7942813 (init, 2 joins, RF 3 in 2.9 s, kill -9 node 1, 361 runs, 0 lost; target/k8s-ci-logs/20261126-065142-par-9055589a-lint.log); campaign membership oracles pass (13-19 500 faults, 13-20 gate run in 13-20-SUMMARY); skip_quorum_check, no_leave_joint, raise_min_insync_early bite (8/8 matrix)) |
| CLUS-06 | Phase 13 | Complete (13-04 gate/finalizer/fences + fail-stop (db09626); 13-14 worker compat (worker_compat 6/6, version_policy, GoAway) + version_gate scenarios; 13-11 controlled shutdown; tier C at 7942813 (after the p13-children fix d33fce7, child runs ON): process_rolling_upgrade OSTRO_UPGRADE_ITERS=3 PASS, 7907 acknowledged runs, 0 lost, 0 duplicate journal entries, upgrade oracles pass with 84-105 uncompacted meta entries; process_downgrade fences PASS; first activation after restart p50 464 ms vs baseline 455 ms (target/k8s-ci-logs/20261126-091656-par-7942813b-lint.log); emit_ungated / reject_and_continue bite (8/8 matrix). Real N-1 run (OSTRO_PREV_BIN) human_needed until the first release tag) |
| CLUS-07 | Phase 13 | Complete (13-15 module retire + two-scan GC (p13_module_gc incl. the single_scan mutant, a required failpoint suite since 13-20) + module_gc scenarios; 13-17 RepinRun apply + migrate_runs + migrate scenarios (diverging_runs_never_repinned, concurrent_growth_seq_mismatch) + module_gone; p13-follow 86b4a6d already_on_target; tier C migrate v1 -> v3 after finalization in each rolling-upgrade iteration (target/k8s-ci-logs/20261126-065142-par-9055589a-lint.log); gc::mutant::single_scan and migrate::mutant::skip_seq_check bite (8/8 matrix)) |
| DIST-01 | Phase 14 | Pending (docs/release-checklist.md items 2 and 6, before 1.0.0 final: image and chart push, publishing; macOS binaries dropped from 1.0, user decision 2026-12-03); local: release dry run + install tests, image build + verify, musl size limit at the gate |
| DIST-02 | Phase 14 | Complete (14-27: 14-13 helm-check (lint + kubeconform, 0 invalid) in ci-local and ci.yml) |
| DIST-03 | Phase 14 | Complete (14-27: 14-14 migration guides, 14-25 docs set + docs-check (full tree PASS at the gate, in ci-local and ci.yml)) |
| QA-01 | Phase 5 | Complete (05-20 gate: 10,000 kills, 0 violations; optional real-ENOSPC tmpfs leg human_needed) |
| QA-02 | Phase 5 | Partial (30-entry corpus green on x86_64 gnu + musl locally; aarch64/macOS CI legs human_needed until first push) |
| QA-03 | Phase 7 | Complete |
| QA-04 | Phase 14 | Pending (docs/release-checklist.md item 5, before 1.0.0 final; LAN run on the user's three machines); local: bytes-on-disk verification in bench_single/bench_rf3 (14-23) |
| QA-05 | Phase 14 | Pending (docs/release-checklist.md items 3 and 4, before 1.0.0 final: Jepsen gate 2 x 30 min, 7-day soak); local: Jepsen smoke (180 s, PASS at the gate) |

**Coverage:**
- v1 requirements: 138 total
- Mapped to phases: 138
- Unmapped: 0 ✓

---
*Requirements defined: 2026-11-18*
*Last updated: 2026-12-03: Phase 14 gate (14-27) ticks per D-P14-35; SEC-05, QA-04, QA-05, DIST-01 pending human acceptance*
