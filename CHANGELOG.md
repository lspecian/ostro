# Changelog

## 1.0.1

A security and snapshot-cost release. A single node still does not sustain 70 % of its 60 s
burst rate once its state grows past a few GB (the 2026-12-19 soak in `docs/soak.md`); that
is being investigated for 1.0.2.

### Security
- wasmtime 50.0.4 -> 50.0.5 (cranelift 0.137.5) for RUSTSEC-2026-0691 (a nested Wasm entry
  on an async fiber got a fresh stack limit, so a guest could abort the host),
  RUSTSEC-2026-0692 (Winch only; Ostro builds Cranelift, not Winch) and RUSTSEC-2026-0693
  (Wasm GC only; Ostro does not enable GC).

### Fixes
- Snapshot cost no longer grows with the state size. Each local snapshot is a full export of
  the partition's state, and 1.0.0 made one due every `[snapshots] bytes` (64 MiB) of WAL. A
  partition whose state is many times that re-exported all of it about once per
  `min_interval`, so snapshot I/O per appended byte grew with the state (quadratic in total):
  in the 2026-12-16 soak at about 9,900 runs/s the snapshot directory reached 12 GB by
  minute 15 and start-ack p99 rose to 4 to 10 s while the node shed load. The early trigger
  is now `max(bytes, bytes_ratio × size of the newest snapshot)`; with the default
  `bytes_ratio = 1.0` snapshot writes stay at most the WAL bytes written and the WAL kept
  beyond a snapshot stays at about one snapshot's size. `interval` (1 h) and `min_interval`
  are unchanged; small partitions still snapshot every 64 MiB.
- A snapshot export `fdatasync`s its file every 16 MiB instead of leaving the whole file
  dirty for one final `sync_all`, so a multi-GB snapshot no longer causes a writeback burst
  that stalls the WAL's fsyncs on the same disk.

### Configuration
- New key `[snapshots] bytes_ratio` (default `1.0`, `OSTRO_SNAPSHOTS__BYTES_RATIO`; a
  finite number ≥ 0, `0` restores the 1.0.0 fixed trigger). Existing configs keep working.
- `operations-sizing.md` names the TOML key `[snapshots] bytes` (it said `bytes_threshold`,
  which the config loader rejects).

### Packaging
- SDKs: publish `ostro` and `ostro-client` to PyPI and npm at 1.0.0 through the manual
  `publish-sdks.yml` workflow (PyPI and npm trusted publishing, npm provenance); packages gain
  license, repository and homepage metadata. Setup is in `docs/publishing-sdks.md`.

## 1.0.0

First stable release. Same code as 1.0.0-rc.5, plus test and documentation changes:

- The SDK end-to-end retry test (`retry_exhaust`) allows the up to 25 ms by which the wall
  clock of an append trails the run's logical time (a 1 ms flake on aarch64).
- `install.md` carries the real minisign public key of the release signatures.
- The release checklist records the 1.0.0 scope decisions and the dell-4 quiet-run evidence;
  the 2 h and seven-day soaks, the LAN benchmark and the SDK packages follow in 1.0.x.

## 1.0.0-rc.5 (release candidate, pre-release)

### Fixes
- A cluster member whose metadata log stopped short of a join no longer freezes when the
  joiner becomes metadata leader (a voter swap plus a leadership transfer, e.g. a rolling
  restart right after a join). It refused the new leader's raft stream (not in its view of the
  configuration) and had no address for it, so it never caught up; liveness then kept
  shrinking it out of every ISR while the partition leaders re-added it (P13 gate, seed 1920).
  `MetaPeer.Raft` now accepts a stream from any authenticated node of the cluster and, from a
  node outside the local configuration, steps only leader-to-follower messages (append,
  heartbeat, snapshot); `Propose` stays restricted to members. Each stream carries the
  sender's cluster address (`x-ostro-cluster-addr`), recorded when the receiver has none.
- Leader handoff (balancer, controlled shutdown) decides its `ElectLeader` after a metadata
  read barrier, from the ISR the metadata group published at that point. It used the local
  view of the catch-up, which can miss an `AlterIsr` already ordered before it (the failover
  controller removing a node its liveness just confirmed dead, often right after a metadata
  leader change, when rc.4's first-tick balancing burst runs). Such an election named an ISR
  that was no longer published; apply rejected it (`StaleVersion`), so nothing unsafe took
  effect, but it was a proposal from a non-published ISR (P12 gate, oracle `election`). The
  handoff now aborts unproposed when the target left the ISR, and costs one metadata round
  trip more while appends are frozen.
- A request re-routed across a planned leader change now rides through it instead of
  answering `503`. Two windows broke the one re-route: the new leader's metadata view could
  still name the old leader when the forwarded call arrived (it applies a commit only with
  the next append or heartbeat; refused `not_leader`), and a resignation's leader-0 step
  (`ResignLeader`, then the election) could be what the re-route saw first (refused
  `partition_offline`). A forwarded-in call on a node not named leader in its own view now
  takes one metadata read barrier before deciding (then the existing takeover wait), and a
  re-route that finds the partition leaderless waits the rest of its budget once for the
  successor (repl-conformance `ryw` `await_across_handoff` / `await_across_leader_change`).

### Testing
- The conformance campaigns' end-of-run `la_rule` check no longer reports a false failure when
  a normal leader handoff commits between its two reads (meta log first, partition logs
  second; P12 rc.4 gate, a fresh `LeaderAnnounced` looked unbacked). When the check fails it
  re-reads the meta log and re-runs every 500 ms for up to 10 s, and reports the last failure
  if it never passes. The meta log only grows, so an announcement with no committed election
  still fails; the rule itself is unchanged.
- The conformance `election` oracle judges an `ElectLeader` that apply rejected for a lost
  ISR CAS (`StaleVersion`) against the ISR published at the version it names
  (`expected_isr_version`), the ISR it was built from, instead of the ISR at its log
  position (user-approved 2026-12-15). Concurrent proposers race by design: a proposal built
  at version v can be ordered after an `AlterIsr` that bumps to v+1 (P12 gate seeds 1741,
  1745: a fresh-term request or a controller re-send racing the controller's `AlterIsr`).
  Applied elections and other rejections are checked as before; a stale proposal naming a
  version that was never published, or outside the ISR of the version it names, still fails.

## 1.0.0-rc.4 (release candidate, pre-release)

### Performance
- HA mass release: an activation no longer holds its executor slot while it waits for a
  commit. A hot park now gives the slot back before its pre-park flush (the effect's intent)
  has committed, and a finishing run gives it back before its terminal commit. On a replicated
  partition a commit is a follower round trip (0.2-0.35 s mean under load), so a 3-node
  cluster ran its 64 slots per node mostly waiting: in the durable-bench parked phase (10,000
  TypeScript agents released at once) thousands of runs waited in `ostro_queue_ready` while
  the pods used about half their CPU (rc.3 HA drain 132 s vs 63 s single node). Local 3-node
  repro (3 CPUs and 2 async workers per node, like a 2.6-CPU pod): drain 76.5 s -> 51.2 s,
  peak ready queue 2,600 -> 37 per node, effects in flight 300 -> 680 per node.
  Because of this, runs in status `running` (and leased activations, such as
  `ostro_tenant_running` and queue concurrency) can briefly exceed `[executor] slots` by the
  runs whose terminal commit is still pending. The new gauge `ostro_executor_slots_busy` shows
  the slots in use. `ostro_executor_slot_yields_total` now has a `reason` label (`park`,
  `exit`), and `ostro_executor_slots_yielded` also counts finished runs waiting for their
  terminal commit.
- Async worker threads under a fractional CPU limit: the server and `ostro worker` round the
  cgroup CPU quota up, not down (a 2.6-CPU pod runs 3 worker threads, was 2; the kernel still
  caps it at 2.6 CPUs). Guest code, replication and the API share these threads, so a 2.6-CPU
  HA pod used about 1.3 CPUs. `TOKIO_WORKER_THREADS` still overrides. Same repro with 3 worker
  threads: 53.4 s before the slot change, 43.5 s with both.

### Fixes
- Graceful shutdown (SIGTERM) no longer grows with state size: the partitions of a node now
  drain, checkpoint and close their state stores concurrently (one after the other, a node
  with ~5 GB of state under load spent 20-50 s here, the sum of the partitions' drain, final
  checkpoint and store close, which waits for a flush or compaction already running); a
  partition stops draining its apply backlog after 10 s (the rest is replayed from the log at
  the next open); and a local snapshot in progress gets 5 s to finish before it is cancelled,
  while one still queued behind another partition's is not started (one took minutes under I/O
  load and the shutdown waited for it). A state store close slower than 1 s is logged with its
  duration.
- Leader balance after a rolling restart of the metadata leader: a node that returned before
  (or as) its successor took over metadata leadership now gets its preferred partition
  leaderships back within seconds, not after the 5 min periodic pass. The placement
  controller started a rebalance burst only when it saw a partition's ISR gain a member; a new
  metadata leader only recorded the ISR on its first tick, and the restarted node rejoined
  every ISR about 200 ms after its restart, so no rejoin was ever seen. A burst now also starts,
  from the state on every tick, when a partition's preferred replica becomes available (live,
  Active and in the ISR) while another replica leads; on the first tick as metadata leader
  every such partition counts. An explicit handoff away from an available preferred replica
  still waits for the periodic pass. The 3 s settle delay and the `max_concurrent_moves`
  limit per pass are unchanged.

### Testing
- Crash campaigns (`cluster_campaign`, `cluster_campaign_p13`): the per-batch "acknowledged ⇒
  on disk on `min_insync` nodes" check no longer re-checks every ack since the start after each
  batch of 10 faults (its cost grew quadratically: ~30 min per check at fault 2,500). Each batch
  checks the acks added since the previous one plus a rotating window of 2,000 older acks (every
  ack is re-checked once per lap); every `OSTRO_CAMPAIGN_FULL_CHECK_EVERY` faults (default 100)
  and at the end the check covers every ack. The disk oracle stops probing state stores once a
  run has `min_insync` holders and hard-links the immutable table files of the store copies it
  probes instead of copying them. Same property, same failure messages (user-approved
  2026-12-13). Test-only.
- Crash campaigns can run as parallel shards: `OSTRO_CAMPAIGN_SEED` sets the schedule seed of
  either campaign (defaults unchanged: 1741 for P12, 1919 for P13) and `OSTRO_CAMPAIGN_REPORT_DIR`
  the P12 report dir, so shards with distinct seeds, each with its own `OSTRO_PROC_ROOT`, can
  run side by side. Test-only.

### Documentation
- Disk with retention: docs/operations-sizing.md "Steady-state disk with retention" explains
  why a node's disk grows linearly for its first `[runs] retention` (default `168h`) and then
  plateaus, what bounds each directory (fjall journals about 64 MB per partition, snapshots
  about the size of the live state per kept snapshot, WAL above the oldest snapshot, blob GC),
  with rc.3 measurements. docs/workflow-semantics.md §12 drops the stale Phase 5 caveats (WAL
  and blobs are reclaimed; a cron run's dedupe row expires with the run, now covered by
  `apply_retention::expiry_deletes_the_dedupe_row_of_a_cron_run`). No behaviour change.

## 1.0.0-rc.3 (release candidate, pre-release)

### Upgrading from 1.0.0-rc.2
- rc.3 data dirs are not compatible with earlier release candidates: start rc.3 on a fresh
  data dir (no mixed rc.2/rc.3 clusters, no downgrade).

### Defaults
- Payloads up to 16 MiB work out of the box: `[api] max_request_bytes`, `[limits]
  max_payload_bytes` and `[egress] max_response_bytes` default to 16 MiB (were 4 MiB), so a 5 MB
  run input or HTTP/model response no longer fails with 413 or `response_too_large`.
  `engine.activation_fuel` defaults to 200,000,000,000 (was 100,000,000,000) so TypeScript
  workflows can still copy payloads of that size. Memory grows with payload size times
  concurrency: eight concurrent runs with a 15 MB input and a 15 MB response peaked at about
  1.6 GB resident on one node (30 MB: 2.9 GB, hence not the default; see docs/limits.md).

### Fixes
- Memory after load: resident memory grew by about 35 KiB per run executed since boot and did
  not come back (rc.2: 454 → 824 MiB RSS over 10k agent runs, still 766 MiB a minute later).
  Not a leak: profiling (dhat) found only bounded state (fjall memtables up to `[storage]
  write_buffer_bytes`, the 2 MiB-per-partition WAL tail cache) plus two retention bugs.
  (1) mimalloc madvised its arenas `MADV_HUGEPAGE`, so on THP=`madvise` hosts (Ubuntu, Debian,
  WSL2) its pages were backed by 2 MiB huge pages: about 3.6 MiB RSS per partition at idle and
  freed memory that stayed resident. The binary now builds mimalloc with `no_thp` and disables
  THP for its process at start-up (`PR_SET_THP_DISABLE`, also covering THP=`always`). (2) fjall
  keeps the version before a flush (which still references the flushed memtable) until its next
  version GC, so a quiet partition kept its last memtables resident indefinitely. A partition
  that applied nothing for 10 s now seals its memtables and, once flushed, rewrites
  `checkpointed_offset` and rotates the meta memtable so fjall collects them (no logical state or
  storage format change). Measured with the agent bench (5 LLM + 2 tool calls per run, 24
  partitions, release build): idle after deploy 454 → ~110 MiB; after 10k runs 824 → 511 MiB;
  a minute later 766 → 256 MiB. Idle empty node: 62 MiB + 3.9 MiB per partition → 39 MiB
  + 0.6 MiB per partition (24 partitions: 155 → 54 MiB).
- Storage: a run input above 256 KiB was stored twice, once as the start's input blob and
  once inside the pre-encoded `RunStarted` event (seq 0), whose different bytes content
  addressing could not share. The input is now stored once: a start carrying its `RunStarted`
  writes no separate input row, and for starts without it (children, cron, continue-as-new)
  the executor's `RunStarted` append removes the input row (blob GC reclaims its blob). Retry,
  DLQ restart, bulk restart, rerun and the `on_failure` hook read the input from `RunStarted`.
  Guests, replay and the history API see identical bytes. Measured (debug build, tmpfs): a
  1 MB incompressible input grew the blob store by 1,770 KB before (input blob plus the
  compressed RunStarted blob) and 768 KB after.
- `hw_publishes` (`GET /v1/admin/replication`) is counted before the new high watermark becomes
  visible, so a reader that has seen an append commit no longer sees one publication fewer than
  HW advances (a counter-ordering race since 12-08, not a commit or durability delay).
- Placement light moves count the payload blob bytes a partition's records reference (payloads over
  256 KiB), so a small log pointing at large blobs no longer bypasses `max_concurrent_moves`. A
  partition recovered from disk with records has unmeasured blobs and keeps the budget.
- Idle CPU: an idle single node used about 70 millicores (24 partitions), because every
  partition's WAL group-commit worker woke every 2 ms (`max_wait_time_ms`) even with nothing
  queued, and every partition's outbox shuffler read one outbox prefix per partition every
  200 ms. The WAL worker now runs its batching tick only while writes are queued (writes still
  wake it at once; batching, fsync and acknowledgement order are unchanged), and the shuffler's
  fallback poll slows to 10× `idle_poll` (2 s) while its outbox is empty and nothing is in
  flight (new outbox rows still wake it at once). Measured on loopback (release build, busy
  machine): idle single node 71 → 17 mc and about 2,200 → 470 thread wake-ups/s (1 partition:
  24 → 8 mc); idle 3-node HA cluster about 80 → 26 mc per node; the single-node bench
  (64 clients, 20 s) was unchanged within noise (about 62k steps/s, commit p99 15–18 ms, every
  acknowledged run on disk).
- HA formation: growing a new cluster from 1 to 3 nodes (24 partitions) reached RF 3 after
  about 45 s, because the placement controller moved two partitions at a time and each move
  waited up to 2.5 s for the leader's periodic ISR check. The ISR publisher now wakes as soon as
  a follower outside the ISR fetches caught up, and moves of near-empty partitions no longer
  count against `[cluster] max_concurrent_moves` (new `[cluster] light_move_bytes`, default
  4 MiB, at most 1024 records and 32 such moves at once; `0` counts every move again). Measured on
  loopback (release build, busy machine): the 1 → 3 formation reached RF 3 after 7.5–10 s
  instead of 42–45 s, about 1–2 s of it after the joiners had opened their partitions. The ISR
  and reassignment rules are unchanged.
- Executor: the server defaults `[engine] pool_total_instances` 6144 (was 2048; 2,048 live
  QuickJS, was 682) and `[executor] max_parked` 2048 (was 1024). At 2048 the pool capped a
  TypeScript agent node at about 620 parked agents, so releasing 10,000 agents that wait on 4 s
  LLM calls ran with about 560 effects in flight and drained in 87 s (durable-bench, single
  node, 7.8 vCPU). The extra pool slots reserve address space only (about 24 TiB, not RAM);
  `[engine] node_memory_budget` still bounds memory. Set the old values to keep rc.2 sizing.
- Helm: the server StatefulSet's startup and readiness probes check every 1 s (were 5 s) with
  `failureThreshold` scaled (300 and 15) to keep the same budgets, so a crash-restart no longer
  waits up to ~10 s for the next probe once Ostro is ready (~0.25 s). Tunable with
  `server.probes.startup` and `server.probes.readiness`.
- Memory: wasmtime's parallel compilation ran on a rayon pool with one thread per CPU, so the
  first module deploy left about 420 MiB resident on a 12-core host (each compile thread keeps
  an allocator arena). The pool now has `engine.compile_permits` threads (default 2): about
  150 MiB after the first deploy of a TypeScript module, which compiles in 2.4 s instead of
  1.4 s. An explicit `RAYON_NUM_THREADS` still wins.
- Helm: the chart-issued API certificate names each server pod's bare hostname
  (`<release>-server-<i>`) again, as rc.1's self-signed certificate did, so clients that reach a
  pod by its short name (for example through `hostAliases`) verify it.

## 1.0.0-rc.2 (release candidate, pre-release)

Second 1.0 release candidate: fixes and new defaults from benchmarking agent workloads against
other durable-execution systems, plus fixes found by the Phase 12 and 13 crash campaigns.

### Upgrading from 1.0.0-rc.1
- **Downgrade to rc.1 is unsafe once codec v2 data is written.** A cluster writes journal codec
  v2 as soon as every member runs rc.2; rc.1 cannot read those events. Keep a backup of rc.1
  data dirs if you may need to roll back, and roll back before the last member upgrades.
- Existing data directories and clusters keep their partition count; only new ones get 24.
- New server defaults (slots, parks, memory budget auto, `[storage]`) apply on restart; set
  the old values explicitly to keep the rc.1 behaviour.


### Executor slots and in-flight effects
- Fix: an activation parked hot on an in-flight effect (or a timer within `hot_wait`) held its
  `[executor] slots` slot for the whole wait, so 64 slots and a 4 s LLM call capped a node at
  16 calls/s with idle CPUs. A parked activation now gives its slot back and takes one again
  before the guest continues. New `[executor] max_parked` (default 512, `0` = the old
  behaviour) bounds activations parked without a slot; leased embedded activations stay within
  `slots + max_parked`, and a park keeps its slot when the engine pool or the memory budget has
  no headroom. Effect journaling, fencing, tenant/queue caps and fuel are unchanged; remote
  workers are unchanged. More effects can now be in flight per node, so a crash can re-send
  more of them (at least once, same idempotency key). See
  [docs/operations-sizing.md](docs/operations-sizing.md#executor-slots-executor). New metrics
  `ostro_executor_slots_yielded`, `ostro_executor_slot_yields_total`,
  `ostro_executor_slot_wait_seconds`.
- A slot-less park waiting only on in-flight effects is no longer evicted and replayed every
  `[engine] hot_wait` (about 15 replays for a 30 s LLM call); it waits for the effects, ended
  only by memory pressure, lease loss, handoff or a 10 min backstop. `activation_timeout` now
  counts only the time an activation holds its slot.
- Server defaults sized for agent workloads: `[engine] pool_total_instances` 2048 (was 1000),
  a core-instance budget that lets QuickJS reach `pool_total_instances / 3` under
  `class = "rust"` (682 live QuickJS, was 230), `[engine] node_memory_budget` auto (half of the
  cgroup or physical memory, at least 1 GiB; was 1 GiB) and `[executor] max_parked` 1024. The
  engine library defaults (embedded mode, workers) are unchanged.

### Large payloads
- Fix: TypeScript workflows with step or run payloads above about 2 MB failed with
  `fuel_exhausted`. The SDK's UTF-8 codec used per-byte JS loops (thousands of fuel per byte on
  QuickJS); decode and the lone-surrogate scan now use native engine calls, and
  `engine.activation_fuel` defaults to 100,000,000,000 (was 10,000,000,000) so payloads up to the
  4 MiB `max_payload_bytes` complete. Over-limit payloads fail with `limit_exceeded: payload_bytes`.

### Storage footprint
- Journal event codec v2: effect request bodies over 128 bytes are journaled as sha256 + length
  (the body comes from the live or replaying guest, never from the journal), and large journal
  events are compressed (zstd by default, pure Rust). Written only once every cluster member
  reads codec v2; codec 1 data keeps decoding ([docs/compat.md](docs/compat.md#journal-event-codec-v2),
  [docs/storage-format.md](docs/storage-format.md#20-journal-event-codec-v2)).
- New `[storage]` section: node-wide fjall cache and memtable budgets split over partitions
  (memtables are now bounded), 4 MiB memtables, 64 MiB WAL segments, codec v2 knobs.
- Retention: `[snapshots] keep = 1`, `bytes = 64 MiB`, so the WAL is trimmed up to the newest
  durable snapshot instead of the older of two.

### Embedded mode and ephemeral-disk nodes (Phase 15)
- New crate `ostro-embedded`: link Ostro as a library (`Node`/`NodeBuilder`), durable runs from
  a local data directory with no external database. Public surface snapshot-checked in CI
  (`crates/ostro-embedded/PUBLIC_API.txt`); data dirs are interchangeable with `ostro server`
  and can be grown to RF 3 ([docs/embedded.md](docs/embedded.md)).
- Ephemeral-disk nodes: `[node] disk = "ephemeral"` and `[cluster.auto_join]` let a node start
  on an empty data dir, restore from the bucket and rejoin ([docs/ephemeral-disk.md](docs/ephemeral-disk.md)).
- `ostro cluster join --replace-same-advertise` and the additive `JoinRequest.replace_same_advertise`
  (REST default false, proto field 6): a dead member with the same advertised address is replaced;
  a live twin is refused. Storage format v0.1 and WIT `ostro:runtime@0.1.0` unchanged.

### HA behaviour (3-node clusters)
- The preferred-leader balancer now runs on static clusters too and hands leaders back about
  3 s after a replica rejoins the ISR (or the membership changes), up to
  `[cluster] max_concurrent_moves` at a time; `leader_rebalance_interval` stays as the fallback.
  Before, failover leaders piled up on the survivors.
- Graceful handoffs wait for the partition's in-flight effects to commit their results before
  freezing appends (`[cluster] handoff_effect_drain`, default 30 s), so the new leader no longer
  re-sends them. A crash or failover still re-drives in-flight effects (at-least-once).
- `ostro server` creates 24 partitions by default (was 16; Helm `server.partitions` too): 8/8/8
  leaders on 3 nodes. Existing data directories and clusters keep their count.
- Replication metrics: `ostro_replication_commit_seconds`, `ostro_replication_local_durable_seconds`,
  `ostro_replica_fetch_seconds`, `ostro_replica_follower_fsync_seconds`, `ostro_isr_changes_total`,
  `ostro_partition_leaders`, `ostro_cluster_partition_leaders`, handoff drain metrics;
  `ostro_isr_size` now reports the published ISR ([docs/metrics.md](docs/metrics.md)).

### Fixes
- Membership: removing a voter while a learner still lagged could shrink a 3-voter partition
  group to 1 voter; reconcile now waits until enough caught-up candidates exist. A conf change
  follows a `Removed` tombstone promptly instead of on the next periodic tick.
- A peer connection dropped mid-body while forwarding a request now returns 503 Unavailable
  (retryable) instead of 500.
- Cron: finding the latest fire at or before an instant bisects instead of walking every
  fire, so dense schedules far in the past no longer take minutes.

## 1.0.0-rc.1 (release candidate, pre-release)

First 1.0 release candidate. Everything that can be proven on a developer machine and on
the dedicated CI machine is proven; the human acceptance paths that remain open before
1.0.0 are listed in [docs/release-checklist.md](docs/release-checklist.md).

### Storage and engine
- Durable partition log with a deterministic state machine, snapshots and rebuild
  ([docs/storage-format.md](docs/storage-format.md), [docs/snapshot-format.md](docs/snapshot-format.md)).
  Storage format v0.1 and the WIT package `ostro:runtime@0.1.0` are frozen (additive changes only).
- Wasm component engine on Wasmtime with fuel and epoch limits, a pooled allocator and AOT
  caching ([docs/limits.md](docs/limits.md)).

### Workflow semantics, effects and workers
- Durable runs: journal, replay, determinism, timers, signals, children, sagas
  ([docs/workflow-semantics.md](docs/workflow-semantics.md), [docs/determinism.md](docs/determinism.md),
  [docs/replay.md](docs/replay.md)).
- Effect connectors: HTTP, SQL, object storage, secrets, egress controls
  ([docs/connectors.md](docs/connectors.md), [docs/secrets.md](docs/secrets.md),
  [docs/security-egress.md](docs/security-egress.md)).
- Remote workers with leases and fencing ([docs/workers.md](docs/workers.md)).

### Triggers
- Cron schedules, webhooks and the Kafka trigger with TLS and SASL PLAIN/SCRAM, consumer-side
  only, `read_committed`, per-partition offsets stored in Ostro
  ([docs/cron.md](docs/cron.md), [docs/webhooks.md](docs/webhooks.md),
  [docs/kafka-triggers.md](docs/kafka-triggers.md)).

### Cluster, backup and upgrades
- Replicated partitions (RF 1/3/5) on a Raft metadata group, ISR replication, leader
  failover, controlled shutdown, rolling upgrades with feature levels
  ([docs/replication.md](docs/replication.md), [docs/cluster-operations.md](docs/cluster-operations.md),
  [docs/upgrade-runbook.md](docs/upgrade-runbook.md), [docs/compat.md](docs/compat.md)).
- Bottomless backup to object storage and whole-cluster restore to a consistent cut
  ([docs/bottomless.md](docs/bottomless.md), [docs/cluster-restore.md](docs/cluster-restore.md)).

### Tenancy and security
- Tenants with quotas, suspension and per-tenant fairness; token authentication with scopes;
  an audit log with a verifiable chain; TLS everywhere
  ([docs/tenancy-and-auth.md](docs/tenancy-and-auth.md), [docs/audit.md](docs/audit.md),
  [docs/tls.md](docs/tls.md), [docs/security-model.md](docs/security-model.md),
  [docs/security/threat-model.md](docs/security/threat-model.md)).
- 15 fuzz targets (corpus replay in CI, smoke in CI, nightly runs), Jepsen-style fault
  injection with a checker, and a soak driver
  ([docs/security/fuzzing.md](docs/security/fuzzing.md), [docs/testing.md](docs/testing.md),
  [docs/soak.md](docs/soak.md)).
- Found and fixed during the hardening phase: a deploy-time denial of service in module
  calibration (unbounded fuel), and a dev-ephemeral replacement audit entry without the
  replaced details.

### Observability, SDKs, CLI and UI
- Metrics, tracing and logs ([docs/observability.md](docs/observability.md), [docs/metrics.md](docs/metrics.md)).
- Rust, Python and TypeScript SDKs and clients; Go client; the `ostro` CLI with stable JSON
  output ([docs/cli-json.md](docs/cli-json.md), [docs/sdk-builds.md](docs/sdk-builds.md)).
- Embedded web UI ([docs/ui.md](docs/ui.md)).

### Distribution
- Static musl binary (below the 70 MB limit in `scripts/binary-size-limit`), install script with
  checksum and minisign verification, a FROM scratch OCI image built without Docker, a Helm
  chart with KEDA examples ([docs/install.md](docs/install.md), [docs/kubernetes.md](docs/kubernetes.md),
  [docs/binary-size.md](docs/binary-size.md)).

### Known limitations
- Per-node tenant shares are approximate (D-P14-15): a three-node cluster measured about a 0.64
  share for a 3:1 weight, against an ideal 0.75. Whether to investigate before 1.0 is open.
- Cron fires due during a tenant suspension are dropped, not caught up
  ([docs/tenancy-and-auth.md](docs/tenancy-and-auth.md)).
- No prebuilt macOS binary in 1.0: build from source with `cargo install` for development.
- Restore-with-auth is not covered by the process harness.
- The harness does not test lease safety under real clock drift; only the node's injected
  clock is skewed.
- Not yet run on a quiet machine: Jepsen gate (2 x 30 min), fuzz 60 s x 15, benchmarks with
  enforcement, the 7-day soak. See the release checklist.
