# Operations and sizing

This guide collects what you need to size and run Ostro nodes: partitions, memory per workflow
language, disk per step and for the audit journal, snapshots and backups, restore, upgrades,
file descriptors and observability. It summarises and links the detailed references; numbers
come from the measurements cited in each section. Day-to-day run operations (rerun, DLQ, bulk
jobs) are in [operations.md](operations.md), cluster membership in
[cluster-operations.md](cluster-operations.md).

> **Measurements are advisory.** The numbers below were measured on WSL2 or on a shared, loaded
> CI machine (dell-4), not on the native reference box. They show orders of magnitude and
> ratios between languages; measure your own workload before you commit to a size
> ([benchmarks.md](benchmarks.md)).

## Partitions (P)

Each node's data is split into `P` partitions (`[node] partitions`, default **24** in the
server profile and the Helm chart, **16** in the dev profile), each with its own write-ahead
log, state store and single writer. `P` is fixed when the node (or cluster) first starts and
cannot change afterwards: changing the default does not affect an existing data directory or
cluster. When `[node] partitions` is not set (no config key, no `OSTRO_NODE__PARTITIONS`), the
default only sizes a new data directory: a node restarted on an existing directory, and a new
node joining an existing cluster, take the count recorded in the cluster metadata (a 16-partition
directory from an older release or from `ostro dev` keeps 16). An explicitly set count that
differs from the stored one fails startup with `partition count mismatch`.

- A partition is the unit of leadership and of failover in a cluster: a node leads some
  partitions and replicates others ([replication.md](replication.md)). Pick `P` divisible by
  the voter count. With 3 nodes and `P = 24` each node leads 8; the former default 16 splits
  6 / 5 / 5, so one node carries 12.5 % more work and finishes last. 24 divides evenly over
  1, 2, 3, 4, 6 and 8 voters (5 voters: 5 / 5 / 5 / 5 / 4).
- More partitions spread leadership and write load more evenly across nodes; each partition
  costs a WAL, a state store, file descriptors and a share of the snapshot and backup work.
- Tenant quotas are split across nodes by the partitions each one leads
  ([tenancy-and-auth.md](tenancy-and-auth.md#cluster-wide-quotas-the-per-node-leadership-share)):
  a larger `P` makes that split finer.

Each partition owns a fjall state database with its own block cache (16 MiB), memtables and
worker thread, so memory and open files grow linearly with `P`. 24 costs half again what 16
did; 48 (also evenly divisible) would cost three times as much, which is why the default stops
at 24. The default suits a single node and clusters of up to eight nodes.

**Resident memory after load.** Under load the state stores fill their memtables up to
`[storage] write_buffer_bytes` (256 MiB per node) and the WAL keeps a 2 MiB tail cache per
partition. Once a partition has applied nothing for 10 seconds, its memtables are flushed and
freed, so a node that ran a burst returns to about its idle size plus the block cache and WAL
tail caches; it does not grow with the number of runs executed since boot. Idle, an empty
single node with 24 partitions is about 55 MiB resident (about 0.6 MiB per partition). The
`ostro` binary disables transparent huge pages for its own process: with THP the allocator's
pages were backed by 2 MiB huge pages, which cost about 3.6 MiB per partition at idle and kept
freed memory resident (1.0.0-rc.2 and earlier).

## Executor slots (`[executor]`)

The embedded executor runs activations under two node-wide limits:

| Key | Default | What it bounds |
|---|---|---|
| `slots` | 64 | Activations doing CPU-side work at once: replaying, running guest code, appending to the journal, preparing a module. |
| `max_parked` | 2048 | Activations parked hot **without** a slot: waiting on an in-flight effect (HTTP, SQL, object store) or a timer due within `[engine] hot_wait`. `0` = a parked activation keeps its slot (the behaviour before 1.0). |
| `lease_ttl` | `30s` | How long a silent executor keeps its lease before the run is re-granted. |
| `heartbeat` | `lease_ttl / 3` | Lease renewal period while an activation is alive (also while it is parked). |
| `max_attempt_failures` | 3 | Failed attempts (including the last) before the run fails. |
| `retry_backoff` | `1s` | Base delay between failed attempts (doubling, capped at 60 s). |

**How a parked activation gives its slot back.** When a workflow waits on an effect that is
still in flight, its activation returns its slot, commits what it journaled (the effect's
intent) and parks hot, so the dispatcher can start another run on the slot meanwhile. A run
that finishes likewise returns its slot before its final commit. Waiting for a commit needs
no CPU, and on a cluster it is a follower round trip: with the slot held across it (1.0.0-rc.3
and earlier) the slots of a 3-node cluster sat mostly idle while thousands of runs waited in
the ready queue. When the effect
completes, the activation takes a slot again before the guest continues; a resuming activation
gets the next free slot ahead of new dispatches. Effect semantics do not change: an
effect is sent after its intent is committed, a re-activation re-issued effect attaches to
the running task instead of sending again, and the completion is journaled once (first wins).

**No replay every `hot_wait`.** A park that gave its slot back and waits only on in-flight
effects is not cut at `[engine] hot_wait`: it waits for the effects, however long the call
takes. It ends early only on memory pressure (the over-budget LRU below), lease loss or
cancellation, a partition handoff, or a 10-minute backstop (the effect's own timeouts and
retry policy end it well before that). Before this, the park was evicted at every `hot_wait`
(2 s) and the run replayed, about 15 replays for a 30 s LLM call. A park that kept its slot, or
that also waits on a timer, keeps the `hot_wait` window. `[engine] activation_timeout` counts
only the time the activation holds its slot.

So `slots` sizes CPU work, not in-flight I/O. Before 1.0 a parked activation kept its slot,
and 64 slots with a 4 s LLM call limited a node to 16 calls per second whatever its CPU
(durable-bench agent workload). The default of 64 still suits an 8-vCPU node: a running
activation also waits for some journal appends while it holds its slot, so a few slots per
core keep the CPUs busy. Raise it on larger nodes when `ostro_queue_ready` stays high while CPU is idle
and `ostro_executor_slots_yielded` is not near `max_parked`.

**CPU limits and async worker threads.** Guest code, replay, replication and the API all run
on the server's async worker threads, one per CPU the process may use. Under a fractional
cgroup CPU quota (a Kubernetes `limits.cpu` of `2600m`) the server rounds the quota **up**
(3 threads; the kernel still caps the process at 2.6 CPUs). 1.0.0-rc.3 and earlier rounded down
(the Rust and tokio default): a 2.6-CPU pod ran 2 worker threads and used about 1.3 of its
cores during the durable-bench mass release. `TOKIO_WORKER_THREADS` overrides the count
(`ostro server` and `ostro worker`). Whole-CPU limits are unaffected.

**What bounds memory.** A parked activation keeps its Wasm instance. A node therefore has at
most `slots + max_parked` leased embedded activations (2,112 by default), and an activation
parks without its slot only when:

- the engine pool can still admit `slots` more instances of its size after the park (so a
  slot is never stuck waiting for an instance a parked activation holds), and
- `[engine] node_memory_budget` is not exceeded (above it, parked instances are evicted
  least recently parked first, as before).

Otherwise it parks holding its slot. With the server defaults
([below](#the-instance-budget-especially-for-python)) a node keeps about 2,000 Rust or about
2,000 QuickJS activations parked without a slot (the pool keeps room for `slots` more), limited
further by the memory budget on small nodes. Python is limited to 700 live instances by
`class = "rust"`: set `class = "python"` for Python agents.

**Caps and fairness.** A parked activation still holds its lease, so it counts toward its
tenant's `max_concurrency` and its queue's concurrency limits. Those limits count runs in
progress; `slots` counts CPU. Weighted fair scheduling decides which ready run gets a free
slot. A parked activation that resumes takes the next slot in arrival order, ahead of new
runs. `[engine] activation_timeout` counts the time the activation holds its slot, not
slot-less parking or waiting for a slot to resume. Fuel is not consumed while parked.

**More effects in flight per crash.** Effects are at least once across a crash: an effect
that is in flight when its node dies is sent again by the re-activation, with the same
idempotency key ([connectors.md](connectors.md)). Because parked activations no longer cap
in-flight effects at `slots`, a node can now have up to `slots + max_parked` effects in flight
(more with parallel effects in one run), and a crash can repeat that many sends. Targets that
honour idempotency keys see no duplicates. For targets that don't, size `max_parked` with that
in mind.

Remote workers (`ostro worker --slots`) are unchanged: a worker's slot is held for the whole
activation, parked time included.

Metrics: `ostro_executor_slots_busy` (slots in use), `ostro_executor_slots_yielded` (leased
activations without a slot: parked, or finished and waiting for the terminal commit),
`ostro_executor_slot_yields_total{reason}` (`park` or `exit`),
`ostro_executor_slot_wait_seconds` (time to take a slot back), next to `ostro_queue_ready`, `ostro_parked_instances` and `ostro_effect_inflight`
([metrics.md](metrics.md)).

## Memory per workflow language

A workflow activation runs in a pooled Wasm instance. Its cost depends on the language
([sdk-resources.md](sdk-resources.md), Phase 9 measurements):

| | Rust | Python | TypeScript (QuickJS) | TypeScript (StarlingMonkey) |
|---|---|---|---|---|
| module size (`.wasm`) | 0.29 MB | 22.04 MB | 2.31 MB | 13.21 MB |
| compiled (`.cwasm`) / compile time | 1.01 MB / 36 ms | 43.66 MB / 1,088 ms | 6.34 MB / 397 ms | 43.33 MB / 1,578 ms |
| start to first step (p50) | 24 µs | 3,176 µs | 621 µs | 1,452 µs |
| memory charged per live instance (`node_memory_budget`) | 1.06 MiB | 15.94 MiB | 2.13 MiB | 9.06 MiB |
| private memory per parked instance | 55 KB | 1,691 KB | 427 KB | 689 KB |
| RSS per parked instance | 61 KB | 10,936 KB | 1,145 KB | 2,877 KB |

`ostro init --lang ts` builds for QuickJS. For physical memory, plan **private memory ×
instances + one copy of the module image**; RSS overstates shared pages, but container limits
count them once.

**Sleeping runs hold no memory.** A run that waits for something not imminent is evicted and
costs nothing until it wakes; only short timer waits (within `[engine] hot_wait`) and in-flight
effects may keep an instance parked hot, within the memory budget below. Signal and token waits
always evict ([workflow-semantics.md](workflow-semantics.md#13-sleeping-runs-hold-no-memory)).
Only activations that are running or parked hot count.

### The instance budget, especially for Python

Two limits decide how many instances are live at once:

- **The pool** (`[engine] pool_total_instances`, server default **6144**, and the
  core-instance budget set by `[engine] class`). A pool slot reserves about 4 GiB of address
  space (6144 slots: about 24 TiB, reserved, not committed, not RAM). With
  `class = "rust"` and no `pool_total_core_instances`, a server sizes the core-instance budget
  so QuickJS (13 core instances and 3 memories per instance) reaches its memories limit:
  `ceil(6144 / 3) × 13` = 26,624 core instances. A node then holds **6,144 Rust, 2,048 QuickJS or
  700 Python** live instances; the rest wait (they do not fail). Set `class = "python"` or
  `"mixed"` on nodes that run Python: up to 6,144 live Python instances. (The engine library
  default used by embedded mode and workers stays 1,000 instances.)
- **The memory budget** (`[engine] node_memory_budget`, default **auto**: half of the memory
  available to the process, the cgroup limit when one is set, else physical memory, at least
  1 GiB; set bytes to override), charged with each instance's declared linear memory. Above it, parked instances are evicted (and re-activated
  later, never failed). Per GiB that is about 963 Rust, **64 Python**, 481 QuickJS or 112
  StarlingMonkey parked instances. Raise it for Python-heavy nodes.

**Sizing an I/O-bound agent node (TypeScript / QuickJS).** A parked QuickJS instance is charged
2.13 MiB against the budget but costs about 0.43 MiB of private memory (1.1 MiB RSS), so the
charge is a safe upper bound (re-measured 2026-12-06 with `resources.rs idle_rss`, 50 parked
`ts_conf_timer` instances: 436 KB private, 450 KB PSS, 1,136 KB RSS, 2,228,224 B charged). On a node with 8 GiB the auto budget is 4 GiB, about 1,900
QuickJS instances by charge, the pool (6144, three memories per QuickJS instance) allows 2,048 live instances. That is about
2,000 agents parked on LLM calls without a slot (`max_parked` 2048), about 500 calls per second
per node with 4 s calls, for about 0.9 GiB (PSS) to 2.3 GiB (RSS) of physical memory. Before rc.3
the pool was 2048 (682 QuickJS, about 620 agents parked, about 150 calls per second), which held a
10,000-agent release to about 560 effects in flight. For more, raise `pool_total_instances` (3 per
QuickJS instance), `max_parked` and, on nodes under 4 GiB, `node_memory_budget` together; on a host
that cannot reserve 24 TiB of address space the pool falls back to the on-demand allocator
(warning at start) and `pool_total_instances` can be lowered.

| `[engine] class` | Rust | Python | QuickJS | StarlingMonkey |
|---|---|---|---|---|
| `rust` (default), `typescript` | 6,144 | 700 | 2,048 | 6,144 |
| `python`, `mixed` | 6,144 | 6,144 | 2,048 | 6,144 |

(live instances per node at the server default `pool_total_instances = 6144`; details in
[sdk-resources.md](sdk-resources.md#pool-sizing-eng-2)). Fuel also differs by language: a
Python step burns far more fuel than the same Rust step
([sdk-resources.md](sdk-resources.md#fuel-per-language-pf-w6-from-09-07--s9)).

Remote workers have their own engine budget (`OSTRO_WORKER_MEMORY_BYTES`, default 1 GiB) and
slots ([workers.md](workers.md)).

## Disk

### Per step

Measured by the Phase 14 bytes-on-disk benchmark (profile A: 10 trivial steps per run, token
auth and audit on; [benchmarks.md](benchmarks.md#phase-14-10-configuration)), on a loaded
machine:

| Setup | Bytes per step |
|---|---|
| single node (RF = 1, P = 16) | **≈ 246**: WAL 147.7 + state 98.1 |
| three nodes (RF = 3) | ≈ 443 of WAL in total, about 148 per replica, plus state on each node |

The audit journal does not grow with starts or steps. Step inputs and outputs above the inline
limit go to the blob store and add their own size. Disk is reclaimed as runs reach their
retention (`[runs] retention`, default `168h` on a server, [workflow-semantics.md](workflow-semantics.md#12-retention))
and the WAL below the latest snapshot is trimmed.

A rough budget: `runs per day × steps per run × bytes per step × retention days`, plus payloads,
plus the snapshots kept (below), plus headroom for the WAL tail between snapshots
(`max([snapshots] bytes, bytes_ratio × snapshot size)` per partition before a snapshot is due:
64 MiB, or about one snapshot's size once the state is larger, at most one `interval` of log;
plus up to one `[storage] wal_segment_bytes` segment that is not yet sealed).

### Steady-state disk with retention

A node does **not** grow without bound for completed runs. Every terminal run expires after
`[runs] retention` (default **`168h`** on `ostro server`, `24h` on `ostro dev`;
[workflow-semantics.md](workflow-semantics.md#12-retention)), and expiry deletes all of its
rows, idempotency key and search index entry included. Until the oldest runs reach their
retention, disk grows linearly with the runs completed; after that, deletes balance new runs
and the node plateaus. With the server default that plateau is reached about **7 days** after
the load becomes steady, so a test that runs for less than a week (a 40 h crash campaign, for
example) only sees the linear part.

Where the bytes of a node go, and what bounds each part:

| Directory | What | Bounded by |
|---|---|---|
| `state/` tables | live rows of every run not yet expired, plus deleted rows fjall has not compacted away yet | runs completed per retention period |
| `state/` journals | fjall's own write-ahead journal, about 64 MB per partition (it rotates at 64 MB; an older one is deleted once its memtables are flushed) | fixed: about `P × 64 MB` (1.5 GB at `P = 24`), up to twice that briefly |
| `snapshots/` | one copy of each partition's live rows per kept snapshot (`[snapshots] keep`, default 1), lz4-compressed | about the size of the state tables × `keep`; a second copy exists while a new snapshot is written |
| `wal/` | the log above the oldest kept snapshot | about one `[snapshots] interval` (1 h) of log, or `max(bytes, bytes_ratio × snapshot size)` (64 MiB, or about the size of the partition's snapshot) per partition and kept snapshot, plus the active segment |
| `blobs/` | payloads above the 256 KiB inline limit, modules | blob GC (`[blob_gc]`, hourly, 1 h grace) deletes blobs no row, module or kept snapshot references |

So at the plateau: **disk ≈ (runs per day × bytes per run × retention days) × (1 + `keep`)
+ `P` × 64 MB + one snapshot interval of WAL + live blobs**. Shorten `[runs] retention` (or set
`retention` per workflow, queue or start request) when that is too large; it applies to runs
started after the change.

Measured with 1.0.0-rc.3 on one node (WSL2, loaded machine), `trivial-steps` runs with 5 steps
and a 200-byte input, 1 % of them with a 300 KB input, 20 runs/s for 75 minutes (90,000 runs):

| Configuration | After 60 min | Behaviour |
|---|---|---|
| server defaults (`P = 24`, retention `168h`) | state tables 267 MB, snapshots 272 MB, WAL 17 MB after the first hourly snapshot trimmed it from 259 MB, journals 411 MB | linear, about 3.5 KB of table and 3.3 KB of snapshot per run (the 300 KB inputs are 3 KB of that); no run had expired yet |
| retention `5m`, otherwise defaults | snapshot 22.9 MB (the 5 minutes of live runs), tables 114 MB still holding deletes not yet compacted, WAL 17 MB | live data flat from minute 5; expired runs return 404 |
| `P = 2`, retention `2m`, snapshots every 2 min, 8 MiB WAL segments, 40 runs/s for 60 min | total between 87 and 217 MB from minute 6 to the end: tables 37-62 MB, snapshot 18 MB, WAL 18-27 MB, journals 7-129 MB (rotating) | plateau: every part cycles within a fixed band |

With 24 partitions and a light load, each partition flushes rarely, so deleted rows stay in
memtables, journals and small level-0 tables for a long time before compaction drops them;
the space comes back once there is enough data per partition to compact. Under a sustained
production load this happens continuously; the third row shows the full cycle in an hour.

### Audit disk

Each node writes its own audit journal (`<data_dir>/audit`, [audit.md](audit.md)). Records are
one JSON line each, a few hundred bytes. What drives its size:

- administrative actions (deploys, policy changes, cancels, token and tenant changes);
- `secret.access`: one coalesced record per run, secret, origin and outcome per 60 s window,
  so workflows that use secrets add records in proportion to their runs;
- `auth.failure` / `authz.denied`: one record per key and 60 s window.

The journal is capped by `[audit] max_bytes` (default **10 GiB** per node) and
`[audit] retention` (2160 h); the oldest 64 MiB segments are deleted first. Reserve
`max_bytes` on the data volume, or point `[audit] dir` at its own volume. A full disk under the
journal makes the node refuse audited actions with 503 until it is fixed
([audit.md](audit.md#5-fail-closed-and-what-it-costs)). Backups do not include the journal.

## Snapshots and bottomless backups

Each partition snapshots its state store so recovery replays only the WAL tail:

| Key | Default | Meaning |
|---|---|---|
| `[snapshots] enabled` | `true` | |
| `[snapshots] interval` | `1h` | longest time between snapshots |
| `[snapshots] min_interval` | `60s` | shortest time between snapshots |
| `[snapshots] bytes` | 64 MiB | WAL bytes since the last snapshot that make one due early, at least (the lower bound of the early trigger) |
| `[snapshots] bytes_ratio` | `1.0` | the early trigger scales with the state: a snapshot is due once the WAL appended since the last one reaches `max(bytes, bytes_ratio × size of the last snapshot)`. Snapshot writes then stay at most `1 / bytes_ratio` of the WAL written, whatever the state size. `0` = the fixed `bytes` trigger alone (1.0.0 behaviour, whose snapshot cost grows with the state) |
| `[snapshots] keep` | 1 | local snapshots kept per partition; the WAL is trimmed up to the oldest kept one, so `keep = 2` keeps a fallback snapshot and about twice the WAL |

### Storage footprint knobs (`[storage]`)

| Key | Default | Meaning |
|---|---|---|
| `[storage] elide_request_bodies` | `true` | journal effect request bodies over 128 bytes as sha256 + length (journal codec v2); the body still reaches the sender from the live run, and replay recomputes it from the guest |
| `[storage] journal_compression` | `zstd` | compression of large journal events: `zstd`, `lz4` or `none` (pure-Rust codecs) |
| `[storage] journal_compression_min_bytes` | 2048 | smallest event that is compressed |
| `[storage] cache_bytes` | 128 MiB | block cache of the node, split evenly over its partitions |
| `[storage] write_buffer_bytes` | 256 MiB | memtable budget of the node, split evenly over its partitions; a partition past its share flushes |
| `[storage] memtable_bytes` | 4 MiB | memtable size per keyspace (applies to newly created state stores) |
| `[storage] wal_segment_bytes` | 64 MiB | WAL segment size; retention deletes only whole segments |

Journal codec v2 (elision and compression) is written only once **every member** of the cluster
advertises it, so a rolling upgrade from 1.0.0-rc.1 keeps writing the old codec until the last
node runs the new binary ([compat.md](compat.md#journal-event-codec-v2)). Compression costs CPU
on the effect-completion path: the pure-Rust zstd encoder compresses about 45-80 MB/s per core on
JSON text (ratio about 1.9 on 10 KiB), lz4 about 550 MB/s (ratio about 1.5); decoding runs at
170-290 MB/s (zstd) and 3-4 GB/s (lz4).

**Bottomless backups** (`[backup] url`, S3-compatible or a local directory) continuously upload
sealed WAL segments and snapshots, with a data-loss window under one second
([bottomless.md](bottomless.md)). In a cluster all nodes share one prefix and each partition is
uploaded by its current leader ([bottomless.md](bottomless.md#cluster-mode-phase-12-d-p12-20));
whole-cluster restore points are described in [cluster-restore.md](cluster-restore.md).
Cost and retention of the remote copies are in [bottomless.md](bottomless.md#cost) and
[bottomless.md](bottomless.md#remote-retention). `ostro backup` writes a single backup file,
online or from a stopped data directory.

## Restore

- **One node** (or a single-node server): `ostro restore` from the bucket or a backup file;
  see the [restore runbook](bottomless.md#restore-runbook).
- **A whole cluster**, to one consistent cut across all partitions and the metadata:
  [cluster-restore.md](cluster-restore.md). It needs `OSTRO_SEALING_KEY` when the cluster CA is
  sealed.
- The sealing key is not in any backup; keep it apart from the bucket
  ([secrets.md](secrets.md#5-the-sealed-store)). The audit journal is not in any backup either.

## Sealing key

Every node of a cluster needs the same operator sealing key (`OSTRO_SEALING_KEY` or
`[secrets] sealing_key_file`). It seals user secrets and, in metadata, the API-token key, the
cluster CA and the UI session key. Rotation without downtime (new key plus old key on every
node, `ostro secret reseal`, then remove the old key) is in
[secrets.md §5.2](secrets.md#52-rotation).

## Upgrades

Rolling upgrades, the downgrade window, `ostro migrate-runs` and module GC are in the
[upgrade runbook](upgrade-runbook.md); feature levels and finalization in
[compat.md](compat.md). New clusters start at the newest feature level; a cluster upgraded from
an older release keeps its level until `ostro cluster upgrade finalize`
([compat.md](compat.md#new-clusters-start-at-the-newest-level)).

## File descriptors

Raise the open-file limit of the server process. Each partition holds WAL, state and snapshot
files, and each client, worker and replication connection takes one descriptor; the default
soft limit of 1,024 on many Linux systems is too low under load. In the 14-23 soak smoke a node
at the 1,024 limit hit `Too many open files`, after which its metadata driver stopped and the
node answered 503 without exiting, so no supervisor restarted it (an open finding). Run
servers with **at least 65,536**:

```ini
# systemd unit for ostro server
[Service]
LimitNOFILE=1048576
```

For a shell or container, `ulimit -n 65536` before `ostro server`, or the runtime's `--ulimit
nofile=65536:65536`. Kubernetes pods inherit the container runtime's limit (commonly 1,048,576
with containerd); check it with `cat /proc/<pid>/limits` inside a server pod.

## Kafka triggers

A `[[triggers.kafka]]` entry consumes a topic from any Kafka-protocol broker and starts one run
per record ([kafka-triggers.md](kafka-triggers.md)). Consumer placement follows partition
leadership, and its lag is exported as metrics
([kafka-triggers.md](kafka-triggers.md#metrics-and-alerts)). In a NetworkPolicy setup, allow
the brokers in the server egress ([kubernetes.md](kubernetes.md#6-networkpolicies)).

## Observability

- **Metrics** on `/metrics` (Prometheus): every series is in [metrics.md](metrics.md). Tenant
  metrics carry no `tenant` label by default, because `/metrics` is unauthenticated;
  `[tenants] metrics_tenant_labels = true` adds it (capped by `[tenants] metrics_label_limit`)
  when only trusted scrapers can reach the endpoint
  ([tenancy-and-auth.md](tenancy-and-auth.md#quota-metrics)).
- **Traces and logs** over OTLP, JSON logs, per-run guest logs: [observability.md](observability.md).
- **Audit** records can be exported as OTLP logs, and the chain head should be shipped off the
  node ([audit.md](audit.md#chain-head-export-detecting-truncation)).

Signals worth alerting on: `ostro_audit_unavailable_total` (audited actions refused), a stuck
backup upload floor ([bottomless.md](bottomless.md#alerting-stuck-upload-floor)), queue demand
and DLQ growth ([metrics.md](metrics.md#dead-letters)), and `ostro_security_policy_drift`.

## Capacity planning from the benchmarks

| Measurement | Result | Where |
|---|---|---|
| single node, 1.0 configuration (auth, audit, quotas), profile A | 29,421 verified steps/s in a short run on a loaded machine; 41,472 and 42,002 in two 60 s runs at lower load | [benchmarks.md](benchmarks.md#phase-14-10-configuration) |
| three nodes RF = 3, loopback, loaded machine | 4,359 verified steps/s, commit p99 180.7 ms | same |
| soak smoke, one node at 2,903 runs/s for 300 s | 0 lost runs, 0 duplicates, start-ack p99 47.6 ms; failed the memory-growth and fd criteria (open findings) | [soak.md](soak.md) |

The 1.0 targets are 10,000 steps/s on one node and 5,000 steps/s with commit p99 under 20 ms at
RF = 3, measured on the native reference box (pending). Plan with your own measurement:
`cargo test --release -p ostro-jepsen --test bench_single -- --ignored` runs the same benchmark
against a release build.
