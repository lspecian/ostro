# Embedded mode

`ostro-embedded` runs a full Ostro node inside your own process. It is the same engine, the same
durability and the same data directory as `ostro server`. Ostro needs no customer-hosted database in
any mode: embedded, single server or cluster, the data directory is the only state.

An embedded node is one node. It has no cluster and no replication, so its durability is that of one
disk (or one disk plus a bucket, see [bottomless.md](bottomless.md) for the server). It needs a tokio
multi-thread runtime.

## Quick start

`ostro-embedded` is not published to a registry (`publish = false` in the workspace). Depend on it by
path or git:

```bash
cargo add ostro-embedded --git https://github.com/lspecian/ostro
```

Build a workflow module as for any other deployment ([sdk-builds.md](sdk-builds.md)), then run it. This
is the core of `examples/embedded-hello`, which CI builds as an external consumer and runs:

<!-- ostro:snippet path=examples/embedded-hello/src/main.rs lines=16-24 -->
```rust
    let node = Node::open(dir).await?;
    node.deploy(Module::new("hello", std::fs::read(wasm)?))
        .await?;
    let run = node
        .start_run(StartRun::new(workflow.as_str(), json!({"name": "ostro"})))
        .await?;
    let outcome = node.await_result(&run, Duration::from_secs(30)).await?;
    let runs = node.list_runs(RunFilter::new()).await?.len();
    node.close().await?;
```

## API tour

| Method | What it does | Errors |
|---|---|---|
| `Node::open(dir)` / `Node::builder(dir)...open()` | Opens or creates the node over `dir` | `DirInUse`, `ClusterMember`, `Config` |
| `deploy(Module)` | Uploads a module, returns one `DeployedWorkflow` per exported workflow; activates only workflows with no active version | `InvalidArgument`, `Internal` |
| `start_run(StartRun)` | Starts a run; options `with_idempotency_key`, `with_queue`, `with_delay`, `with_tag` | `InvalidArgument`, `NotFound` |
| `await_result(&RunId, Duration)` | Waits for a terminal state | `Timeout`, `NotFound` |
| `signal(&RunId, name, value)` | Delivers a signal | `NotFound` |
| `cancel(&RunId)` | Requests cancellation | `NotFound` |
| `get_run(&RunId)` | One `RunSummary` | `NotFound`, `InvalidArgument` (malformed id) |
| `list_runs(RunFilter)` | Runs, filtered by workflow, status, limit | `InvalidArgument` |
| `http_addr()`, `data_dir()` | The loopback listener, the directory | none |
| `close(self)` | Flushes and releases the directory | `Internal` |

`Outcome` is `Completed(value)`, `Failed`, `Cancelled`, `Terminated` or `Pending(RunStatus)` (the run
was not terminal when the timeout was reached, which is not an error). A start with an idempotency key
returns the same `RunId` on repeat. `RunSummary.result` is filled only by `get_run`; rows returned by
`list_runs` carry no result, so call `get_run` for the ones you need.

## Durability

A run that was acknowledged is durable: the crash test `embedded kill -9 + reopen` kills the process
with SIGKILL during a run load and asserts that every acknowledged run is present after reopening.
`close()` shuts down cleanly; dropping the node without `close()` is safe for the data (the next open
recovers) but does not wait for background work. One process owns a directory at a time: a second
`open` fails with `Error::DirInUse`, also while `ostro server` holds it.

## The loopback listener

The embedded node still binds an HTTP listener and a cluster listener on loopback with OS-chosen
ports (auth none, because loopback). `Node::http_addr()` returns the HTTP address, so you can point
the `ostro` CLI or the UI at the embedded node. `NodeBuilder::http_listen`
pins the address. A mode with no listening port at all is future work; the binding is isolated in one
place in the crate so it can change without touching the public API.

## Same data dir as `ostro server`

An embedded directory opens with `ostro server --data-dir <dir>` and back again, in both directions,
with no migration (the `embedded_roundtrip` test does exactly this with the real binary). The partition
count is fixed when the directory is first created (16 by default, `NodeBuilder::partitions` before
the first open). Reopening without `NodeBuilder::partitions` keeps the stored count, and so does
`ostro server` without `[node] partitions` (its default for a new directory is 24); an explicitly
configured different count fails to start with a partition count mismatch.

## Growing into a cluster

Stop the embedded process, then:

```bash
ostro server --data-dir ./data --config ostro.toml          # server profile over the same dir
ostro cluster init
ostro cluster token create --node
ostro cluster join ...                                      # on each new node
```

Details and flags are in [cluster-operations.md](cluster-operations.md). The `process_embedded_grow`
test follows this sequence and reaches RF 3 with the old runs readable. Once a directory is a cluster
member (a join marker, or more than one metadata voter), `Node::open` refuses it with
`Error::ClusterMember`.

## Stability

The semver surface is the `ostro-embedded` crate. Its public items are listed in
`crates/ostro-embedded/PUBLIC_API.txt`, and CI runs `scripts/check-embedded-api.sh` to fail on any
difference (and `--self-test` to prove the check itself works). Public types that may grow are
`#[non_exhaustive]`; adding items is a minor release, removing or changing one is a major release.
Internal crates (`ostro-server`, `ostro-engine`, and the rest) are not part of the surface and no
internal type is re-exported. The on-disk format follows the compatibility rules in
[storage-format.md](storage-format.md).

## Limits and non-goals

- One node only. Use `ostro server` for a cluster (see above for the path).
- Rust only. Python and TypeScript bindings are future work.
- No object-storage WAL in the embedded node; backups are a server feature.
