# Ephemeral-disk nodes

An ephemeral-disk node treats its local disk as a cache. After the disk is lost (a Kubernetes
`emptyDir`, an autoscaled VM) the node rebuilds itself from its peers, or from the bucket when it is
the only node. Ostro needs no customer-hosted database for this: peers or an object-store prefix are
the source of truth.

Use it for disposable disks. Do not use it for a single node without a bucket: validation refuses that
configuration (see [Recovery modes](#recovery-modes)).

## The model

- An acknowledged run is committed on `min_insync` replicas, so wiping one node cannot lose an
  acknowledged run.
- A wiped node gets a new node id (Raft requires it). The old member is replaced by its advertised
  cluster address: the old member must be dead, and a live holder of that address is refused
  (`member_alive`). This fits StatefulSet DNS names; it does not fit addresses that change on restart
  (DHCP).
- Each wipe leaves one tombstone (a Removed member record). They are small and are not compacted yet.
- An ephemeral node with an empty directory never boots as a fresh single voter: if it has peers or
  `auto_join` it must join, otherwise boot fails.

## Recovery modes

| Situation | Behavior |
|---|---|
| Warm directory | Boots normally, no join, no restore |
| Empty directory, `[cluster.auto_join]` | Joins the cluster with a new id, replacing the member with the same advertised address; retries every 2 s until `join_timeout` |
| Empty directory, sole node, `[backup] url` | Restores the bucket into the directory and continues the prefix with takeover; no manifest in the bucket means a fresh node |
| Neither configured | Refused at config validation |

## Configuration

Peers (a member of a cluster):

<!-- ostro:snippet path=crates/ostro-server/tests/fixtures/ephemeral-disk-join.toml lines=1-10 -->
```toml
[node]
disk = "ephemeral"

[cluster]
advertise = ["ostro-1.ostro.svc:7701"]

[cluster.auto_join]
seed = "https://ostro-0.ostro.svc:7700"
ca_hash = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
token_env = "OSTRO_JOIN_TOKEN"
```

Sole node with a bucket:

<!-- ostro:snippet path=crates/ostro-server/tests/fixtures/ephemeral-disk-single.toml lines=1-6 -->
```toml
[node]
disk = "ephemeral"

[backup]
url = "s3://ostro-bucket/prod"
region = "us-east-1"
```

The join token needs a long lifetime, because a node that is wiped months from now still has to use it:

```bash
ostro cluster token create --node --ttl 8760h
```

Hand it to the node with `token_env` or `token_file` (the other source, inline `token`, is redacted by
`--print-config` but should not be committed). When the token expires, a fresh node cannot join until a
new token is configured. A warm node is unaffected.

## Kubernetes

- Run a StatefulSet with stable DNS names and set them as `cluster.advertise`, so a replacement pod
  matches the member it replaces.
- `podManagementPolicy: Parallel`; readiness on `/readyz`.
- Add a PodDisruptionBudget that keeps a quorum.
- No PersistentVolumeClaim is needed. A rolling restart that also wipes must go one node at a time, so
  the cluster keeps a quorum and the replaced member is already dead when its twin joins.

## Failure modes

| Symptom | Cause and action |
|---|---|
| Log `auto_join: not joined yet, retrying`, then exit `auto_join: could not join <seed> within <join_timeout>` | Seed unreachable or the cluster has no quorum. Fix connectivity; the node retries until `join_timeout` (default 120 s) |
| Immediate exit `auto_join: ...` on 400, 401, 403 or 404, or a CA hash or level mismatch | Bad or expired token, wrong `ca_hash`: no retry. The token never appears in the message |
| Retries with `member_alive` | The old holder of the advertised address is still considered alive. Wait for its liveness timeout; a live twin is never replaced |
| Refusal to remove the old member | The remove quorum guard applies unchanged: restore quorum first |
| Boot fails: an ephemeral node with peers or `auto_join` found an empty directory with no marker | By design (never a fresh voter). Configure `[cluster.auto_join]` |
| A node whose id is Removed refuses to start | A zombie old disk came back. Wipe the directory |
| Sole node: restore fails | Fatal, and the half-written directory is emptied. A bucket without a manifest is not a failure: the node starts fresh |

## Whole-cluster loss

If every node loses its disk at once, nothing is automatic: no peer holds the data, and picking which
bucket cut to resume must be a person's decision. Follow [cluster-restore.md](cluster-restore.md)
(`ostro restore`).

## Observability

Alert on repeated auto_join retry logs, on `ostro_cluster_*` membership and status metrics
([metrics.md](metrics.md)), and on under-replicated partitions, which persist until RF is restored after
a join. Time to reach RF 3 after a wipe is measured in the tier-C report of the phase, not promised here.
