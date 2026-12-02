# API authorization matrix

Status: **not generated in this commit.** The full route x scope matrix is produced by the test
[`crates/ostro-server/tests/auth_scopes.rs`](../../crates/ostro-server/tests/auth_scopes.rs) (123 REST operations and 122 gRPC methods against
seven tokens plus no token). It needs a full build, which was not available when this file was
written; the run is queued on the CI machine. To generate and publish it:

```text
bash scripts/security-packet.sh --update-docs
```

or, for the matrix alone:

```text
OSTRO_EXPORT_AUTH_MATRIX=$PWD/docs/security/auth-matrix.md cargo test -p ostro-server --locked --test auth_scopes -- --test-threads=1
```

The generated file replaces this one. Until then, this page records the parts that are known
from the source: the scope each method needs and the routes that answer without a bearer.

## Scope required per method

From [`crates/ostro-server/src/p14/authz.rs::required`](../../crates/ostro-server/src/p14/authz.rs) (an exhaustive `match`, no wildcard arm).
`admin` satisfies every scope check. Details and the method lists are in
[tenancy-and-auth.md](../tenancy-and-auth.md).

| Requirement | Who passes |
|---|---|
| `read` | a token with `read` or `admin`, any tenant |
| `deploy`, `operate`, `trigger` | a token with that scope or `admin` |
| system read | tenant-less token with `read` or `admin` |
| system admin | tenant-less token with `admin` (cluster, workers, tenants, backup, module policy) |
| tenant admin | `admin` on the caller's own tenant (secrets, grants, connections, egress, API tokens, audit, trusted keys) |
| authenticated | any valid token (`whoami`, `ready`) |

## Routes that answer without a bearer

The list is the `UNAUTHENTICATED` table in [`crates/ostro-api/src/authn_layer.rs`](../../crates/ostro-api/src/authn_layer.rs); the matrix test
asserts the documented set equals it. "System" means the request runs as the system principal
and the route has its own credential.

| Route | Auth class | Credential |
|---|---|---|
| `GET /healthz`, `GET /readyz`, `GET /metrics` | anonymous | none (bind to a trusted network) |
| `GET /` | anonymous | none |
| `/ui`, `/ui/*` | anonymous | the UI's own session sign-in |
| gRPC `grpc.health.v1.Health/*`, `ostro.health.v1.Health/*` | anonymous | none |
| `POST /hooks/*` | system | per-webhook HMAC signature |
| `/v1/objects/*` (presigned) | system | the query signature (bearer by possession until expiry) |
| `POST /v1/workers/join` and gRPC `ostro.api.v1.Workers/JoinWorker` | system | worker join token (`wkr_`): hash compare, `worker:join` scope, expiry, revocation ([`crates/ostro-server/src/workers/join.rs`](../../crates/ostro-server/src/workers/join.rs)) |
| `POST /v1/cluster/join` and gRPC `ostro.api.v1.Cluster/Join` | system | node join token (`njt_`) |

Every other route authenticates a bearer. Join tokens are rejected by API routes and API tokens
by the join routes.
