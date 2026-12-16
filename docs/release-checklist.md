# Release checklist: 1.0.0-rc.1 to 1.0.0

Phase 14 (14-27, D-P14-35/53). Everything that can be proven on a developer machine and
on dell-4 is proven and recorded in the Phase 14 validation file
(`.planning/phases/14-multi-tenancy-security-1-0-release/14-VALIDATION.md`). The release
candidate is cut as soon as the full `ci-local` gate is green. The items below are evidence
for `v1.0.0` final; each needs a human, an external account or a quiet machine. Record the
evidence for each item in the same validation file.

## Release candidate (done)

1. The gate commit passes `bash scripts/ci-local.sh` (full, with musl, test services and
   the Kafka legs). The report lists every step with its time.
2. The workspace version is `1.0.0-rc.1` (Cargo manifests, `Cargo.lock`, Helm `Chart.yaml`
   `version` and `appVersion`).
3. The annotated tag `v1.0.0-rc.1` exists **locally** on the release commit. Pushing it is
   the maintainer's decision: a pushed tag starts `release.yml` (a dry run unless the
   repository variables for signing and publishing are set).

```bash
git tag -n1 v1.0.0-rc.1
git push origin v1.0.0-rc.1   # only when the maintainer decides to publish the candidate
```

## Scope decisions for 1.0 (user, 2026-12-03)

- **macOS:** no prebuilt macOS binary or installer in 1.0. macOS is build-from-source
  (`cargo install`) for development, see [install.md](install.md). The release workflow builds
  linux x86_64 and aarch64 musl binaries, the OCI image and the Helm chart.
- **External security review:** deferred to 1.x. The tracker stays in
  [review-findings.md](security/review-findings.md); fuzzing, the threat model and the review
  packet ([review-packet.md](security/review-packet.md)) are done.
- **Tenant fairness across nodes:** deferred to 1.x (see the open item below).

## Scope decisions for 1.0.0 final (user, 2026-12-16)

1.0.0 is tagged after items 1 to 3 below (remote CI, image and chart, the quiet-machine
measurements and crash campaigns on dell-4) and the signed release. Items 4 and 5 (seven-day
soak, LAN benchmark) and the SDK packages of item 6 move to 1.0.x: they are run and recorded
after the tag, and a failure is fixed in a point release.

The 2 h soak of item 3 also moves to 1.0.x. It failed on 2026-12-16 (data dir on `/dev/shm`
in a 36 GiB container, and latency spikes from full-state snapshots at 9,879 runs/s); see
the 2026-12-16 amendment in [soak.md](soak.md). The container runtime check of item 3 is
not run for 1.0.0 (no podman or skopeo on dell-4).

## Before 1.0.0 final

### 1. Remote CI green on the rc commit

After the maintainer pushes `main` to github.com/lspecian/ostro, the CI workflow is green on
the rc commit: the Linux `test` legs including aarch64, the `lint` job, `helm chart`,
`fuzz smoke`, `clean machine`, the Kafka and SeaweedFS legs. At least one scheduled fuzz run
(the `fuzz` workflow) has completed with no crash artifact. Record the run URLs.

### 2. Image and chart pushed

The release workflow pushes `ghcr.io/lspecian/ostro:<V>` and the chart as an OCI artifact.

```bash
crane digest ghcr.io/lspecian/ostro:<V>
cat target/image/index.digest
helm pull oci://ghcr.io/lspecian/charts/ostro --version <V>
helm lint ostro-<V>.tgz
```

Done when the pushed index digest equals the digest of the local OCI layout
(`target/image/index.digest`) and the pulled chart lints clean.

### 3. Quiet-machine measurements and crash campaigns

Run on dell-4 after the Phase 12 and Phase 13 crash campaigns finish (never concurrently).
Record the campaign results too (status script in the orchestrator directory).

```bash
cargo build -p ostro --release --locked                          # the benches and the soak use target/release/ostro
export OSTRO_BENCH_BIN=$PWD/target/release/ostro OSTRO_PROC_ROOT=/path/on/nvme; ulimit -n 65536
bash scripts/jepsen-run.sh gate                                   # 2 seeds x 30 min
OSTRO_FUZZ_SECS=60 bash scripts/fuzz-smoke.sh                     # 15 targets x 60 s
OSTRO_BENCH_ENFORCE=1 cargo test --release -p ostro-jepsen --locked --test bench_single -- --ignored --nocapture --test-threads=1
OSTRO_BENCH_ENFORCE=1 cargo test --release -p ostro-jepsen --locked --test bench_rf3 -- --ignored --nocapture --test-threads=1
OSTRO_SOAK_SECS=7200 cargo test --release -p ostro-jepsen --locked --test soak_smoke -- --ignored --nocapture --test-threads=1
OSTRO_KAFKA_CRASH_ITERS=20 cargo test -p ostro --features failpoints --locked --test kafka_crash -- --ignored --test-threads=1
bash scripts/security-packet.sh
```

The Kafka crash loop needs the test services (`bash scripts/test-services.sh start kafka`).
Also run the container runtime check on the dell-4 host (podman and skopeo: copy the OCI
layout, `podman run --rm localhost/ostro:dev --version`, then a server run with a `/data`
volume).

### 4. Seven-day soak at 70 % of rated load

```bash
ostro-soak --nodes 3 --duration 168h --load 0.7 --rated <measured steps/s>
```

Done when the verdict is PASS under the criteria fixed in [soak.md](soak.md). Record
`verdict.json`, the samples file and the rated value with the machine description.

### 5. Benchmarks on quiet hardware: single node and the user's three machines (LAN)

Single node on quiet native hardware, and RF=3 on the user's three-machine LAN cluster, with
`OSTRO_BENCH_ENFORCE=1` (see [benchmarks.md](benchmarks.md)):

```bash
OSTRO_BENCH_ENFORCE=1 cargo test --release -p ostro-jepsen --locked --test bench_single -- --ignored --nocapture --test-threads=1
OSTRO_BENCH_ENFORCE=1 cargo test --release -p ostro-jepsen --locked --test bench_rf3 -- --ignored --nocapture --test-threads=1
```

Done when single node sustains at least 10,000 steps/s, and RF=3 on the LAN sustains at least
5,000 steps/s with a p99 commit latency below 20 ms. Record the JSON reports.

### 6. Publishing

- GitHub release with the Linux artefacts, `SHA256SUMS` and `SHA256SUMS.minisig` signed with
  the real release key; the real minisign public key is in [install.md](install.md) and in
  the repository variable `OSTRO_RELEASE_MINISIGN_PUBKEY`.
- The `install.sh` one-liner from [install.md](install.md) works on a clean machine
  (`bash scripts/clean-machine.sh` covers the Linux image cases).
- SDK packages (PyPI `ostro`, npm `ostro`) are published per Phase 9.

### 7. Optional: Chronik over the Kafka protocol

Validate the Kafka trigger ([kafka-triggers.md](kafka-triggers.md)) against a Chronik
deployment in your own environment over the Kafka protocol. Record the broker version and
the result. This is not a 1.0 blocker.

### Open before 1.0.0 final: tenant fairness across nodes

A three-node fairness test measured a steady-state share of about 0.64 for a 3:1 weight
against an ideal 0.75 (per-node shares are approximate, D-P14-15; the test band is
[0.62, 0.9]). Decide whether to investigate before 1.0.

## Then

Bump the version to `1.0.0` (workspace `Cargo.toml`, `Cargo.lock`, `Chart.yaml`), update
`CHANGELOG.md`, re-run the gate and tag `v1.0.0`.
