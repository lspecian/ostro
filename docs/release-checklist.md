# Release checklist: 1.0.0-rc.1 to 1.0.0

Phase 14 (14-27, D-P14-35/53). Everything that can be proven on a developer machine and
on dell-4 is proven and recorded in the Phase 14 validation file
(`.planning/phases/14-multi-tenancy-security-1-0-release/14-VALIDATION.md`). The items
below need a human, an external account or a quiet machine. All of them close before
`v1.0.0` is tagged. Record the evidence for each item in the same validation file.

## Pre-release (done for the release candidate)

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

## Human acceptance paths (all required for 1.0.0)

### 1. External security review closed

Hand the packet from `bash scripts/security-packet.sh` (see
[review-packet.md](security/review-packet.md)) to an external reviewer.
Done when [review-findings.md](security/review-findings.md) lists no open critical or high
finding and carries the reviewer's sign-off line. Record the packet sha256, the reviewer
and the date.

### 2. macOS signing and notarization

Run `release.yml` with the Apple secrets configured, then on a Mac:

```bash
spctl -a -vv -t install ostro.pkg
xcrun stapler validate ostro.pkg
codesign --verify --strict --verbose=2 ostro
```

Done when `spctl` reports `accepted` (source: Notarized Developer ID), `stapler validate`
succeeds and `codesign` is clean. Record the three outputs and the workflow run URL.

### 3. Image and chart pushed

The release workflow pushes `ghcr.io/lspecian/ostro:<V>` and the chart as an OCI artifact.

```bash
crane digest ghcr.io/lspecian/ostro:<V>
cat target/image/index.digest
helm pull oci://ghcr.io/lspecian/charts/ostro --version <V>
helm lint ostro-<V>.tgz
```

Done when the pushed index digest equals the digest of the local OCI layout
(`target/image/index.digest`) and the pulled chart lints clean.

### 4. Seven-day soak at 70 % of rated load

```bash
ostro-soak --nodes 3 --duration 168h --load 0.7 --rated <measured steps/s>
```

Done when the verdict is PASS under the criteria fixed in [soak.md](soak.md). Record
`verdict.json`, the samples file and the rated value with the machine description.

### 5. Native and LAN benchmarks

Run on quiet native hardware (single node) and on a three-node LAN cluster, with
`OSTRO_BENCH_ENFORCE=1` (see [benchmarks.md](benchmarks.md)):

```bash
OSTRO_BENCH_ENFORCE=1 cargo test --release -p ostro-jepsen --locked --test bench_single -- --ignored --nocapture --test-threads=1
OSTRO_BENCH_ENFORCE=1 cargo test --release -p ostro-jepsen --locked --test bench_rf3 -- --ignored --nocapture --test-threads=1
```

Done when single node sustains at least 10,000 steps/s, and RF=3 on the LAN sustains at least
5,000 steps/s with a p99 commit latency below 20 ms. Record the JSON reports.

### 6. Remote CI green on the rc commit

After the maintainer pushes `main` to github.com/lspecian/ostro, the CI workflow is green on
the rc commit: every `test` leg including aarch64 and macOS, the `lint` job, `helm chart`,
`fuzz smoke`, `clean machine`, the Kafka and SeaweedFS legs. At least one scheduled `fuzz`
workflow run has completed with no crash artifact. Record the run URLs.

### 7. Publishing

- GitHub release with the artefacts, `SHA256SUMS` and `SHA256SUMS.minisig` signed with the
  real release key; the real minisign public key is in [install.md](install.md) and in the
  repository variable `OSTRO_RELEASE_MINISIGN_PUBKEY`.
- The `install.sh` one-liner from [install.md](install.md) works on a clean machine
  (`bash scripts/clean-machine.sh` covers the Linux image cases).
- SDK packages (PyPI `ostro`, npm `ostro`) are published per Phase 9.

### 8. Optional: Chronik over the Kafka protocol

Validate the Kafka trigger ([kafka-triggers.md](kafka-triggers.md)) against a Chronik
deployment in your own environment over the Kafka protocol. Record the broker version and
the result. This is not a 1.0 blocker.

## Measurements deferred to a quiet machine

These need a machine with no other load (never concurrent with the crash campaigns) and were
not run for the release candidate:

```bash
bash scripts/jepsen-run.sh gate                                   # 2 seeds x 30 min
OSTRO_FUZZ_SECS=60 bash scripts/fuzz-smoke.sh                     # 15 targets x 60 s
OSTRO_BENCH_ENFORCE=1 cargo test --release -p ostro-jepsen --locked --test bench_single -- --ignored --nocapture --test-threads=1
OSTRO_BENCH_ENFORCE=1 cargo test --release -p ostro-jepsen --locked --test bench_rf3 -- --ignored --nocapture --test-threads=1
OSTRO_SOAK_SECS=7200 cargo test --release -p ostro-jepsen --locked --test soak_smoke -- --ignored --nocapture --test-threads=1
OSTRO_KAFKA_CRASH_ITERS=20 cargo test -p ostro --features failpoints --test kafka_crash -- --ignored --test-threads=1
bash scripts/security-packet.sh
```

## Then

Bump the version to `1.0.0` (workspace `Cargo.toml`, `Cargo.lock`, `Chart.yaml`), update
`CHANGELOG.md`, re-run the gate and tag `v1.0.0`.
