# Fuzzing

Fuzzing is part of SEC-05 evidence. Targets live in `fuzz/fuzz_targets/` (libFuzzer through
cargo-fuzz, a dated nightly pinned in `fuzz/rust-toolchain.toml`); bodies in
`crates/ostro-fuzz-targets/`.

## Targets and invariants

Every target must never panic, hang (10 s timeout) or exceed 2 GiB RSS. Additional invariants:

| Target | Invariant |
|---|---|
| `apply_command` | undecodable bytes are rejected; every step commits; the digest is computable; a second fresh store gives the same digest |
| `journal_event_codec` | unknown kinds rejected; decode, encode, decode is stable |
| `meta_decode` | decoded values re-encode byte-identically; `MetaState::apply` never panics |
| `ext_tlv` | extension TLV parsing round-trips or rejects |
| `snapshot_frames` | OSNP frames decode or reject with bounded allocation |
| `wal_recovery_scan` | recovery over arbitrary bytes terminates and allocates within bounds |
| `rest_json`, `cron_expr`, `egress_pattern`, `secret_template`, `webhook_verify` | parse or reject |
| `bearer_token`, `signature_parse` | parse, hash and verify never panic; malformed input is rejected |
| `evil_guest` | malformed WIT values through every `ostro:runtime@0.1.0` import trap cleanly; budget invariant after each stage |
| `smith_component` | arbitrary components never hang admission or escape the budget |

## Running

```text
bash scripts/fuzz-smoke.sh                       # every target, 60 s each (OSTRO_FUZZ_SECS)
OSTRO_FUZZ_SECS=1800 bash scripts/fuzz-smoke.sh evil_guest smith_component
bash scripts/fuzz-smoke.sh --merge               # fold coverage-adding inputs into fuzz/corpus
cargo test -p ostro-fuzz-targets --test corpus_replay   # stable replay of seeds and regressions
```

## CI schedule and policy

A scheduled workflow runs every target for 30 minutes per night. Committed seeds (`fuzz/corpus/`,
2 MiB cap per target) and minimised crashers (`fuzz/regressions/<target>/`) replay on stable in CI
through `corpus_replay`, so a fixed bug stays fixed. A crash is minimised with `cargo fuzz tmin`,
committed as a regression together with the fix.

## Findings so far (SEC-05)

| Found by | Bug | Fix | Regression |
|---|---|---|---|
| `wal_recovery_scan` (14-07) | the WAL record decoder trusted claimed lengths: a corrupt length made recovery allocate about 3 GiB, or panic on the V1 path | e05f986, ed98015: every claimed length is bounded before allocating | unit test in `vendor/ostro-wal/src/record.rs`; `fuzz/regressions/wal_recovery_scan/` |
| `smith_component` (14-08) | `Runtime::calibrate` ran guest `_initialize` with unlimited fuel and no epoch deadline: a looping module hung admission forever and held a pool permit (deploy-time DoS) | a06df60: calibration bounded by `activation_fuel` and `activation_timeout` | `evil_spinning_initialize_is_bounded`; `fuzz/regressions/evil_guest/spinning_initialize` |

Side finding (not a vulnerability): `TenantPatch` is fuzzed parse-only because its `Serialize`
writes absent keys as null, so it is not the inverse of `Deserialize`; no request path serialises it.

## Limits

The Wasm targets run under 1 exec/s (every component is compiled); long runs of `evil_guest` and
`smith_component` are queued on the CI machine. Fuzzing evidence shows no crash within the time
spent, not absence of bugs.
