//! Large payloads in a TypeScript (QuickJS) guest, default config (durable-bench size probe).
//!
//! The SDK's UTF-8 codec used per-byte JS loops, so a 3 MB payload exhausted the default
//! activation fuel (`fuel_exhausted`). Payloads up to the documented `max_payload_bytes`
//! (16 MiB) must complete under the default config, and one over it must fail with the clear
//! `payload_bytes` limit error.
//!
//! The component is built with `sdks/scripts/build-guest.sh ts` (needs Node 24 and network
//! for the pinned toolchain), or taken from `OSTRO_TS_LARGE_PAYLOAD_WASM`. Without either the
//! test skips with a message, like the other toolchain-dependent tests.

mod common;

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

use ostro_engine::RunLimits;
use ostro_engine::config::EngineConfig;
use ostro_engine::error::{AttemptFailure, EvictReason};
use ostro_engine::runtime::{Runtime, RuntimeOptions};
use ostro_engine::sink::{Activate, ActivationOutcome, RunRef};
use ostro_engine::testkit::{DEFAULT_ACCEPTED_AT, FakeClock, FakeSink, RunSpec};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn guest_wasm() -> Option<Vec<u8>> {
    if let Ok(p) = std::env::var("OSTRO_TS_LARGE_PAYLOAD_WASM") {
        return Some(std::fs::read(p).expect("read OSTRO_TS_LARGE_PAYLOAD_WASM"));
    }
    let root = common::repo_root();
    let node_ok = Command::new("node")
        .arg("--version")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).starts_with("v24."))
        .unwrap_or(false);
    if !node_ok {
        return None;
    }
    let out: PathBuf =
        std::env::temp_dir().join(format!("ostro-ts-large-{}.wasm", std::process::id()));
    let st = Command::new("bash")
        .arg(root.join("sdks/scripts/build-guest.sh"))
        .arg("ts")
        .arg(root.join("sdks/ts/test/guests/large-payload"))
        .arg(&out)
        .status()
        .ok()?;
    st.success()
        .then(|| std::fs::read(&out).expect("read built guest"))
}

async fn run(rt: &Runtime, wasm: &[u8], workflow: &str, input: Value) -> ActivationOutcome {
    let p = rt.prepare_cached(wasm).await.expect("prepare");
    let r = RunRef {
        partition: 3,
        run_id: "run-ts-large".to_string(),
    };
    let spec = RunSpec::new(r.clone(), workflow, input.to_string().as_bytes());
    let mut journal = vec![spec.run_started_event(&p.module_hash_hex)];
    for _ in 0..8 {
        let sink = Arc::new(FakeSink::new());
        sink.seed(r.clone(), journal.clone(), 1);
        let outcome = rt
            .activate(
                &p,
                Activate {
                    run: r.clone(),
                    attempt: 1,
                    module_sha: p.sha,
                    journal,
                    inputs: None,
                    cancel: CancellationToken::new(),
                },
                sink.clone(),
            )
            .await;
        journal = sink.journal(&r);
        match outcome {
            ActivationOutcome::Evicted {
                reason: EvictReason::StepBackoff { .. } | EvictReason::StepInterrupted,
            } => continue,
            other => return other,
        }
    }
    panic!("run did not settle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ts_payloads_up_to_the_default_maximum_complete() {
    let Some(wasm) = guest_wasm() else {
        eprintln!("skipping: no Node 24 and no OSTRO_TS_LARGE_PAYLOAD_WASM");
        return;
    };
    let rt = Runtime::new(
        EngineConfig::default(),
        RuntimeOptions {
            clock: Arc::new(FakeClock::with_step(DEFAULT_ACCEPTED_AT, 1_000)),
            token_key: [3; 32],
            ..RuntimeOptions::default()
        },
    )
    .expect("runtime");
    let max = RunLimits::default().max_payload_bytes;
    assert_eq!(max, 16 * 1024 * 1024);

    for bytes in [3_000_000u64, max] {
        for workflow in ["big-step", "big-result", "big-both"] {
            let o = run(&rt, &wasm, workflow, json!({"bytes": bytes})).await;
            assert!(
                matches!(o, ActivationOutcome::Completed { .. }),
                "{workflow} {bytes}: {o:?}"
            );
        }
    }
    let o = run(&rt, &wasm, "big-input", json!({"s": "y".repeat(3_000_000)})).await;
    assert!(
        matches!(o, ActivationOutcome::Completed { .. }),
        "big-input: {o:?}"
    );

    // Over the limit: the clear limit error, never fuel_exhausted (also for a huge payload).
    for bytes in [max + 1, 24_000_000] {
        for workflow in ["big-step", "big-result"] {
            let o = run(&rt, &wasm, workflow, json!({"bytes": bytes})).await;
            assert_eq!(
                o,
                ActivationOutcome::AttemptFailed(AttemptFailure::LimitExceeded {
                    limit: "payload_bytes",
                    max,
                    actual: bytes,
                }),
                "{workflow} {bytes}"
            );
        }
    }
}
