//! kill -9 of a process hosting the embedded node, then reopen: every acknowledged run
//! must exist; completed ones keep their result, in-flight ones finish exactly once.
#![cfg(unix)]
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

mod common;

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use ostro_embedded::json::{Value, json};
use ostro_embedded::{Node, Outcome, RunId, RunStatus, StartRun};

type Acked = (String, u64);

/// What the parent observes about a run after reopen.
struct Seen {
    status: RunStatus,
    result: Option<Value>,
}

/// The oracle: every acked run exists; a completed run carries the echoed input.
fn check_acked(acked: &[Acked], observed: &dyn Fn(&str) -> Option<Seen>) -> Vec<String> {
    let mut bad = Vec::new();
    for (id, i) in acked {
        match observed(id) {
            None => bad.push(format!("acked run {id} (i={i}) is missing after reopen")),
            Some(s) if s.status == RunStatus::Completed && s.result != Some(json!({ "i": i })) => {
                bad.push(format!("run {id} (i={i}) completed with {:?}", s.result));
            }
            Some(_) => {}
        }
    }
    bad
}

/// Build (once) and locate the `crash_child` example. `cargo test --test crash_kill9` does
/// not build examples, so build it explicitly (same profile and target dir as this test).
fn child_exe() -> PathBuf {
    static EXE: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    EXE.get_or_init(|| {
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
        let mut cmd = Command::new(cargo);
        cmd.args([
            "build",
            "-p",
            "ostro-embedded",
            "--example",
            "crash_child",
            "--message-format=json",
        ]);
        if !cfg!(debug_assertions) {
            cmd.arg("--release");
        }
        let out = cmd
            .stderr(Stdio::inherit())
            .output()
            .expect("spawn cargo build");
        assert!(out.status.success(), "building crash_child failed");
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .filter(|v| v["reason"] == "compiler-artifact" && v["target"]["name"] == "crash_child")
            .find_map(|v| v["executable"].as_str().map(PathBuf::from))
            .expect("crash_child executable path in cargo output")
    })
    .clone()
}

/// Spawn the child, collect ACK lines until `kill_after`, SIGKILL it, return the acks.
fn run_child_and_kill(
    dir: &std::path::Path,
    wasm: &std::path::Path,
    start: u64,
    kill_after: Duration,
) -> Vec<Acked> {
    let mut child = Command::new(child_exe())
        .arg(dir)
        .arg(wasm)
        .arg("smoke")
        .args(["--start", &start.to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child");
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    // Wait for READY (generous: boot + recovery), then the kill timer starts.
    let ready_deadline = Instant::now() + Duration::from_secs(120);
    loop {
        match rx.recv_timeout(ready_deadline.saturating_duration_since(Instant::now())) {
            Ok(l) if l == "READY" => break,
            Ok(_) => {}
            Err(_) => {
                kill9(&mut child);
                panic!("child never printed READY");
            }
        }
    }
    let kill_at = Instant::now() + kill_after;
    let mut acked = Vec::new();
    while let Some(left) = kill_at.checked_duration_since(Instant::now()) {
        match rx.recv_timeout(left) {
            Ok(l) => {
                let mut it = l.split_whitespace();
                if let (Some("ACK"), Some(id), Some(i)) = (it.next(), it.next(), it.next()) {
                    acked.push((id.to_string(), i.parse().unwrap()));
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => break,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                panic!(
                    "child exited on its own before the kill (acked {})",
                    acked.len()
                )
            }
        }
    }
    kill9(&mut child);
    // Lines already in the pipe were acked before the kill: drain them.
    while let Ok(l) = rx.recv_timeout(Duration::from_millis(200)) {
        let mut it = l.split_whitespace();
        if let (Some("ACK"), Some(id), Some(i)) = (it.next(), it.next(), it.next()) {
            acked.push((id.to_string(), i.parse().unwrap()));
        }
    }
    acked
}

fn kill9(child: &mut std::process::Child) {
    // SAFETY: plain kill(2) on our own child's pid.
    let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGKILL) };
    assert_eq!(rc, 0, "kill -9 failed");
    let status = child.wait().expect("wait");
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        status.signal(),
        Some(libc::SIGKILL),
        "child was not killed by SIGKILL: {status:?}"
    );
}

#[test]
fn oracle_detects_a_missing_and_a_wrong_run() {
    let acked = vec![
        ("r1".to_string(), 1),
        ("r2".to_string(), 2),
        ("ghost".to_string(), 3),
    ];
    let observed = |id: &str| match id {
        "r1" => Some(Seen {
            status: RunStatus::Completed,
            result: Some(json!({"i": 1})),
        }),
        "r2" => Some(Seen {
            status: RunStatus::Completed,
            result: Some(json!({"i": 99})),
        }),
        _ => None,
    };
    let bad = check_acked(&acked, &observed);
    assert_eq!(bad.len(), 2, "{bad:?}");
    assert!(
        bad.iter()
            .any(|b| b.contains("ghost") && b.contains("missing"))
    );
    assert!(bad.iter().any(|b| b.contains("r2")));
}

#[tokio::test(flavor = "multi_thread")]
async fn kill9_then_reopen_keeps_every_acked_run() {
    let work = tempfile::tempdir().unwrap();
    let dir = work.path().join("data");
    let wasm_path = work.path().join("smoke.wasm");
    std::fs::write(&wasm_path, common::guest_wasm("smoke")).unwrap();

    let delays_ms = [1500u64, 300, 3000, 800, 2000];
    let mut all: Vec<Acked> = Vec::new();
    for (iter, &ms) in delays_ms.iter().enumerate() {
        let start = iter as u64 * 100_000;
        let d = dir.clone();
        let w = wasm_path.clone();
        let acked = tokio::task::spawn_blocking(move || {
            run_child_and_kill(&d, &w, start, Duration::from_millis(ms))
        })
        .await
        .unwrap();
        assert!(
            acked.len() >= 5,
            "iteration {iter}: only {} acked runs",
            acked.len()
        );
        eprintln!(
            "iteration {iter}: kill after {ms} ms, {} acked",
            acked.len()
        );
        all.extend(acked);

        // Reopen in-process: the kernel released the LOCK with the dead child.
        let node = Node::open(&dir).await.expect("reopen after kill -9");
        let mut seen: HashMap<String, Seen> = HashMap::new();
        for (id, _) in &all {
            if let Ok(s) = node.get_run(&id.parse::<RunId>().unwrap()).await {
                seen.insert(
                    id.clone(),
                    Seen {
                        status: s.status,
                        result: s.result,
                    },
                );
            }
        }
        let bad = check_acked(&all, &|id| {
            seen.get(id).map(|s| Seen {
                status: s.status,
                result: s.result.clone(),
            })
        });
        assert!(bad.is_empty(), "iteration {iter}: {bad:#?}");

        // In-flight runs finish, exactly once, with the echoed input.
        for (id, i) in &all {
            let rid = id.parse::<RunId>().unwrap();
            let out = node
                .await_result(&rid, Duration::from_secs(60))
                .await
                .unwrap();
            assert_eq!(out, Outcome::Completed(json!({ "i": i })), "run {id}");
        }
        // Idempotency: the same key after reopen returns the acked run, no duplicate.
        for (id, i) in all.iter().rev().take(5) {
            let again = node
                .start_run(
                    StartRun::new("smoke", json!({ "i": i })).with_idempotency_key(format!("k{i}")),
                )
                .await
                .unwrap();
            assert_eq!(again.to_string(), *id, "duplicate run for key k{i}");
        }
        // New runs start and complete.
        let fresh = node
            .start_run(StartRun::new("smoke", json!({"i": -1})))
            .await
            .unwrap();
        assert!(matches!(
            node.await_result(&fresh, Duration::from_secs(30))
                .await
                .unwrap(),
            Outcome::Completed(_)
        ));
        node.close().await.unwrap();
    }
    assert!(all.len() >= 50, "only {} acked runs in total", all.len());
}
