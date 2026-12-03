//! Child process of the `crash_kill9` test: opens the embedded node on a data dir, deploys
//! the module, then starts runs forever, printing `ACK <run_id> <i>` only AFTER `start_run`
//! returned (the acknowledgement). The parent kills it with SIGKILL.
//!
//! Usage: `crash_child <data-dir> <wasm-path> <workflow> [--start N] [--max N]`
#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    clippy::print_stdout
)]

use std::io::Write;
use std::time::Duration;

use ostro_embedded::json::json;
use ostro_embedded::{Module, Node, StartRun};

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let dir = &args[0];
    let wasm = std::fs::read(&args[1]).expect("read wasm");
    let workflow = args[2].clone();
    let mut start = 0u64;
    let mut max = u64::MAX;
    let mut it = args[3..].iter();
    while let Some(flag) = it.next() {
        let v: u64 = it.next().expect("flag value").parse().expect("number");
        match flag.as_str() {
            "--start" => start = v,
            "--max" => max = v,
            other => panic!("unknown flag {other}"),
        }
    }

    let node = std::sync::Arc::new(Node::open(dir).await.expect("open"));
    node.deploy(Module::new(workflow.clone(), wasm))
        .await
        .expect("deploy");
    let mut out = std::io::stdout();
    writeln!(out, "READY").unwrap();
    out.flush().unwrap();

    let mut waiters = Vec::new();
    for n in 0..max {
        let i = start + n;
        let mut req = StartRun::new(workflow.clone(), json!({ "i": i }))
            .with_idempotency_key(format!("k{i}"));
        if i.is_multiple_of(3) {
            // in flight across the kill
            req = req.with_delay(Duration::from_millis(1500));
        }
        let id = node.start_run(req).await.expect("start_run");
        writeln!(out, "ACK {id} {i}").unwrap();
        out.flush().unwrap();
        if i.is_multiple_of(4) {
            let node = node.clone();
            waiters.push(tokio::spawn(async move {
                let _ = node.await_result(&id, Duration::from_secs(30)).await;
            }));
        }
    }
    for w in waiters {
        let _ = w.await;
    }
    let Ok(node) = std::sync::Arc::try_unwrap(node) else {
        panic!("sole owner")
    };
    node.close().await.expect("close");
}
