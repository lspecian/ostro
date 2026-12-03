//! Compile-time shape check of the public facade: every public method of `Node` and
//! `NodeBuilder` is called with its documented argument types. A signature change breaks
//! this file's compilation (the textual snapshot is `scripts/check-embedded-api.sh`).
#![allow(dead_code, clippy::disallowed_methods, clippy::disallowed_types)]

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use ostro_embedded::json::json;
use ostro_embedded::{
    DeployedWorkflow, Error, Module, Node, NodeBuilder, Outcome, RunFilter, RunId, RunStatus,
    RunSummary, StartRun,
};

/// Never executed: only type-checked.
async fn shape(n: &Node, dir: &Path) -> Result<(), Error> {
    let b: NodeBuilder = Node::builder(dir);
    let b: NodeBuilder = b
        .partitions(4u16)
        .retention(Duration::from_secs(1))
        .http_listen("127.0.0.1:0".parse::<SocketAddr>().unwrap());
    let opened: Node = b.open().await?;
    let _: Node = Node::open(dir).await?;
    let _: &Path = n.data_dir();
    let _: SocketAddr = n.http_addr();
    let _: Vec<DeployedWorkflow> = n.deploy(Module::new("m", vec![0u8])).await?;
    let req: StartRun = StartRun::new("w", json!({}))
        .with_idempotency_key("k")
        .with_queue("q")
        .with_delay(Duration::from_secs(1))
        .with_tag("t");
    let id: RunId = n.start_run(req).await?;
    let _: Outcome = n.await_result(&id, Duration::from_secs(1)).await?;
    let _: () = n.signal(&id, "s", json!(null)).await?;
    let _: () = n.cancel(&id).await?;
    let r: RunSummary = n.get_run(&id).await?;
    let _: Option<serde_json::Value> = r.result;
    let _: RunStatus = r.status;
    let _: bool = r.status.is_terminal();
    let f: RunFilter = RunFilter::new()
        .workflow("w")
        .status(RunStatus::Running)
        .limit(1);
    let _: Vec<RunSummary> = n.list_runs(f).await?;
    let _: String = id.to_string();
    let _: &str = id.as_ref();
    let _: RunId = "x".parse().unwrap();
    opened.close().await
}

#[test]
fn crate_docs_state_the_semver_policy() {
    let lib = include_str!("../src/lib.rs");
    for kw in [
        "non_exhaustive",
        "major version bump",
        "PUBLIC_API.txt",
        "rust-version",
    ] {
        assert!(
            lib.contains(kw),
            "lib.rs docs lost the semver policy keyword {kw:?}"
        );
    }
}
