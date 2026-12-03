//! Usage: embedded-hello <data-dir> <module.wasm> <workflow>
//! Opens an embedded Ostro node over <data-dir>, deploys the module, runs the workflow
//! with `{"name":"ostro"}`, prints the outcome as one JSON line and closes the node.
use std::time::Duration;

use ostro_embedded::json::json;
use ostro_embedded::{Module, Node, Outcome, RunFilter, StartRun};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let [_, dir, wasm, workflow] = args.as_slice() else {
        return Err("usage: embedded-hello <data-dir> <module.wasm> <workflow>".into());
    };

    let node = Node::open(dir).await?;
    node.deploy(Module::new("hello", std::fs::read(wasm)?))
        .await?;
    let run = node
        .start_run(StartRun::new(workflow.as_str(), json!({"name": "ostro"})))
        .await?;
    let outcome = node.await_result(&run, Duration::from_secs(30)).await?;
    let runs = node.list_runs(RunFilter::new()).await?.len();
    node.close().await?;

    match outcome {
        Outcome::Completed(v) => println!("{}", json!({"completed": v, "runs": runs})),
        other => return Err(format!("run did not complete: {other:?}").into()),
    }
    Ok(())
}
