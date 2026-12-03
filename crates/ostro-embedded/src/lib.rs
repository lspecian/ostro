//! Run a full Ostro node inside your process, from a local data directory.
//!
//! `ostro-embedded` is a thin, curated facade over the same server code `ostro server`
//! runs: same data-directory format, same crash behaviour, same `LOCK`. There is no
//! external database or process. Deploy a workflow module, start runs, await results,
//! signal and cancel, then close the node; reopening the directory resumes where it left
//! off.
//!
//! ```no_run
//! # async fn demo(wasm: Vec<u8>) -> Result<(), ostro_embedded::Error> {
//! use std::time::Duration;
//! use ostro_embedded::json::json;
//! use ostro_embedded::{Module, Node, StartRun};
//!
//! let node = Node::open("./ostro-data").await?;
//! node.deploy(Module::new("orders", wasm)).await?;
//! let id = node.start_run(StartRun::new("orders", json!({"sku": 1}))).await?;
//! let outcome = node.await_result(&id, Duration::from_secs(10)).await?;
//! node.close().await?;
//! # let _ = outcome; Ok(()) }
//! ```
//!
//! # Requirements
//!
//! The API is async and needs a multi-thread tokio runtime.
//!
//! # Loopback listener
//!
//! The node still binds an HTTP/gRPC port and a cluster port on `127.0.0.1` (ephemeral by
//! default). [`Node::http_addr`] returns the HTTP address, so the `ostro` CLI can attach to
//! a live embedded node. Authentication is off because the listener is loopback only.
//!
//! # Semver
//!
//! Everything public is defined in this crate; no internal Ostro type appears in a
//! signature. Structs and enums are `#[non_exhaustive]` and gain fields and variants in
//! minor releases. Removing an item or changing a signature needs a major version bump;
//! adding an item needs `crates/ostro-embedded/PUBLIC_API.txt` regenerated in the same
//! commit (`bash scripts/check-embedded-api.sh --update`; CI runs the check). The minimum
//! supported Rust version is the workspace `rust-version`.

mod error;
mod node;
mod types;

pub use error::Error;
pub use node::{Node, NodeBuilder};
pub use serde_json as json;
pub use types::{
    DeployedWorkflow, Module, Outcome, RunFilter, RunId, RunStatus, RunSummary, StartRun,
};
