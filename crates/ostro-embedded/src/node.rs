//! `Node` and `NodeBuilder`: a facade over `ostro_server::server::start_with_options`.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use bytes::Bytes;
use ostro_api::ControlPlane;
use ostro_api::domain::{
    ActivateWorkflow, AwaitResultRequest, CancelRequest, ListRunsRequest, SignalRequest,
    StartRunRequest, UploadModule,
};
use ostro_server::config::{AuthMode, ServerConfig};
use ostro_server::tls::TlsProfile;
use ostro_server::{ServerHandle, ServerOptions};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::error::Error;
use crate::types::{
    DeployedWorkflow, Module, Outcome, RunFilter, RunId, RunStatus, RunSummary, StartRun,
};

/// Default partition count: equal to the `ostro server` default, so a directory moves
/// between the two without migration.
const DEFAULT_PARTITIONS: u16 = 16;
const READY_TIMEOUT: Duration = Duration::from_secs(60);
const LONG_POLL_MS: u64 = 25_000;

/// Configures and opens a [`Node`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct NodeBuilder {
    dir: PathBuf,
    partitions: Option<u16>,
    retention: Option<Duration>,
    http_listen: Option<SocketAddr>,
}

impl NodeBuilder {
    /// Partition count for a new directory (default 16; fixed once the directory exists:
    /// without this call an existing directory keeps its count, with a different count
    /// opening it fails).
    #[must_use]
    pub fn partitions(mut self, partitions: u16) -> Self {
        self.partitions = Some(partitions);
        self
    }

    /// How long finished runs are kept (default: the server default, 168 h).
    #[must_use]
    pub fn retention(mut self, retention: Duration) -> Self {
        self.retention = Some(retention);
        self
    }

    /// Listen address of the HTTP/gRPC port (default `127.0.0.1:0`).
    #[must_use]
    pub fn http_listen(mut self, addr: SocketAddr) -> Self {
        self.http_listen = Some(addr);
        self
    }

    /// Open the node: start it and wait until it is ready.
    pub async fn open(self) -> Result<Node, Error> {
        std::fs::create_dir_all(&self.dir)
            .map_err(|e| Error::Config(format!("create {}: {e}", self.dir.display())))?;
        preflight_single_node(&self.dir)?;
        let cfg = self.server_config();
        let handle = ostro_server::server::start_with_options(
            cfg,
            ServerOptions::default().with_tls_profile(TlsProfile::Dev),
        )
        .await
        .map_err(Error::from_server)?;
        let t0 = Instant::now();
        while !handle.ready() {
            if t0.elapsed() > READY_TIMEOUT {
                let _ = handle.shutdown().await;
                return Err(Error::Timeout);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(Node {
            dir: self.dir,
            addr: handle.local_addr(),
            handle: Mutex::new(Some(handle)),
        })
    }

    /// The embedded `ServerConfig`. The loopback listeners (D-P15-5) are set only here, so
    /// a later "no TCP port" option has one place to change.
    fn server_config(&self) -> ServerConfig {
        let mut cfg = ServerConfig::dev_defaults();
        cfg.node.data_dir = self.dir.clone();
        cfg.node.partitions = self.partitions.unwrap_or(DEFAULT_PARTITIONS);
        // Without `partitions(..)` an existing directory keeps its count (e.g. one the
        // server profile created with 24); an explicit conflicting count is an error.
        cfg.node.partitions_defaulted = self.partitions.is_none();
        cfg.api.listen = self
            .http_listen
            .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0)));
        cfg.cluster.listen = SocketAddr::from(([127, 0, 0, 1], 0));
        cfg.ui.enabled = Some(false);
        cfg.auth.mode = AuthMode::None;
        cfg.secrets.auto_sealing_key = true;
        cfg.telemetry.metrics = false;
        if let Some(r) = self.retention {
            cfg.runs.retention = r.into();
        }
        cfg
    }
}

/// Refuse a directory that belongs to a multi-voter cluster: it could not elect alone and
/// would hang waiting for a leader.
fn preflight_single_node(dir: &Path) -> Result<(), Error> {
    if dir.join(ostro_server::p13::joiner::MARKER_FILE).exists() {
        return Err(Error::ClusterMember(
            "a cluster join is pending (cluster-seeds.toml)".into(),
        ));
    }
    let probe = ostro_cluster::identity::probe_meta(&dir.join("meta"))
        .map_err(|e| Error::Internal(e.to_string()))?;
    if let Some(conf) = probe.conf
        && conf.voters.len() > 1
    {
        return Err(Error::ClusterMember(format!(
            "the metadata group has {} voters",
            conf.voters.len()
        )));
    }
    Ok(())
}

/// A running embedded node.
#[derive(Debug)]
pub struct Node {
    dir: PathBuf,
    addr: SocketAddr,
    handle: Mutex<Option<ServerHandle>>,
}

impl Node {
    /// A builder for a node over `dir`.
    pub fn builder(dir: impl Into<PathBuf>) -> NodeBuilder {
        NodeBuilder {
            dir: dir.into(),
            partitions: None,
            retention: None,
            http_listen: None,
        }
    }

    /// Open (or create) the node over `dir` with default settings.
    pub async fn open(dir: impl Into<PathBuf>) -> Result<Node, Error> {
        Self::builder(dir).open().await
    }

    /// The data directory.
    pub fn data_dir(&self) -> &Path {
        &self.dir
    }

    /// The loopback HTTP/gRPC address of this node.
    pub fn http_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stop the node gracefully and release the directory.
    pub async fn close(self) -> Result<(), Error> {
        let handle = self.handle.lock().await.take();
        match handle {
            Some(h) => h.shutdown().await.map_err(Error::from_server),
            None => Ok(()),
        }
    }

    async fn control(
        &self,
    ) -> Result<std::sync::Arc<ostro_server::control::ServerControlPlane>, Error> {
        let g = self.handle.lock().await;
        g.as_ref().map(|h| h.control().clone()).ok_or(Error::Closed)
    }

    /// Upload a module and activate every workflow it exports that has no active version.
    pub async fn deploy(&self, module: Module) -> Result<Vec<DeployedWorkflow>, Error> {
        let cp = self.control().await?;
        let sha256 = hex(&Sha256::digest(&module.wasm));
        let res = cp
            .upload_module(UploadModule {
                sha256: sha256.clone(),
                wasm: Bytes::from(module.wasm),
                language: None,
                tenant: None,
                name: Some(module.name),
                signatures: Vec::new(),
            })
            .await
            .map_err(Error::from_api)?;
        let active = cp.list_workflows().await.map_err(Error::from_api)?;
        let mut out = Vec::new();
        for w in res.module.workflows {
            let is_active = active
                .iter()
                .any(|a| a.name == w.name && a.active_version.is_some());
            if !is_active {
                cp.activate_workflow(ActivateWorkflow {
                    name: w.name.clone(),
                    version: w.version,
                    expected_version: None,
                })
                .await
                .map_err(Error::from_api)?;
            }
            out.push(DeployedWorkflow {
                name: w.name,
                version: w.version,
                module_sha256: sha256.clone(),
            });
        }
        Ok(out)
    }

    /// Start a run (returns the existing run for a repeated idempotency key).
    pub async fn start_run(&self, req: StartRun) -> Result<RunId, Error> {
        let cp = self.control().await?;
        let input_json =
            serde_json::to_vec(&req.input).map_err(|e| Error::InvalidArgument(e.to_string()))?;
        let r = cp
            .start_run(StartRunRequest {
                workflow: req.workflow,
                input_json,
                queue: req.queue,
                delay_ms: req.delay.map(|d| d.as_millis() as u64),
                tags: req.tags,
                idempotency_key: req.idempotency_key,
                ..Default::default()
            })
            .await
            .map_err(Error::from_api)?;
        Ok(RunId::new(r.run_id))
    }

    /// Wait up to `timeout` for the run to finish; `Outcome::Pending` if it did not.
    pub async fn await_result(&self, id: &RunId, timeout: Duration) -> Result<Outcome, Error> {
        let cp = self.control().await?;
        let t0 = Instant::now();
        loop {
            let remaining = timeout.saturating_sub(t0.elapsed());
            let wait_ms = (remaining.as_millis() as u64).min(LONG_POLL_MS);
            let r = cp
                .await_result(AwaitResultRequest {
                    run_id: id.as_ref().to_owned(),
                    wait_ms,
                    follow_continuations: true,
                })
                .await
                .map_err(Error::from_api)?;
            let status = RunStatus::from_api(r.status);
            if r.completed {
                return Ok(match status {
                    RunStatus::Completed => {
                        Outcome::Completed(r.result.unwrap_or(serde_json::Value::Null))
                    }
                    RunStatus::Cancelled => Outcome::Cancelled,
                    RunStatus::Terminated => Outcome::Terminated,
                    _ => Outcome::Failed(r.failure.unwrap_or(serde_json::Value::Null)),
                });
            }
            if t0.elapsed() >= timeout {
                return Ok(Outcome::Pending(status));
            }
        }
    }

    /// Deliver a named signal to a run.
    pub async fn signal(
        &self,
        id: &RunId,
        name: &str,
        payload: serde_json::Value,
    ) -> Result<(), Error> {
        let cp = self.control().await?;
        cp.signal_run(SignalRequest {
            run_id: id.as_ref().to_owned(),
            name: name.to_owned(),
            payload,
            request_id: None,
            dry_run: false,
        })
        .await
        .map_err(Error::from_api)?;
        Ok(())
    }

    /// Request graceful cancellation of a run.
    pub async fn cancel(&self, id: &RunId) -> Result<(), Error> {
        let cp = self.control().await?;
        cp.cancel_run(CancelRequest {
            run_id: id.as_ref().to_owned(),
            reason: None,
            dry_run: false,
        })
        .await
        .map_err(Error::from_api)?;
        Ok(())
    }

    /// Fetch one run.
    pub async fn get_run(&self, id: &RunId) -> Result<RunSummary, Error> {
        let cp = self.control().await?;
        let r = cp
            .get_run(id.as_ref().to_owned())
            .await
            .map_err(Error::from_api)?;
        let result = r
            .result_json
            .as_deref()
            .and_then(|b| serde_json::from_slice(b).ok());
        Ok(RunSummary {
            run_id: RunId::new(r.run_id),
            workflow: r.workflow,
            version: r.version,
            status: RunStatus::from_api(r.status),
            created_at_ms: r.created_at_ms,
            tags: r.tags,
            result,
        })
    }

    /// List runs matching `filter`, oldest first. The returned summaries have
    /// `result == None`; use [`Node::get_run`] to read a run's result.
    pub async fn list_runs(&self, filter: RunFilter) -> Result<Vec<RunSummary>, Error> {
        let cp = self.control().await?;
        let mut out = Vec::new();
        let mut token = None;
        loop {
            let page = cp
                .list_runs(ListRunsRequest {
                    workflow: filter.workflow.clone(),
                    status: filter.status.map(RunStatus::to_api),
                    limit: 0,
                    page_token: token.take(),
                    ..Default::default()
                })
                .await
                .map_err(Error::from_api)?;
            for r in page.runs {
                out.push(RunSummary {
                    run_id: RunId::new(r.run_id),
                    workflow: r.workflow,
                    version: r.version,
                    status: RunStatus::from_api(r.status),
                    created_at_ms: r.created_at_ms,
                    tags: r.tags,
                    result: None,
                });
                if filter.limit > 0 && out.len() >= filter.limit {
                    return Ok(out);
                }
            }
            match page.next_page_token {
                Some(t) => token = Some(t),
                None => return Ok(out),
            }
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}
