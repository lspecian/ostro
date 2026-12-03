//! Facade value types. None of these expose an internal Ostro type.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

/// A workflow module (WebAssembly component) to deploy.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Module {
    /// Deployed module name.
    pub name: String,
    /// The component bytes.
    pub wasm: Vec<u8>,
}

impl Module {
    /// A module named `name` with the given component bytes.
    pub fn new(name: impl Into<String>, wasm: impl Into<Vec<u8>>) -> Self {
        Module {
            name: name.into(),
            wasm: wasm.into(),
        }
    }
}

/// A workflow registered by [`crate::Node::deploy`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeployedWorkflow {
    /// Workflow name.
    pub name: String,
    /// Registered version.
    pub version: u32,
    /// Lowercase hex sha256 of the module.
    pub module_sha256: String,
}

/// A request to start a run.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct StartRun {
    /// Workflow name.
    pub workflow: String,
    /// JSON input.
    pub input: serde_json::Value,
    /// Starting twice with the same key returns the same run.
    pub idempotency_key: Option<String>,
    /// Queue override.
    pub queue: Option<String>,
    /// Delay before the run becomes ready.
    pub delay: Option<Duration>,
    /// Free-form tags.
    pub tags: Vec<String>,
}

impl StartRun {
    /// Start `workflow` with `input`.
    pub fn new(workflow: impl Into<String>, input: serde_json::Value) -> Self {
        StartRun {
            workflow: workflow.into(),
            input,
            idempotency_key: None,
            queue: None,
            delay: None,
            tags: Vec::new(),
        }
    }

    /// Set the idempotency key.
    #[must_use]
    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Set the queue.
    #[must_use]
    pub fn with_queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    /// Delay the run.
    #[must_use]
    pub fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    /// Add a tag.
    #[must_use]
    pub fn with_tag(mut self, tag: impl Into<String>) -> Self {
        self.tags.push(tag.into());
        self
    }
}

/// Opaque run identifier.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RunId(String);

impl RunId {
    pub(crate) fn new(s: String) -> Self {
        RunId(s)
    }
}

impl fmt::Display for RunId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for RunId {
    type Err = std::convert::Infallible;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(RunId(s.to_owned()))
    }
}

impl AsRef<str> for RunId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Run lifecycle status.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RunStatus {
    /// Waiting for a delay or suspended on a wait (timer, signal, child run, effect).
    Scheduled,
    /// Ready to be picked up.
    Ready,
    /// Executing.
    Running,
    /// Finished successfully.
    Completed,
    /// Finished with a failure.
    Failed,
    /// Cancelled.
    Cancelled,
    /// Hard-stopped.
    Terminated,
    /// Timed out.
    TimedOut,
    /// Continued as a new run.
    ContinuedAsNew,
}

impl RunStatus {
    pub(crate) fn from_api(s: ostro_api::domain::RunStatus) -> Self {
        use ostro_api::domain::RunStatus as A;
        match s {
            A::Scheduled => RunStatus::Scheduled,
            A::Ready => RunStatus::Ready,
            A::Running => RunStatus::Running,
            A::Completed => RunStatus::Completed,
            A::Failed => RunStatus::Failed,
            A::Cancelled => RunStatus::Cancelled,
            A::Terminated => RunStatus::Terminated,
            A::TimedOut => RunStatus::TimedOut,
            A::ContinuedAsNew => RunStatus::ContinuedAsNew,
            #[allow(unreachable_patterns)]
            _ => RunStatus::Running,
        }
    }

    pub(crate) fn to_api(self) -> ostro_api::domain::RunStatus {
        use ostro_api::domain::RunStatus as A;
        match self {
            RunStatus::Scheduled => A::Scheduled,
            RunStatus::Ready => A::Ready,
            RunStatus::Running => A::Running,
            RunStatus::Completed => A::Completed,
            RunStatus::Failed => A::Failed,
            RunStatus::Cancelled => A::Cancelled,
            RunStatus::Terminated => A::Terminated,
            RunStatus::TimedOut => A::TimedOut,
            RunStatus::ContinuedAsNew => A::ContinuedAsNew,
        }
    }

    /// True for a status that will not change again.
    pub fn is_terminal(self) -> bool {
        self.to_api().is_terminal()
    }
}

/// How a run ended, or that it has not yet.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Outcome {
    /// Completed with this JSON result.
    Completed(serde_json::Value),
    /// Failed with this JSON failure.
    Failed(serde_json::Value),
    /// Cancelled.
    Cancelled,
    /// Terminated.
    Terminated,
    /// Not finished within the wait; the current status.
    Pending(RunStatus),
}

/// A run, as listed or fetched.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct RunSummary {
    /// Run id.
    pub run_id: RunId,
    /// Workflow name.
    pub workflow: String,
    /// Workflow version.
    pub version: u32,
    /// Status.
    pub status: RunStatus,
    /// Creation time, ms since the Unix epoch.
    pub created_at_ms: u64,
    /// Tags.
    pub tags: Vec<String>,
    /// JSON result of a completed run. Only filled by [`Node::get_run`](crate::Node::get_run);
    /// rows from [`Node::list_runs`](crate::Node::list_runs) always have `None` (list rows
    /// carry no result, call `get_run` for it).
    pub result: Option<serde_json::Value>,
}

/// A run listing filter.
#[derive(Clone, Debug, Default, PartialEq)]
#[non_exhaustive]
pub struct RunFilter {
    /// Only this workflow.
    pub workflow: Option<String>,
    /// Only this status.
    pub status: Option<RunStatus>,
    /// At most this many runs (0 = no limit).
    pub limit: usize,
}

impl RunFilter {
    /// No filter, no limit.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only runs of `workflow`.
    #[must_use]
    pub fn workflow(mut self, workflow: impl Into<String>) -> Self {
        self.workflow = Some(workflow.into());
        self
    }

    /// Only runs in `status`.
    #[must_use]
    pub fn status(mut self, status: RunStatus) -> Self {
        self.status = Some(status);
        self
    }

    /// At most `limit` runs.
    #[must_use]
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }
}
