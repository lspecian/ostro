//! The facade error type.

use std::path::PathBuf;

/// Errors returned by the embedded node.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The data directory is locked by another node (this or another process).
    #[error("data directory {} is in use by another ostro node", .0.display())]
    DirInUse(PathBuf),
    /// The directory belongs to a multi-voter cluster (or has a pending join marker), so a
    /// single embedded node cannot open it.
    #[error("data directory is a cluster member: {0}")]
    ClusterMember(String),
    /// Invalid node configuration, or the directory's stored layout disagrees with it.
    #[error("invalid configuration: {0}")]
    Config(String),
    /// The run or workflow does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// The request was rejected as malformed.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    /// The node did not become ready, or a wait elapsed, in time.
    #[error("timed out")]
    Timeout,
    /// The node is closed.
    #[error("node is closed")]
    Closed,
    /// Any other failure.
    #[error("internal error: {0}")]
    Internal(String),
}

impl Error {
    pub(crate) fn from_server(e: ostro_server::ServerError) -> Self {
        use ostro_server::ServerError as S;
        match e {
            S::DataDirInUse { path, .. } => Error::DirInUse(path),
            S::Config(m) => Error::Config(m),
            e @ S::PartitionCountMismatch { .. } => Error::Config(e.to_string()),
            e => Error::Internal(e.to_string()),
        }
    }

    pub(crate) fn from_api(e: ostro_api::ApiError) -> Self {
        use ostro_api::ErrorCode as C;
        match e.code {
            C::NotFound => Error::NotFound(e.message),
            C::InvalidArgument | C::PayloadTooLarge => Error::InvalidArgument(e.message),
            _ => Error::Internal(e.message),
        }
    }
}
