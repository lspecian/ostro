//! Store configuration and on-disk layout.
//!
//! Each partition owns one fjall `Database` at `<data>/state/pNNNN`:
//! - Deleting one partition's state (STOR-06 rebuild) is `rm -rf state/pNNNN`.
//! - fjall poisons a whole `Database` on an I/O error. Per-partition databases
//!   keep such failures partition-local (STOR-07).
//! - Journal replay on reopen is bounded per partition by
//!   `max_journaling_size`.
//!
//! The cost is P background worker pools, hence `worker_threads = 1` by default.

use std::path::{Path, PathBuf};

use ostro_types::PartitionId;

/// fjall tuning for one partition's state database.
#[derive(Clone, Debug)]
pub struct StoreConfig {
    /// fjall flush/compaction worker threads for this partition's database.
    pub worker_threads: usize,
    /// Maximum journal size before fjall forces memtable flushes (bounds the
    /// un-flushed journal replayed on reopen; 64 MiB is fjall's minimum).
    pub max_journaling_size: u64,
    /// Per-keyspace memtable size. Persisted by fjall when a keyspace is created, so it
    /// applies to new state stores only; [`write_buffer_size`](Self::write_buffer_size) bounds
    /// every store.
    pub max_memtable_size: u64,
    /// Budget for all memtables of this partition's database (active and sealed, every
    /// keyspace). After an apply commit pushes fjall's write buffer above it, every non-empty
    /// active memtable is sealed and flushed in the background (unless flushes are already
    /// outstanding: a soft budget, a burst may overshoot by what is written while flushes
    /// run). fjall 3.1.13's own `max_write_buffer_size` is not enforced, hence this.
    /// The server sets it to `[storage] write_buffer_bytes / partitions`. `None` = unbounded
    /// (memtables flush only at `max_memtable_size` or the journal cap).
    pub write_buffer_size: Option<u64>,
    /// Block cache size for the database (per partition). Plan 02-16 measured the RMW apply
    /// rate as cache-bound: 80.8k cmds/s at 16 MiB vs 153k at 128 MiB with 1M runs (see
    /// docs/storage-format.md §11); size it from a node memory budget.
    pub cache_size: u64,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            worker_threads: 1,
            max_journaling_size: 64 << 20,
            max_memtable_size: 4 << 20,
            write_buffer_size: Some(16 << 20),
            cache_size: 16 << 20,
        }
    }
}

/// `<data>/state/p0007` for partition 7.
pub fn state_dir(data_dir: &Path, p: PartitionId) -> PathBuf {
    data_dir.join("state").join(format!("p{:04}", p.0))
}
