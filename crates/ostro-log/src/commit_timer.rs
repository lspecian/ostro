//! Leader commit-path latency (HA fix 2026-12): how long an appended batch takes to become
//! durable locally and to fall below the high watermark (durable on every ISR member).
//!
//! The leader records `(end, appended_at)` per batch at [`CommitTimer::appended`]; the WAL
//! commit callback ([`CommitTimer::on_durable`]) and the HW publication
//! ([`CommitTimer::on_hw`]) close the samples in offset order. Two histograms per partition:
//!
//! - `ostro_replication_local_durable_seconds{partition}`: append → local fsync;
//! - `ostro_replication_commit_seconds{partition}`: append → HW advance past the batch (with
//!   RF=1 the HW follows the local fsync; with RF ≥ 2 it also covers the followers' fetch,
//!   fsync and next fetch that reports their durable LEO).
//!
//! The difference between the two is the replication share of the commit path, which is what
//! separates a slow follower from a slow leader disk or CPU throttling (each node's
//! `local_durable` shows its own fsync; the follower side is `ostro_replica_fetch_seconds`
//! and `ostro_replica_follower_fsync_seconds` in ostro-cluster's fetcher).
//!
//! Metrics only: the samples never feed a decision, and the monotonic `Instant` reads are
//! exempt from the injected-clock rule. At most [`MAX_PENDING`] batches are tracked (the
//! oldest sample is dropped beyond that), so a stalled HW cannot grow memory. Pending samples
//! are dropped on a role change, a truncation or a reset.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Instant;

use ostro_types::{Offset, PartitionId};

/// Histogram: append → local durable, per partition.
pub const LOCAL_DURABLE_SECONDS: &str = "ostro_replication_local_durable_seconds";
/// Histogram: append → HW advance, per partition.
pub const COMMIT_SECONDS: &str = "ostro_replication_commit_seconds";
/// Most batches tracked at once.
pub const MAX_PENDING: usize = 4096;

struct Pending {
    /// Exclusive end of the batch.
    end: Offset,
    at: Instant,
    durable: bool,
}

/// See the module docs.
pub(crate) struct CommitTimer {
    pending: Mutex<VecDeque<Pending>>,
    local: metrics::Histogram,
    commit: metrics::Histogram,
}

impl CommitTimer {
    pub(crate) fn new(pid: PartitionId) -> Self {
        let label = pid.0.to_string();
        Self {
            pending: Mutex::new(VecDeque::new()),
            local: metrics::histogram!(LOCAL_DURABLE_SECONDS, "partition" => label.clone()),
            commit: metrics::histogram!(COMMIT_SECONDS, "partition" => label),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<Pending>> {
        self.pending.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A leader batch ending (exclusive) at `end` was enqueued.
    pub(crate) fn appended(&self, end: Offset) {
        let at = Instant::now(); // clock-exempt: metric sample (commit latency), never logic.
        let mut q = self.lock();
        if q.len() >= MAX_PENDING {
            q.pop_front();
        }
        q.push_back(Pending {
            end,
            at,
            durable: false,
        });
    }

    /// The enqueue of the batch ending at `end` failed: forget its sample.
    pub(crate) fn cancel(&self, end: Offset) {
        let mut q = self.lock();
        if q.back().is_some_and(|p| p.end == end) {
            q.pop_back();
        }
    }

    /// The local log is durable up to `durable_end`.
    pub(crate) fn on_durable(&self, durable_end: Offset) {
        let mut q = self.lock();
        if q.is_empty() {
            return;
        }
        let now = Instant::now(); // clock-exempt: metric sample (commit latency), never logic.
        for p in q.iter_mut() {
            if p.end > durable_end {
                break;
            }
            if !p.durable {
                p.durable = true;
                self.local
                    .record(now.saturating_duration_since(p.at).as_secs_f64());
            }
        }
    }

    /// The HW moved to `hw`: every batch ending at or below it is committed.
    pub(crate) fn on_hw(&self, hw: Offset) {
        let mut q = self.lock();
        if q.front().is_none_or(|p| p.end > hw) {
            return;
        }
        let now = Instant::now(); // clock-exempt: metric sample (commit latency), never logic.
        while let Some(p) = q.front() {
            if p.end > hw {
                break;
            }
            let secs = now.saturating_duration_since(p.at).as_secs_f64();
            if !p.durable {
                // The HW never passes the local durable end, so durability happened by now.
                self.local.record(secs);
            }
            self.commit.record(secs);
            q.pop_front();
        }
    }

    /// Drop every pending sample (role change, truncation, reset).
    pub(crate) fn clear(&self) {
        self.lock().clear();
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.lock().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_close_in_offset_order_and_are_bounded() {
        let t = CommitTimer::new(PartitionId(0));
        t.appended(Offset(3));
        t.appended(Offset(7));
        t.appended(Offset(9));
        t.on_durable(Offset(7));
        t.on_hw(Offset(3));
        assert_eq!(t.len(), 2, "only the batch ending at 3 is committed");
        t.on_hw(Offset(8));
        assert_eq!(t.len(), 1, "a batch ending at 9 is not below HW 8");
        t.on_hw(Offset(9));
        assert_eq!(t.len(), 0);
        for i in 0..(MAX_PENDING as u64 + 10) {
            t.appended(Offset(10 + i));
        }
        assert_eq!(t.len(), MAX_PENDING);
        t.clear();
        assert_eq!(t.len(), 0);
    }
}
