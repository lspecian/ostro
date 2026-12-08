//! Oracle `la_rule` (12-03): every epoch in a partition's log starts with
//! `LeaderAnnounced { epoch: e, node_id }`, and `node_id` is the leader the committed
//! metadata log gave epoch `e` of that partition.
//!
//! Measured from an offline verified WAL scan and the committed meta log (`InitCluster`
//! gives epoch 0, accepted `SetPartitionLeader` / `ElectLeader` give later epochs; an
//! election to leader 0, i.e. offline, names nobody). A log that starts above offset 0 may
//! begin mid-epoch; its first epoch is checked only when it does start with an announcement.
//!
//! **Compacted meta logs (13-18, held for approval).** Every node's meta Raft log is compacted
//! into a snapshot every `snapshot_every` (10,000) applied entries and after a learner joins
//! (13-05), so the `ElectLeader` entries of early epochs
//! exist only in the snapshot state, which keeps each partition's *current* epoch and leader.
//! [`check_from`] / [`check_scan_from`] take that snapshot state: its partition record gives
//! the leader of the snapshot's epoch `S` (checked strictly), epochs `< S` that are not in
//! the remaining log were compacted and cannot be measured (skipped and counted, like the
//! mid-epoch rule), and every epoch `> S` must be in the log (strict, as before). An empty
//! snapshot state is the old rule exactly ([`check`], [`check_scan`]); it fails on any
//! compacted meta log whose snapshot epoch lies above a log's oldest retained epoch (the
//! seed-1741 10k campaign's false la_rule failure, 2026-12-07), so end-of-scenario checks use
//! [`check_all_from`].

use std::collections::BTreeMap;

use ostro_meta::{MetaCommand, MetaRecord, MetaResult, MetaState};
use ostro_types::command::decode_command;
use ostro_types::{Cmd, PartitionId};

use super::Report;
use super::disk::{LogScan, scan_partition};
use crate::harness::{DataDirView, MetaLogEntry};

/// The leader the committed meta log assigned to each epoch of partition `p`.
pub fn meta_leaders(p: PartitionId, meta_log: &[MetaLogEntry]) -> BTreeMap<u32, u64> {
    let mut out = BTreeMap::new();
    for e in meta_log {
        if !matches!(e.applied_result, MetaResult::Ok { .. }) {
            continue;
        }
        match &e.command {
            MetaCommand::InitCluster {
                node_id,
                partitions,
                ..
            } if p.0 < *partitions => {
                out.entry(0).or_insert(*node_id);
            }
            MetaCommand::SetPartitionLeader {
                partition,
                epoch,
                leader,
                ..
            }
            | MetaCommand::ElectLeader {
                partition,
                epoch,
                leader,
                ..
            } if *partition == p.0 => {
                out.insert(*epoch, *leader);
            }
            // 12-14: the bootstrap placement (epoch 0 -> 1) is a `Put(Partition)` CAS.
            MetaCommand::Put {
                record: MetaRecord::Partition(a),
                ..
            } if a.partition == p.0 && a.epoch > 0 => {
                out.insert(a.epoch, a.leader);
            }
            _ => {}
        }
    }
    out
}

/// The epochs of partition `p` the meta log continues from: `(snapshot epoch, its leader)`
/// from the snapshot state's partition record (`None`: no record, nothing compacted).
pub fn snapshot_leader(p: PartitionId, snapshot: &MetaState) -> Option<(u32, u64)> {
    snapshot
        .partition(p.0)
        .map(|a| (a.value.epoch, a.value.leader))
}

/// Scan `view`'s partition `p` and check the LA rule against `meta_log`.
pub fn check(view: &DataDirView, p: PartitionId, meta_log: &[MetaLogEntry]) -> Report {
    check_from(view, p, &MetaState::default(), meta_log)
}

/// [`check`] for a meta log that continues from `snapshot` (module docs).
pub fn check_from(
    view: &DataDirView,
    p: PartitionId,
    snapshot: &MetaState,
    meta_log: &[MetaLogEntry],
) -> Report {
    match scan_partition(view, p) {
        Ok(scan) => check_scan_from(&scan, snapshot, meta_log),
        Err(e) => {
            let mut r = Report::new("la_rule");
            r.violation(format!(
                "node {} partition {}: scan failed: {e}",
                view.node, p.0
            ));
            r
        }
    }
}

/// Violations listed per failing (node, partition) log by [`check_all_from`].
pub const PER_LOG: usize = 3;
/// Failing logs listed in detail by [`check_all_from`] (the rest are counted).
pub const MAX_LOGS: usize = 6;

/// [`check_from`] over every view and partition `0..partitions`, collecting every failing
/// (node, partition) log before failing instead of stopping at the first (2026-12-08). The
/// report leads with the totals (so a truncated [`Report::into_result`] detail keeps them),
/// then the first [`PER_LOG`] violations of the first [`MAX_LOGS`] failing logs.
pub fn check_all_from(
    views: &[DataDirView],
    partitions: u16,
    snapshot: &MetaState,
    meta_log: &[MetaLogEntry],
) -> Report {
    let mut failing: Vec<(u64, u16, Vec<String>)> = Vec::new();
    let mut checked = 0usize;
    for v in views {
        for p in 0..partitions {
            checked += 1;
            let r = check_from(v, PartitionId(p), snapshot, meta_log);
            if !r.is_ok() {
                failing.push((v.node, p, r.violations));
            }
        }
    }
    let mut report = Report::new("la_rule");
    if failing.is_empty() {
        return report;
    }
    let total: usize = failing.iter().map(|(_, _, v)| v.len()).sum();
    report.violation(format!(
        "{total} violations over {} of {checked} (node, partition) logs: {}",
        failing.len(),
        {
            let mut names: Vec<String> = failing
                .iter()
                .take(24)
                .map(|(n, p, v)| format!("node {n} p{p} ({})", v.len()))
                .collect();
            if failing.len() > 24 {
                names.push("…".to_owned());
            }
            names.join(", ")
        }
    ));
    for (n, p, v) in failing.iter().take(MAX_LOGS) {
        for x in v.iter().take(PER_LOG) {
            report.violation(x.clone());
        }
        if v.len() > PER_LOG {
            report.violation(format!(
                "node {n} partition {p}: … and {} more",
                v.len() - PER_LOG
            ));
        }
    }
    if failing.len() > MAX_LOGS {
        report.violation(format!(
            "… and {} more failing logs (listed in the totals above)",
            failing.len() - MAX_LOGS
        ));
    }
    report
}

/// [`check`] over an existing scan.
pub fn check_scan(scan: &LogScan, meta_log: &[MetaLogEntry]) -> Report {
    check_scan_from(scan, &MetaState::default(), meta_log)
}

/// [`check_scan`] for a meta log that continues from `snapshot` (module docs).
pub fn check_scan_from(scan: &LogScan, snapshot: &MetaState, meta_log: &[MetaLogEntry]) -> Report {
    let mut report = Report::new("la_rule");
    let p = scan.partition;
    let mut leaders = meta_leaders(p, meta_log);
    // The snapshot's own epoch is measured against its record; earlier epochs absent from
    // the log were compacted away.
    let compacted_below = match snapshot_leader(p, snapshot) {
        Some((e, leader)) => {
            leaders.entry(e).or_insert(leader);
            Some(e)
        }
        None => None,
    };
    let mut last_epoch = None;
    for r in &scan.records {
        if last_epoch == Some(r.epoch) {
            continue;
        }
        // A log starting above 0 (snapshot install) may begin mid-epoch: its first epoch's
        // announcement lies below the log start and cannot be measured here.
        let mid_epoch_start = last_epoch.is_none() && r.base.0 > 0;
        last_epoch = Some(r.epoch);
        let e = r.epoch.0;
        let at = format!(
            "node {} partition {} epoch {e} (offset {})",
            scan.node, p.0, r.base.0
        );
        let first = r.commands.first().map(|c| decode_command(c));
        let la = match first {
            Some(Ok(cmd)) => match cmd.cmd {
                Some(Cmd::LeaderAnnounced(la)) => la,
                _ if mid_epoch_start => continue,
                other => {
                    let kind = other.map_or("empty".to_owned(), |c| format!("{c:?}"));
                    let kind: String = kind.chars().take(40).collect();
                    report.violation(format!(
                        "{at}: first command is not LeaderAnnounced ({kind}…)"
                    ));
                    continue;
                }
            },
            Some(Err(err)) => {
                report.violation(format!("{at}: first command undecodable: {err}"));
                continue;
            }
            None => continue,
        };
        if la.epoch != e {
            report.violation(format!("{at}: LeaderAnnounced carries epoch {}", la.epoch));
        }
        match leaders.get(&e) {
            None if compacted_below.is_some_and(|s| e < s) => {}
            Some(&leader) if leader == la.node_id => {}
            Some(&leader) => report.violation(format!(
                "{at}: LeaderAnnounced by node {} but meta's leader for epoch {e} is node {leader}",
                la.node_id
            )),
            None => report.violation(format!(
                "{at}: LeaderAnnounced by node {} but the committed meta log has no leader for epoch {e}",
                la.node_id
            )),
        }
    }
    report
}
