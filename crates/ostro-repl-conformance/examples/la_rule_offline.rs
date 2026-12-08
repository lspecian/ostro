//! Offline LA-rule post-mortem of a kept tier-C cluster directory (2026-12-08).
//!
//! ```text
//! cargo run -p ostro-repl-conformance --example la_rule_offline -- <cluster_dir> [partitions]
//! ```
//!
//! `<cluster_dir>` holds `node<i>/meta` and `node<i>/wal` (the rest of a data dir is not
//! read, so copying those two off a campaign box is enough). Prints each node's meta store
//! (commit, snapshot index, replayed entries), then runs the end-of-scenario LA rule
//! ([`la_rule::check_all_from`]) against the meta log with the highest commit, plus the
//! compaction-unaware [`la_rule::check_scan`] per log for comparison: a log failing only
//! the latter holds epochs elected below the meta snapshot, not a protocol violation.

use std::path::{Path, PathBuf};

use ostro_repl_conformance::harness::DataDirView;
use ostro_repl_conformance::harness::inproc::{MetaLogDump, read_meta_log};
use ostro_repl_conformance::oracle::disk::scan_partition;
use ostro_repl_conformance::oracle::la_rule;
use ostro_types::PartitionId;

fn nodes(root: &Path) -> Vec<u64> {
    let mut out: Vec<u64> = std::fs::read_dir(root)
        .map(|rd| {
            rd.filter_map(Result::ok)
                .filter_map(|e| {
                    let name = e.file_name().into_string().ok()?;
                    let n = name.strip_prefix("node")?.parse().ok()?;
                    e.path().join("meta").is_dir().then_some(n)
                })
                .collect()
        })
        .unwrap_or_default();
    out.sort_unstable();
    out
}

fn main() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let root = PathBuf::from(
        args.next()
            .ok_or("usage: la_rule_offline <cluster_dir> [partitions]")?,
    );
    let partitions: u16 = match args.next() {
        Some(p) => p.parse().map_err(|e| format!("partitions: {e}"))?,
        None => 24,
    };
    let mut best: Option<MetaLogDump> = None;
    let mut views = Vec::new();
    for n in nodes(&root) {
        let dir = root.join(format!("node{n}"));
        match read_meta_log(&dir.join("meta")) {
            Ok(d) => {
                println!(
                    "node {n}: meta commit {} snapshot_index {} replayed entries {} (first {:?})",
                    d.commit,
                    d.snapshot_index,
                    d.entries.len(),
                    d.entries.first().map(|e| e.index)
                );
                if best.as_ref().is_none_or(|b| d.commit > b.commit) {
                    best = Some(d);
                }
            }
            Err(e) => println!("node {n}: meta unreadable: {e}"),
        }
        views.push(DataDirView { node: n, root: dir });
    }
    let best = best.ok_or("no readable meta log")?;
    println!(
        "meta log used: commit {} snapshot_index {}",
        best.commit, best.snapshot_index
    );
    let mut unaware = 0;
    for v in &views {
        for p in 0..partitions {
            let Ok(scan) = scan_partition(v, PartitionId(p)) else {
                continue;
            };
            let r = la_rule::check_scan(&scan, &best.entries);
            if !r.is_ok() {
                unaware += 1;
                let span = scan.records.first().zip(scan.records.last());
                println!(
                    "node {} p{p}: compaction-unaware check: {} violations (log epochs {:?}, snapshot epoch {:?})",
                    v.node,
                    r.violations.len(),
                    span.map(|(a, b)| (a.epoch.0, b.epoch.0)),
                    la_rule::snapshot_leader(PartitionId(p), &best.snapshot_state).map(|s| s.0)
                );
            }
        }
    }
    let report = la_rule::check_all_from(&views, partitions, &best.snapshot_state, &best.entries);
    println!("compaction-unaware failing logs: {unaware}; {report}");
    report.into_result().map_err(|f| f.detail)
}
