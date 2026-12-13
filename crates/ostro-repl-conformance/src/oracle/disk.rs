//! Oracle `disk` (12-03): acknowledged ⇒ on disk on at least `min_insync` nodes.
//!
//! [`scan_partition`] is the measured read every log oracle shares: an offline, read-only,
//! verified scan of one node's partition WAL (`<data>/wal/p/<pid>/wal_<pid>_<seg>.log`) with
//! the same per-record checks as `ostro_log::recovery` (frame CRC, envelope CRC32C,
//! partition, contiguous offsets, non-decreasing epochs, via `ostro_log::verify_record`). It
//! never opens the log, never cuts a tail and never asks the process: the scan stops at the
//! first record that does not verify, and that point is the node's measured durable end. On
//! a running node a record still being written stops the scan the same way (best effort).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use ostro_log::ostro_wal::WalRecord;
use ostro_log::ostro_wal::truncate::{RECORD_HEADER_LEN, declared_record_size};
use ostro_log::recovery::{list_segments, segment_dir};
use ostro_log::verify_record;
use ostro_partition::query::run_record;
use ostro_partition::store::{PartitionStore, StoreConfig, state_dir};
use ostro_types::command::decode_command;
use ostro_types::{Cmd, Epoch, Offset, PartitionCount, PartitionId, RunId};
use tempfile::TempDir;

use super::Report;
use crate::harness::DataDirView;
use crate::harness::inproc::Ack;

/// One verified WAL record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScannedRecord {
    /// First offset.
    pub base: Offset,
    /// Offset just past the last command.
    pub end: Offset,
    /// Leader epoch that wrote it.
    pub epoch: Epoch,
    /// The stored OSTR envelope, byte for byte.
    pub envelope: Bytes,
    /// Its commands, in offset order.
    pub commands: Vec<Bytes>,
}

/// One node's verified partition log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogScan {
    /// Node id.
    pub node: u64,
    /// Partition.
    pub partition: PartitionId,
    /// Verified records, in offset order.
    pub records: Vec<ScannedRecord>,
    /// Why the scan stopped before the end of the files (`None` = everything verified).
    pub stopped: Option<String>,
}

impl LogScan {
    /// End of the last verified record (the measured durable end); `None` when empty.
    pub fn durable_end(&self) -> Option<Offset> {
        self.records.last().map(|r| r.end)
    }

    /// Every `(offset, command)` pair.
    pub fn commands(&self) -> impl Iterator<Item = (Offset, &Bytes)> {
        self.records.iter().flat_map(|r| {
            r.commands
                .iter()
                .enumerate()
                .map(move |(i, c)| (r.base + i as u64, c))
        })
    }

    /// Base offset of the first verified record (`None` when empty). A value above 0 means
    /// retention has trimmed this copy below that offset.
    pub fn log_start(&self) -> Option<Offset> {
        self.records.first().map(|r| r.base)
    }

    /// Whether retention has trimmed this copy (its first verified record starts above 0).
    pub fn is_trimmed(&self) -> bool {
        self.log_start().is_some_and(|o| o.0 > 0)
    }

    /// Whether the log holds a `StartRun` for `run`.
    pub fn has_start_run(&self, run: &RunId) -> bool {
        self.commands().any(|(_, c)| {
            matches!(decode_command(c), Ok(cmd) if matches!(&cmd.cmd, Some(Cmd::StartRun(s)) if s.run_id == run.as_bytes()))
        })
    }
}

/// The run ids of every `StartRun` command in `scan` ([`LogScan::has_start_run`] for all runs
/// at once).
pub fn start_run_ids(scan: &LogScan) -> BTreeSet<Vec<u8>> {
    scan.commands()
        .filter_map(|(_, c)| match decode_command(c) {
            Ok(cmd) => match cmd.cmd {
                Some(Cmd::StartRun(s)) => Some(s.run_id),
                _ => None,
            },
            Err(_) => None,
        })
        .collect()
}

/// Offline verified scan of `view`'s partition `p` (see the module docs).
pub fn scan_partition(view: &DataDirView, p: PartitionId) -> Result<LogScan, String> {
    scan_wal_dir(view.node, &view.root.join("wal"), p)
}

/// [`scan_partition`] over an explicit WAL dir.
pub fn scan_wal_dir(node: u64, wal_dir: &Path, p: PartitionId) -> Result<LogScan, String> {
    let dir = segment_dir(wal_dir, p);
    let segs = list_segments(&dir, p).map_err(|e| format!("list {}: {e}", dir.display()))?;
    let mut out = LogScan {
        node,
        partition: p,
        records: Vec::new(),
        stopped: None,
    };
    let mut next: Option<Offset> = None;
    let mut last_epoch: Option<Epoch> = None;
    'segs: for (_, path) in segs {
        let buf = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("read {}: {e}", path.display())),
        };
        let mut pos = 0usize;
        while pos < buf.len() {
            let stop = |why: String| format!("{} byte {pos}: {why}", path.display());
            let rest = &buf[pos..];
            if rest.len() < RECORD_HEADER_LEN {
                out.stopped = Some(stop("incomplete record header".into()));
                break 'segs;
            }
            let Some(len) = declared_record_size(rest).filter(|l| *l <= rest.len()) else {
                out.stopped = Some(stop("incomplete or unparseable record".into()));
                break 'segs;
            };
            let rec = match WalRecord::from_bytes(&rest[..len]) {
                Ok(r) => r,
                Err(e) => {
                    out.stopped = Some(stop(format!("unparseable record: {e}")));
                    break 'segs;
                }
            };
            let expect = match next {
                Some(n) => n,
                None => match Offset::from_i64(rec.get_base_offset()) {
                    Some(o) => o,
                    None => {
                        out.stopped = Some(stop("negative base offset".into()));
                        break 'segs;
                    }
                },
            };
            let batch = match verify_record(&rec, expect, p) {
                Ok(b) => b,
                Err(c) => {
                    out.stopped = Some(stop(format!(
                        "record at {} fails verification: {c}",
                        expect.0
                    )));
                    break 'segs;
                }
            };
            if last_epoch.is_some_and(|e| batch.epoch < e) {
                out.stopped = Some(stop(format!("epoch regression to {}", batch.epoch.0)));
                break 'segs;
            }
            let WalRecord::V2 { canonical_data, .. } = &rec else {
                out.stopped = Some(stop("not a V2 record".into()));
                break 'segs;
            };
            last_epoch = Some(batch.epoch);
            next = Some(batch.end());
            out.records.push(ScannedRecord {
                base: batch.base,
                end: batch.end(),
                epoch: batch.epoch,
                envelope: Bytes::copy_from_slice(canonical_data),
                commands: batch.commands,
            });
            pos += len;
        }
    }
    Ok(out)
}

/// For every acknowledged run, at least `min_insync` nodes' verified WAL of its partition
/// holds its `StartRun` command (below that node's measured durable end, by construction of
/// the scan). Violations name the run id, partition and the nodes that have it.
pub fn acked_on_disk(views: &[DataDirView], acks: &[Ack], min_insync: usize) -> Report {
    acked_on_disk_with(views, acks, min_insync, |_, _, _| false)
}

/// [`acked_on_disk`] with the trimmed-log rule (user-approved 2026-11-23, recorded in
/// 12-DECISIONS): a node counts as holding an acknowledged run if its verified WAL holds the
/// run's `StartRun` (exactly as in [`acked_on_disk`]), or — only when that node's WAL has
/// been trimmed by retention ([`LogScan::is_trimmed`]) — if `in_state(node, partition, run)`
/// finds the run's record in that node's checkpointed state store.
///
/// Soundness: a state store only holds what was applied from the log, so a run present in
/// state but absent from a contiguous trimmed WAL was applied below the WAL's start, and
/// retention only deletes segments covered by a durable checkpoint and the oldest snapshot.
/// An untrimmed copy never consults `in_state`.
pub fn acked_on_disk_with(
    views: &[DataDirView],
    acks: &[Ack],
    min_insync: usize,
    in_state: impl Fn(u64, PartitionId, &RunId) -> bool,
) -> Report {
    let partitions: BTreeSet<u16> = acks.iter().map(|a| a.partition).collect();
    let mut scans = Vec::new();
    let mut scan_errors = Vec::new();
    for v in views {
        for p in &partitions {
            match scan_partition(v, PartitionId(*p)) {
                Ok(s) => scans.push(s),
                Err(e) => {
                    scan_errors.push(format!("node {} partition {p}: scan failed: {e}", v.node))
                }
            }
        }
    }
    let mut report = Report::new("disk");
    for e in scan_errors {
        report.violation(e);
    }
    report
        .violations
        .extend(acked_on_scans(&scans, acks, min_insync, in_state).violations);
    report
}

/// The core of [`acked_on_disk_with`] over already-scanned logs (pure; used by the oracle
/// self-tests to model trimmed copies exactly).
///
/// For each ack the WAL evidence (every copy's decoded `StartRun` set) is counted first;
/// `in_state` is consulted only while the run still has fewer than `min_insync` holders,
/// one trimmed copy at a time, and no further once `min_insync` is reached (p13-incr-oracle,
/// user-approved 2026-12-13: same property, fewer state-store probes). A violation has
/// consulted every copy, so it names every holder, exactly as before.
pub fn acked_on_scans(
    scans: &[LogScan],
    acks: &[Ack],
    min_insync: usize,
    in_state: impl Fn(u64, PartitionId, &RunId) -> bool,
) -> Report {
    let mut report = Report::new("disk");
    // The StartRun ids of each scan, decoded once (12-17: the per-ack `has_start_run` scan
    // was quadratic in the log length for campaign-sized ack logs; same answer).
    let started: Vec<BTreeSet<Vec<u8>>> = scans.iter().map(start_run_ids).collect();
    for a in acks {
        let run: RunId = match a.run_id.parse() {
            Ok(r) => r,
            Err(e) => {
                report.violation(format!("acked run id {} does not parse: {e}", a.run_id));
                continue;
            }
        };
        let copies: Vec<usize> = (0..scans.len())
            .filter(|i| scans[*i].partition.0 == a.partition)
            .collect();
        // Scan indexes holding the run: WAL evidence first, then trimmed copies' stores.
        let mut held: Vec<usize> = copies
            .iter()
            .copied()
            .filter(|i| started[*i].contains(run.as_bytes().as_slice()))
            .collect();
        for &i in &copies {
            if held.len() >= min_insync {
                break;
            }
            let s = &scans[i];
            if !held.contains(&i) && s.is_trimmed() && in_state(s.node, s.partition, &run) {
                held.push(i);
            }
        }
        if held.len() < min_insync {
            held.sort_unstable();
            let holders: Vec<u64> = held.iter().map(|i| scans[*i].node).collect();
            report.violation(format!(
                "acked run {} (partition {}) is on disk on {} node(s) {holders:?} < min_insync {min_insync}",
                a.run_id,
                a.partition,
                holders.len()
            ));
        }
    }
    report
}

/// Which acknowledgements an incremental disk check covers (p13-incr-oracle, user-approved
/// 2026-12-13). The ack log only grows (index `i` is always the same ack). Each
/// [`select`](Self::select) returns every ack added since the previous selection plus a
/// window of at most `window` older ones that walks through all older acks and wraps, so
/// every ack is re-checked once per lap. A full check ([`select_all`](Self::select_all))
/// covers everything and marks it seen.
#[derive(Clone, Debug)]
pub struct AckWindow {
    window: usize,
    /// Acks `[0, seen)` were selected as new at least once.
    seen: usize,
    /// Next older ack the rotating window starts at.
    cursor: usize,
}

/// One [`AckWindow`] selection: index ranges into the ack log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AckSelection {
    /// Acks added since the previous selection.
    pub new: std::ops::Range<usize>,
    /// The rotating sample of older acks (two ranges when it wraps).
    pub old: Vec<std::ops::Range<usize>>,
}

impl AckSelection {
    /// Number of new acks.
    pub fn new_count(&self) -> usize {
        self.new.len()
    }

    /// Number of older acks re-checked.
    pub fn old_count(&self) -> usize {
        self.old.iter().map(|r| r.len()).sum()
    }

    /// Every selected index, ascending.
    pub fn indexes(&self) -> impl Iterator<Item = usize> + '_ {
        self.old.iter().cloned().flatten().chain(self.new.clone())
    }

    /// The selected acks of `acks` (the log the selection was made over).
    pub fn pick(&self, acks: &[Ack]) -> Vec<Ack> {
        self.indexes().map(|i| acks[i].clone()).collect()
    }

    /// `"N new + M older [a..b)"` for logs.
    pub fn describe(&self) -> String {
        format!(
            "{} new [{}..{}) + {} older {:?}",
            self.new_count(),
            self.new.start,
            self.new.end,
            self.old_count(),
            self.old
        )
    }
}

impl AckWindow {
    /// A window re-checking at most `window` older acks per selection.
    pub fn new(window: usize) -> Self {
        Self {
            window,
            seen: 0,
            cursor: 0,
        }
    }

    /// The next incremental selection over an ack log of `len` acks.
    pub fn select(&mut self, len: usize) -> AckSelection {
        let older = self.seen.min(len);
        let new = older..len;
        let mut old = Vec::new();
        let take = self.window.min(older);
        if take > 0 {
            let start = self.cursor % older;
            let end = start + take;
            if end <= older {
                old.push(start..end);
            } else {
                old.push(0..end - older);
                old.push(start..older);
            }
            self.cursor = end % older;
        }
        self.seen = len;
        AckSelection { new, old }
    }

    /// A full selection over `len` acks (every ack; all marked seen).
    pub fn select_all(&mut self, len: usize) -> AckSelection {
        self.seen = len;
        AckSelection {
            new: 0..len,
            old: Vec::new(),
        }
    }
}

/// Attempts at taking an openable copy of a running node's state store.
const COPY_ATTEMPTS: usize = 3;

/// Copy a fjall state dir (`from` may belong to a running node) to `to`. Files directly
/// under a `tables` or `blobs` dir are hard-linked instead of copied when possible:
/// lsm-tree creates those files once under a fresh id (`File::create_new`), never writes
/// to them afterwards and only ever unlinks them, so a link sees exactly the bytes a copy
/// would and the node never observes the copy (a copy's own recovery or compaction only
/// unlinks its links and creates new files). Everything else (journals, which fjall
/// appends to and truncates on recovery, version files, the `lock` file, whose lock is
/// per inode) is copied. A file removed by the live node between listing and copy or link
/// is skipped (as `copy_dir` does); a link that fails otherwise (another filesystem) falls
/// back to a copy.
fn copy_state_dir(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    let immutable = from
        .file_name()
        .is_some_and(|n| n == "tables" || n == "blobs");
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let dst = to.join(entry.file_name());
        if ty.is_dir() {
            copy_state_dir(&entry.path(), &dst)?;
        } else if ty.is_file() {
            let res = if immutable {
                match std::fs::hard_link(entry.path(), &dst) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                        std::fs::copy(entry.path(), &dst).map(|_| ())
                    }
                    r => r,
                }
            } else {
                std::fs::copy(entry.path(), &dst).map(|_| ())
            };
            match res {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

/// An opened copy of one store (the store is dropped before its temp dir).
type StoreCopy = (PartitionStore, TempDir);

/// The state-store probe [`acked_on_disk_with`] takes, for data dirs of nodes that may be
/// running (tier C: the trimmed-log rule applied to the cluster campaign and the tier-C final
/// checks, user-approved 2026-11-24, D-P12-28). The first time a `(node, partition)` is asked
/// about, that node's `<data>/state/pNNNN` is copied to a temp dir (immutable table files
/// hard-linked, see `copy_state_dir`) and opened there (as [`super::standby::measure`]
/// does): the node's own store is never opened, written or locked. A store that does not exist or cannot be copied or opened holds nothing (the run
/// then needs evidence elsewhere) and is listed by [`StateStoreCopies::errors`]. The probe
/// is consulted only for trimmed copies ([`acked_on_scans`]); it does not change the rule.
pub struct StateStoreCopies {
    roots: BTreeMap<u64, PathBuf>,
    count: PartitionCount,
    opened: RefCell<BTreeMap<(u64, u16), Result<StoreCopy, String>>>,
}

impl StateStoreCopies {
    /// A probe over `views` (stores of a cluster with `count` partitions).
    pub fn new(views: &[DataDirView], count: PartitionCount) -> Self {
        Self {
            roots: views.iter().map(|v| (v.node, v.root.clone())).collect(),
            count,
            opened: RefCell::new(BTreeMap::new()),
        }
    }

    fn open_copy(&self, node: u64, p: PartitionId) -> Result<StoreCopy, String> {
        let root = self
            .roots
            .get(&node)
            .ok_or_else(|| format!("node {node}: no data dir"))?;
        let src = state_dir(root, p);
        if !src.is_dir() {
            return Err(format!("{} does not exist", src.display()));
        }
        // The copy is taken while the node may be flushing or compacting, so its files can
        // be mutually inconsistent (a version naming a table created after the listing, or
        // one compacted away before it). Such a copy fails to open; take a fresh one.
        let mut last = String::new();
        for _ in 0..COPY_ATTEMPTS {
            // Next to the data dir when possible: same filesystem, so tables can be linked.
            let tmp = root
                .parent()
                .and_then(|d| {
                    tempfile::Builder::new()
                        .prefix(".disk-oracle-state-")
                        .tempdir_in(d)
                        .ok()
                })
                .map_or_else(tempfile::tempdir, Ok)
                .map_err(|e| format!("tempdir: {e}"))?;
            copy_state_dir(&src, &state_dir(tmp.path(), p))
                .map_err(|e| format!("copy {}: {e}", src.display()))?;
            match PartitionStore::open(tmp.path(), p, self.count, &StoreConfig::default()) {
                Ok((store, _)) => return Ok((store, tmp)),
                Err(e) => last = format!("open copy of {}: {e}", src.display()),
            }
        }
        Err(last)
    }

    /// Whether `node`'s state store of `p` holds `run`'s record (decoded, as
    /// `PartitionHandle::read_run` reads it in tier B).
    pub fn has_run(&self, node: u64, p: PartitionId, run: &RunId) -> bool {
        let mut opened = self.opened.borrow_mut();
        let entry = opened
            .entry((node, p.0))
            .or_insert_with(|| self.open_copy(node, p));
        match entry {
            Ok((store, _)) => matches!(run_record(&store.reader(), run), Ok(Some(_))),
            Err(_) => false,
        }
    }

    /// The stores that could not be probed (`node N partition P: why`).
    pub fn errors(&self) -> Vec<String> {
        self.opened
            .borrow()
            .iter()
            .filter_map(|((n, p), r)| {
                r.as_ref()
                    .err()
                    .map(|e| format!("node {n} partition {p}: state probe: {e}"))
            })
            .collect()
    }
}

/// [`acked_on_disk_with`] with a [`StateStoreCopies`] probe over `views` (tier C). When the
/// report fails, stores that could not be probed are appended to it as context.
pub fn acked_on_disk_copies(
    views: &[DataDirView],
    acks: &[Ack],
    min_insync: usize,
    count: PartitionCount,
) -> Report {
    let probe = StateStoreCopies::new(views, count);
    let mut report = acked_on_disk_with(views, acks, min_insync, |n, p, r| probe.has_run(n, p, r));
    if !report.is_ok() {
        report.violations.extend(probe.errors());
    }
    report
}
