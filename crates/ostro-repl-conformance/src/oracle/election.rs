//! Oracle `election` (12-03, B1/B4): leadership changes stay inside the published ISR.
//!
//! The committed metadata log is replayed independently over a fresh `MetaState` (or the
//! snapshot state the log continues from), so every check sees the ISR that was published
//! at the entry's log position. Flagged, whether apply accepted or rejected the entry (what
//! was proposed matters, not only what took effect):
//!
//! - (a) an `ElectLeader` whose leader is not in the reference ISR (leader 0 = offline
//!   excepted), whose new ISR is not a subset of the reference ISR, or (leader != 0) whose
//!   new ISR is empty; also an `ElectLeader` for a partition with no record. The reference
//!   ISR is:
//!   - for an entry apply accepts, or rejects with any verdict other than `StaleVersion`:
//!     the ISR published at the entry's log position (strict);
//!   - for an entry apply rejects with `StaleVersion` (a lost CAS; user-approved
//!     2026-12-15): the ISR that was published while the partition's `isr_version` equalled
//!     the entry's `expected_isr_version`, i.e. the ISR the proposer built it from.
//!     Concurrent proposers on different nodes race: a proposal built at version v can be
//!     ordered after an `AlterIsr` that bumps to v+1, and apply rejects it harmlessly. The
//!     replay records, per partition, the last ISR published at each `isr_version` (a
//!     bootstrap placement or `SetPartitionLeader` can change the ISR without bumping the
//!     version; the latest one counts). A version never published in the replayed history
//!     (above every version seen, or a gap) is flagged ("never published"). A version older
//!     than the snapshot the log continues from cannot be resolved and falls back to the
//!     strict check;
//! - (b) any `Put(Partition)` other than the one bootstrap placement of a partition (epoch
//!   0 → 1);
//! - (c) any `SetPartitionLeader` after cluster bootstrap (the first bootstrap placement or
//!   `ElectLeader` in the log). An RF=1 log that never bootstraps a replicated cluster keeps
//!   using `SetPartitionLeader` and is not flagged.
//!
//! **Compacted meta logs (13-18, held for approval).** A log that continues from a snapshot
//! taken after the cluster bootstrapped no longer holds the bootstrap placement. The replay
//! then seeds "placed" with every partition the snapshot holds at epoch >= 1 and
//! "bootstrapped" when one of them has more than one replica (a replicated bootstrap; an
//! RF=1 `SetPartitionLeader` log keeps one replica and stays unflagged), so a later
//! `SetPartitionLeader` (c) or a second placement (b) is flagged as it would be on the full
//! log.

use std::collections::{BTreeMap, BTreeSet};

use ostro_meta::{MetaCommand, MetaKey, MetaRecord, MetaResult, MetaState};

use super::Report;
use crate::harness::MetaLogEntry;

fn subset(a: &[u64], b: &[u64]) -> bool {
    a.iter().all(|x| b.contains(x))
}

/// Per partition, the last ISR published at each `isr_version` seen by the replay, plus the
/// snapshot's version (older versions predate the replayed window).
#[derive(Default)]
struct IsrHistory {
    published: BTreeMap<u16, BTreeMap<u64, Vec<u64>>>,
    floor: BTreeMap<u16, u64>,
}

impl IsrHistory {
    fn seeded(initial: &MetaState) -> Self {
        let mut h = Self::default();
        for a in initial.partitions() {
            h.floor.insert(a.value.partition, a.value.isr_version);
        }
        h.record(initial);
        h
    }

    fn reference(&self, partition: u16, version: u64) -> Reference {
        if let Some(isr) = self.published.get(&partition).and_then(|m| m.get(&version)) {
            return Reference::Built(isr.clone());
        }
        match self.floor.get(&partition) {
            Some(floor) if version < *floor => Reference::Predates,
            _ => Reference::NeverPublished,
        }
    }

    fn record(&mut self, state: &MetaState) {
        for a in state.partitions() {
            self.published
                .entry(a.value.partition)
                .or_default()
                .insert(a.value.isr_version, a.value.isr.clone());
        }
    }
}

/// The ISR a rejected-stale election is judged against (module docs).
enum Reference {
    /// The ISR published at `expected_isr_version`.
    Built(Vec<u64>),
    /// Older than the snapshot: strict check against the log-position ISR.
    Predates,
    /// The version was never published for the partition.
    NeverPublished,
}

/// [`isr_only_from`] over a log that starts at index 1 (no snapshot).
pub fn isr_only(meta_log: &[MetaLogEntry]) -> Report {
    isr_only_from(MetaState::default(), meta_log)
}

/// Replay `meta_log` over `initial` (the snapshot state the log continues from) and flag
/// every violation (module docs).
pub fn isr_only_from(initial: MetaState, meta_log: &[MetaLogEntry]) -> Report {
    let mut report = Report::new("election");
    let mut placed: BTreeSet<u16> = initial
        .partitions()
        .filter(|a| a.value.epoch >= 1)
        .map(|a| a.value.partition)
        .collect();
    let mut bootstrapped = initial
        .partitions()
        .any(|a| a.value.epoch >= 1 && a.value.replicas.len() > 1);
    let mut history = IsrHistory::seeded(&initial);
    let mut state = initial;
    for e in meta_log {
        let at = format!("meta index {}", e.index);
        // The checks read the partition record before the entry; the verdict is recomputed
        // here, independently of the recorded one.
        let touched = match &e.command {
            MetaCommand::ElectLeader { partition, .. } => Some(*partition),
            MetaCommand::Put {
                key: MetaKey::Partition(p),
                ..
            } => Some(*p),
            _ => None,
        };
        let before = touched.and_then(|p| state.partition(p).map(|v| v.value.clone()));
        let result = state.apply(e.index, e.command.clone());
        match &e.command {
            MetaCommand::ElectLeader {
                partition,
                epoch,
                leader,
                isr,
                expected_isr_version,
                ..
            } => {
                match before {
                    None => report.violation(format!(
                        "{at}: ElectLeader for partition {partition} which has no record ({:?})",
                        e.applied_result
                    )),
                    Some(cur) => {
                        let verdict = format!("{:?}", e.applied_result);
                        let reference = if matches!(result, MetaResult::StaleVersion { .. }) {
                            history.reference(*partition, *expected_isr_version)
                        } else {
                            Reference::Predates
                        };
                        let judged = match reference {
                            Reference::Built(published) => Some((
                                published,
                                format!(
                                    "the ISR published at isr_version {expected_isr_version} it was built from"
                                ),
                            )),
                            Reference::Predates => {
                                Some((cur.isr.clone(), "the published ISR".to_string()))
                            }
                            Reference::NeverPublished => {
                                report.violation(format!(
                                    "{at}: ElectLeader partition {partition} epoch {epoch} built from isr_version {expected_isr_version}, never published (current isr_version {}, ISR {:?}; apply: {verdict})",
                                    cur.isr_version, cur.isr
                                ));
                                None
                            }
                        };
                        if let Some((published, which)) = judged {
                            if *leader != 0 && !published.contains(leader) {
                                report.violation(format!(
                                    "{at}: ElectLeader partition {partition} epoch {epoch} elects node {leader} outside {which} {published:?} (apply: {verdict})"
                                ));
                            }
                            if !subset(isr, &published) {
                                report.violation(format!(
                                    "{at}: ElectLeader partition {partition} epoch {epoch} sets ISR {isr:?}, not a subset of {which} {published:?} (apply: {verdict})"
                                ));
                            }
                        }
                        if *leader != 0 && isr.is_empty() {
                            report.violation(format!(
                                "{at}: ElectLeader partition {partition} epoch {epoch} elects node {leader} with an empty ISR (apply: {verdict})"
                            ));
                        }
                    }
                }
                bootstrapped = true;
            }
            MetaCommand::Put {
                key: MetaKey::Partition(p),
                record,
                ..
            } => {
                let cur_epoch = before.map(|v| v.epoch);
                let new_epoch = match record {
                    MetaRecord::Partition(a) => Some(a.epoch),
                    _ => None,
                };
                let bootstrap =
                    !placed.contains(p) && cur_epoch.unwrap_or(0) == 0 && new_epoch == Some(1);
                if bootstrap {
                    placed.insert(*p);
                    bootstrapped = true;
                } else {
                    report.violation(format!(
                        "{at}: Put(Partition {p}) epoch {cur_epoch:?} -> {new_epoch:?} is not the bootstrap placement (apply: {:?})",
                        e.applied_result
                    ));
                }
            }
            MetaCommand::SetPartitionLeader {
                partition, epoch, ..
            } if bootstrapped => {
                report.violation(format!(
                    "{at}: SetPartitionLeader partition {partition} epoch {epoch} after cluster bootstrap (apply: {:?})",
                    e.applied_result
                ));
            }
            _ => {}
        }
        if matches!(result, MetaResult::Ok { .. }) {
            history.record(&state);
        }
    }
    report
}
