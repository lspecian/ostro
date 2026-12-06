//! Phase 13 (13-06): pure preferred-leader balancing (D-P13-12).
//!
//! The preferred leader of a partition is its first replica (the planner balances first
//! replicas, `plan.rs`). [`decide`] returns at most one move: a partition whose live,
//! in-ISR preferred replica is not leading, choosing the partition whose current leader
//! leads the most partitions (a node above `ceil(P / members) + 1` is therefore always
//! relieved first). Offline partitions (leader 0) are never moved; the handoff itself
//! (D-P13-13) re-checks the ISR. [`plan_moves`] repeats that choice on a simulation for a
//! bounded batch of moves (the controller's prompt pass after a rejoin, HA fix 2026-12).
//! No I/O, no clock.

use std::collections::{BTreeMap, BTreeSet};

/// One partition as the leader balancer sees it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LeaderObs {
    /// Partition.
    pub partition: u16,
    /// Replicas (the first is the preferred leader).
    pub replicas: Vec<u64>,
    /// Published ISR.
    pub isr: Vec<u64>,
    /// Current leader (0 = offline).
    pub leader: u64,
}

/// One preferred-leader handoff.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaderMove {
    /// Partition.
    pub partition: u16,
    /// New leader (the partition's preferred replica).
    pub to: u64,
}

/// At most one preferred-leader move over `parts` (`live` = live node ids, `members` =
/// number of Active members, used for the overload threshold `ceil(P / members) + 1`).
///
/// Candidates: leader ≠ 0, preferred ≠ leader, preferred live and in the published ISR.
/// Order: partitions led by an overloaded node first, then by the current leader's load
/// (descending), then by partition id. `None` when no candidate exists.
pub fn decide(parts: &[LeaderObs], live: &BTreeSet<u64>, members: usize) -> Option<LeaderMove> {
    decide_except(parts, live, members, &BTreeSet::new())
}

/// [`decide`] that never picks a partition in `skip` (a handoff of it is still running, or
/// its last attempt is too recent). Skipped partitions still count in every node's load.
pub fn decide_except(
    parts: &[LeaderObs],
    live: &BTreeSet<u64>,
    members: usize,
    skip: &BTreeSet<u16>,
) -> Option<LeaderMove> {
    let mut leads: BTreeMap<u64, usize> = BTreeMap::new();
    for p in parts.iter().filter(|p| p.leader != 0) {
        *leads.entry(p.leader).or_default() += 1;
    }
    let threshold = parts.len().div_ceil(members.max(1)) + 1;
    parts
        .iter()
        .filter(|p| !skip.contains(&p.partition))
        .filter_map(|p| {
            let pref = *p.replicas.first()?;
            let ok =
                p.leader != 0 && pref != p.leader && live.contains(&pref) && p.isr.contains(&pref);
            ok.then_some((p, pref))
        })
        .min_by_key(|(p, _)| {
            let load = leads.get(&p.leader).copied().unwrap_or(0);
            (load <= threshold, std::cmp::Reverse(load), p.partition)
        })
        .map(|(p, to)| LeaderMove {
            partition: p.partition,
            to,
        })
}

/// Up to `max` preferred-leader moves over `parts`, by repeated [`decide_except`] on the
/// simulated result (each move applied to the simulation before the next pick, so no
/// partition appears twice and the load order follows the moves already chosen). Partitions
/// in `skip` are never picked. An empty result with an empty `skip` means the leaders are
/// where the placement prefers them (every candidate is led by its preferred replica, or
/// that replica is not live / not in the ISR).
pub fn plan_moves(
    parts: &[LeaderObs],
    live: &BTreeSet<u64>,
    members: usize,
    skip: &BTreeSet<u16>,
    max: usize,
) -> Vec<LeaderMove> {
    let mut sim = parts.to_vec();
    let mut out = Vec::new();
    while out.len() < max {
        let Some(m) = decide_except(&sim, live, members, skip) else {
            break;
        };
        out.push(m);
        if let Some(p) = sim.iter_mut().find(|p| p.partition == m.partition) {
            p.leader = m.to;
        }
    }
    out
}

/// Leaders per node over `parts` (offline partitions, leader 0, are not counted).
pub fn leader_counts(parts: &[LeaderObs]) -> BTreeMap<u64, usize> {
    let mut leads: BTreeMap<u64, usize> = BTreeMap::new();
    for p in parts.iter().filter(|p| p.leader != 0) {
        *leads.entry(p.leader).or_default() += 1;
    }
    leads
}

/// Partition → (replicas, current leader); returns at most `max_moves` `(partition, to)`
/// handoffs towards the preferred leader (first replica), each to a live preferred replica,
/// by repeated [`decide`] on the simulated result. The caller passes partitions whose
/// preferred replica is in the published ISR (or uses [`decide`] with the ISR); the handoff
/// refuses a target outside the ISR anyway (D-P13-13).
pub fn preferred_leader_moves(
    partitions: &[(u16, Vec<u64>, u64)],
    live: &[u64],
    max_moves: usize,
) -> Vec<(u16, u64)> {
    let live: BTreeSet<u64> = live.iter().copied().collect();
    let members = live.len();
    let mut parts: Vec<LeaderObs> = partitions
        .iter()
        .map(|(p, replicas, leader)| LeaderObs {
            partition: *p,
            replicas: replicas.clone(),
            isr: replicas.clone(),
            leader: *leader,
        })
        .collect();
    let mut out = Vec::new();
    while out.len() < max_moves {
        let Some(m) = decide(&parts, &live, members) else {
            break;
        };
        out.push((m.partition, m.to));
        if let Some(p) = parts.iter_mut().find(|p| p.partition == m.partition) {
            p.leader = m.to;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obs(partition: u16, replicas: &[u64], isr: &[u64], leader: u64) -> LeaderObs {
        LeaderObs {
            partition,
            replicas: replicas.to_vec(),
            isr: isr.to_vec(),
            leader,
        }
    }

    /// Node 3 came back: its three preferred partitions are led by 1 and 2. A batch of two
    /// relieves the most loaded node first, never repeats a partition and respects `skip`.
    #[test]
    fn plan_moves_batches_and_skips() {
        let parts = vec![
            obs(0, &[1, 2, 3], &[1, 2, 3], 1),
            obs(1, &[2, 3, 1], &[1, 2, 3], 2),
            obs(2, &[3, 1, 2], &[1, 2, 3], 1),
            obs(3, &[1, 2, 3], &[1, 2, 3], 1),
            obs(4, &[2, 3, 1], &[1, 2, 3], 2),
            obs(5, &[3, 1, 2], &[1, 2, 3], 2),
            obs(6, &[3, 1, 2], &[1, 2, 3], 1),
        ];
        let live: BTreeSet<u64> = [1, 2, 3].into();
        let m = plan_moves(&parts, &live, 3, &BTreeSet::new(), 2);
        assert_eq!(
            m,
            vec![
                LeaderMove {
                    partition: 2,
                    to: 3
                },
                LeaderMove {
                    partition: 5,
                    to: 3
                }
            ],
            "node 1 (4 leaders) first, then node 2 (3)"
        );
        let all = plan_moves(&parts, &live, 3, &BTreeSet::new(), 10);
        assert_eq!(all.len(), 3, "{all:?}");
        let skip: BTreeSet<u16> = [2].into();
        let m = plan_moves(&parts, &live, 3, &skip, 10);
        assert!(m.iter().all(|m| m.partition != 2), "{m:?}");
        assert_eq!(m.len(), 2);
        // Not in the ISR, or not live: never a target.
        let mut lagging = parts.clone();
        for p in &mut lagging {
            p.isr.retain(|n| *n != 3);
        }
        assert!(plan_moves(&lagging, &live, 3, &BTreeSet::new(), 10).is_empty());
        let two: BTreeSet<u64> = [1, 2].into();
        assert!(plan_moves(&parts, &two, 2, &BTreeSet::new(), 10).is_empty());
        let counts = leader_counts(&parts);
        assert_eq!(counts.get(&1), Some(&4));
        assert_eq!(counts.get(&2), Some(&3));
    }
}
