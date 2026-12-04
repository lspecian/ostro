//! p12-seed1741 regression: a metadata fsync stall on the meta leader does not demote the
//! partitions it leads.
//!
//! The 10,000-fault Phase 12 campaign (seed 1741) lost availability twice the same way. Under
//! host I/O contention every node's metadata Raft fsyncs stalled for seconds at a time. The
//! self-demotion watchdog read the contact age, which the meta Raft loop refreshes, and every
//! node, the meta leader included (it refreshes its own contact on every loop cycle), lost
//! "contact" during each stall and stepped down from every partition it led. Contact back cost
//! each of them a fresh term (two metadata commits, ~30 s each at the time) plus an ISR
//! re-expansion, and the next stall cut the takeover off again. No partition was led for
//! minutes, and the campaign failed its 90 s availability bound.
//!
//! Here every meta fsync of the in-process cluster sleeps (`meta::fsync`, process-global like a
//! shared disk) while the meta leader proposes a few metadata no-ops. The meta leader's driver
//! is stuck for longer than `session_timeout` again and again. Its partitions must stay led at
//! their epoch throughout, and no fresh term may follow. Before the fix the watchdog demoted
//! them within the first stall.
//!
//! Run with `--features failpoints -- --test-threads=1` (the fail registry is process-global).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

#[path = "common/p12_cluster.rs"]
mod p12;

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use ostro_meta::{MetaCommand, MetaKey};
use ostro_partition::PartitionRole;
use ostro_server::ServerHandle;
use ostro_server::config::FriendlyDuration;
use ostro_types::{Epoch, PartitionId};
use p12::*;

const P: u16 = 3;
/// Each meta fsync (log append, state file) sleeps this long: twice `session_timeout`.
const STALL_MS: u64 = 1200;
const WRITES: usize = 3;

fn role(h: &ServerHandle, p: u16) -> Option<PartitionRole> {
    h.node().role(PartitionId(p)).map(|r| *r.borrow())
}

/// Every partition led, at full ISR, and its leader's role says so.
fn healthy(hs: &[ServerHandle]) -> bool {
    let rows = assignments(&hs[0]);
    rows.len() == usize::from(P)
        && rows.iter().all(|(p, epoch, leader, replicas, isr)| {
            *leader != 0
                && isr.len() == replicas.len()
                && hs.iter().any(|h| {
                    h.meta().node_id() == *leader
                        && role(h, *p)
                            == Some(PartitionRole::Leader {
                                epoch: Epoch(*epoch),
                            })
                })
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn meta_fsync_stalls_do_not_demote_the_meta_leaders_partitions() {
    let d = tmp();
    let mut cfgs = static_cluster(d.path(), 3, P, "p12-meta-stall");
    for c in &mut cfgs {
        // The campaign's tier-C timeout; the stalls below are twice as long.
        c.replication.session_timeout = FriendlyDuration::from_millis(600);
        // Election timeout 4-8 s: no stall below (at most two fsyncs in one cycle) starts a
        // metadata election, so the meta leader stays put and only the watchdog is tested.
        c.replication.meta_election_tick = 40;
    }
    let hs = start_all(&cfgs).await;
    assert!(
        eventually(Duration::from_secs(90), || healthy(&hs)).await,
        "cluster never healthy: {:?}",
        assignments(&hs[0])
    );
    let ml = hs
        .iter()
        .position(|h| h.meta().raft().status().is_leader)
        .expect("a meta leader");
    let me = hs[ml].meta().node_id();
    let led: Vec<(u16, u32)> = assignments(&hs[ml])
        .into_iter()
        .filter(|r| r.2 == me)
        .map(|r| (r.0, r.1))
        .collect();
    assert!(
        !led.is_empty(),
        "the meta leader (node {me}) leads no partition: {:?}",
        assignments(&hs[ml])
    );

    fail::cfg("meta::fsync", &format!("sleep({STALL_MS})")).expect("failpoint");
    let done = AtomicBool::new(false);
    let meta = hs[ml].meta();
    let writes = async {
        for _ in 0..WRITES {
            // A metadata no-op (the controller's read barrier): one append, one commit.
            let _ = meta
                .propose(MetaCommand::Delete {
                    key: MetaKey::Member(0),
                    expected_version: 0,
                })
                .await;
        }
        done.store(true, Ordering::Relaxed);
    };
    let watch = async {
        let mut max_busy = Duration::ZERO;
        let mut samples = 0u32;
        while !done.load(Ordering::Relaxed) {
            max_busy = max_busy.max(meta.raft().cycle_busy_for());
            for (p, epoch) in &led {
                let r = role(&hs[ml], *p);
                assert_eq!(
                    r,
                    Some(PartitionRole::Leader {
                        epoch: Epoch(*epoch)
                    }),
                    "p{p} on the meta leader (node {me}) left leadership after {samples} \
                     samples (cycle lag {:?}, contact age {:?})",
                    meta.raft().cycle_busy_for(),
                    meta.raft().leader_contact_age()
                );
            }
            samples += 1;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        (max_busy, samples)
    };
    let t0 = Instant::now(); // clock-exempt: test timing report only
    let ((), (max_busy, samples)) = tokio::join!(writes, watch);
    fail::cfg("meta::fsync", "off").expect("failpoint off");
    // The scenario really ran: the meta leader's driver was stuck past the timeout.
    assert!(
        max_busy >= Duration::from_millis(STALL_MS - 200),
        "no meta driver stall seen (max lag {max_busy:?} over {samples} samples in {:?})",
        t0.elapsed()
    );
    // No fresh term followed: meta still names it at the same epochs.
    for (p, epoch) in &led {
        let row = assignments(&hs[ml])
            .into_iter()
            .find(|r| r.0 == *p)
            .expect("row");
        assert_eq!(
            (row.1, row.2),
            (*epoch, me),
            "p{p}: meta moved after the stalls"
        );
    }
    stop_all(hs).await;
}
