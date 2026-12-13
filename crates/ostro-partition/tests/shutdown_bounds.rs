//! Graceful shutdown stays bounded with a slow state store (rc.3 slow-shutdown fix):
//! - a machine stops draining its backlog at `shutdown_drain_limit`, checkpoints what it
//!   applied, and the rest is replayed at the next open;
//! - `Node::shutdown` stops every partition concurrently, so a node waits for its slowest
//!   partition, not for the sum of them.
//!
//! Requires `--features failpoints`; run with `--test-threads=1` (the `fail` registry is
//! process-global).
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

mod common;

use std::time::{Duration, Instant};

use common::manual_hw::ManualHwLog;
use common::{T, cfg, new_run, open_node, open_with, start_cmd};
use fail::FailScenario;
use ostro_log::ReplicatedLog;
use ostro_partition::{MachineConfig, StartMode};
use ostro_types::Offset;
use tokio::time::{sleep, timeout};

const BACKLOG: u64 = 20;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_drain_stops_at_the_limit_and_the_rest_replays() {
    let scenario = FailScenario::setup();
    let tmp = ostro_testkit::fs::tempdir();
    let c = MachineConfig {
        max_chunk_cmds: 1,
        shutdown_drain_limit: Duration::from_millis(500),
        ..cfg()
    };
    let tp = open_with(tmp.path(), c.clone(), true, ManualHwLog::new).await;
    let log = tp.handle.log().clone();
    let a0 = tp.applied();
    log.set_cap(a0);

    // A backlog of BACKLOG single-command batches, appended but held below the HW.
    let jobs: Vec<_> = (0..BACKLOG)
        .map(|_| {
            let h = tp.handle.clone();
            tokio::spawn(async move { h.submit_one(start_cmd(&new_run())).await })
        })
        .collect();
    timeout(T, async {
        while *tp.rf1.high_watermark().borrow() < a0 + BACKLOG {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("appends never became durable");

    // Every commit takes 300 ms: the backlog alone needs about 6 s.
    fail::cfg("state::commit", "sleep(300)").unwrap();
    log.set_cap(Offset(u64::MAX));
    let t0 = Instant::now();
    let ck = timeout(T, tp.handle.machine().clone().shutdown())
        .await
        .expect("shutdown hung")
        .expect("shutdown");
    let took = t0.elapsed();
    fail::remove("state::commit");
    assert!(
        took < Duration::from_secs(3),
        "the drain was not bounded by shutdown_drain_limit: {took:?}"
    );
    assert!(
        ck < a0 + BACKLOG,
        "drained everything ({ck}) despite the limit"
    );
    // Submits above the checkpoint fail; none hangs.
    for j in jobs {
        timeout(T, j)
            .await
            .expect("a submit hung after the shutdown")
            .unwrap()
            .ok();
    }
    // The machine already stopped; this only closes the log node.
    let _ = tp.close().await;

    // The rest is in the log: the next open replays it.
    let tp = open_with(tmp.path(), c, false, |l| l).await;
    assert_eq!(tp.applied(), a0 + BACKLOG, "the undrained backlog was lost");
    tp.close().await.unwrap();
    scenario.teardown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_shutdown_stops_partitions_concurrently() {
    const P: u16 = 4;
    const PERSIST: Duration = Duration::from_millis(1500);
    let scenario = FailScenario::setup();
    let tmp = ostro_testkit::fs::tempdir();
    let node = open_node(tmp.path(), P, StartMode::Leader).await;
    // Let the checkpoints after the open settle first.
    sleep(Duration::from_millis(500)).await;
    // Every partition's final checkpoint (persist) takes PERSIST: one after the other the
    // node would need P * PERSIST.
    fail::cfg("state::persist", &format!("sleep({})", PERSIST.as_millis())).unwrap();
    let t0 = Instant::now();
    timeout(T, node.shutdown())
        .await
        .expect("node shutdown hung")
        .expect("node shutdown");
    let took = t0.elapsed();
    fail::remove("state::persist");
    assert!(
        took < PERSIST * u32::from(P) - PERSIST,
        "partitions were shut down one after the other: {took:?}"
    );
    scenario.teardown();
}
