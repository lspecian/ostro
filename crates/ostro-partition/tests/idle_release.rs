//! Idle memtable release (rc.3 per-run heap growth): once a partition goes quiet, the
//! memtables its last burst filled are flushed *and* freed, so resident memory does not grow
//! with the number of runs executed since boot.
//!
//! Background: a fjall flush drops the sealed memtable from the newest version only. The
//! version before it (still referencing the memtable) is kept until fjall's next version GC
//! with a newer MVCC watermark, which runs on the next memtable rotation. On a quiet
//! partition there is none, so every keyspace kept its last flushed memtable resident.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)] // test-only wall-clock deadlines

mod common;

use std::time::{Duration, Instant};

use common::{T, cfg, new_run, open_single, start_cmd};
use ostro_partition::machine::IDLE_RELEASE_MIN_BYTES;
use ostro_partition::store::batch::MetaUpdate;
use ostro_partition::store::values::CursorMeta;
use ostro_partition::{MachineConfig, PartitionStore, StoreConfig, Table};
use ostro_types::{Offset, PartitionCount, PartitionId};
use tokio::time::sleep;

const KIB: u64 = 1 << 10;
const MIB: u64 = 1 << 20;

fn write(store: &PartitionStore, rows: std::ops::Range<u32>) -> Offset {
    let mut applied = Offset(0);
    for i in rows {
        let mut b = store.batch();
        b.insert(
            Table::Events,
            i.to_be_bytes().to_vec(),
            vec![(i % 251) as u8; 8 * 1024],
        );
        applied = Offset(u64::from(i) + 1);
        b.commit(&MetaUpdate {
            applied,
            state_hash: [0; 32],
            cursor: CursorMeta::default(),
            inbound_seen_changed: vec![],
        })
        .expect("commit");
    }
    applied
}

fn wait(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The two store steps: sealing alone leaves the flushed memtable pinned; the second step
/// frees it, and the data stays readable.
#[test]
fn release_frees_flushed_memtables() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig {
        write_buffer_size: None,
        ..StoreConfig::default()
    };
    let (store, _) = PartitionStore::open(
        dir.path(),
        PartitionId(0),
        PartitionCount::new(1).unwrap(),
        &cfg,
    )
    .expect("open");
    // ~3 MiB, below the 4 MiB memtable size: everything stays in the active memtable.
    let applied = write(&store, 0..384);
    store.checkpoint(applied).expect("checkpoint");
    let before = store.resident_memtable_bytes();
    assert!(before > 3 * MIB, "resident before: {before}");

    assert!(
        store
            .release_memtables(IDLE_RELEASE_MIN_BYTES)
            .expect("seal")
    );
    // The flush finishes (fjall's write buffer accounting drops) ...
    wait("the flush", || store.write_buffer_size() < 64 * KIB);
    // ... but the superseded version still pins the flushed memtable.
    let pinned = store.resident_memtable_bytes();
    assert!(
        pinned > 3 * MIB,
        "flushed memtable no longer pinned: {pinned}"
    );

    wait("the release", || {
        store.finish_memtable_release(applied).expect("finish")
    });
    let after = store.resident_memtable_bytes();
    assert!(after < 64 * KIB, "resident after the release: {after}");

    let r = store.reader();
    for i in [0u32, 200, 383] {
        let v = r
            .get(Table::Events, &i.to_be_bytes())
            .unwrap()
            .expect("row");
        assert_eq!(v, vec![(i % 251) as u8; 8 * 1024]);
    }
    // Below the threshold nothing is sealed (no tiny flush per idle period).
    assert!(
        !store
            .release_memtables(IDLE_RELEASE_MIN_BYTES)
            .expect("seal")
    );
}

/// The apply machine runs both steps by itself once nothing was applied for
/// `idle_release_after`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quiet_partition_releases_its_memtables() {
    let tmp = ostro_testkit::fs::tempdir();
    let c = MachineConfig {
        idle_release_after: Some(Duration::from_millis(300)),
        ..cfg()
    };
    let tp = open_single(tmp.path(), c).await;
    let store = tp.handle.store().clone();
    let mut started = 0;
    while store.resident_memtable_bytes() < 2 * IDLE_RELEASE_MIN_BYTES {
        let cmds: Vec<_> = (0..200).map(|_| start_cmd(&new_run())).collect();
        for o in tp.handle.submit(cmds).await.expect("submit") {
            assert_eq!(o, ostro_partition::ApplyOutcome::Accepted);
        }
        started += 200;
        assert!(started < 200_000, "memtables never grew");
    }
    let deadline = tokio::time::Instant::now() + T;
    while store.resident_memtable_bytes() > IDLE_RELEASE_MIN_BYTES / 4 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "memtables still resident after going idle: {} bytes ({started} runs)",
            store.resident_memtable_bytes()
        );
        sleep(Duration::from_millis(50)).await;
    }
    // Still a working partition.
    let o = tp
        .handle
        .submit_one(start_cmd(&new_run()))
        .await
        .expect("submit");
    assert_eq!(o, ostro_partition::ApplyOutcome::Accepted);
    tp.close().await.unwrap();
}

/// Disabled: the memtables stay resident (what the release fixes).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_the_release_memtables_stay_resident() {
    let tmp = ostro_testkit::fs::tempdir();
    let c = MachineConfig {
        idle_release_after: None,
        ..cfg()
    };
    let tp = open_single(tmp.path(), c).await;
    let store = tp.handle.store().clone();
    while store.resident_memtable_bytes() < 2 * IDLE_RELEASE_MIN_BYTES {
        let cmds: Vec<_> = (0..200).map(|_| start_cmd(&new_run())).collect();
        tp.handle.submit(cmds).await.expect("submit");
    }
    sleep(Duration::from_secs(2)).await;
    assert!(store.resident_memtable_bytes() >= 2 * IDLE_RELEASE_MIN_BYTES);
    tp.close().await.unwrap();
}
