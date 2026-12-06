//! `StoreConfig::write_buffer_size` (storage footprint): the memtables of a partition's
//! database stay bounded, and the data survives the flushes and a reopen.

#![allow(clippy::disallowed_methods)] // test-only wall-clock deadline for background flushes
use std::time::{Duration, Instant};

use ostro_partition::store::batch::MetaUpdate;
use ostro_partition::store::values::CursorMeta;
use ostro_partition::{PartitionStore, StoreConfig, Table};
use ostro_types::{Offset, PartitionCount, PartitionId};

const MIB: u64 = 1 << 20;

fn write(store: &PartitionStore, rows: std::ops::Range<u32>) {
    for i in rows {
        let mut b = store.batch();
        b.insert(
            Table::Events,
            i.to_be_bytes().to_vec(),
            vec![(i % 251) as u8; 16 * 1024],
        );
        b.commit(&MetaUpdate {
            applied: Offset(u64::from(i) + 1),
            state_hash: [0; 32],
            cursor: CursorMeta::default(),
            inbound_seen_changed: vec![],
        })
        .expect("commit");
    }
}

#[test]
fn memtables_stay_within_the_budget() {
    let dir = tempfile::tempdir().unwrap();
    let p = PartitionId(0);
    let count = PartitionCount::new(1).unwrap();
    let cfg = StoreConfig {
        write_buffer_size: Some(2 * MIB),
        ..StoreConfig::default()
    };
    {
        let (store, _) = PartitionStore::open(dir.path(), p, count, &cfg).expect("open");
        // 1000 x 16 KiB = ~16 MiB, far above the 2 MiB budget.
        let mut peak = 0;
        for chunk in 0..10u32 {
            write(&store, chunk * 100..(chunk + 1) * 100);
            peak = peak.max(store.write_buffer_size());
        }
        // Flushes run in the background and the budget is enforced after a commit (or a
        // checkpoint): once they drain, the next commit brings the buffer under the budget.
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut next = 1000u32;
        while store.write_buffer_size() > 2 * MIB {
            assert!(
                Instant::now() < deadline,
                "write buffer stuck at {}",
                store.write_buffer_size()
            );
            std::thread::sleep(Duration::from_millis(20));
            write(&store, next..next + 1);
            next += 1;
        }
        // A soft budget: while flushes are outstanding nothing more is sealed, so a burst can
        // overshoot by what is written meanwhile; it never grows with the data written.
        assert!(peak < 24 * MIB, "peak write buffer {peak}");
        store
            .checkpoint(Offset(u64::from(next)))
            .expect("checkpoint");
    }
    // Everything is readable after a reopen.
    let (store, meta) = PartitionStore::open(dir.path(), p, count, &cfg).expect("reopen");
    assert!(meta.applied >= Offset(1000), "{:?}", meta.applied);
    let r = store.reader();
    for i in [0u32, 1, 499, 999] {
        let v = r
            .get(Table::Events, &i.to_be_bytes())
            .unwrap()
            .expect("row");
        assert_eq!(v.len(), 16 * 1024);
        assert_eq!(v[0], (i % 251) as u8);
    }
}

#[test]
fn unbounded_without_a_budget() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig {
        write_buffer_size: None,
        max_memtable_size: 64 * MIB,
        ..StoreConfig::default()
    };
    let (store, _) = PartitionStore::open(
        dir.path(),
        PartitionId(0),
        PartitionCount::new(1).unwrap(),
        &cfg,
    )
    .expect("open");
    write(&store, 0..300);
    // ~4.7 MiB stays in the memtable.
    assert!(
        store.write_buffer_size() > 4 * MIB,
        "{}",
        store.write_buffer_size()
    );
}
