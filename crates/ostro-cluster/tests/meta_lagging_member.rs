//! rc.4 P13 gate (seed 1920, shard 2): a metadata member that missed the conf change adding
//! a joiner must still catch up once that joiner leads.
//!
//! Node 2 is down while joiner 4 is added as a learner, swapped in as a voter (2 demoted to
//! a learner, as the membership service's voter swap does) and handed the leadership.
//! Node 2 restarts with metadata that predates node 4: its configuration is still
//! `[1, 2, 3]` and its address book has no entry for 4. Before the fix node 2 refused the
//! new leader's raft stream (`PERMISSION_DENIED`: not a metadata peer) and, without an
//! address for 4, could not have answered it anyway, so its metadata froze for good while
//! 1 and 3 rejected its pre-votes (leader lease). In the campaign that kept node 2 out of
//! the ISR of three partitions for the whole 180 s heal window. Real loopback mTLS.

mod support_meta;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ostro_cluster::address_book::{AddressBook, PeerEntry};
use ostro_cluster::meta_peer::{
    DEFAULT_META_MAX_MESSAGE, GrpcForwarder, MetaPeerService, NoopSuspectSink, OutboxConfig,
    PeerOutbox, RaftSlot,
};
use ostro_cluster::transport::ClusterTransport;
use ostro_cluster::transport::tcp::TcpTransport;
use ostro_meta::handle::{MetaOptions, MetaStart};
use ostro_meta::{MetaCommand, MetaHandle, MetaKey, MetaRecord};
use ostro_raft_driver::raft::eraftpb::{ConfChangeSingle, ConfChangeType, ConfChangeV2};
use support_meta::{TestCa, ticks};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;

const VOTERS: [u64; 3] = [1, 2, 3];
const LAGGING: u64 = 2;
const JOINER: u64 = 4;

struct Node {
    handle: MetaHandle,
    shutdown: CancellationToken,
    server: tokio::task::JoinHandle<()>,
}

impl Node {
    async fn start(
        ca: &TestCa,
        id: u64,
        dir: &std::path::Path,
        listener: TcpListener,
        book: Arc<AddressBook>,
        joiner: bool,
    ) -> Node {
        let addr = listener.local_addr().unwrap().to_string();
        let transport = Arc::new(
            TcpTransport::new(&ca.cluster_id, id, ca.node(id), Arc::clone(&book)).unwrap(),
        );
        let slot = RaftSlot::new();
        let svc =
            MetaPeerService::new(id, VOTERS.to_vec(), slot.clone(), Arc::new(NoopSuspectSink))
                .with_address_book(book);
        let shutdown = CancellationToken::new();
        let router = Server::builder()
            .tls_config(transport.server_tls())
            .unwrap()
            .add_service(
                svc.into_server(transport.identity_interceptor(), DEFAULT_META_MAX_MESSAGE),
            );
        let sd = shutdown.clone();
        let server = tokio::spawn(async move {
            let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
            let _ = router
                .serve_with_incoming_shutdown(incoming, sd.cancelled_owned())
                .await;
        });
        let dyn_transport: Arc<dyn ClusterTransport> = transport.clone();
        let outbox = PeerOutbox::new(
            id,
            &VOTERS,
            Arc::clone(&dyn_transport),
            slot.clone(),
            OutboxConfig::default(),
        )
        .with_advertise(&addr);
        let start = MetaStart {
            node_id: id,
            voters: VOTERS.to_vec(),
            outbox: Box::new(outbox),
            forwarder: Some(Arc::new(GrpcForwarder::new(dyn_transport))),
            tick: ticks(),
        };
        let opts = MetaOptions {
            sync: false,
            ..MetaOptions::default()
        };
        let handle = if joiner {
            MetaHandle::start_joiner(dir, start, opts).await
        } else {
            MetaHandle::start_with_options(dir, start, opts).await
        }
        .expect("meta start");
        assert!(slot.set(handle.raft().clone()));
        Node {
            handle,
            shutdown,
            server,
        }
    }

    async fn stop(self) {
        self.handle.stop().await;
        self.shutdown.cancel();
        let mut server = self.server;
        if tokio::time::timeout(Duration::from_secs(5), &mut server)
            .await
            .is_err()
        {
            server.abort();
        }
    }
}

fn book_of(addrs: &HashMap<u64, SocketAddr>, ids: &[u64]) -> Arc<AddressBook> {
    Arc::new(AddressBook::from_peers(ids.iter().map(|id| PeerEntry {
        id: *id,
        addr: addrs[id].to_string(),
        repl_addr: None,
    })))
}

fn put(i: usize) -> MetaCommand {
    MetaCommand::Put {
        key: MetaKey::Secret(format!("s-{i}")),
        expected_version: None,
        record: MetaRecord::Secret(ostro_meta::SealedSecret {
            name: format!("s-{i}"),
            ciphertext: vec![7; 64],
            key_id: "k1".into(),
            ext: Vec::new(),
        }),
    }
}

fn change(t: ConfChangeType, node_id: u64) -> ConfChangeSingle {
    let mut s = ConfChangeSingle::default();
    s.set_change_type(t);
    s.node_id = node_id;
    s
}

async fn leader_of(nodes: &HashMap<u64, Node>) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some((id, _)) = nodes.iter().find(|(_, n)| n.handle.is_leader()) {
            return *id;
        }
        assert!(Instant::now() < deadline, "no leader");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn rebind(addr: SocketAddr) -> TcpListener {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match TcpListener::bind(addr).await {
            Ok(l) => return l,
            Err(e) => {
                assert!(Instant::now() < deadline, "rebind {addr}: {e}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_missed_the_joiner_catches_up_once_the_joiner_leads() {
    let ca = TestCa::new("c-rc4-lag");
    let mut listeners = HashMap::new();
    let mut addrs = HashMap::new();
    for id in [1, 2, 3, JOINER] {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        addrs.insert(id, l.local_addr().unwrap());
        listeners.insert(id, l);
    }
    let dirs: HashMap<u64, TempDir> = [1, 2, 3, JOINER]
        .into_iter()
        .map(|i| (i, TempDir::new().unwrap()))
        .collect();
    // Everybody but the lagging node knows the joiner's address (13-09: from its Member
    // record); the lagging node's metadata predates the joiner.
    let full = [1, 2, 3, JOINER];
    let mut nodes = HashMap::new();
    for id in VOTERS {
        let book = if id == LAGGING {
            book_of(&addrs, &VOTERS)
        } else {
            book_of(&addrs, &full)
        };
        let l = listeners.remove(&id).unwrap();
        nodes.insert(
            id,
            Node::start(&ca, id, dirs[&id].path(), l, book, false).await,
        );
    }
    for n in nodes.values() {
        n.handle.wait_ready().await.expect("ready");
    }
    // Keep the lagging node out of the leadership so stopping it does not elect anew.
    let mut leader = leader_of(&nodes).await;
    if leader == LAGGING {
        nodes[&LAGGING]
            .handle
            .transfer_leader(1)
            .await
            .expect("move off node 2");
        leader = 1;
    }
    nodes[&leader].handle.propose(put(0)).await.expect("put");

    // 1. Node 2 goes down.
    nodes.remove(&LAGGING).unwrap().stop().await;

    // 2. Joiner 4: learner, then swapped in for node 2 (which becomes a learner).
    let l = listeners.remove(&JOINER).unwrap();
    nodes.insert(
        JOINER,
        Node::start(
            &ca,
            JOINER,
            dirs[&JOINER].path(),
            l,
            book_of(&addrs, &full),
            true,
        )
        .await,
    );
    let added = nodes[&leader]
        .handle
        .propose_conf_change(ConfChangeV2 {
            changes: vec![change(ConfChangeType::AddLearnerNode, JOINER)],
            ..Default::default()
        })
        .await
        .expect("learner added");
    tokio::time::timeout(
        Duration::from_secs(20),
        nodes[&JOINER].handle.raft().wait_applied(added.index),
    )
    .await
    .expect("the joiner did not catch up")
    .expect("joiner applied");
    nodes[&leader]
        .handle
        .propose_conf_change(ConfChangeV2 {
            changes: vec![
                change(ConfChangeType::AddNode, JOINER),
                change(ConfChangeType::AddLearnerNode, LAGGING),
            ],
            ..Default::default()
        })
        .await
        .expect("voter swap");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let cs = nodes[&leader].handle.conf_state();
        let mut voters = cs.voters.clone();
        voters.sort_unstable();
        if voters == [1, 3, JOINER] && cs.voters_outgoing.is_empty() {
            assert_eq!(cs.learners, vec![LAGGING]);
            break;
        }
        assert!(Instant::now() < deadline, "joint config not left: {cs:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 3. The joiner leads; more metadata lands that node 2 has never seen.
    nodes[&leader]
        .handle
        .transfer_leader(JOINER)
        .await
        .expect("transfer to the joiner");
    for i in 1..20 {
        nodes[&JOINER].handle.propose(put(i)).await.expect("put");
    }
    let target = nodes[&JOINER].handle.view().applied();

    // 4. Node 2 restarts with its old metadata (configuration [1, 2, 3], no address for 4).
    let l = rebind(addrs[&LAGGING]).await;
    nodes.insert(
        LAGGING,
        Node::start(
            &ca,
            LAGGING,
            dirs[&LAGGING].path(),
            l,
            book_of(&addrs, &VOTERS),
            false,
        )
        .await,
    );
    let t = Instant::now();
    let caught_up = tokio::time::timeout(
        Duration::from_secs(20),
        nodes[&LAGGING].handle.raft().wait_applied(target),
    )
    .await;
    let applied = nodes[&LAGGING].handle.view().applied();
    let status = nodes[&LAGGING].handle.raft().status();
    for (_, n) in nodes.drain() {
        n.stop().await;
    }
    assert!(
        matches!(caught_up, Ok(Ok(_))),
        "node 2 never caught up with the joiner as leader: applied {applied} of {target}, \
         leader seen {:?}",
        status.leader_id
    );
    eprintln!("node 2 caught up after {:?}", t.elapsed());
    assert_eq!(status.leader_id, Some(JOINER));
}
