//! The executor slot is not held while an activation waits for a commit
//! (`ostro_engine::exec_slot`, HA drain fix 2026-12): on a replicated partition a commit is a
//! follower round trip, and with the slot held across it a 3-node cluster ran its 64 slots
//! per node mostly idle (10,000-agent mass release, durable-bench).
//!
//! - **pre-park flush**: a hot park gives the slot back before its flush (the
//!   `EffectScheduled` append) has committed, and takes it back only when an input resolves
//!   the wait.
//! - **terminal flush**: a run that completes gives the slot back before the `RunCompleted`
//!   append has committed.
//! - **no slot wiring**: without an exec slot nothing changes (the flush and the outcome are
//!   the same).

mod common;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ostro_engine::config::EngineConfig;
use ostro_engine::error::EvictReason;
use ostro_engine::exec_slot::ExecSlot;
use ostro_engine::runtime::{Prepared, Runtime, RuntimeOptions};
use ostro_engine::sink::{Activate, ActivationOutcome, ActivationSink, AppendError, RunRef};
use ostro_engine::testkit::{DEFAULT_ACCEPTED_AT, FakeClock, FakeSink, RunSpec};
use ostro_types::journal::{Event, EventKind};
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;

const LIMIT: Duration = Duration::from_secs(30);

/// An executor slot that always yields and counts the calls.
#[derive(Default)]
struct CountingSlot {
    parks: AtomicU32,
    resumes: AtomicU32,
}

impl ExecSlot for CountingSlot {
    fn reserve(&self) -> u32 {
        1
    }

    fn park(&self) -> bool {
        self.parks.fetch_add(1, Ordering::SeqCst);
        true
    }

    fn resume(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.resumes.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {})
    }
}

/// A sink whose first append carrying an event of `kind` blocks until released; the slot
/// park count is sampled when that append is entered.
struct GatedSink {
    inner: Arc<FakeSink>,
    kind: EventKind,
    slot: Option<Arc<CountingSlot>>,
    entered: Arc<Notify>,
    parks_at_gate: Mutex<Option<u32>>,
    gate: Mutex<Option<oneshot::Receiver<()>>>,
}

impl GatedSink {
    fn new(
        inner: Arc<FakeSink>,
        kind: EventKind,
        slot: Option<Arc<CountingSlot>>,
    ) -> (Arc<Self>, oneshot::Sender<()>) {
        let (tx, rx) = oneshot::channel();
        let s = Arc::new(Self {
            inner,
            kind,
            slot,
            entered: Arc::new(Notify::new()),
            parks_at_gate: Mutex::new(None),
            gate: Mutex::new(Some(rx)),
        });
        (s, tx)
    }

    fn parks_at_gate(&self) -> Option<u32> {
        *self.parks_at_gate.lock().expect("lock")
    }
}

#[async_trait::async_trait]
impl ActivationSink for GatedSink {
    async fn append(
        &self,
        run: &RunRef,
        attempt: u32,
        from_seq: u64,
        events: Vec<Event>,
    ) -> Result<u64, AppendError> {
        let gate = if events.iter().any(|e| e.body.kind() == self.kind) {
            self.gate.lock().expect("lock").take()
        } else {
            None
        };
        if let Some(rx) = gate {
            let parks = self
                .slot
                .as_ref()
                .map_or(0, |s| s.parks.load(Ordering::SeqCst));
            *self.parks_at_gate.lock().expect("lock") = Some(parks);
            self.entered.notify_one();
            rx.await.expect("release");
        }
        self.inner.append(run, attempt, from_seq, events).await
    }

    async fn fetch_blob(&self, sha: &[u8; 32]) -> Result<Vec<u8>, AppendError> {
        self.inner.fetch_blob(sha).await
    }

    async fn done(&self, run: &RunRef, attempt: u32, outcome: ActivationOutcome) {
        self.inner.done(run, attempt, outcome).await;
    }

    fn exec_slot(&self) -> Option<Arc<dyn ExecSlot>> {
        self.slot.clone().map(|s| s as Arc<dyn ExecSlot>)
    }
}

fn runtime() -> Arc<Runtime> {
    Arc::new(
        Runtime::new(
            EngineConfig {
                hot_wait: Duration::from_secs(30),
                ..EngineConfig::default()
            },
            RuntimeOptions {
                clock: Arc::new(FakeClock::with_step(DEFAULT_ACCEPTED_AT, 0)),
                token_key: [9; 32],
                ..RuntimeOptions::default()
            },
        )
        .expect("runtime"),
    )
}

fn prepared(rt: &Runtime, guest: &str) -> Arc<Prepared> {
    Arc::new(rt.prepare(&common::guest_wasm(guest)).expect("prepare"))
}

fn run_ref(id: &str) -> RunRef {
    RunRef {
        partition: 3,
        run_id: id.to_string(),
    }
}

/// Seed `spec` and start its activation with an input channel (hot waits on).
fn start(
    rt: &Arc<Runtime>,
    p: &Arc<Prepared>,
    inner: &FakeSink,
    sink: Arc<GatedSink>,
    spec: RunSpec,
) -> (
    tokio::task::JoinHandle<ActivationOutcome>,
    CancellationToken,
    tokio::sync::mpsc::UnboundedSender<Event>,
) {
    let run = spec.run.clone();
    inner.seed(
        run.clone(),
        vec![spec.run_started_event(&p.module_hash_hex)],
        1,
    );
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let act = Activate {
        run: run.clone(),
        attempt: 1,
        module_sha: p.sha,
        journal: inner.journal(&run),
        inputs: Some(rx),
        cancel: cancel.clone(),
    };
    let (rt, p) = (rt.clone(), p.clone());
    (
        tokio::spawn(async move { rt.activate(&p, act, sink).await }),
        cancel,
        tx,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn hot_park_yields_the_slot_before_its_flush_commits() {
    let rt = runtime();
    let p = prepared(&rt, "wit-surface");
    let inner = Arc::new(FakeSink::new());
    let slot = Arc::new(CountingSlot::default());
    let (sink, release) = GatedSink::new(
        inner.clone(),
        EventKind::EffectScheduled,
        Some(slot.clone()),
    );
    let spec = RunSpec::new(run_ref("park"), "surface", b"");
    let (task, cancel, _tx) = start(&rt, &p, &inner, sink.clone(), spec);
    tokio::time::timeout(LIMIT, sink.entered.notified())
        .await
        .expect("pre-park flush reached");
    assert_eq!(
        sink.parks_at_gate(),
        Some(1),
        "the slot is given back before the pre-park flush commits"
    );
    release.send(()).expect("release");
    // Parked on the in-flight effects (no completion will come): end it externally.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        slot.resumes.load(Ordering::SeqCst),
        0,
        "no input resolved the wait"
    );
    cancel.cancel();
    let outcome = tokio::time::timeout(LIMIT, task)
        .await
        .expect("ends")
        .expect("join");
    assert_eq!(
        outcome,
        ActivationOutcome::Evicted {
            reason: EvictReason::External
        }
    );
    assert_eq!(slot.parks.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn completion_yields_the_slot_before_the_terminal_flush_commits() {
    let rt = runtime();
    let p = prepared(&rt, "wit-surface");
    let inner = Arc::new(FakeSink::new());
    let slot = Arc::new(CountingSlot::default());
    let (sink, release) =
        GatedSink::new(inner.clone(), EventKind::RunCompleted, Some(slot.clone()));
    let spec = RunSpec::new(run_ref("done"), "echo-bytes", b"hi");
    let (task, _cancel, _tx) = start(&rt, &p, &inner, sink.clone(), spec);
    tokio::time::timeout(LIMIT, sink.entered.notified())
        .await
        .expect("terminal flush reached");
    assert_eq!(
        sink.parks_at_gate(),
        Some(1),
        "the slot is given back before the terminal flush commits"
    );
    release.send(()).expect("release");
    let outcome = tokio::time::timeout(LIMIT, task)
        .await
        .expect("ends")
        .expect("join");
    assert!(
        matches!(outcome, ActivationOutcome::Completed { .. }),
        "{outcome:?}"
    );
    assert_eq!(
        slot.resumes.load(Ordering::SeqCst),
        0,
        "no guest code after the yield"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_slot_the_terminal_flush_is_unchanged() {
    let rt = runtime();
    let p = prepared(&rt, "wit-surface");
    let inner = Arc::new(FakeSink::new());
    let (sink, release) = GatedSink::new(inner.clone(), EventKind::RunCompleted, None);
    let spec = RunSpec::new(run_ref("noslot"), "echo-bytes", b"hi");
    let (task, _cancel, _tx) = start(&rt, &p, &inner, sink.clone(), spec);
    tokio::time::timeout(LIMIT, sink.entered.notified())
        .await
        .expect("terminal flush reached");
    release.send(()).expect("release");
    let outcome = tokio::time::timeout(LIMIT, task)
        .await
        .expect("ends")
        .expect("join");
    assert!(
        matches!(outcome, ActivationOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let journal = inner.journal(&run_ref("noslot"));
    assert_eq!(
        journal.last().map(|e| e.body.kind()),
        Some(EventKind::RunCompleted)
    );
}
