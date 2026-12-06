//! `EngineExecutor` (plan 04-16): the [`ostro_partition::Executor`] that runs dispatcher jobs
//! as Wasm activations on the engine [`Runtime`].
//!
//! # One job = one activation
//!
//! For every [`Job`] (one leased attempt token; a `Reactivate` is a new job with the same
//! token):
//!
//! 1. **Module:** `record.module_sha` is required. The prepared module comes from the
//!    runtime's L2 cache ([`Runtime::prepared`]) or from the blob store +
//!    [`Runtime::prepare_cached`]. No pin, a missing blob or an invalid component fails the
//!    run (`CompleteRun{Failed}`, JSON reason) because no retry can fix it.
//!    **13-17 `module_gone`:** before that, when metadata is wired
//!    ([`ModuleResolver::module_known`]), a pinned module whose `Module` record no longer
//!    exists (deleted by module GC, CLUS-07) fails the run with the non-retryable reason
//!    [`REASON_MODULE_GONE`], even when the blob is still on disk (Phase 8 blob GC sweeps it
//!    later). The record is re-read on every metadata change for up to
//!    [`MODULE_GONE_CONFIRM`] first, so a node whose metadata view trails the leader does
//!    not fail a run for a module uploaded a moment ago. Both the embedded path and the
//!    remote runner (07-12) check it ([`EngineExecutor::module_gone`]). Never silent: the
//!    failure JSON is `{"reason_code": "module_gone", "kind": "module_gone", "message"}`
//!    and the run stays `resumable: false`.
//! 2. **Sink:** one [`PartitionSink`] holding the job's token; every accepted append renews
//!    the lease.
//! 3. **First activation:** when the journal is empty (`next_seq == 0`) the executor
//!    appends `RunStarted` (seq 0) built from the run record (`first_events`), followed by
//!    `CancelRequested{cancel_reason}` at seq 1 when the cancel was requested before the
//!    first activation (05-08 journals nothing while the journal is empty).
//!    A run whose `StartRun` carried `run_started` (tag 23, 05-16) already has it at seq 0
//!    (`next_seq == 1`, journaled by apply, which also journals a later cancel directly), so
//!    the append is skipped. Since 05-25 (D24) the API start and retry-restart paths set the
//!    field, so this append is the path for starts that arrive without it: today the
//!    continue-as-new successor (inbound outbox `StartRun`, `derive::successor_start`), and
//!    child starts once they exist (Phase 9).
//!    With the pipelined grant (05-16) `Job.record` is the dispatcher's pre-grant read
//!    patched with the job's token: the grant may not be applied yet when the job starts,
//!    but every append of the job lands after it in the log.
//!    **Resume re-arm (B2, 05-11):** on the first job after a `RetryRun` resume
//!    (`RunRecord.resumed_count` above the count this executor last re-armed for, kept in
//!    memory per run), the executor loads the journal and submits
//!    [`derive::rearm_unresolved`] as a zero-event `EventsAppended` at the journal end before
//!    activating: `ScheduleTimer` for open sleeps and `RegisterWait` for open signal / token
//!    waits, with their original due times (past-due ones fire on the next timer tick).
//!    `Conflict` re-activates. After a restart the marker is gone and the re-arm runs once
//!    more, which is harmless: `RegisterWait` is idempotent (05-08) and timer rows are keyed
//!    by `(due, run, op)`.
//!    **Rerun re-arm (11-07, D-P11-6):** a run carrying `__ostro/rerun_from=<cut>` whose
//!    `next_seq` is still `cut` re-arms the same way on every activation
//!    ([`crate::rerun::prearm_due`]); the prelude is shared, so worker queues re-arm too.
//! 4. **Journal:** read from the store on every job (inputs sent between jobs are not
//!    replayed by the dispatcher), then `repair_unsupported`.
//! 5. **Inputs (ordered bridge):** the dispatcher's `InputAppended` seqs and the sink's own
//!    unsupported completions are both only *wake-ups*. One bridge task reads the journal
//!    strictly in seq order from the end of the loaded journal and forwards every input
//!    event (`completes_op()`, plus the non-completing apply-written `SignalPayload` and
//!    `RunTerminated`, which the engine needs to keep the journal contiguous) to
//!    `Activate.inputs`, exactly once and in order. This closes
//!    the 04-15 race (a dispatcher-forwarded `TimerFired` and a sink completion sent out of
//!    seq order made the engine report `BadJournal`), and skips inputs that are already in
//!    the loaded journal (journaled between `AttemptGranted` and the load).
//! 6. **Lease:** a watcher task bridges `job.revoked` to the activation's
//!    [`CancellationToken`], renews on a heartbeat (`heartbeat`), and self-fences
//!    (Pitfall 14): when the local deadline `min(lease.expires_at(), last renewal +
//!    lease_ttl) - self_fence_margin` passes without a renewal it cancels the activation
//!    itself. Once cancelled, the executor does no more I/O for the job: engine appends are
//!    refused locally (`AppendError::Fenced`) and no `Suspend`/`EnqueueReady`/failure is
//!    submitted. A self-fenced job then waits for the dispatcher to revoke the lease (it
//!    is no longer renewed, so that happens within the dispatcher's TTL) before returning;
//!    outcomes of revoked leases are ignored by the dispatcher, which re-grants `n + 1`.
//!    A hard stop (`Terminated` / `TimedOut`, 05-09) emits `Action::RunCompleted`, on which
//!    the dispatcher revokes the lease: the activation is cancelled at once and the job ends
//!    `Released` with nothing more submitted.
//!
//! 7. **Slot (1.0):** an embedded job's reservation is a yieldable [`SlotCell`]. The engine
//!    gives the slot back while the activation is parked hot (an in-flight effect, a short
//!    timer) and takes it back before guest code continues ([`ostro_engine::exec_slot`]);
//!    every job first resumes the slot (a previous activation of the lease may have been
//!    evicted while parked without it). `[executor] slots` thus bounds CPU-side work and
//!    `slots + max_parked` the leased embedded activations ([`crate::exec_slot`]).
//!
//! # Outcome state machine
//!
//! | activation outcome | executor action | `ExecOutcome` |
//! |---|---|---|
//! | any, after revoke / self-fence | nothing more is submitted | `Released` (ignored) |
//! | a terminal `CompleteRun` was accepted (`sink.is_terminal()`) | - | `Released` |
//! | `Evicted{WaitUnsatisfied}` | `Suspend` CAS at the engine's journal end | `Released`; `Conflict` -> `Reactivate` |
//! | `Evicted{StepBackoff{retry_at}}` | `EnqueueReady{ceil_ms(retry_at)}` CAS likewise | `Released`; `Conflict` -> `Reactivate` |
//! | `Evicted{HotWaitElapsed \| BudgetPressure \| AppendConflict \| StepInterrupted}` | - | `Reactivate` |
//! | `Evicted{External}` without revoke (flush `Unavailable`) | short pause | `Reactivate` |
//! | `AttemptFailed(f)`, `f.retryable()` and `attempt_failures + 1 < max_attempt_failures` | - | `Retry{after_ms}` |
//! | `AttemptFailed(f)` otherwise (incl. NonDeterminism / ProtocolViolation) | `CompleteRun{Failed, failure JSON, resumable}` | `Released` |
//! | `AttemptFailed(AttemptFailure::LimitExceeded)` (11-06, non-retryable): the row above; message `limit_exceeded: <limit> <actual> > <max>`, raise the limit and `RetryRun` resumes | `CompleteRun{Failed, failure JSON, resumable: true}` | `Released` |
//! | the same, `f.retryable()` and the [`ExhaustPolicy`] says `Pause` (07-08, OPS-01) | `PauseRun{retries_exhausted, failure JSON, token}` | `Released`; `Fenced` / `StaleEpoch` -> `Fenced` |
//! | `Fenced` | - | `Fenced` |
//!
//! The CAS `from_seq` is the journal end as the **engine** saw it (initially the loaded
//! journal's end, then the `next` of each accepted engine append), never the sink's
//! `next_seq`: an input journaled after the engine's last append (a `TimerFired`, or this
//! sink's own unsupported completion) makes the CAS fail with `SeqMismatch`, and the run is
//! re-activated instead of suspended over an unconsumed input (04-13). A `Suspend`
//! answered `SeqMismatch` is never re-submitted at the updated end.
//!
//! `max_attempt_failures` counts failed attempts including the last one: with 3, attempts
//! 1 and 2 are retried and the third failure completes the run `Failed` (no journal event;
//! the reason is the run result `{"reason_code", "kind", "message"}`).
//! The retry delay is `retry_backoff * 2^failures`, capped at [`MAX_RETRY_BACKOFF`].
//!
//! **F9 (05-11):** `failures` is the durable `RunRecord.attempt_failures` (apply counts every
//! `AttemptGranted{after_failure}`; the dispatcher re-grants with `after_failure = true` right
//! after a `Retry`), so the limit holds across restarts. Every attempt-failure completion
//! is `resumable` (D1: trap, fuel, memory, nondeterminism, protocol violation, exhaustion
//! are executor-level failures); module / record failures are not.
//!
//! # Failpoints (plan 05-18, feature `failpoints`)
//!
//! Both sites are evaluated around every executor append: the `RunStarted` append and every
//! engine append (`EngineSink`).
//!
//! - `executor::before_append`: before the append is submitted. `return` makes it fail with
//!   `AppendError::Unavailable` naming EIO (`return(enospc)`: ENOSPC) and nothing is
//!   appended: the activation is evicted (`External`) and the run re-activated with the
//!   same token, so the work is redone with no duplicate events.
//! - `executor::after_append_before_done`: after the append was accepted (applied, on
//!   disk) and before its result reaches the engine. `return` reports the accepted append
//!   as `Unavailable`: the run is re-activated and replays the appended events from the
//!   journal instead of appending them again.
//!
//! `sleep(ms)` widens either window (it blocks one runtime worker thread) and `panic`
//! panics the job task (the dispatcher retries the run). The kill campaign (05-19) combines
//! them with `kill -9`.
//!
//! **Test hook (WF-08):** [`ExecutorHooks::module_override`] makes a run execute on another
//! module than `RunRecord.module_sha` (the patching proof after a restart).

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use ostro_engine::error::{AttemptFailure, EvictReason};
use ostro_engine::runtime::{Prepared, Runtime};
use ostro_engine::sink::{
    Activate, ActivationOutcome, ActivationSink, AppendError, GuestLogRecord, RunRef,
};
use ostro_partition::{ExecOutcome, Executor, Job, LeaseRenewer, PartitionHandle, query};
use ostro_types::command::{CompleteRun, Derived, EnqueueReady, TerminalStatus, derived::Intent};
use ostro_types::command::{MAX_PAUSE_DETAIL_LEN, PAUSE_REASON_RETRIES_EXHAUSTED, PauseRun};
use ostro_types::journal::{Event, EventBody};
use ostro_types::{AttemptToken, RunId};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::bridge_services::BridgeServices;
use crate::config::GuestLogsSection;
use crate::derive::{self, InheritPolicy, ModuleResolver, NoModules, PolicyResolver};
use crate::exec_slot::SlotCell;
use crate::journal_io;
use crate::run_started::{first_events, input_payload};
use crate::services::guest_logs::GuestLogSink;
use crate::sink::{PartitionSink, RenewFn};
use crate::workers::placement::EmbeddedSlot;

/// Evaluate a failpoint: `failpoint!("name")` is a `Result<(), AppendError>`. Without the
/// feature `failpoints` it expands to `Ok(())` (no name, no call).
macro_rules! failpoint {
    ($name:literal) => {{
        #[cfg(feature = "failpoints")]
        let r = failpoint_eval($name);
        #[cfg(not(feature = "failpoints"))]
        let r = Ok::<(), AppendError>(());
        r
    }};
}

/// Upper bound of the attempt retry delay.
pub const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(60);
/// Attempts to submit the failure `CompleteRun` when the journal end keeps moving.
const FAIL_RETRIES: usize = 4;
/// Pause before re-activating after the partition was unavailable.
const UNAVAILABLE_PAUSE: Duration = Duration::from_millis(100);

/// Reason codes of run failures decided by the executor (not by an attempt failure).
pub const REASON_NO_MODULE: &str = "no_module";
pub const REASON_MODULE_NOT_FOUND: &str = "module_not_found";
pub const REASON_MODULE_INVALID: &str = "module_invalid";
pub const REASON_BAD_RECORD: &str = "bad_run_record";
/// 13-17 (CLUS-07, D-P13-20/21): the run's module has no metadata record any more (module
/// GC deleted it after its retirement), so no retry can run it. Non-retryable, loud.
pub const REASON_MODULE_GONE: &str = "module_gone";
/// How long a missing module record is re-read on metadata changes before the run fails
/// `module_gone` (a node whose metadata view trails the leader catches up well within it).
pub const MODULE_GONE_CONFIRM: Duration = Duration::from_secs(2);

/// Executor tuning.
#[derive(Clone, Debug)]
pub struct ExecutorConfig {
    /// Lease renewal interval while a job is alive (embedded mode: keeps long activations
    /// leased; `lease_ttl` then only catches stuck executors).
    pub heartbeat: Duration,
    /// The executor's own view of the lease TTL (normally the dispatcher's).
    pub lease_ttl: Duration,
    /// The executor self-fences this long before its lease would expire.
    pub self_fence_margin: Duration,
    /// Failed attempts (including the last) before the run is completed `Failed`.
    pub max_attempt_failures: u32,
    /// Base delay of the attempt retry backoff.
    pub retry_backoff: Duration,
}

impl ExecutorConfig {
    /// Heartbeat `ttl / 3`, margin `ttl / 10`, 3 attempts, 1 s backoff.
    pub fn for_lease_ttl(lease_ttl: Duration) -> Self {
        Self {
            heartbeat: lease_ttl / 3,
            lease_ttl,
            self_fence_margin: lease_ttl / 10,
            max_attempt_failures: 3,
            retry_backoff: Duration::from_secs(1),
        }
    }

    /// Delay of the retry after `failures` earlier consecutive failed attempts.
    pub fn retry_delay(&self, failures: u32) -> Duration {
        let factor = 1u32.checked_shl(failures.min(31)).unwrap_or(u32::MAX);
        self.retry_backoff
            .saturating_mul(factor)
            .min(MAX_RETRY_BACKOFF)
    }
}

impl Default for ExecutorConfig {
    /// For the dispatcher's default 30 s lease.
    fn default() -> Self {
        Self::for_lease_ttl(ostro_partition::leader::dispatcher::DEFAULT_LEASE_TTL)
    }
}

/// What the executor saw of one finished job (tests).
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct JobRecord {
    pub run: RunId,
    pub token: AttemptToken,
    /// `None` when no activation ran (module failure, RunStarted fenced, ...).
    pub activation: Option<ActivationOutcome>,
    pub outcome: ExecOutcome,
    pub revoked: bool,
    pub self_fenced: bool,
}

/// `run -> module sha` override (see [`ExecutorHooks::module_override`]).
#[doc(hidden)]
pub type ModuleOverride = Arc<dyn Fn(&RunId) -> Option<[u8; 32]> + Send + Sync>;

/// Holder of the optional [`ModuleOverride`].
#[doc(hidden)]
#[derive(Default)]
pub struct ModuleOverrideSlot(Mutex<Option<ModuleOverride>>);

impl std::fmt::Debug for ModuleOverrideSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let set = self.0.lock().map(|g| g.is_some()).unwrap_or(true);
        f.debug_tuple("ModuleOverrideSlot").field(&set).finish()
    }
}

impl ModuleOverrideSlot {
    /// Install (`Some`) or clear (`None`) the override.
    pub fn set(&self, f: Option<ModuleOverride>) {
        *self.0.lock().unwrap_or_else(|p| p.into_inner()) = f;
    }

    fn get(&self, run: &RunId) -> Option<[u8; 32]> {
        let f = self.0.lock().unwrap_or_else(|p| p.into_inner()).clone();
        f.and_then(|f| f(run))
    }
}

/// Test hooks (not part of the product surface).
///
/// p14-fixups-4: the per-job records ([`ExecutorHooks::jobs`], `remote.sinks`) grow by one
/// entry per finished job. [`Default`] (every test) records them; the production server
/// starts with [`ExecutorHooks::production`], which records nothing (the 14-23 soak's
/// anonymous-memory growth: ~430 MB of `JobRecord`s per 25 min at 2,900 runs/s).
#[doc(hidden)]
#[derive(Debug)]
pub struct ExecutorHooks {
    /// Activations started.
    pub activations: AtomicU64,
    /// Self-fences (local deadline passed without renewal).
    pub self_fences: AtomicU64,
    /// When set, every engine append first takes (and returns) one permit; a gate with 0
    /// permits stalls appends. A cancelled job stops waiting (its append is refused).
    pub pause_before_append: Mutex<Option<Arc<Semaphore>>>,
    /// Skip heartbeat renewals.
    pub suppress_heartbeat: AtomicBool,
    /// Restrict `pause_before_append` / `suppress_heartbeat` to this attempt number
    /// (0 = every attempt).
    pub only_attempt: AtomicU32,
    /// One record per finished job (only while [`ExecutorHooks::record`] is set).
    pub jobs: Mutex<Vec<JobRecord>>,
    /// Record [`jobs`](Self::jobs) and `remote.sinks` (true by default; false in
    /// [`ExecutorHooks::production`]).
    pub record: AtomicBool,
    /// WF-08 only (05-11): when it returns `Some(sha)` for a run, the executor loads that
    /// module instead of `RunRecord.module_sha` (a run "re-pinned" after a restart; there is
    /// no re-pin API before Phase 13). `None` = no override.
    pub module_override: ModuleOverrideSlot,
    /// Remote execution (07-12): sinks built by [`EngineExecutor::sink_for`] and the remote
    /// runner's message tap.
    pub remote: crate::workers::remote_executor::RemoteHooks,
}

impl Default for ExecutorHooks {
    fn default() -> Self {
        Self {
            activations: AtomicU64::new(0),
            self_fences: AtomicU64::new(0),
            pause_before_append: Mutex::new(None),
            suppress_heartbeat: AtomicBool::new(false),
            only_attempt: AtomicU32::new(0),
            jobs: Mutex::new(Vec::new()),
            record: AtomicBool::new(true),
            module_override: ModuleOverrideSlot::default(),
            remote: crate::workers::remote_executor::RemoteHooks::default(),
        }
    }
}

impl ExecutorHooks {
    /// The production server's hooks: nothing is recorded per job.
    pub fn production() -> Self {
        let h = Self::default();
        h.record.store(false, Ordering::Relaxed);
        h
    }

    /// Whether per-job records are kept.
    pub fn recording(&self) -> bool {
        self.record.load(Ordering::Relaxed)
    }

    /// Append a finished job's record (when [`recording`](Self::recording)).
    pub(crate) fn push_job(&self, rec: JobRecord) {
        if self.recording() {
            self.jobs().push(rec);
        }
    }

    fn applies(&self, n: u32) -> bool {
        let only = self.only_attempt.load(Ordering::Acquire);
        only == 0 || only == n
    }

    fn gate(&self, n: u32) -> Option<Arc<Semaphore>> {
        if !self.applies(n) {
            return None;
        }
        self.pause_before_append
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn heartbeat_suppressed(&self, n: u32) -> bool {
        self.applies(n) && self.suppress_heartbeat.load(Ordering::Acquire)
    }

    /// Records of finished jobs.
    pub fn jobs(&self) -> MutexGuard<'_, Vec<JobRecord>> {
        self.jobs.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// What to do when a run's retryable attempt failures are exhausted (07-08, OPS-01).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExhaustAction {
    /// Complete the run `Failed` (resumable; the Phase 5 behaviour and the default).
    Fail,
    /// Auto-pause the run (`PauseRun{reason: retries_exhausted}`, fenced by the token).
    Pause,
}

/// Decides [`ExhaustAction`] per run (the server installs `flow::NodeFlow`:
/// `on_retries_exhausted`, workflow policy over queue policy).
pub trait ExhaustPolicy: Send + Sync {
    fn on_exhausted(&self, record: &ostro_partition::store::values::RunRecord) -> ExhaustAction;
    /// Phase 14 (14-06, D-P14-14): the fuel one activation of `record` consumed, charged
    /// to its tenant's fuel bucket when the activation ended. Default: ignored.
    fn charge_fuel(&self, _record: &ostro_partition::store::values::RunRecord, _consumed: u64) {}
}

/// The engine-backed dispatcher executor.
#[derive(Clone)]
pub struct EngineExecutor {
    runtime: Arc<Runtime>,
    cfg: ExecutorConfig,
    hooks: Arc<ExecutorHooks>,
    modules: Arc<dyn ModuleResolver>,
    policy: Arc<dyn PolicyResolver>,
    /// `resumed_count` each run was last re-armed for (B2; in memory only).
    rearmed: Arc<Mutex<HashMap<RunId, u32>>>,
    /// Node-level guest log sink (services seam, 08-04; filled by 08-17).
    guest_logs: Arc<GuestLogSink>,
    /// The effects bridge (06-14): every job's sink hands its driver to the engine.
    bridge: Option<Arc<BridgeServices>>,
    /// Retries-exhausted policy (07-08); `None` = always fail.
    exhaust: Option<Arc<dyn ExhaustPolicy>>,
}

impl std::fmt::Debug for EngineExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineExecutor")
            .field("cfg", &self.cfg)
            .finish_non_exhaustive()
    }
}

impl EngineExecutor {
    pub fn new(runtime: Arc<Runtime>, cfg: ExecutorConfig) -> Self {
        Self {
            runtime,
            cfg,
            hooks: Arc::new(ExecutorHooks::default()),
            modules: Arc::new(NoModules),
            policy: Arc::new(InheritPolicy),
            rearmed: Arc::new(Mutex::new(HashMap::new())),
            guest_logs: Arc::new(GuestLogSink::new(&GuestLogsSection::default())),
            bridge: None,
            exhaust: None,
        }
    }

    /// Auto-pause instead of failing when `policy` says so for an exhausted retryable
    /// attempt failure (07-08). Without it every exhausted run fails (Phase 5).
    pub fn with_exhaust_policy(mut self, policy: Arc<dyn ExhaustPolicy>) -> Self {
        self.exhaust = Some(policy);
        self
    }

    /// Route every job's effects through the bridge (06-14, [`PartitionSink::with_bridge`]).
    /// Without it effects complete as `unsupported` (Phase 4 path).
    pub fn with_bridge(mut self, bridge: Arc<BridgeServices>) -> Self {
        self.bridge = Some(bridge);
        self
    }

    /// The node's guest log sink (the server passes the services seam's sink; 08-17 feeds
    /// it every live guest line).
    pub fn with_guest_log_sink(mut self, sink: Arc<GuestLogSink>) -> Self {
        self.guest_logs = sink;
        self
    }

    /// The guest log sink in use.
    pub fn guest_log_sink(&self) -> &Arc<GuestLogSink> {
        &self.guest_logs
    }

    /// Continue-as-new resolvers for every job's sink (the server wires the meta-backed
    /// [`derive::MetaModules`] / [`crate::retention::MetaPolicies`]; without them a
    /// successor on the run's own workflow and version reuses its module and retention).
    pub fn with_resolvers(
        mut self,
        modules: Arc<dyn ModuleResolver>,
        policy: Arc<dyn PolicyResolver>,
    ) -> Self {
        self.modules = modules;
        self.policy = policy;
        self
    }

    fn lock_rearmed(&self) -> MutexGuard<'_, HashMap<RunId, u32>> {
        self.rearmed.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether `run` (resumed `resumed_count` times) still needs its re-arm.
    fn rearm_due(&self, run: &RunId, resumed_count: u32) -> bool {
        resumed_count > 0 && self.lock_rearmed().get(run).copied().unwrap_or(0) < resumed_count
    }

    /// Share `hooks` (tests).
    #[doc(hidden)]
    pub fn with_hooks(mut self, hooks: Arc<ExecutorHooks>) -> Self {
        self.hooks = hooks;
        self
    }

    #[doc(hidden)]
    pub fn hooks(&self) -> &Arc<ExecutorHooks> {
        &self.hooks
    }

    pub fn runtime(&self) -> &Arc<Runtime> {
        &self.runtime
    }

    /// The sink of one activation of `job`, built exactly as the embedded path builds it
    /// (07-12, B3): continue-as-new resolvers, the guest log sink and the Phase 6 bridge
    /// (06-14 B1: in-flight effects are re-driven by the same bridge). The embedded path
    /// and the remote runner both build their sinks here (one construction site).
    pub(crate) fn sink_for(
        &self,
        job: &Job,
        inputs: Option<mpsc::UnboundedSender<Event>>,
        on_renew: Option<RenewFn>,
    ) -> PartitionSink {
        let mut sink = PartitionSink::new(job.handle.clone(), job.run, job.token, inputs, on_renew)
            .with_resolvers(Arc::clone(&self.modules), Arc::clone(&self.policy))
            .with_guest_logs(Arc::clone(&self.guest_logs))
            .with_clock(Arc::clone(self.runtime.clock()));
        if let Some(b) = &self.bridge {
            sink = sink.with_bridge(Arc::clone(b));
        }
        if self.hooks.recording() {
            self.hooks
                .remote
                .note_sink(job.reservation_kind(), self.bridge.as_ref());
        }
        sink
    }

    /// The module the run executes: the WF-08 test override, else `RunRecord.module_sha`.
    pub(crate) fn module_sha(
        &self,
        run: &RunId,
        record: &ostro_partition::store::values::RunRecord,
    ) -> Option<[u8; 32]> {
        self.hooks.module_override.get(run).or(record.module_sha)
    }

    pub fn config(&self) -> &ExecutorConfig {
        &self.cfg
    }

    /// Phase 14 (14-06): charge `consumed` fuel of one ended activation of `record` to its
    /// tenant (through the [`ExhaustPolicy`], i.e. the node flow).
    pub(crate) fn charge_fuel(
        &self,
        record: &ostro_partition::store::values::RunRecord,
        consumed: u64,
    ) {
        if let Some(p) = &self.exhaust {
            p.charge_fuel(record, consumed);
        }
    }

    /// Phase 14 (14-06): a remote activation ended. The worker's `Done` carries no fuel
    /// (14-01), so the activation's fuel limit (`engine.activation_fuel`, an upper bound)
    /// is charged.
    pub(crate) fn charge_remote_fuel(&self, record: &ostro_partition::store::values::RunRecord) {
        let limit = self.runtime.engine().config().activation_fuel;
        self.charge_fuel(record, limit);
    }

    /// 13-17: `Some(message)` when module `sha` has no metadata record (module GC deleted
    /// it) after re-reading on metadata changes for [`MODULE_GONE_CONFIRM`]; `None` when it
    /// exists or no metadata is wired.
    pub(crate) async fn module_gone(&self, sha: &[u8; 32]) -> Option<String> {
        if self.modules.module_known(sha)? {
            return None;
        }
        if let Some(mut rx) = self.modules.changes() {
            let appeared = async {
                loop {
                    if self.modules.module_known(sha) == Some(true) {
                        return true;
                    }
                    if rx.changed().await.is_err() {
                        return false;
                    }
                }
            };
            if tokio::time::timeout(MODULE_GONE_CONFIRM, appeared)
                .await
                .unwrap_or(false)
                || self.modules.module_known(sha) == Some(true)
            {
                return None;
            }
        }
        Some(format!(
            "module {} is gone: its metadata record no longer exists (module GC deleted it \
             after it was retired); the run cannot continue on it",
            ostro_blob::hex(sha)
        ))
    }
}

impl Executor for EngineExecutor {
    fn execute(&self, job: Job) -> Pin<Box<dyn Future<Output = ExecOutcome> + Send + 'static>> {
        let me = self.clone();
        Box::pin(async move { me.run_job(job).await })
    }
}

// ------------------------------------------------------------------- lease watcher

/// Lease state shared by the watcher, the renew callback and the job.
struct LeaseState {
    lease: LeaseRenewer,
    base: Instant,
    /// Last successful renewal, ms since `base`.
    last_renew_ms: AtomicU64,
    ttl: Duration,
    margin: Duration,
    self_fenced: AtomicBool,
}

impl LeaseState {
    fn renew(&self) -> bool {
        if self.lease.renew() {
            let ms = u64::try_from(self.base.elapsed().as_millis()).unwrap_or(u64::MAX);
            self.last_renew_ms.fetch_max(ms, Ordering::AcqRel);
            true
        } else {
            false
        }
    }

    /// Local self-fence deadline.
    fn deadline(&self) -> Instant {
        let local = self.base
            + Duration::from_millis(self.last_renew_ms.load(Ordering::Acquire))
            + self.ttl;
        let at = local.min(self.lease.expires_at());
        at.checked_sub(self.margin).unwrap_or(at)
    }
}

/// Bridge revoke -> cancel, heartbeat renewals, local self-fence.
async fn watch_lease(
    st: Arc<LeaseState>,
    mut revoked: watch::Receiver<bool>,
    cancel: CancellationToken,
    heartbeat: Duration,
    suppress: bool,
    hooks: Arc<ExecutorHooks>,
) {
    let heartbeat = heartbeat.max(Duration::from_millis(1));
    let mut next_hb = Instant::now() + heartbeat; // clock-exempt: heartbeat cadence
    loop {
        let deadline = st.deadline();
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = revoked.wait_for(|v| *v) => {
                // Revoked, or the dispatcher dropped the lease sender: stop either way.
                cancel.cancel();
                return;
            }
            _ = tokio::time::sleep_until(deadline) => {
                if Instant::now() >= st.deadline() { // clock-exempt: lease self-fence deadline
                    st.self_fenced.store(true, Ordering::Release);
                    hooks.self_fences.fetch_add(1, Ordering::Relaxed);
                    debug!("executor self-fenced: lease not renewed before the local deadline");
                    cancel.cancel();
                    return;
                }
            }
            _ = tokio::time::sleep_until(next_hb) => {
                next_hb = Instant::now() + heartbeat; // clock-exempt: heartbeat cadence
                if !suppress && !st.renew() {
                    cancel.cancel();
                    return;
                }
            }
        }
    }
}

/// Aborts the spawned helper tasks of a job when dropped.
struct TaskGuard(Vec<JoinHandle<()>>);

impl Drop for TaskGuard {
    fn drop(&mut self) {
        for t in &self.0 {
            t.abort();
        }
    }
}

// ------------------------------------------------------------------- input bridge

/// Forward input events to the engine strictly in journal order. `seqs` (dispatcher
/// `InputAppended`) and `sink_inputs` (the sink's unsupported completions) are wake-ups
/// only: on each, the journal is read from `next` to its end and every input event in it
/// is forwarded once. Public for the ordering test only.
///
/// Graceful handoff (13-11): once the partition starts quiescing (a handoff of the current
/// term), the bridge stops and drops the engine's input stream. A hot-parked activation
/// (its intents were flushed before it parked) is then evicted at once and the dispatcher
/// re-queues the run instead of re-running it; a running activation is evicted at its next
/// hot wait. The inputs are journaled, so the replay sees them.
#[doc(hidden)]
pub async fn input_bridge(
    handle: PartitionHandle<ostro_log::PartitionLog>,
    run: RunId,
    mut next: u64,
    mut seqs: mpsc::UnboundedReceiver<u64>,
    mut sink_inputs: mpsc::UnboundedReceiver<Event>,
    tx: mpsc::UnboundedSender<Event>,
) {
    let (mut seqs_open, mut sink_open) = (true, true);
    let mut handoff = handle.handoff().subscribe();
    let mut handoff_open = true;
    while seqs_open || sink_open {
        if handle.handoff().quiescing(handle.epoch()) {
            return;
        }
        let hint = tokio::select! {
            r = handoff.changed(), if handoff_open => {
                handoff_open = r.is_ok();
                continue;
            }
            s = seqs.recv(), if seqs_open => match s {
                Some(s) => s,
                None => { seqs_open = false; continue; }
            },
            e = sink_inputs.recv(), if sink_open => match e {
                Some(e) => e.seq,
                None => { sink_open = false; continue; }
            },
        };
        if hint < next {
            continue;
        }
        match journal_io::read_journal_from(&handle, &run, next).await {
            Ok(events) => {
                for ev in events {
                    next = ev.seq + 1;
                    if is_input(&ev.body) && tx.send(ev).is_err() {
                        return;
                    }
                }
            }
            Err(e) => {
                // The engine's next append conflicts and the run is re-activated.
                warn!(%run, error = %e, "input bridge: journal read failed; inputs stop");
                return;
            }
        }
    }
}

/// Journal events the engine accepts as delivered inputs (its `deliver_inputs` rule): the
/// completing kinds plus `SignalPayload` (96, referenced by a later `SignalMatched`) and
/// `RunTerminated` (71, a history marker). Skipping those two would leave a seq gap the
/// engine rejects as a bad journal.
fn is_input(body: &EventBody) -> bool {
    body.completes_op().is_some()
        || matches!(
            body,
            EventBody::SignalPayload(_) | EventBody::RunTerminated(_)
        )
}

// ------------------------------------------------------------------- engine sink wrapper

/// The sink the engine sees: refuses appends once the job is cancelled (self-fence /
/// revoke: no I/O after the fence), applies the test gate, and tracks the journal end as
/// the engine saw it.
struct EngineSink {
    inner: Arc<PartitionSink>,
    cancel: CancellationToken,
    gate: Option<Arc<Semaphore>>,
    engine_end: AtomicU64,
    /// Charges the fuel the activation consumed to the run's tenant (14-06), called by
    /// the engine before its terminal flush.
    on_fuel: Box<dyn Fn(u64) + Send + Sync>,
    /// The lease's embedded slot, yielded while the activation is parked hot
    /// ([`crate::exec_slot`]); `None` = held for the whole activation.
    slot: Option<Arc<SlotCell>>,
}

#[async_trait::async_trait]
impl ActivationSink for EngineSink {
    async fn append(
        &self,
        run: &RunRef,
        attempt: u32,
        from_seq: u64,
        events: Vec<Event>,
    ) -> Result<u64, AppendError> {
        if let Some(g) = &self.gate {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(AppendError::Fenced),
                p = g.acquire() => drop(p),
            }
        }
        if self.cancel.is_cancelled() {
            return Err(AppendError::Fenced);
        }
        failpoint!("executor::before_append")?;
        let r = self.inner.append(run, attempt, from_seq, events).await;
        if let Ok(next) = r {
            self.engine_end.store(next, Ordering::Release);
            failpoint!("executor::after_append_before_done")?;
        }
        r
    }

    async fn fetch_blob(&self, sha: &[u8; 32]) -> Result<Vec<u8>, AppendError> {
        self.inner.fetch_blob(sha).await
    }

    async fn done(&self, run: &RunRef, attempt: u32, outcome: ActivationOutcome) {
        self.inner.done(run, attempt, outcome).await;
    }

    fn handles_guest_logs(&self) -> bool {
        self.inner.handles_guest_logs()
    }

    fn guest_log(&self, rec: GuestLogRecord) {
        self.inner.guest_log(rec);
    }

    fn effect_driver(&self) -> Option<Arc<dyn ostro_engine::EffectDriver>> {
        self.inner.effect_driver()
    }

    fn fuel_consumed(&self, fuel: u64) {
        (self.on_fuel)(fuel);
    }

    fn exec_slot(&self) -> Option<Arc<dyn ostro_engine::ExecSlot>> {
        self.slot
            .as_ref()
            .map(|c| Arc::clone(c) as Arc<dyn ostro_engine::ExecSlot>)
    }
}

/// The failure JSON `CompleteRun{Failed}` would carry, as a `PauseRun.detail` (at most
/// [`MAX_PAUSE_DETAIL_LEN`] bytes: the message is shortened until it fits).
fn pause_detail(reason_code: &str, message: &str) -> String {
    let mut msg = message;
    loop {
        let json = String::from_utf8(derive::failure_json(reason_code, reason_code, msg))
            .unwrap_or_default();
        if json.len() <= MAX_PAUSE_DETAIL_LEN || msg.is_empty() {
            return json;
        }
        let mut cut = msg
            .len()
            .saturating_sub(json.len() - MAX_PAUSE_DETAIL_LEN)
            .min(msg.len() - 1);
        while !msg.is_char_boundary(cut) {
            cut -= 1;
        }
        msg = &msg[..cut];
    }
}

// ------------------------------------------------------------------- failpoints

/// An executor failpoint (module docs): `Ok` unless it is configured with `return`, which
/// yields `AppendError::Unavailable` naming EIO (or, with `return(enospc)`, ENOSPC).
#[cfg(feature = "failpoints")]
fn failpoint_eval(name: &str) -> Result<(), AppendError> {
    // POSIX errno values (identical on Linux and macOS).
    const EIO: i32 = 5;
    const ENOSPC: i32 = 28;
    match fail::eval(name, |arg| arg) {
        None => Ok(()),
        Some(arg) => {
            let errno = if arg.as_deref() == Some("enospc") {
                ENOSPC
            } else {
                EIO
            };
            Err(AppendError::Unavailable(format!(
                "{name} (injected): {}",
                std::io::Error::from_raw_os_error(errno)
            )))
        }
    }
}

/// The `RunStarted` append (seq 0) through both executor failpoints.
async fn failpointed_append(
    sink: &PartitionSink,
    rref: &RunRef,
    attempt: u32,
    events: Vec<Event>,
) -> Result<u64, AppendError> {
    failpoint!("executor::before_append")?;
    let next = sink.append(rref, attempt, 0, events).await?;
    failpoint!("executor::after_append_before_done")?;
    Ok(next)
}

// ------------------------------------------------------------------- the job

/// Why `RunStarted` could not be built.
enum StartErr {
    /// The record cannot produce one (bad seed / parent): fail the run.
    Fatal(String),
    /// Store or payload read failure: re-activate.
    Transient(String),
}

/// Why a job could not reach the engine.
enum Prep {
    Ready(Arc<Prepared>, [u8; 32]),
    /// Fail the run: (reason_code, message).
    Fail(&'static str, String),
}

impl EngineExecutor {
    async fn run_job(&self, job: Job) -> ExecOutcome {
        if job.record.status.is_terminal() {
            self.lock_rearmed().remove(&job.run);
            return ExecOutcome::Released;
        }
        // F9: the durable count (not the dispatcher's memory).
        let failures = job.record.attempt_failures;
        let cancel = CancellationToken::new();
        let st = Arc::new(LeaseState {
            lease: job.lease.clone(),
            base: Instant::now(), // clock-exempt: lease TTL base
            last_renew_ms: AtomicU64::new(0),
            ttl: self.cfg.lease_ttl,
            margin: self.cfg.self_fence_margin,
            self_fenced: AtomicBool::new(false),
        });
        let mut guard = TaskGuard(vec![tokio::spawn(watch_lease(
            Arc::clone(&st),
            job.revoked.clone(),
            cancel.clone(),
            self.cfg.heartbeat,
            self.hooks.heartbeat_suppressed(job.token.n),
            Arc::clone(&self.hooks),
        ))]);
        let renew_st = Arc::clone(&st);
        let on_renew: RenewFn = Arc::new(move || {
            renew_st.renew();
        });
        let (sink_tx, sink_rx) = mpsc::unbounded_channel();
        let sink = Arc::new(self.sink_for(&job, Some(sink_tx), Some(on_renew)));
        // The embedded slot cell (NodePlacement reservations; `None` under the default
        // SemaphorePlacement or once the lease is gone).
        let slot = job.with_reservation(|s: &EmbeddedSlot| s.cell());
        let Job {
            run,
            token,
            record,
            handle,
            inputs: seqs,
            revoked,
            ..
        } = job;
        let rref = RunRef {
            partition: run.partition().0,
            run_id: run.to_string(),
        };

        let (activation, outcome) = self
            .drive(
                &handle, run, token, &record, &sink, &rref, &cancel, seqs, sink_rx, failures, slot,
                &mut guard,
            )
            .await;
        drop(guard);

        let is_revoked = *revoked.borrow();
        let self_fenced = st.self_fenced.load(Ordering::Acquire);
        if sink.is_terminal() {
            self.lock_rearmed().remove(&run);
        }
        let outcome = if sink.is_terminal() {
            ExecOutcome::Released
        } else if is_revoked || self_fenced || cancel.is_cancelled() {
            if !is_revoked {
                // Self-fenced: the lease is no longer renewed, so the dispatcher revokes it
                // within its TTL and re-grants n + 1 (the value returned here is ignored).
                let mut r = revoked.clone();
                let _ = r.wait_for(|v| *v).await;
            }
            ExecOutcome::Released
        } else {
            outcome
        };
        self.hooks.push_job(JobRecord {
            run,
            token,
            activation,
            outcome,
            revoked: *revoked.borrow(),
            self_fenced,
        });
        outcome
    }

    #[allow(clippy::too_many_arguments)]
    async fn drive(
        &self,
        handle: &PartitionHandle<ostro_log::PartitionLog>,
        run: RunId,
        token: AttemptToken,
        record: &ostro_partition::store::values::RunRecord,
        sink: &Arc<PartitionSink>,
        rref: &RunRef,
        cancel: &CancellationToken,
        seqs: mpsc::UnboundedReceiver<u64>,
        sink_rx: mpsc::UnboundedReceiver<Event>,
        failures: u32,
        slot: Option<Arc<SlotCell>>,
        guard: &mut TaskGuard,
    ) -> (Option<ActivationOutcome>, ExecOutcome) {
        // 0. CPU slot: a previous activation of this lease may have ended (evicted) while
        //    parked without it; every job prepares and runs guest code holding the slot.
        if let Some(c) = &slot {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return (None, ExecOutcome::Released),
                () = c.resume() => {}
            }
        }
        // 1. Module.
        let (prepared, sha) = match self.module(run, record, sink).await {
            Prep::Ready(p, sha) => (p, sha),
            Prep::Fail(code, msg) => {
                return (None, self.fail_run(sink, code, code, &msg, false).await);
            }
        };
        if cancel.is_cancelled() {
            return (None, ExecOutcome::Released);
        }
        // 2.-3. RunStarted, re-arm, journal (shared with the remote runner, 07-12).
        let journal = match self
            .prelude(handle, run, token, record, sink, rref, cancel, &sha)
            .await
        {
            Ok(j) => j,
            Err(out) => return (None, out),
        };
        let end = journal.len() as u64;
        // 4. Ordered input bridge.
        let (eng_tx, eng_rx) = mpsc::unbounded_channel();
        guard.0.push(tokio::spawn(input_bridge(
            handle.clone(),
            run,
            end,
            seqs,
            sink_rx,
            eng_tx,
        )));
        // 5. Activate.
        let esink = Arc::new(EngineSink {
            inner: Arc::clone(sink),
            cancel: cancel.clone(),
            gate: self.hooks.gate(token.n),
            engine_end: AtomicU64::new(end),
            on_fuel: {
                let (exhaust, record) = (self.exhaust.clone(), record.clone());
                Box::new(move |fuel| {
                    if let Some(p) = &exhaust {
                        p.charge_fuel(&record, fuel);
                    }
                })
            },
            slot,
        });
        self.hooks.activations.fetch_add(1, Ordering::Relaxed);
        let act = Activate {
            run: rref.clone(),
            attempt: token.n,
            module_sha: sha,
            journal,
            inputs: Some(eng_rx),
            cancel: cancel.clone(),
        };
        // OBS-01 (08-11): the run's stored traceparent seeds the engine's deterministic trace
        // ids (activation and step spans join the caller's trace, or the derived one).
        let outcome = ostro_engine::telemetry::with_traceparent(
            record.traceparent.clone(),
            self.runtime.activate(
                &prepared,
                act,
                Arc::clone(&esink) as Arc<dyn ActivationSink>,
            ),
        )
        .await;
        if sink.is_terminal() || cancel.is_cancelled() {
            return (Some(outcome), ExecOutcome::Released);
        }
        let engine_end = esink.engine_end.load(Ordering::Acquire);
        let exec = self
            .map_outcome(sink, &outcome, engine_end, failures, record)
            .await;
        (Some(outcome), exec)
    }

    /// Everything between the module and the activation, shared by the embedded path and
    /// the remote runner (07-12): `RunStarted` on the first activation, the resume re-arm
    /// (B2) and the journal load with `repair_unsupported`. `Err` is the job's outcome.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prelude(
        &self,
        handle: &PartitionHandle<ostro_log::PartitionLog>,
        run: RunId,
        token: AttemptToken,
        record: &ostro_partition::store::values::RunRecord,
        sink: &PartitionSink,
        rref: &RunRef,
        cancel: &CancellationToken,
        sha: &[u8; 32],
    ) -> Result<Vec<Event>, ExecOutcome> {
        // 2. RunStarted on the first activation.
        if sink.next_seq() == 0 {
            match self.run_started(handle, run, record, sha).await {
                Ok(evs) => match failpointed_append(sink, rref, token.n, evs).await {
                    Ok(_) => {}
                    Err(AppendError::Fenced) => return Err(ExecOutcome::Fenced),
                    Err(AppendError::Conflict { .. }) => return Err(ExecOutcome::Reactivate),
                    Err(AppendError::Unavailable(e)) => {
                        warn!(%run, error = %e, "RunStarted append failed; re-activating");
                        tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                        return Err(ExecOutcome::Reactivate);
                    }
                },
                Err(StartErr::Fatal(msg)) => {
                    let out = self
                        .fail_run(sink, REASON_BAD_RECORD, REASON_BAD_RECORD, &msg, false)
                        .await;
                    return Err(out);
                }
                Err(StartErr::Transient(msg)) => {
                    warn!(%run, error = %msg, "RunStarted input read failed; re-activating");
                    tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                    return Err(ExecOutcome::Reactivate);
                }
            }
        }
        // 2b. Resume re-arm (B2), before the journal the activation sees is loaded.
        if self.rearm_due(&run, record.resumed_count) {
            self.rearm(handle, run, sink).await?;
            self.lock_rearmed().insert(run, record.resumed_count);
            if cancel.is_cancelled() {
                return Err(ExecOutcome::Released);
            }
        }
        // 2c. Rerun re-arm (11-07, D-P11-6): every activation while no live event exists.
        if crate::rerun::prearm_due(record, sink.next_seq()) {
            crate::rerun::before_rearm()?;
            self.rearm(handle, run, sink).await?;
        }
        // 3. Journal (+ repair of unsupported completions).
        let journal = match self.load_journal(handle, run, sink).await {
            Ok(j) => j,
            Err(e) => {
                warn!(%run, error = %e, "journal load failed");
                tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                return Err(ExecOutcome::Reactivate);
            }
        };
        if cancel.is_cancelled() {
            return Err(ExecOutcome::Released);
        }
        Ok(journal)
    }

    pub(crate) async fn map_outcome(
        &self,
        sink: &PartitionSink,
        outcome: &ActivationOutcome,
        engine_end: u64,
        failures: u32,
        record: &ostro_partition::store::values::RunRecord,
    ) -> ExecOutcome {
        match outcome {
            // The terminal append went through the sink; is_terminal() is checked first, so
            // reaching here means the run ended some other way (e.g. already terminal).
            ActivationOutcome::Completed { .. }
            | ActivationOutcome::Failed { .. }
            | ActivationOutcome::ContinuedAsNew { .. } => ExecOutcome::Released,
            ActivationOutcome::Fenced => ExecOutcome::Fenced,
            ActivationOutcome::Evicted { reason } => match reason {
                EvictReason::WaitUnsatisfied => {
                    self.cas(sink, engine_end, Derived::suspend()).await
                }
                EvictReason::StepBackoff { retry_at_nanos } => {
                    let intent = Intent::EnqueueReady(EnqueueReady {
                        ready_at_ms: derive::ceil_ms(*retry_at_nanos),
                    });
                    self.cas(sink, engine_end, Derived::new(intent)).await
                }
                EvictReason::HotWaitElapsed
                | EvictReason::BudgetPressure
                | EvictReason::AppendConflict
                | EvictReason::StepInterrupted => ExecOutcome::Reactivate,
                // Not revoked (checked by the caller): a flush hit an unavailable partition.
                EvictReason::External => {
                    tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                    ExecOutcome::Reactivate
                }
            },
            ActivationOutcome::AttemptFailed(f) => {
                self.attempt_failed(sink, f, failures, record).await
            }
        }
    }

    /// `Suspend` / `EnqueueReady` compare-and-set at the engine's journal end.
    async fn cas(&self, sink: &PartitionSink, from_seq: u64, d: Derived) -> ExecOutcome {
        match sink.submit_intents_at(from_seq, vec![d]).await {
            // EnqueueReady: the dispatcher revokes this lease right after the append and
            // queues the entry; Suspend: the run waits for an input. Either way: Released.
            Ok(_) => ExecOutcome::Released,
            // An input landed after the engine's view: never re-submit at the new end
            // (lost wake-up); re-activate so the input is replayed.
            Err(AppendError::Conflict { .. }) => ExecOutcome::Reactivate,
            Err(AppendError::Fenced) => ExecOutcome::Fenced,
            Err(AppendError::Unavailable(e)) => {
                warn!(run = %sink.run(), error = %e, "suspend/requeue submit failed; re-activating");
                tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                ExecOutcome::Reactivate
            }
        }
    }

    async fn attempt_failed(
        &self,
        sink: &PartitionSink,
        f: &AttemptFailure,
        failures: u32,
        record: &ostro_partition::store::values::RunRecord,
    ) -> ExecOutcome {
        if f.retryable() && failures.saturating_add(1) < self.cfg.max_attempt_failures {
            let after = self.cfg.retry_delay(failures);
            return ExecOutcome::Retry {
                after_ms: u64::try_from(after.as_millis()).unwrap_or(u64::MAX),
            };
        }
        // 07-08 (OPS-01): retryable exhaustion may auto-pause instead (never NonDeterminism,
        // ProtocolViolation or other non-retryable failures).
        if f.retryable()
            && self
                .exhaust
                .as_ref()
                .is_some_and(|p| p.on_exhausted(record) == ExhaustAction::Pause)
            && let Some(out) = self.auto_pause(sink, f).await
        {
            return out;
        }
        // D1: executor-level failures are resumed in place by RetryRun.
        self.fail_run(
            sink,
            f.reason_code(),
            f.reason_code(),
            &f.dlq_reason(),
            true,
        )
        .await
    }

    /// Auto-pause (07-08): `PauseRun{retries_exhausted, failure JSON, token}`. `None` when
    /// apply refused it as invalid (the caller then fails the run).
    async fn auto_pause(&self, sink: &PartitionSink, f: &AttemptFailure) -> Option<ExecOutcome> {
        let cmd = ostro_types::Command::pause_run(PauseRun {
            run_id: sink.run().as_bytes().to_vec(),
            reason: PAUSE_REASON_RETRIES_EXHAUSTED,
            detail: pause_detail(f.reason_code(), &f.dlq_reason()),
            token: Some(sink.token().into()),
            requested_at_ms: derive::ceil_ms(self.runtime.clock().now_unix_nanos()),
        });
        match sink.handle().submit_one(cmd).await {
            // Paused now (or already): the dispatcher revokes the lease on RunPaused.
            Ok(ostro_partition::ApplyOutcome::Accepted) => Some(ExecOutcome::Released),
            Ok(ostro_partition::ApplyOutcome::Rejected(r)) => match r {
                ostro_partition::RejectReason::Fenced { .. }
                | ostro_partition::RejectReason::StaleEpoch { .. }
                | ostro_partition::RejectReason::RunTerminal
                | ostro_partition::RejectReason::RunNotFound => Some(ExecOutcome::Fenced),
                other => {
                    warn!(run = %sink.run(), reject = ?other, "auto-pause rejected; failing the run");
                    None
                }
            },
            Ok(other) => {
                warn!(run = %sink.run(), outcome = ?other, "auto-pause: unexpected outcome; re-activating");
                tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                Some(ExecOutcome::Reactivate)
            }
            Err(e) => {
                warn!(run = %sink.run(), error = %e, "auto-pause submit failed; re-activating");
                tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                Some(ExecOutcome::Reactivate)
            }
        }
    }

    /// Re-arm the unresolved ops of a resumed run (B2): one zero-event `EventsAppended` at
    /// the journal end as read. `Err` = the job's outcome.
    async fn rearm(
        &self,
        handle: &PartitionHandle<ostro_log::PartitionLog>,
        run: RunId,
        sink: &PartitionSink,
    ) -> Result<(), ExecOutcome> {
        let journal = match journal_io::read_journal(handle, &run).await {
            Ok(j) => j,
            Err(e) => {
                warn!(%run, error = %e, "re-arm: journal load failed");
                tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                return Err(ExecOutcome::Reactivate);
            }
        };
        let intents = derive::rearm_unresolved(&journal);
        if intents.is_empty() {
            return Ok(());
        }
        debug!(%run, n = intents.len(), "re-arming unresolved ops after resume");
        match sink.submit_intents_at(journal.len() as u64, intents).await {
            Ok(_) => Ok(()),
            Err(AppendError::Conflict { .. }) => Err(ExecOutcome::Reactivate),
            Err(AppendError::Fenced) => Err(ExecOutcome::Fenced),
            Err(AppendError::Unavailable(e)) => {
                warn!(%run, error = %e, "re-arm submit failed; re-activating");
                tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                Err(ExecOutcome::Reactivate)
            }
        }
    }

    /// Complete the run `Failed` with a JSON reason (no journal event).
    pub(crate) async fn fail_run(
        &self,
        sink: &PartitionSink,
        reason_code: &str,
        kind: &str,
        message: &str,
        resumable: bool,
    ) -> ExecOutcome {
        let bytes = derive::failure_json(reason_code, kind, message);
        let result = match sink
            .handle()
            .prepare_payload(bytes::Bytes::from(bytes))
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!(run = %sink.run(), error = %e, "failure payload; re-activating");
                tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                return ExecOutcome::Reactivate;
            }
        };
        let completed_at_ms = derive::ceil_ms(self.runtime.clock().now_unix_nanos());
        for _ in 0..FAIL_RETRIES {
            let d = Derived::new(Intent::CompleteRun(CompleteRun {
                status: TerminalStatus::Failed as i32,
                result: Some(result.clone()),
                completed_at_ms,
                resumable,
                parent_event: None,
            }));
            match sink.submit_intents(vec![d]).await {
                Ok(_) => return ExecOutcome::Released,
                // next_seq followed `expected`; an input does not change the verdict.
                Err(AppendError::Conflict { .. }) => continue,
                Err(AppendError::Fenced) => return ExecOutcome::Fenced,
                Err(AppendError::Unavailable(e)) => {
                    warn!(run = %sink.run(), error = %e, "failure completion; re-activating");
                    tokio::time::sleep(UNAVAILABLE_PAUSE).await;
                    return ExecOutcome::Reactivate;
                }
            }
        }
        ExecOutcome::Reactivate
    }

    async fn module(
        &self,
        run: RunId,
        record: &ostro_partition::store::values::RunRecord,
        sink: &PartitionSink,
    ) -> Prep {
        let overridden = self.hooks.module_override.get(&run);
        let Some(sha) = overridden.or(record.module_sha) else {
            return Prep::Fail(REASON_NO_MODULE, "no module pinned".to_string());
        };
        if overridden.is_none()
            && let Some(msg) = self.module_gone(&sha).await
        {
            return Prep::Fail(REASON_MODULE_GONE, msg);
        }
        if let Some(p) = self.runtime.prepared(&sha) {
            return Prep::Ready(p, sha);
        }
        let wasm = match sink.fetch_blob(&sha).await {
            Ok(w) => w,
            Err(e) => {
                return Prep::Fail(
                    REASON_MODULE_NOT_FOUND,
                    format!("module {} not found: {e}", ostro_blob::hex(&sha)),
                );
            }
        };
        match self.runtime.prepare_cached(&wasm).await {
            Ok(p) => Prep::Ready(p, sha),
            Err(e) => Prep::Fail(
                REASON_MODULE_INVALID,
                format!("module {}: {e}", ostro_blob::hex(&sha)),
            ),
        }
    }

    async fn run_started(
        &self,
        handle: &PartitionHandle<ostro_log::PartitionLog>,
        run: RunId,
        record: &ostro_partition::store::values::RunRecord,
        sha: &[u8; 32],
    ) -> Result<Vec<Event>, StartErr> {
        let reader = handle.reader();
        let pref = tokio::task::spawn_blocking(move || {
            query::run_payload(&reader, &run, query::PAYLOAD_INPUT)
        })
        .await
        .map_err(|e| StartErr::Transient(format!("input read task: {e}")))?
        .map_err(|e| StartErr::Transient(format!("input read: {e}")))?;
        let bytes = match pref {
            Some(p) => handle
                .fetch_payload(&p)
                .await
                .map_err(|e| StartErr::Transient(format!("input payload: {e}")))?
                .to_vec(),
            None => Vec::new(),
        };
        first_events(record, input_payload(bytes), &ostro_blob::hex(sha))
            .map_err(|e| StartErr::Fatal(e.to_string()))
    }

    async fn load_journal(
        &self,
        handle: &PartitionHandle<ostro_log::PartitionLog>,
        run: RunId,
        sink: &PartitionSink,
    ) -> Result<Vec<Event>, String> {
        let journal = journal_io::read_journal(handle, &run)
            .await
            .map_err(|e| e.to_string())?;
        let before = sink.next_seq();
        sink.repair_unsupported(&journal)
            .await
            .map_err(|e| format!("repair: {e}"))?;
        if sink.next_seq() != before {
            return journal_io::read_journal(handle, &run)
                .await
                .map_err(|e| e.to_string());
        }
        Ok(journal)
    }
}

#[cfg(test)]
mod hook_tests {
    use super::*;

    fn rec() -> JobRecord {
        JobRecord {
            run: RunId::new_v7(ostro_types::PartitionId(0)),
            token: ostro_types::AttemptToken {
                epoch: ostro_types::Epoch(1),
                n: 1,
            },
            activation: None,
            outcome: ExecOutcome::Released,
            revoked: false,
            self_fenced: false,
        }
    }

    /// p14-fixups-4: production hooks keep no per-job records; test hooks keep them.
    #[test]
    fn production_hooks_record_no_jobs() {
        let prod = ExecutorHooks::production();
        prod.push_job(rec());
        assert!(prod.jobs().is_empty());
        let test = ExecutorHooks::default();
        test.push_job(rec());
        assert_eq!(test.jobs().len(), 1);
    }
}
