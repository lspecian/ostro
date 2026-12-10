//! Typed read helpers over a [`StoreReader`] for the dispatcher and the API (plan 04-12).
//!
//! All functions are synchronous fjall reads. Callers on an async runtime should use
//! `spawn_blocking` for the scans (`running_runs`, `ready_entries`, `journal_rows`,
//! `runs_page`). None of them is used by apply.
//!
//! - [`running_runs`]: the `running` index (in-flight runs and their current token), the
//!   leader's rebuild source for leases (DISP-01).
//! - [`ready_entries`]: every `ready` row of every queue, in key order (queue, priority
//!   descending, ready time, run).
//! - [`journal_rows`]: a run's journal from a sequence number on.
//! - [`run_record`], [`run_payload`]: one run's record and its input/result payload refs;
//!   [`run_input`]: where the input lives (the `PAYLOAD_INPUT` row or RunStarted, rc.3).
//! - [`runs_page`]: runs in key order (partition, then uuid v7 = creation time order).
//! - [`effect_row`], [`open_effects`]: a run's in-flight effects (`effects` rows, Phase 6
//!   plan 06-03). The bridge's `SendGate` (06-14) checks `effect_row` before sending.
//! - [`index_page`], [`index_state`]: newest-first bounded pages of the derived run index
//!   `x_run_index` (Phase 11 plan 11-05, OPS-05); `IndexError::Rebuilding` tells the caller to
//!   fall back to the budgeted scan.

use ostro_types::command::JournalEvent;
use ostro_types::{AttemptToken, Epoch, PayloadRef, RunId};
use prost::Message;

use crate::apply::run;
use crate::store::derived::{self, IndexState};
use crate::store::keys::{
    decode_effect_key, decode_ready_key, effect_key, effect_run_prefix, event_key, payload_key,
    run_key,
};
use crate::store::meta::K_PARTITION;
use crate::store::values::{self, EffectRow, ReadyValue, RunRecord};
use crate::store::{StoreError, StoreReader, Table};

/// `payloads` kind of a run's input.
pub const PAYLOAD_INPUT: u8 = run::PAYLOAD_INPUT;
/// `payloads` kind of a run's result (written by `CompleteRun`).
pub const PAYLOAD_RESULT: u8 = run::PAYLOAD_RESULT;

const RUN_LEN: usize = 18;

/// One decoded `ready` row: the key fields plus the [`ReadyValue`] (workflow, tenant and
/// first activation included, so a rebuild needs no run-record read). `Default` (all
/// fields empty, run id all zero bytes) lets literal sites use `..Default::default()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyEntryRow {
    pub queue: String,
    pub priority: i32,
    pub ready_at_ms: u64,
    pub run: RunId,
    pub concurrency_key: String,
    pub workflow: String,
    pub tenant: Option<String>,
    pub first_activation: bool,
}

impl Default for ReadyEntryRow {
    fn default() -> Self {
        Self {
            queue: String::new(),
            priority: 0,
            ready_at_ms: 0,
            // An 18-byte slice always parses.
            run: RunId::from_bytes(&[0; RUN_LEN]).unwrap_or_else(|_| unreachable!()),
            concurrency_key: String::new(),
            workflow: String::new(),
            tenant: None,
            first_activation: false,
        }
    }
}

fn codec(what: &str, e: impl std::fmt::Display) -> StoreError {
    StoreError::Codec(format!("{what}: {e}"))
}

fn run_id(what: &str, k: &[u8]) -> Result<RunId, StoreError> {
    RunId::from_bytes(k).map_err(|e| codec(what, e))
}

/// Every run in the `running` keyspace with its current attempt token, in run id order.
/// Bounded by the number of in-flight runs.
pub fn running_runs(r: &StoreReader) -> Result<Vec<(RunId, AttemptToken)>, StoreError> {
    r.prefix(Table::Running, &[], usize::MAX)?
        .into_iter()
        .map(|(k, v)| {
            let (epoch, n): (u32, u32) = values::decode(&v)?;
            Ok((
                run_id("running key", &k)?,
                AttemptToken {
                    epoch: Epoch(epoch),
                    n,
                },
            ))
        })
        .collect()
}

/// Up to `limit` ready rows across all queues, in key order: queues by their key encoding
/// (`u16 BE len ‖ utf8`, so shorter names first, not alphabetical), then per queue priority
/// descending, ready time, run id.
pub fn ready_entries(r: &StoreReader, limit: usize) -> Result<Vec<ReadyEntryRow>, StoreError> {
    r.prefix(Table::Ready, &[], limit)?
        .into_iter()
        .map(|(k, v)| {
            let (queue, priority, ready_at_ms, run) =
                decode_ready_key(&k).ok_or_else(|| codec("ready key", "malformed"))?;
            let rv: ReadyValue = values::decode(&v)?;
            Ok(ReadyEntryRow {
                queue,
                priority,
                ready_at_ms,
                run,
                concurrency_key: rv.concurrency_key,
                workflow: rv.workflow,
                tenant: rv.tenant,
                first_activation: rv.first,
            })
        })
        .collect()
}

/// Up to `limit` journal rows of `run` with `seq >= from_seq`, in seq order, as
/// `(seq, kind, payload)`. A stored event without a payload yields an empty inline ref
/// (the engine always sets one).
pub fn journal_rows(
    r: &StoreReader,
    run: &RunId,
    from_seq: u64,
    limit: usize,
) -> Result<Vec<(u64, u32, PayloadRef)>, StoreError> {
    let from = event_key(run, from_seq);
    // Every event key of `run` is RUN_LEN + 8 bytes, so run ‖ 0xff * 9 is above all of them.
    let mut to = run.as_bytes().to_vec();
    to.extend_from_slice(&[0xff; 9]);
    r.range(Table::Events, &from, &to, limit)?
        .into_iter()
        .map(|(_, v)| {
            let ev = JournalEvent::decode(&*v).map_err(|e| codec("journal event", e))?;
            let payload = ev
                .payload
                .unwrap_or_else(|| PayloadRef::inline(Default::default()));
            Ok((ev.seq, ev.kind, payload))
        })
        .collect()
}

/// The run record, if the run exists in this partition.
pub fn run_record(r: &StoreReader, run: &RunId) -> Result<Option<RunRecord>, StoreError> {
    r.get(Table::Runs, &run_key(run))?
        .map(|v| values::decode(&v))
        .transpose()
}

/// The payload ref of kind [`PAYLOAD_INPUT`] or [`PAYLOAD_RESULT`], if stored.
pub fn run_payload(
    r: &StoreReader,
    run: &RunId,
    kind: u8,
) -> Result<Option<PayloadRef>, StoreError> {
    r.get(Table::Payloads, &payload_key(run, kind))?
        .map(|v| PayloadRef::decode(&*v).map_err(|e| codec("payload ref", e)))
        .transpose()
}

/// Where a run's input is stored (rc.3 input dedup, see [`run_input`]).
#[derive(Clone, Debug, PartialEq)]
pub enum RunInputRef {
    /// The `PAYLOAD_INPUT` row: the raw input bytes (a run without RunStarted yet).
    Raw(PayloadRef),
    /// The payload of the RunStarted event at seq 0 (`kind`): the input is
    /// `RunStarted.input.data` of the decoded event.
    RunStarted { kind: u32, payload: PayloadRef },
}

/// The run input's location: the `PAYLOAD_INPUT` row when present, else the RunStarted
/// journal row at seq 0. The input is stored once: a StartRun carrying `run_started` writes
/// no row, and the executor's RunStarted append removes it. `None` = neither (an expired
/// run, or a run started without input). `PartitionHandle::run_input` resolves the bytes.
pub fn run_input(r: &StoreReader, run: &RunId) -> Result<Option<RunInputRef>, StoreError> {
    if let Some(p) = run_payload(r, run, PAYLOAD_INPUT)? {
        return Ok(Some(RunInputRef::Raw(p)));
    }
    let Some(v) = r.get(Table::Events, &event_key(run, 0))? else {
        return Ok(None);
    };
    let ev = JournalEvent::decode(&*v).map_err(|e| codec("journal event", e))?;
    if ev.kind != ostro_types::journal::EventKind::RunStarted.code() {
        return Ok(None);
    }
    Ok(ev.payload.map(|payload| RunInputRef::RunStarted {
        kind: ev.kind,
        payload,
    }))
}

/// Up to `limit` runs in key order, strictly after `after` (from the start if `None`).
/// Within a partition, key order is uuid v7 order, i.e. creation time order.
pub fn runs_page(
    r: &StoreReader,
    after: Option<RunId>,
    limit: usize,
) -> Result<Vec<(RunId, RunRecord)>, StoreError> {
    let rows = match after {
        None => r.prefix(Table::Runs, &[], limit)?,
        Some(a) => {
            // The smallest key above `a` is a ‖ 0x00; every run key is RUN_LEN bytes, so
            // 0xff * (RUN_LEN + 1) is above all of them.
            let mut from = run_key(&a);
            from.push(0);
            r.range(Table::Runs, &from, &[0xff; RUN_LEN + 1], limit)?
        }
    };
    rows.into_iter()
        .map(|(k, v)| Ok((run_id("run key", &k)?, values::decode(&v)?)))
        .collect()
}

/// The `effects` row of `(run, op)`: `Some` while the effect is in flight (registered, not
/// yet completed, cancelled or cleaned up). One point read.
pub fn effect_row(r: &StoreReader, run: &RunId, op: u64) -> Result<Option<EffectRow>, StoreError> {
    r.get(Table::Effects, &effect_key(run, op))?
        .map(|v| values::decode(&v))
        .transpose()
}

/// Every open `effects` row of `run` as `(op, row)`, in op order. One prefix scan.
pub fn open_effects(r: &StoreReader, run: &RunId) -> Result<Vec<(u64, EffectRow)>, StoreError> {
    r.prefix(Table::Effects, &effect_run_prefix(run), usize::MAX)?
        .into_iter()
        .map(|(k, v)| {
            let (_, op) = decode_effect_key(&k).ok_or_else(|| codec("effects key", "malformed"))?;
            Ok((op, values::decode(&v)?))
        })
        .collect()
}

/// One page of [`index_page`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexPage {
    /// `(run, created_at_ms)`, newest first (ties: higher uuid first).
    pub runs: Vec<(RunId, u64)>,
    /// Continuation token (the last key read; it carries `created_at_ms` and the uuid): pass
    /// it as `after` for the next page. `None` = the prefix is exhausted.
    pub next: Option<Vec<u8>>,
    /// Index rows read (never more than the budget).
    pub scanned: usize,
}

/// [`index_page`] failures.
#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    /// The index marker is missing or stale and a rebuild is pending: use the scan.
    #[error("run index rebuilding")]
    Rebuilding,
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Whether the run index can serve [`index_page`].
pub fn index_state(r: &StoreReader) -> IndexState {
    r.run_index_state()
}

/// Up to `min(limit, budget)` runs whose index key starts with `prefix`
/// ([`derived::index_prefix`]), newest first, strictly after the continuation token `after`.
/// Reads at most `budget` index rows (one extra row is peeked only when `limit < budget`, to
/// tell an exhausted prefix apart). `limit == 0` or `budget == 0` returns no runs and keeps
/// `after` as the token.
pub fn index_page(
    r: &StoreReader,
    prefix: &[u8],
    after: Option<&[u8]>,
    limit: usize,
    budget: usize,
) -> Result<IndexPage, IndexError> {
    if index_state(r) != IndexState::Ready {
        return Err(IndexError::Rebuilding);
    }
    let take = limit.min(budget);
    if take == 0 {
        return Ok(IndexPage {
            runs: Vec::new(),
            next: after.map(<[u8]>::to_vec),
            scanned: 0,
        });
    }
    let peek = limit < budget;
    let rows = r.run_index_rows(prefix, after, take + usize::from(peek))?;
    let partition = r
        .get(Table::Meta, K_PARTITION)?
        .ok_or_else(|| StoreError::Codec("meta key partition missing".into()))?;
    let scanned = rows.len();
    let more = if peek {
        rows.len() > take
    } else {
        rows.len() == take
    };
    let mut runs = Vec::with_capacity(take);
    let mut last = None;
    for (k, _) in rows.into_iter().take(take) {
        let (at, uuid) = derived::decode_suffix(&k)
            .ok_or_else(|| StoreError::Codec("x_run_index key too short".into()))?;
        let mut id = partition.clone();
        id.extend_from_slice(&uuid);
        let run = RunId::from_bytes(&id)
            .map_err(|e| StoreError::Codec(format!("x_run_index run id: {e}")))?;
        runs.push((run, at));
        last = Some(k);
    }
    // A rebuild that started during the read clears rows: never serve such a page.
    if index_state(r) != IndexState::Ready {
        return Err(IndexError::Rebuilding);
    }
    Ok(IndexPage {
        runs,
        next: if more { last } else { None },
        scanned,
    })
}
