//! The production `ostro.api.v1` gRPC client (13-03; D-P13-14): [`GrpcControlPlane`]
//! implements [`ControlPlane`] and every extension trait over a tonic [`Channel`], so a
//! whole control-plane call can be forwarded to another node losslessly. 13-12's
//! `PeerControlPlane` wraps one per peer over the mTLS cluster listener.
//!
//! - **Request metadata.** Every call copies [`RequestMeta::current`] into the outgoing
//!   headers (`ostro-hop`, `ostro-partition`, `ostro-partitions`, `ostro-principal`,
//!   `ostro-read-after`, [`crate::request_meta::to_metadata`]) as it is: the caller sets
//!   `hop = 1` in the scope it forwards from (13-12). A deadline in the scope becomes the
//!   request timeout (`grpc-timeout` = the remaining budget); a budget already spent fails
//!   with `unavailable` before anything is sent. Long-poll calls (`await_result`) clamp
//!   their wait to the remaining budget.
//! - **Consistency.** A response's `ostro-consistency` header is published into the
//!   caller's out-slot ([`crate::request_meta::set_consistency`]).
//! - **Errors.** [`status_to_error`] is the exact inverse of [`crate::grpc::to_status`]:
//!   code (with the `RESOURCE_EXHAUSTED` + `retry_after_ms` rule for `rate_limited`),
//!   message and JSON details (e.g. `not_leader {partition, leader, leader_addr, epoch}`)
//!   come back unchanged. Transport-level `DEADLINE_EXCEEDED` / `CANCELLED`, which the
//!   server never emits, are `unavailable`.
//! - **No retries.** The client sends each call once; 13-12 owns the retry policy.
//! - **REST-only methods.** `presigned_object`, `dev_time`, `dev_skip`, `replay_module`,
//!   `HookIngress::deliver` and `AdminApi::backup` have no gRPC twin (D-P10-18, the
//!   presign signature and the backup stream are node-local); the client answers
//!   `unimplemented` with `details.method` for them, explicitly.
//!
//! Every trait method has an explicit body here (no trait default is relied on);
//! `every_trait_method_is_overridden` pins that against the trait sources.

use std::time::{Duration, Instant};

use ostro_proto::api::v1 as pb;
use ostro_proto::prost::Message;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::{BoxFuture, Bytes, http};
use tonic::transport::Channel;

use crate::domain::{self, ControlPlane};
use crate::error::{ApiError, ErrorCode};
use crate::grpc::run_status_from_proto;
use crate::phase7;
use crate::phase8::{
    AdminApi, BackupStream, HookIngress, HookRequest, HookResponse, LogLevelDto, RunLogLine,
    RunLogsApi, RunLogsRequest, RunLogsResponse, ScheduleApi, ScheduleDto, WebhookApi, WebhookDto,
};
use crate::phase11::{self, InventoryApi, OpsApi};
use crate::phase13::{self, ClusterApi, ModuleLifecycleApi};
use crate::phase13_adapters::init_to_proto;
use crate::request_meta::{self, HEADER_CONSISTENCY, RequestMeta};

/// Default cap on encoded / decoded messages (above the 64 MiB default module limit plus
/// headroom); see [`GrpcControlPlane::with_max_message_bytes`].
pub const DEFAULT_MAX_MESSAGE_BYTES: usize = 80 * 1024 * 1024;

/// A `ControlPlane` (and every extension trait) over an `ostro.api.v1` gRPC channel.
#[derive(Clone, Debug)]
pub struct GrpcControlPlane {
    channel: Channel,
    max_message_bytes: usize,
}

/// Whether tonic built `s` on this side from a failure below the gRPC layer (the
/// connection reset or closed mid-call, an I/O error): such a status carries the error it
/// came from as its source (including a `hyper::Error`: an h2 reset or a body read failure
/// mid-response, which tonic reports as `INTERNAL "h2 protocol error: ..."`). A status decoded from a server's trailers has no source.
fn is_client_transport_failure(s: &tonic::Status) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(s);
    while let Some(e) = cur {
        if e.is::<tonic::transport::Error>() || e.is::<std::io::Error>() || e.is::<hyper::Error>() {
            return true;
        }
        cur = e.source();
    }
    false
}

/// `tonic::Status` -> [`ApiError`]: the exact inverse of [`crate::grpc::to_status`].
///
/// Transport failures are `unavailable` (reason-less, the routed caller's retry rule):
/// `DEADLINE_EXCEEDED` / `CANCELLED`, and the `UNKNOWN "transport error"` (or an h2
/// `INTERNAL`) that tonic synthesises on this side when the peer's connection dies
/// mid-call. A server never sends `UNKNOWN` ([`ErrorCode::grpc_code`] has no such row), and
/// a server's `INTERNAL` has no source error, so both keep the table.
pub fn status_to_error(s: &tonic::Status) -> ApiError {
    let details = crate::grpc::status_details(s);
    let code = match s.code() {
        tonic::Code::DeadlineExceeded | tonic::Code::Cancelled => ErrorCode::Unavailable,
        tonic::Code::Unknown | tonic::Code::Internal if is_client_transport_failure(s) => {
            ErrorCode::Unavailable
        }
        c => ErrorCode::from_grpc_code_and_details(c, details.as_ref()),
    };
    ApiError {
        code,
        message: s.message().to_owned(),
        details,
    }
}

fn rest_only(method: &str) -> ApiError {
    ApiError::new(
        ErrorCode::Unimplemented,
        format!("{method} has no gRPC twin (REST-only); call it on the serving node"),
    )
    .with_details(serde_json::json!({ "method": method }))
}

fn deadline_spent() -> ApiError {
    ApiError::unavailable("the request deadline expired before the call was forwarded")
}

fn bad_reply(what: &str) -> ApiError {
    ApiError::internal(format!("malformed gRPC reply: {what}"))
}

fn json_bytes(v: &serde_json::Value) -> Vec<u8> {
    serde_json::to_vec(v).unwrap_or_default()
}

fn json_from(field: &str, bytes: &[u8]) -> Result<serde_json::Value, ApiError> {
    if bytes.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    serde_json::from_slice(bytes).map_err(|e| bad_reply(&format!("{field}: {e}")))
}

/// The remaining budget of the current scope (`None` = no deadline).
fn remaining(meta: Option<&RequestMeta>) -> Result<Option<Duration>, ApiError> {
    match meta.and_then(|m| m.deadline) {
        None => Ok(None),
        Some(d) => {
            // clock-exempt: request deadlines are wall-time budgets of the caller.
            let left = d.saturating_duration_since(Instant::now());
            if left.is_zero() {
                Err(deadline_spent())
            } else {
                Ok(Some(left))
            }
        }
    }
}

/// Build the outgoing request: metadata headers and the remaining deadline.
fn request<T>(msg: T) -> Result<tonic::Request<T>, ApiError> {
    let meta = RequestMeta::current();
    let mut r = tonic::Request::new(msg);
    if let Some(m) = &meta {
        request_meta::to_metadata(m, r.metadata_mut());
    }
    if let Some(left) = remaining(meta.as_ref())? {
        r.set_timeout(left);
    }
    Ok(r)
}

/// Await a call: publish `ostro-consistency`, map errors.
async fn finish(fut: BoxFuture<tonic::Response<Bytes>, tonic::Status>) -> Result<Bytes, ApiError> {
    match fut.await {
        Ok(resp) => {
            if let Some(t) = resp
                .metadata()
                .get(HEADER_CONSISTENCY)
                .and_then(|v| v.to_str().ok())
            {
                request_meta::set_consistency(t.to_owned());
            }
            Ok(resp.into_inner())
        }
        Err(s) => Err(status_to_error(&s)),
    }
}

/// Pass-through codec: the messages are already protobuf-encoded [`Bytes`]. Every call
/// shares one `tonic::client::Grpc::unary` instantiation (and one transport future)
/// instead of one per method and message pair (binary size, docs/binary-size.md); the
/// typed (prost) encode / decode happens around it in [`GrpcControlPlane::unary`]. The
/// bytes on the wire are the same as with the generated clients.
#[derive(Clone, Copy, Debug, Default)]
struct RawCodec;

/// [`RawCodec`]'s encoder.
#[derive(Clone, Copy, Debug, Default)]
struct RawEncoder;

/// [`RawCodec`]'s decoder.
#[derive(Clone, Copy, Debug, Default)]
struct RawDecoder;

impl Codec for RawCodec {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = RawEncoder;
    type Decoder = RawDecoder;

    fn encoder(&mut self) -> RawEncoder {
        RawEncoder
    }

    fn decoder(&mut self) -> RawDecoder {
        RawDecoder
    }
}

impl Encoder for RawEncoder {
    type Item = Bytes;
    type Error = tonic::Status;

    fn encode(&mut self, item: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), tonic::Status> {
        bytes::BufMut::put(dst, item);
        Ok(())
    }
}

impl Decoder for RawDecoder {
    type Item = Bytes;
    type Error = tonic::Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, tonic::Status> {
        let n = bytes::Buf::remaining(src);
        Ok(Some(bytes::Buf::copy_to_bytes(src, n)))
    }
}

/// One unary call: `call!(self, "Service", "Method", pb::Reply, request_message)` calls
/// `/ostro.api.v1.Service/Method` (the generated clients' path and `GrpcMethod`).
macro_rules! call {
    ($self:ident, $svc:literal, $m:literal, $resp:ty, $msg:expr) => {{
        $self
            .unary::<_, $resp>(
                concat!("/ostro.api.v1.", $svc, "/", $m),
                concat!("ostro.api.v1.", $svc),
                $m,
                $msg,
            )
            .await
    }};
}

impl GrpcControlPlane {
    /// A client over `channel`.
    pub fn new(channel: Channel) -> Self {
        Self {
            channel,
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
        }
    }

    /// The underlying channel.
    pub fn channel(&self) -> &Channel {
        &self.channel
    }

    /// Cap encoded and decoded messages at `n` bytes (forwarders set it to the node's
    /// `api.max_module_bytes` plus headroom when that exceeds the default).
    pub fn with_max_message_bytes(mut self, n: usize) -> Self {
        self.max_message_bytes = n;
        self
    }

    /// The typed side of a unary call: request metadata and deadline ([`request`]), the
    /// protobuf encode, the shared transport ([`Self::unary_raw`]) and the reply decode
    /// (a malformed reply is `INTERNAL`, as with `tonic_prost::ProstCodec`).
    async fn unary<Q: Message, R: Message + Default>(
        &self,
        path: &'static str,
        service: &'static str,
        method: &'static str,
        msg: Q,
    ) -> Result<R, ApiError> {
        let mut req = request(Bytes::from(msg.encode_to_vec()))?;
        req.extensions_mut()
            .insert(tonic::GrpcMethod::new(service, method));
        let reply = finish(self.unary_raw(path, req)).await?;
        R::decode(reply).map_err(|e| status_to_error(&tonic::Status::internal(e.to_string())))
    }

    /// The untyped transport of every call (not generic: compiled once).
    fn unary_raw(
        &self,
        path: &'static str,
        req: tonic::Request<Bytes>,
    ) -> BoxFuture<tonic::Response<Bytes>, tonic::Status> {
        let mut grpc = tonic::client::Grpc::new(self.channel.clone())
            .max_decoding_message_size(self.max_message_bytes)
            .max_encoding_message_size(self.max_message_bytes);
        Box::pin(async move {
            grpc.ready()
                .await
                .map_err(|e| tonic::Status::unknown(format!("Service was not ready: {e}")))?;
            grpc.unary(req, http::uri::PathAndQuery::from_static(path), RawCodec)
                .await
        })
    }
}

// ---------------------------------------------------------------------------------
// Reply conversions (proto -> domain) the server side never needed
// ---------------------------------------------------------------------------------

fn status(field: &str, v: i32) -> Result<domain::RunStatus, ApiError> {
    run_status_from_proto(field, v).map_err(|e| bad_reply(&e.message))
}

fn module_info(m: pb::ModuleInfo) -> domain::ModuleInfo {
    domain::ModuleInfo {
        sha256: m.sha256,
        size_bytes: m.size_bytes,
        language: m.language,
        workflows: m
            .workflows
            .into_iter()
            .map(|w| domain::WorkflowRef {
                name: w.name,
                version: w.version,
            })
            .collect(),
        uploaded_at_ms: m.uploaded_at_ms,
    }
}

fn workflow_info(w: pb::WorkflowInfo) -> domain::WorkflowInfo {
    domain::WorkflowInfo {
        name: w.name,
        active_version: w.active_version,
        versions: w
            .versions
            .into_iter()
            .map(|v| domain::WorkflowVersionInfo {
                version: v.version,
                module_sha256: v.module_sha256,
                default_queue: v.default_queue,
                run_timeout_ms: v.run_timeout_ms,
            })
            .collect(),
        record_version: w.record_version,
    }
}

fn run_info(r: pb::RunInfo) -> Result<domain::RunInfo, ApiError> {
    Ok(domain::RunInfo {
        status: status("status", r.status)?,
        run_id: r.run_id,
        workflow: r.workflow,
        version: r.version,
        module_sha256: r.module_sha256,
        queue: r.queue,
        attempt: r.attempt,
        tags: r.tags,
        tenant: r.tenant,
        traceparent: r.traceparent,
        priority: r.priority,
        concurrency_key: r.concurrency_key,
        created_at_ms: r.created_at_ms,
        completed_at_ms: r.completed_at_ms,
        published_status_json: r.published_status_json,
        result_json: r.result_json,
        failure: r.failure,
        attempt_failures: r.attempt_failures,
        retention_ms: r.retention_ms,
        schedule_to_start_ms: r.schedule_to_start_ms,
        pause: r.pause.map(|p| phase7::RunPauseMark {
            reason: p.reason,
            detail: p.detail,
            at_ms: p.at_ms,
        }),
    })
}

fn conflict_policy(p: domain::ConflictPolicy) -> i32 {
    (match p {
        domain::ConflictPolicy::ReturnExisting => pb::ConflictPolicy::ReturnExisting,
        domain::ConflictPolicy::Reject => pb::ConflictPolicy::Reject,
    }) as i32
}

fn list_order(o: domain::ListOrder) -> i32 {
    (match o {
        domain::ListOrder::Oldest => pb::ListOrder::Oldest,
        domain::ListOrder::Newest => pb::ListOrder::Newest,
    }) as i32
}

fn retry_mode(v: i32) -> Result<domain::RetryMode, ApiError> {
    match pb::RetryMode::try_from(v) {
        Ok(pb::RetryMode::Resumed) => Ok(domain::RetryMode::Resumed),
        Ok(pb::RetryMode::Restarted) => Ok(domain::RetryMode::Restarted),
        _ => Err(bad_reply(&format!("retry mode {v}"))),
    }
}

fn placement(v: i32) -> Result<phase7::Placement, ApiError> {
    match pb::Placement::try_from(v) {
        Ok(pb::Placement::Embedded) => Ok(phase7::Placement::Embedded),
        Ok(pb::Placement::Workers) => Ok(phase7::Placement::Workers),
        Ok(pb::Placement::Auto) => Ok(phase7::Placement::Auto),
        _ => Err(bad_reply(&format!("placement {v}"))),
    }
}

fn queue_flow_info(i: pb::QueueFlowInfo) -> Result<phase7::QueueFlowInfo, ApiError> {
    Ok(phase7::QueueFlowInfo {
        queue: i.queue,
        version: i.version,
        flow: phase7::QueueFlow::try_from(i.flow.unwrap_or_default())
            .map_err(|e| bad_reply(&e.message))?,
    })
}

fn level_to_proto(l: LogLevelDto) -> i32 {
    (match l {
        LogLevelDto::Trace => pb::LogLevel::Trace,
        LogLevelDto::Debug => pb::LogLevel::Debug,
        LogLevelDto::Info => pb::LogLevel::Info,
        LogLevelDto::Warn => pb::LogLevel::Warn,
        LogLevelDto::Error => pb::LogLevel::Error,
    }) as i32
}

fn level_from_proto(v: i32) -> Result<LogLevelDto, ApiError> {
    match pb::LogLevel::try_from(v) {
        Ok(pb::LogLevel::Trace) => Ok(LogLevelDto::Trace),
        Ok(pb::LogLevel::Debug) => Ok(LogLevelDto::Debug),
        Ok(pb::LogLevel::Info) => Ok(LogLevelDto::Info),
        Ok(pb::LogLevel::Warn) => Ok(LogLevelDto::Warn),
        Ok(pb::LogLevel::Error) => Ok(LogLevelDto::Error),
        _ => Err(bad_reply(&format!("log level {v}"))),
    }
}

fn schedule(s: pb::Schedule) -> Result<ScheduleDto, ApiError> {
    ScheduleDto::try_from(s).map_err(|e| bad_reply(&e.message))
}

fn webhook(w: pb::Webhook) -> Result<WebhookDto, ApiError> {
    WebhookDto::try_from(w).map_err(|e| bad_reply(&e.message))
}

// ---------------------------------------------------------------------------------
// ControlPlane
// ---------------------------------------------------------------------------------

#[async_trait::async_trait]
impl ControlPlane for GrpcControlPlane {
    async fn upload_module(
        &self,
        req: domain::UploadModule,
    ) -> Result<domain::UploadModuleResult, ApiError> {
        let r = call!(
            self,
            "Modules",
            "Upload",
            pb::UploadModuleResponse,
            pb::UploadModuleRequest {
                sha256: req.sha256,
                wasm: req.wasm.to_vec(),
                language: req.language,
                tenant: req.tenant,
                name: req.name,
                // Phase 14 (14-02): forwarded uploads keep their signatures.
                signatures: req.signatures,
            }
        )?;
        Ok(domain::UploadModuleResult {
            module: module_info(r.module.ok_or_else(|| bad_reply("module missing"))?),
            created: r.created,
            replaced: r.replaced,
            previous_module: r.previous_module.filter(|_| r.replaced),
        })
    }

    async fn get_module(&self, sha256: String) -> Result<domain::ModuleInfo, ApiError> {
        let m = call!(
            self,
            "Modules",
            "Get",
            pb::ModuleInfo,
            pb::GetModuleRequest { sha256 }
        )?;
        Ok(module_info(m))
    }

    async fn list_workflows(&self) -> Result<Vec<domain::WorkflowInfo>, ApiError> {
        let r = call!(
            self,
            "Workflows",
            "List",
            pb::ListWorkflowsResponse,
            pb::ListWorkflowsRequest {}
        )?;
        Ok(r.workflows.into_iter().map(workflow_info).collect())
    }

    async fn activate_workflow(
        &self,
        req: domain::ActivateWorkflow,
    ) -> Result<domain::WorkflowInfo, ApiError> {
        let w = call!(
            self,
            "Workflows",
            "Activate",
            pb::WorkflowInfo,
            pb::ActivateWorkflowRequest {
                name: req.name,
                version: req.version,
                expected_version: req.expected_version,
            }
        )?;
        Ok(workflow_info(w))
    }

    async fn start_run(
        &self,
        req: domain::StartRunRequest,
    ) -> Result<domain::StartRunResult, ApiError> {
        let r = call!(
            self,
            "Runs",
            "Start",
            pb::StartRunResponse,
            pb::StartRunRequest {
                workflow: req.workflow,
                input_json: req.input_json,
                version: req.version,
                queue: req.queue,
                delay_ms: req.delay_ms,
                priority: req.priority,
                tags: req.tags,
                traceparent: req.traceparent,
                tenant: req.tenant,
                idempotency_key: req.idempotency_key,
                conflict_policy: conflict_policy(req.conflict_policy),
                concurrency_key: req.concurrency_key,
                schedule_to_start_timeout_ms: req.schedule_to_start_ms,
                retention_ms: req.retention_ms,
                dry_run: req.dry_run,
            }
        )?;
        Ok(domain::StartRunResult {
            run_id: r.run_id,
            created: r.created,
            dry_run: r.dry_run,
        })
    }

    async fn get_run(&self, run_id: String) -> Result<domain::RunInfo, ApiError> {
        run_info(call!(
            self,
            "Runs",
            "Get",
            pb::RunInfo,
            pb::GetRunRequest { run_id }
        )?)
    }

    async fn run_history(
        &self,
        req: domain::HistoryRequest,
    ) -> Result<domain::HistoryPage, ApiError> {
        let p = call!(
            self,
            "Runs",
            "History",
            pb::RunHistoryResponse,
            pb::RunHistoryRequest {
                run_id: req.run_id,
                from_seq: req.from_seq,
                limit: req.limit,
            }
        )?;
        Ok(domain::HistoryPage {
            events: p
                .events
                .into_iter()
                .map(|e| domain::HistoryEvent {
                    seq: e.seq,
                    kind: e.kind,
                    ts_ms: e.ts_ms,
                    summary: e.summary,
                    details_json: e.details_json,
                    attempt: e.attempt,
                })
                .collect(),
            next_from_seq: p.next_from_seq,
        })
    }

    async fn list_runs(&self, req: domain::ListRunsRequest) -> Result<domain::RunPage, ApiError> {
        let p = call!(
            self,
            "Runs",
            "List",
            pb::ListRunsResponse,
            pb::ListRunsRequest {
                workflow: req.workflow,
                status: req.status.map(|s| pb::RunStatus::from(s) as i32),
                queue: req.queue,
                tag: req.tag,
                created_after_ms: req.created_after_ms,
                created_before_ms: req.created_before_ms,
                limit: req.limit,
                page_token: req.page_token,
                tags: req.tags,
                order: list_order(req.order),
                dlq: req.dlq,
                tenant: req.tenant,
            }
        )?;
        Ok(domain::RunPage {
            runs: p
                .runs
                .into_iter()
                .map(|r| {
                    Ok(domain::RunSummary {
                        status: status("runs.status", r.status)?,
                        run_id: r.run_id,
                        workflow: r.workflow,
                        version: r.version,
                        queue: r.queue,
                        created_at_ms: r.created_at_ms,
                        tags: r.tags,
                    })
                })
                .collect::<Result<_, ApiError>>()?,
            next_page_token: p.next_page_token,
        })
    }

    /// Always `true`: the channel connects lazily; readiness is the serving node's concern
    /// (a call to an unready node answers `unavailable`).
    fn ready(&self) -> bool {
        true
    }

    async fn signal_run(
        &self,
        r: domain::SignalRequest,
    ) -> Result<domain::SignalResponse, ApiError> {
        let s = call!(
            self,
            "Runs",
            "Signal",
            pb::SignalRunResponse,
            pb::SignalRunRequest {
                payload_json: json_bytes(&r.payload),
                run_id: r.run_id,
                name: r.name,
                request_id: r.request_id,
                dry_run: r.dry_run,
            }
        )?;
        Ok(domain::SignalResponse {
            accepted: s.accepted,
            duplicate: s.duplicate,
            dry_run: s.dry_run,
        })
    }

    async fn cancel_run(
        &self,
        r: domain::CancelRequest,
    ) -> Result<domain::CancelResponse, ApiError> {
        let c = call!(
            self,
            "Runs",
            "Cancel",
            pb::CancelRunResponse,
            pb::CancelRunRequest {
                run_id: r.run_id,
                reason: r.reason,
                dry_run: r.dry_run,
            }
        )?;
        Ok(domain::CancelResponse {
            already_requested: c.already_requested,
            dry_run: c.dry_run,
        })
    }

    async fn terminate_run(
        &self,
        r: domain::TerminateRequest,
    ) -> Result<domain::TerminateResponse, ApiError> {
        let t = call!(
            self,
            "Runs",
            "Terminate",
            pb::TerminateRunResponse,
            pb::TerminateRunRequest {
                run_id: r.run_id,
                reason: r.reason,
                dry_run: r.dry_run,
            }
        )?;
        Ok(domain::TerminateResponse {
            status: status("status", t.status)?,
            dry_run: t.dry_run,
        })
    }

    async fn retry_run(&self, r: domain::RetryRequest) -> Result<domain::RetryResponse, ApiError> {
        let t = call!(
            self,
            "Runs",
            "Retry",
            pb::RetryRunResponse,
            pb::RetryRunRequest {
                run_id: r.run_id,
                dry_run: r.dry_run,
            }
        )?;
        Ok(domain::RetryResponse {
            mode: retry_mode(t.mode)?,
            run_id: t.run_id,
            dry_run: t.dry_run,
        })
    }

    /// The wait is clamped to the remaining deadline (long-poll rule).
    async fn await_result(
        &self,
        r: domain::AwaitResultRequest,
    ) -> Result<domain::AwaitResultResponse, ApiError> {
        let wait_ms = match remaining(RequestMeta::current().as_ref())? {
            Some(left) => r
                .wait_ms
                .min(u64::try_from(left.as_millis()).unwrap_or(u64::MAX)),
            None => r.wait_ms,
        };
        let a = call!(
            self,
            "Runs",
            "AwaitResult",
            pb::AwaitResultResponse,
            pb::AwaitResultRequest {
                run_id: r.run_id,
                wait_ms,
                follow_continuations: r.follow_continuations,
            }
        )?;
        Ok(domain::AwaitResultResponse {
            status: status("status", a.status)?,
            run_id: a.run_id,
            completed: a.completed,
            result: a
                .result_json
                .as_deref()
                .map(|b| json_from("result_json", b))
                .transpose()?,
            failure: a
                .failure_json
                .as_deref()
                .map(|b| json_from("failure_json", b))
                .transpose()?,
        })
    }

    async fn complete_token(
        &self,
        r: domain::CompleteTokenRequest,
    ) -> Result<domain::CompleteTokenResponse, ApiError> {
        let c = call!(
            self,
            "Tokens",
            "Complete",
            pb::CompleteTokenResponse,
            pb::CompleteTokenRequest {
                payload_json: json_bytes(&r.payload),
                token: r.token,
                dry_run: r.dry_run,
            }
        )?;
        Ok(domain::CompleteTokenResponse {
            run_id: c.run_id,
            accepted: c.accepted,
            dry_run: c.dry_run,
        })
    }

    async fn set_workflow_policy(
        &self,
        workflow: String,
        p: domain::RunPolicy,
    ) -> Result<domain::RunPolicy, ApiError> {
        let p = call!(
            self,
            "Workflows",
            "SetPolicy",
            pb::RunPolicy,
            pb::SetWorkflowPolicyRequest {
                name: workflow,
                policy: Some(p.into()),
            }
        )?;
        Ok(p.into())
    }

    async fn get_workflow_policy(&self, workflow: String) -> Result<domain::RunPolicy, ApiError> {
        let p = call!(
            self,
            "Workflows",
            "GetPolicy",
            pb::RunPolicy,
            pb::GetWorkflowPolicyRequest { name: workflow }
        )?;
        Ok(p.into())
    }

    async fn set_queue_policy(
        &self,
        queue: String,
        p: domain::RunPolicy,
    ) -> Result<domain::RunPolicy, ApiError> {
        let p = call!(
            self,
            "Workflows",
            "SetQueuePolicy",
            pb::RunPolicy,
            pb::SetQueuePolicyRequest {
                name: queue,
                policy: Some(p.into()),
            }
        )?;
        Ok(p.into())
    }

    async fn get_queue_policy(&self, queue: String) -> Result<domain::RunPolicy, ApiError> {
        let p = call!(
            self,
            "Workflows",
            "GetQueuePolicy",
            pb::RunPolicy,
            pb::GetQueuePolicyRequest { name: queue }
        )?;
        Ok(p.into())
    }

    async fn put_secret(&self, req: domain::PutSecret) -> Result<domain::SecretInfo, ApiError> {
        let s = call!(
            self,
            "Secrets",
            "PutSecret",
            pb::SecretInfo,
            pb::PutSecretRequest {
                name: req.name,
                value: req.value,
                tenant: req.tenant,
            }
        )?;
        Ok(domain::SecretInfo {
            name: s.name,
            key_id: s.key_id,
            tenant: s.tenant,
        })
    }

    async fn list_secrets(
        &self,
        tenant: Option<String>,
    ) -> Result<Vec<domain::SecretInfo>, ApiError> {
        let r = call!(
            self,
            "Secrets",
            "ListSecrets",
            pb::ListSecretsResponse,
            pb::ListSecretsRequest { tenant }
        )?;
        Ok(r.secrets
            .into_iter()
            .map(|s| domain::SecretInfo {
                name: s.name,
                key_id: s.key_id,
                tenant: s.tenant,
            })
            .collect())
    }

    async fn delete_secret(&self, name: String, tenant: Option<String>) -> Result<(), ApiError> {
        call!(
            self,
            "Secrets",
            "DeleteSecret",
            pb::DeleteSecretResponse,
            pb::DeleteSecretRequest { name, tenant }
        )?;
        Ok(())
    }

    async fn put_grant(&self, g: domain::GrantInfo) -> Result<domain::GrantInfo, ApiError> {
        let g = call!(
            self,
            "Secrets",
            "PutGrant",
            pb::GrantInfo,
            pb::PutGrantRequest {
                grant: Some(g.into()),
            }
        )?;
        Ok(g.into())
    }

    async fn list_grants(
        &self,
        module: Option<String>,
    ) -> Result<Vec<domain::GrantInfo>, ApiError> {
        let r = call!(
            self,
            "Secrets",
            "ListGrants",
            pb::ListGrantsResponse,
            pb::ListGrantsRequest { module }
        )?;
        Ok(r.grants.into_iter().map(Into::into).collect())
    }

    async fn delete_grant(&self, id: String) -> Result<(), ApiError> {
        call!(
            self,
            "Secrets",
            "DeleteGrant",
            pb::DeleteGrantResponse,
            pb::DeleteGrantRequest { id }
        )?;
        Ok(())
    }

    async fn put_connection(
        &self,
        c: domain::ConnectionInfo,
    ) -> Result<domain::ConnectionInfo, ApiError> {
        let c = call!(
            self,
            "Connectors",
            "PutConnection",
            pb::ConnectionInfo,
            pb::PutConnectionRequest {
                connection: Some(c.into()),
            }
        )?;
        domain::ConnectionInfo::try_from(c).map_err(|e| bad_reply(&e.message))
    }

    async fn get_connection(&self, name: String) -> Result<domain::ConnectionInfo, ApiError> {
        let c = call!(
            self,
            "Connectors",
            "GetConnection",
            pb::ConnectionInfo,
            pb::GetConnectionRequest { name }
        )?;
        domain::ConnectionInfo::try_from(c).map_err(|e| bad_reply(&e.message))
    }

    async fn list_connections(&self) -> Result<Vec<domain::ConnectionInfo>, ApiError> {
        let r = call!(
            self,
            "Connectors",
            "ListConnections",
            pb::ListConnectionsResponse,
            pb::ListConnectionsRequest {}
        )?;
        r.connections
            .into_iter()
            .map(|c| domain::ConnectionInfo::try_from(c).map_err(|e| bad_reply(&e.message)))
            .collect()
    }

    async fn delete_connection(&self, name: String) -> Result<(), ApiError> {
        call!(
            self,
            "Connectors",
            "DeleteConnection",
            pb::DeleteConnectionResponse,
            pb::DeleteConnectionRequest { name }
        )?;
        Ok(())
    }

    async fn put_egress(&self, e: domain::EgressInfo) -> Result<domain::EgressInfo, ApiError> {
        let e = call!(
            self,
            "Connectors",
            "PutEgress",
            pb::EgressInfo,
            pb::PutEgressRequest {
                egress: Some(e.into()),
            }
        )?;
        Ok(e.into())
    }

    async fn get_egress(&self, module: String) -> Result<domain::EgressInfo, ApiError> {
        let e = call!(
            self,
            "Connectors",
            "GetEgress",
            pb::EgressInfo,
            pb::GetEgressRequest { module }
        )?;
        Ok(e.into())
    }

    async fn list_egress(&self) -> Result<Vec<domain::EgressInfo>, ApiError> {
        let r = call!(
            self,
            "Connectors",
            "ListEgress",
            pb::ListEgressResponse,
            pb::ListEgressRequest {}
        )?;
        Ok(r.policies.into_iter().map(Into::into).collect())
    }

    async fn delete_egress(&self, module: String) -> Result<(), ApiError> {
        call!(
            self,
            "Connectors",
            "DeleteEgress",
            pb::DeleteEgressResponse,
            pb::DeleteEgressRequest { module }
        )?;
        Ok(())
    }

    /// REST-only (the presign signature is checked by the serving node's local route).
    async fn presigned_object(
        &self,
        req: domain::PresignedObjectRequest,
    ) -> Result<domain::PresignedObjectResponse, ApiError> {
        let _ = req;
        Err(rest_only("presigned_object"))
    }

    async fn get_queue_flow(&self, queue: String) -> Result<phase7::QueueFlowInfo, ApiError> {
        let i = call!(
            self,
            "Queues",
            "GetQueueFlow",
            pb::QueueFlowInfo,
            pb::GetQueueFlowRequest { name: queue }
        )?;
        queue_flow_info(i)
    }

    async fn put_queue_flow(
        &self,
        queue: String,
        flow: phase7::QueueFlow,
        expected_version: Option<u64>,
    ) -> Result<phase7::QueueFlowInfo, ApiError> {
        let i = call!(
            self,
            "Queues",
            "PutQueueFlow",
            pb::QueueFlowInfo,
            pb::PutQueueFlowRequest {
                name: queue,
                flow: Some(flow.into()),
                expected_version,
            }
        )?;
        queue_flow_info(i)
    }

    async fn pause_queue(&self, queue: String) -> Result<phase7::PauseState, ApiError> {
        let s = call!(
            self,
            "Queues",
            "PauseQueue",
            pb::QueuePauseState,
            pb::PauseQueueRequest { name: queue }
        )?;
        Ok(phase7::PauseState {
            name: s.queue,
            paused: s.paused,
            changed: s.changed,
        })
    }

    async fn resume_queue(&self, queue: String) -> Result<phase7::PauseState, ApiError> {
        let s = call!(
            self,
            "Queues",
            "ResumeQueue",
            pb::QueuePauseState,
            pb::ResumeQueueRequest { name: queue }
        )?;
        Ok(phase7::PauseState {
            name: s.queue,
            paused: s.paused,
            changed: s.changed,
        })
    }

    async fn pause_workflow(&self, workflow: String) -> Result<phase7::PauseState, ApiError> {
        let s = call!(
            self,
            "Workflows",
            "PauseWorkflow",
            pb::WorkflowPauseState,
            pb::PauseWorkflowRequest { name: workflow }
        )?;
        Ok(phase7::PauseState {
            name: s.workflow,
            paused: s.paused,
            changed: s.changed,
        })
    }

    async fn resume_workflow(&self, workflow: String) -> Result<phase7::PauseState, ApiError> {
        let s = call!(
            self,
            "Workflows",
            "ResumeWorkflow",
            pb::WorkflowPauseState,
            pb::ResumeWorkflowRequest { name: workflow }
        )?;
        Ok(phase7::PauseState {
            name: s.workflow,
            paused: s.paused,
            changed: s.changed,
        })
    }

    async fn pause_run(
        &self,
        run_id: String,
        detail: Option<String>,
    ) -> Result<phase7::RunPauseState, ApiError> {
        let s = call!(
            self,
            "Runs",
            "PauseRun",
            pb::RunPauseState,
            pb::PauseRunRequest { run_id, detail }
        )?;
        Ok(phase7::RunPauseState {
            run_id: s.run_id,
            paused: s.paused,
            changed: s.changed,
        })
    }

    async fn resume_run(&self, run_id: String) -> Result<phase7::RunPauseState, ApiError> {
        let s = call!(
            self,
            "Runs",
            "ResumeRun",
            pb::RunPauseState,
            pb::ResumeRunRequest { run_id }
        )?;
        Ok(phase7::RunPauseState {
            run_id: s.run_id,
            paused: s.paused,
            changed: s.changed,
        })
    }

    async fn queue_demand(&self, queue: String) -> Result<phase7::DemandSnapshot, ApiError> {
        let d = call!(
            self,
            "Queues",
            "GetQueueDemand",
            pb::QueueDemand,
            pb::GetQueueDemandRequest { name: queue }
        )?;
        Ok(phase7::DemandSnapshot {
            placement: placement(d.placement)?,
            queue: d.queue,
            demand: d.demand,
            backlog: d.backlog,
            running_on_workers: d.running_on_workers,
            spilling: d.spilling,
            workers: d.workers,
            worker_slots_free: d.worker_slots_free,
        })
    }

    async fn list_workers(&self) -> Result<Vec<phase7::WorkerInfo>, ApiError> {
        let r = call!(
            self,
            "Workers",
            "ListWorkers",
            pb::ListWorkersResponse,
            pb::ListWorkersRequest {}
        )?;
        Ok(r.workers
            .into_iter()
            .map(|w| phase7::WorkerInfo {
                worker_id: w.worker_id,
                labels: w.labels.into_iter().collect(),
                slots: w.slots,
                free_slots: w.free_slots,
                leases: w.leases,
                connected_at_ms: w.connected_at_ms,
                node_id: w.node_id,
                draining: w.draining,
            })
            .collect())
    }

    async fn drain_worker(&self, worker_id: String) -> Result<phase7::DrainResult, ApiError> {
        let d = call!(
            self,
            "Workers",
            "DrainWorker",
            pb::DrainWorkerResponse,
            pb::DrainWorkerRequest { worker_id }
        )?;
        Ok(phase7::DrainResult {
            worker_id: d.worker_id,
            already_draining: d.already_draining,
        })
    }

    async fn create_worker_token(
        &self,
        req: phase7::CreateWorkerTokenRequest,
    ) -> Result<phase7::WorkerTokenCreated, ApiError> {
        let t = call!(
            self,
            "Workers",
            "CreateWorkerToken",
            pb::WorkerTokenCreated,
            pb::CreateWorkerTokenRequest { ttl_ms: req.ttl_ms }
        )?;
        Ok(phase7::WorkerTokenCreated {
            token_id: t.token_id,
            token: t.token,
            join_command: t.join_command,
            expires_at_ms: t.expires_at_ms,
        })
    }

    async fn list_worker_tokens(&self) -> Result<Vec<phase7::WorkerTokenInfo>, ApiError> {
        let r = call!(
            self,
            "Workers",
            "ListWorkerTokens",
            pb::ListWorkerTokensResponse,
            pb::ListWorkerTokensRequest {}
        )?;
        Ok(r.tokens
            .into_iter()
            .map(|t| phase7::WorkerTokenInfo {
                token_id: t.token_id,
                created_at_ms: t.created_at_ms,
                expires_at_ms: t.expires_at_ms,
            })
            .collect())
    }

    async fn revoke_worker_token(&self, token_id: String) -> Result<(), ApiError> {
        call!(
            self,
            "Workers",
            "RevokeWorkerToken",
            pb::RevokeWorkerTokenResponse,
            pb::RevokeWorkerTokenRequest { token_id }
        )?;
        Ok(())
    }

    async fn join_worker(
        &self,
        req: phase7::JoinRequest,
    ) -> Result<phase7::JoinResponse, ApiError> {
        let j = call!(
            self,
            "Workers",
            "JoinWorker",
            pb::JoinWorkerResponse,
            pb::JoinWorkerRequest {
                token: req.token,
                csr_pem: req.csr_pem,
                worker_id: req.worker_id,
                labels: req.labels.into_iter().collect(),
            }
        )?;
        Ok(phase7::JoinResponse {
            client_cert_pem: j.client_cert_pem,
            ca_cert_pem: j.ca_cert_pem,
            endpoints: j.endpoints,
            renew_after_ms: j.renew_after_ms,
            cluster_id: j.cluster_id,
        })
    }

    /// REST-only tooling (D-P10-18).
    async fn dev_time(&self) -> Result<domain::DevTimeInfo, ApiError> {
        Err(rest_only("dev_time"))
    }

    /// REST-only tooling (D-P10-18).
    async fn dev_skip(&self, s: domain::DevSkip) -> Result<domain::DevSkipResult, ApiError> {
        let _ = s;
        Err(rest_only("dev_skip"))
    }

    /// REST-only tooling (D-P10-18).
    async fn replay_module(
        &self,
        r: domain::ReplayRequest,
    ) -> Result<domain::ReplayResult, ApiError> {
        let _ = r;
        Err(rest_only("replay_module"))
    }
}

// ---------------------------------------------------------------------------------
// Phase 8 slots
// ---------------------------------------------------------------------------------

#[async_trait::async_trait]
impl ScheduleApi for GrpcControlPlane {
    async fn list_schedules(&self) -> Result<Vec<ScheduleDto>, ApiError> {
        let r = call!(
            self,
            "Schedules",
            "List",
            pb::ListSchedulesResponse,
            pb::ListSchedulesRequest {}
        )?;
        r.schedules.into_iter().map(schedule).collect()
    }

    async fn get_schedule(&self, name: String) -> Result<ScheduleDto, ApiError> {
        schedule(call!(
            self,
            "Schedules",
            "Get",
            pb::Schedule,
            pb::GetScheduleRequest { name }
        )?)
    }

    async fn create_schedule(&self, s: ScheduleDto) -> Result<ScheduleDto, ApiError> {
        schedule(call!(
            self,
            "Schedules",
            "Create",
            pb::Schedule,
            pb::CreateScheduleRequest {
                schedule: Some(s.into()),
            }
        )?)
    }

    async fn update_schedule(&self, s: ScheduleDto) -> Result<ScheduleDto, ApiError> {
        schedule(call!(
            self,
            "Schedules",
            "Update",
            pb::Schedule,
            pb::UpdateScheduleRequest {
                schedule: Some(s.into()),
            }
        )?)
    }

    async fn delete_schedule(
        &self,
        name: String,
        version_tag: Option<u64>,
    ) -> Result<(), ApiError> {
        call!(
            self,
            "Schedules",
            "Delete",
            pb::DeleteScheduleResponse,
            pb::DeleteScheduleRequest { name, version_tag }
        )?;
        Ok(())
    }

    async fn pause_schedule(&self, name: String) -> Result<ScheduleDto, ApiError> {
        schedule(call!(
            self,
            "Schedules",
            "Pause",
            pb::Schedule,
            pb::PauseScheduleRequest { name }
        )?)
    }

    async fn resume_schedule(&self, name: String) -> Result<ScheduleDto, ApiError> {
        schedule(call!(
            self,
            "Schedules",
            "Resume",
            pb::Schedule,
            pb::ResumeScheduleRequest { name }
        )?)
    }

    async fn trigger_schedule(
        &self,
        name: String,
        request_id: Option<String>,
    ) -> Result<String, ApiError> {
        let r = call!(
            self,
            "Schedules",
            "Trigger",
            pb::TriggerScheduleResponse,
            pb::TriggerScheduleRequest { name, request_id }
        )?;
        Ok(r.run_id)
    }
}

#[async_trait::async_trait]
impl WebhookApi for GrpcControlPlane {
    async fn list_webhooks(&self) -> Result<Vec<WebhookDto>, ApiError> {
        let r = call!(
            self,
            "Webhooks",
            "List",
            pb::ListWebhooksResponse,
            pb::ListWebhooksRequest {}
        )?;
        r.webhooks.into_iter().map(webhook).collect()
    }

    async fn get_webhook(&self, name: String) -> Result<WebhookDto, ApiError> {
        webhook(call!(
            self,
            "Webhooks",
            "Get",
            pb::Webhook,
            pb::GetWebhookRequest { name }
        )?)
    }

    async fn create_webhook(&self, w: WebhookDto) -> Result<WebhookDto, ApiError> {
        webhook(call!(
            self,
            "Webhooks",
            "Create",
            pb::Webhook,
            pb::CreateWebhookRequest {
                webhook: Some(w.into()),
            }
        )?)
    }

    async fn update_webhook(&self, w: WebhookDto) -> Result<WebhookDto, ApiError> {
        webhook(call!(
            self,
            "Webhooks",
            "Update",
            pb::Webhook,
            pb::UpdateWebhookRequest {
                webhook: Some(w.into()),
            }
        )?)
    }

    async fn delete_webhook(&self, name: String, version_tag: Option<u64>) -> Result<(), ApiError> {
        call!(
            self,
            "Webhooks",
            "Delete",
            pb::DeleteWebhookResponse,
            pb::DeleteWebhookRequest { name, version_tag }
        )?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl HookIngress for GrpcControlPlane {
    /// REST-only (`POST /hooks/{name}`; the raw body and headers are verified locally).
    async fn deliver(&self, req: HookRequest) -> Result<HookResponse, ApiError> {
        let _ = req;
        Err(rest_only("deliver"))
    }
}

#[async_trait::async_trait]
impl RunLogsApi for GrpcControlPlane {
    async fn run_logs(&self, req: RunLogsRequest) -> Result<RunLogsResponse, ApiError> {
        let r = call!(
            self,
            "RunLogs",
            "GetRunLogs",
            pb::GetRunLogsResponse,
            pb::GetRunLogsRequest {
                run_id: req.run_id,
                limit: req.limit,
                level: req.level.map(level_to_proto),
            }
        )?;
        Ok(RunLogsResponse {
            run_id: r.run_id,
            lines: r
                .lines
                .into_iter()
                .map(|l| {
                    Ok(RunLogLine {
                        level: level_from_proto(l.level)?,
                        fields: json_from("fields_json", &l.fields_json)?,
                        ts_ms: l.ts_ms,
                        message: l.message,
                        attempt: l.attempt,
                    })
                })
                .collect::<Result<_, ApiError>>()?,
            dropped: r.dropped,
        })
    }
}

#[async_trait::async_trait]
impl AdminApi for GrpcControlPlane {
    /// REST-only (`GET /v1/admin/backup` streams the serving node's own data).
    async fn backup(&self) -> Result<BackupStream, ApiError> {
        Err(rest_only("backup"))
    }
}

// ---------------------------------------------------------------------------------
// Phase 11 slots
// ---------------------------------------------------------------------------------

fn reply<T, U: TryInto<T, Error = ApiError>>(u: U) -> Result<T, ApiError> {
    u.try_into().map_err(|e| bad_reply(&e.message))
}

#[async_trait::async_trait]
impl OpsApi for GrpcControlPlane {
    async fn rerun_run(
        &self,
        req: phase11::RerunRequest,
    ) -> Result<phase11::RerunResponse, ApiError> {
        Ok(call!(
            self,
            "RunOps",
            "Rerun",
            pb::RerunResponse,
            pb::RerunRequest::from(req)
        )?
        .into())
    }

    async fn analyze_rerun(&self, run_id: String) -> Result<phase11::RerunCutsView, ApiError> {
        Ok(call!(
            self,
            "RunOps",
            "RerunCuts",
            pb::RerunCutsView,
            pb::RerunCutsRequest { run_id }
        )?
        .into())
    }

    async fn list_dlq(&self, req: phase11::DlqListRequest) -> Result<phase11::DlqPage, ApiError> {
        reply(call!(
            self,
            "RunOps",
            "ListDlq",
            pb::DlqPage,
            pb::ListDlqRequest {
                workflow: req.workflow,
                queue: req.queue,
                reason: req.reason,
                tags: req.tags,
                include_dismissed: req.include_dismissed,
                limit: req.limit,
                page_token: req.page_token,
            }
        )?)
    }

    async fn requeue_dlq(
        &self,
        req: phase11::DlqRequeueRequest,
    ) -> Result<phase11::DlqRequeueResponse, ApiError> {
        Ok(call!(
            self,
            "RunOps",
            "RequeueDlq",
            pb::RequeueDlqResponse,
            pb::RequeueDlqRequest {
                run_id: req.run_id,
                mode: Some(req.mode.into()),
                dry_run: req.dry_run,
            }
        )?
        .into())
    }

    async fn dismiss_dlq(
        &self,
        req: phase11::DlqDismissRequest,
    ) -> Result<phase11::DlqEntry, ApiError> {
        reply(call!(
            self,
            "RunOps",
            "DismissDlq",
            pb::DlqEntry,
            pb::DismissDlqRequest {
                run_id: req.run_id,
                reason: req.reason,
            }
        )?)
    }

    async fn create_bulk(
        &self,
        req: phase11::BulkCreateRequest,
    ) -> Result<phase11::BulkCreateResponse, ApiError> {
        Ok(call!(
            self,
            "RunOps",
            "CreateBulk",
            pb::CreateBulkResponse,
            pb::CreateBulkRequest::from(req)
        )?
        .into())
    }

    async fn list_bulk(&self) -> Result<Vec<phase11::BulkJobView>, ApiError> {
        let r = call!(
            self,
            "RunOps",
            "ListBulk",
            pb::ListBulkResponse,
            pb::ListBulkRequest {}
        )?;
        Ok(r.jobs.into_iter().map(Into::into).collect())
    }

    async fn get_bulk(&self, job_id: String) -> Result<phase11::BulkJobView, ApiError> {
        Ok(call!(
            self,
            "RunOps",
            "GetBulk",
            pb::BulkJob,
            pb::GetBulkRequest { job_id }
        )?
        .into())
    }

    async fn cancel_bulk(&self, job_id: String) -> Result<phase11::BulkJobView, ApiError> {
        Ok(call!(
            self,
            "RunOps",
            "CancelBulk",
            pb::BulkJob,
            pb::CancelBulkRequest { job_id }
        )?
        .into())
    }

    async fn limits(&self) -> Result<phase11::LimitsView, ApiError> {
        Ok(call!(
            self,
            "RunOps",
            "GetLimits",
            pb::Limits,
            pb::GetLimitsRequest {}
        )?
        .into())
    }

    async fn get_failure_policy(
        &self,
        scope: phase11::PolicyScope,
    ) -> Result<phase11::FailurePolicy, ApiError> {
        use pb::get_failure_policy_request::Scope;
        let scope = match scope {
            phase11::PolicyScope::Workflow(n) => Scope::Workflow(n),
            phase11::PolicyScope::Queue(n) => Scope::Queue(n),
        };
        Ok(call!(
            self,
            "RunOps",
            "GetFailurePolicy",
            pb::FailurePolicy,
            pb::GetFailurePolicyRequest { scope: Some(scope) }
        )?
        .into())
    }

    async fn set_failure_policy(
        &self,
        scope: phase11::PolicyScope,
        p: phase11::FailurePolicy,
    ) -> Result<phase11::FailurePolicy, ApiError> {
        use pb::set_failure_policy_request::Scope;
        let scope = match scope {
            phase11::PolicyScope::Workflow(n) => Scope::Workflow(n),
            phase11::PolicyScope::Queue(n) => Scope::Queue(n),
        };
        Ok(call!(
            self,
            "RunOps",
            "SetFailurePolicy",
            pb::FailurePolicy,
            pb::SetFailurePolicyRequest {
                policy: Some(p.into()),
                scope: Some(scope),
            }
        )?
        .into())
    }
}

#[async_trait::async_trait]
impl InventoryApi for GrpcControlPlane {
    async fn list_modules(
        &self,
        req: phase11::ListModulesRequest,
    ) -> Result<phase11::ModulePage, ApiError> {
        Ok(call!(
            self,
            "Inventory",
            "ListModules",
            pb::ListModulesResponse,
            pb::ListModulesRequest {
                limit: req.limit,
                page_token: req.page_token,
            }
        )?
        .into())
    }

    async fn list_queues(&self) -> Result<Vec<phase11::QueueView>, ApiError> {
        let r = call!(
            self,
            "Inventory",
            "ListQueues",
            pb::ListQueuesResponse,
            pb::ListQueuesRequest {}
        )?;
        r.queues.into_iter().map(reply).collect()
    }

    async fn list_partitions(&self) -> Result<Vec<phase11::PartitionView>, ApiError> {
        let r = call!(
            self,
            "Inventory",
            "ListPartitions",
            pb::ListPartitionsResponse,
            pb::ListPartitionsRequest {}
        )?;
        r.partitions.into_iter().map(reply).collect()
    }
}

// ---------------------------------------------------------------------------------
// Phase 13 slots
// ---------------------------------------------------------------------------------

#[async_trait::async_trait]
impl ClusterApi for GrpcControlPlane {
    async fn init(&self, r: phase13::InitRequest) -> Result<phase13::ClusterStatus, ApiError> {
        reply::<phase13::ClusterStatus, _>(call!(
            self,
            "Cluster",
            "Init",
            pb::ClusterStatus,
            init_to_proto(r)
        )?)
    }

    async fn join(&self, r: phase13::JoinRequest) -> Result<phase13::JoinResponse, ApiError> {
        reply(call!(
            self,
            "Cluster",
            "Join",
            pb::JoinClusterResponse,
            pb::JoinClusterRequest::from(r)
        )?)
    }

    async fn status(&self) -> Result<phase13::ClusterStatus, ApiError> {
        reply::<phase13::ClusterStatus, _>(call!(
            self,
            "Cluster",
            "Status",
            pb::ClusterStatus,
            pb::ClusterStatusRequest {}
        )?)
    }

    async fn create_node_token(
        &self,
        r: phase13::NodeTokenRequest,
    ) -> Result<phase13::NodeTokenResponse, ApiError> {
        Ok(call!(
            self,
            "Cluster",
            "CreateNodeToken",
            pb::NodeTokenCreated,
            pb::CreateNodeTokenRequest {
                ttl_secs: r.ttl_secs,
            }
        )?
        .into())
    }

    async fn remove(&self, id: u64, force: bool) -> Result<phase13::ClusterStatus, ApiError> {
        reply::<phase13::ClusterStatus, _>(call!(
            self,
            "Cluster",
            "Remove",
            pb::ClusterStatus,
            pb::RemoveMemberRequest { node_id: id, force }
        )?)
    }

    async fn drain(&self, id: u64) -> Result<phase13::ClusterStatus, ApiError> {
        reply::<phase13::ClusterStatus, _>(call!(
            self,
            "Cluster",
            "Drain",
            pb::ClusterStatus,
            pb::DrainMemberRequest { node_id: id }
        )?)
    }

    async fn reassign(
        &self,
        r: phase13::ReassignRequest,
    ) -> Result<phase13::ClusterStatus, ApiError> {
        reply::<phase13::ClusterStatus, _>(call!(
            self,
            "Cluster",
            "Reassign",
            pb::ClusterStatus,
            pb::ReassignPartitionRequest::from(r)
        )?)
    }

    async fn rebalance(&self) -> Result<phase13::ClusterStatus, ApiError> {
        reply::<phase13::ClusterStatus, _>(call!(
            self,
            "Cluster",
            "Rebalance",
            pb::ClusterStatus,
            pb::RebalanceRequest {}
        )?)
    }

    async fn upgrade_status(&self) -> Result<phase13::UpgradeStatus, ApiError> {
        Ok(call!(
            self,
            "Cluster",
            "UpgradeStatus",
            pb::UpgradeStatus,
            pb::UpgradeStatusRequest {}
        )?
        .into())
    }

    async fn upgrade_finalize(&self) -> Result<phase13::UpgradeStatus, ApiError> {
        Ok(call!(
            self,
            "Cluster",
            "UpgradeFinalize",
            pb::UpgradeStatus,
            pb::UpgradeFinalizeRequest {}
        )?
        .into())
    }

    async fn upgrade_hold(&self) -> Result<phase13::UpgradeStatus, ApiError> {
        Ok(call!(
            self,
            "Cluster",
            "UpgradeHold",
            pb::UpgradeStatus,
            pb::UpgradeHoldRequest {}
        )?
        .into())
    }

    async fn upgrade_release(&self) -> Result<phase13::UpgradeStatus, ApiError> {
        Ok(call!(
            self,
            "Cluster",
            "UpgradeRelease",
            pb::UpgradeStatus,
            pb::UpgradeReleaseRequest {}
        )?
        .into())
    }
}

#[async_trait::async_trait]
impl ModuleLifecycleApi for GrpcControlPlane {
    async fn retire_module(&self, sha: String) -> Result<phase13::RetireModuleResponse, ApiError> {
        Ok(call!(
            self,
            "ModuleLifecycle",
            "RetireModule",
            pb::RetireModuleResponse,
            pb::RetireModuleRequest { sha256: sha }
        )?
        .into())
    }

    async fn run_module_gc(&self) -> Result<phase13::GcRunReport, ApiError> {
        Ok(call!(
            self,
            "ModuleLifecycle",
            "RunModuleGc",
            pb::GcRunReport,
            pb::RunModuleGcRequest {}
        )?
        .into())
    }

    async fn migrate_runs(
        &self,
        r: phase13::MigrateRunsRequest,
    ) -> Result<phase13::MigrateRunsReport, ApiError> {
        Ok(call!(
            self,
            "ModuleLifecycle",
            "MigrateRuns",
            pb::MigrateRunsReport,
            pb::MigrateRunsRequest::from(r)
        )?
        .into())
    }
}

// Phase 14 (14-18): the audit query over the cluster listener (the node fan-out of
// `GET /v1/audit` asks every member's journal through it).
#[async_trait::async_trait]
impl crate::phase14::AuditApi for GrpcControlPlane {
    async fn query(
        &self,
        q: crate::phase14::AuditQuery,
    ) -> Result<crate::phase14::AuditPage, ApiError> {
        Ok(call!(
            self,
            "Audit",
            "Query",
            pb::AuditPage,
            pb::AuditQueryRequest::from(q)
        )?
        .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// The `fn` names declared in the body of `pub trait <name>` in `src`.
    fn trait_fns(src: &str, name: &str) -> BTreeSet<String> {
        block_fns(src, &format!("pub trait {name}:"))
    }

    /// The `fn` names in the brace block that follows the first line containing `head`.
    fn block_fns(src: &str, head: &str) -> BTreeSet<String> {
        let start = src
            .find(head)
            .unwrap_or_else(|| panic!("{head:?} not found"));
        let body_start = start + src[start..].find('{').expect("block opens");
        let mut depth = 0usize;
        let mut end = body_start;
        for (i, c) in src[body_start..].char_indices() {
            match c {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = body_start + i;
                        break;
                    }
                }
                _ => {}
            }
        }
        let mut out = BTreeSet::new();
        // Only top-level items of the block (one indentation level).
        for line in src[body_start..end].lines() {
            let item = line
                .strip_prefix("    ")
                .filter(|l| !l.starts_with(' '))
                .unwrap_or("");
            let rest = item
                .strip_prefix("async fn ")
                .or_else(|| item.strip_prefix("fn "));
            if let Some(rest) = rest {
                let name: String = rest
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
                out.insert(name);
            }
        }
        out
    }

    #[test]
    fn every_trait_method_is_overridden() {
        let me = include_str!("grpc_client.rs");
        let sources = [
            ("ControlPlane", include_str!("domain.rs")),
            ("ScheduleApi", include_str!("phase8.rs")),
            ("WebhookApi", include_str!("phase8.rs")),
            ("HookIngress", include_str!("phase8.rs")),
            ("RunLogsApi", include_str!("phase8.rs")),
            ("AdminApi", include_str!("phase8.rs")),
            ("OpsApi", include_str!("phase11.rs")),
            ("InventoryApi", include_str!("phase11.rs")),
            ("ClusterApi", include_str!("phase13.rs")),
            ("ModuleLifecycleApi", include_str!("phase13.rs")),
        ];
        let mut total = 0;
        for (name, src) in sources {
            let declared = trait_fns(src, name);
            assert!(!declared.is_empty(), "{name}: no methods parsed");
            let implemented = block_fns(me, &format!("impl {name} for GrpcControlPlane"));
            assert_eq!(
                declared, implemented,
                "{name}: GrpcControlPlane must override exactly the trait's methods"
            );
            total += declared.len();
        }
        // ControlPlane 52 + Phase 8 16 + Phase 11 15 + Phase 13 15 (at 13-03).
        assert!(total >= 98, "{total}");
    }

    #[test]
    fn status_to_error_inverts_to_status() {
        use crate::grpc::to_status;
        let cases = [
            ApiError::invalid_argument("bad").with_details(serde_json::json!({"field": "x"})),
            ApiError::not_found("nope"),
            ApiError::conflict("dup").with_details(serde_json::json!({"reason": "run_terminal"})),
            ApiError::precondition_failed("pre"),
            ApiError::payload_too_large("big"),
            ApiError::unavailable("not leader").with_details(serde_json::json!({
                "reason": "not_leader", "partition": 3, "leader": 2,
                "leader_addr": "10.0.0.2:7071", "epoch": 9
            })),
            ApiError::internal("boom"),
            ApiError::unimplemented("x"),
            ApiError::rate_limited("slow down", 1500),
        ];
        for e in cases {
            assert_eq!(status_to_error(&to_status(e.clone())), e);
        }
        // `rate_limited` is told apart from `payload_too_large` (both RESOURCE_EXHAUSTED) by
        // its `retry_after_ms` detail, which `ApiError::rate_limited` always sets (above).
        for c in ErrorCode::ALL
            .into_iter()
            .filter(|c| *c != ErrorCode::RateLimited)
        {
            let e = ApiError::new(c, "m");
            assert_eq!(status_to_error(&to_status(e.clone())).code, c, "{c:?}");
        }
        let e = status_to_error(&tonic::Status::deadline_exceeded("late"));
        assert_eq!(e.code, ErrorCode::Unavailable);
    }

    /// A peer connection that dies mid-response surfaces as a tonic status whose source is a
    /// `hyper::Error` (`INTERNAL "h2 protocol error: error reading a body from connection"`):
    /// it must be a retryable `unavailable`, while a server-sent `INTERNAL` stays internal.
    #[tokio::test]
    async fn peer_connection_dropped_mid_body_is_unavailable() {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let _ = sock.write_all(b"not http at all\r\n\r\n").await;
        });
        let sock = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let (mut tx, conn) = hyper::client::conn::http1::handshake::<_, axum::body::Body>(
            hyper_util::rt::TokioIo::new(sock),
        )
        .await
        .expect("handshake");
        tokio::spawn(conn);
        let req = hyper::Request::builder()
            .uri("/")
            .body(axum::body::Body::empty())
            .expect("req");
        let hyper_err = tx.send_request(req).await.expect_err("garbage reply");

        let mut status = tonic::Status::internal(format!("h2 protocol error: {hyper_err}"));
        status.set_source(std::sync::Arc::new(hyper_err));
        let e = status_to_error(&status);
        assert_eq!(e.code, ErrorCode::Unavailable);
        assert_eq!(
            e.code.http_status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );

        // A server's own INTERNAL carries no client-side source: still a 500.
        let e = status_to_error(&tonic::Status::internal("boom"));
        assert_eq!(e.code, ErrorCode::Internal);
    }

    #[tokio::test]
    async fn spent_deadline_fails_before_sending() {
        let meta = RequestMeta {
            deadline: Some(Instant::now()),
            ..RequestMeta::default()
        };
        let r = request_meta::scope(meta, async { request(()) }).await;
        assert_eq!(r.expect_err("spent").code, ErrorCode::Unavailable);
        let meta = RequestMeta {
            hop: 1,
            deadline: Some(Instant::now() + Duration::from_secs(30)),
            ..RequestMeta::default()
        };
        let r = request_meta::scope(meta, async { request(()) })
            .await
            .expect("request");
        assert_eq!(
            r.metadata()
                .get(request_meta::HEADER_HOP)
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
    }
}
