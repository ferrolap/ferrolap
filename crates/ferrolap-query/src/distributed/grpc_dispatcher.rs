//! 控制面 gRPC `FragmentDispatcher`（S1-E3）。
//!
//! 沿用 `ferrolap-meta-raft/src/grpc/messages.rs` 的无 `build.rs` / 无 `protoc` 风格：
//! 手写最小 `prost::Message` 信封（[`BytesMsg`]）与 `tonic` 服务端 / 客户端，提供三个 RPC：
//! - `/ferrolap.query.FragmentControl/SubmitFragment`
//! - `/ferrolap.query.FragmentControl/CancelFragment`
//! - `/ferrolap.query.FragmentControl/ReportStatus`
//!
//! 关键约束（`docs/design/phase1-batch6-slices.md` §3）：
//! - `SubmitFragment` 请求载荷直接沿用 S1-E5 的版本化二进制编码（[`crate::distributed::codec`]，
//!   `format_version = 1`），不重写为 `prost` 业务结构。
//! - S1-E4（Arrow Flight 数据面）合入前，跨进程小结果汇聚通过控制面响应携带 Arrow IPC 批次；
//!   应用层在编码响应前按 [`MAX_CONTROL_RESULT_BYTES`]（16 MiB）判定，超限直接返回
//!   [`ErrorKind::ResourceExhausted`]，不静默截断，也不交给传输层拒绝。
//! - 服务端与客户端显式配置 `max_decoding_message_size` 与 `max_encoding_message_size`
//!   为 [`MAX_CONTROL_MESSAGE_BYTES`]（20 MiB），覆盖 16 MiB 载荷加信封与长度前缀开销，
//!   不依赖 `tonic` 默认 4 MiB 上限。

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::io::{Cursor, Read};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex as StdMutex, PoisonError, RwLock};

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use ferrolap_catalog::NodeInfo;
use ferrolap_common::{Error, ErrorKind, NodeId, QueryId, Result};
use prost::Message as _;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::body::Body;
use tonic::codegen::{BoxFuture, Context, Poll, Service, http};
use tonic::server::{NamedService, UnaryService};
use tonic::transport::server::TcpIncoming;
use tonic::{Code, Request as TonicRequest, Response as TonicResponse, Status};
use tonic_prost::ProstCodec;

use crate::distributed::codec::{FORMAT_VERSION, decode_fragment_spec, encode_fragment_spec};
use crate::distributed::compute::{ComputeExecRequest, ComputeExecutor, ComputeScanResult};
use crate::distributed::dispatcher::{
    CancelReason, FragmentDispatcher, InstanceAssignment, QueryExecResult, QueryHandle, Stage2Op,
};
use crate::distributed::fragment::{
    FragmentId, FragmentKind, FragmentSpec, FragmentSpecDag, OutputPartitioning,
};
use crate::distributed::ops::{merge_group_sums_i64, partial_group_sum_batches};
use crate::distributed::shuffle::{concat_batches, hash_partition_batch};

/// 控制面单次响应结果的应用层字节上限（16 MiB，S1-E3 内部常量）。
pub const MAX_CONTROL_RESULT_BYTES: usize = 16 * 1024 * 1024;

/// 控制面 gRPC 传输层编解码消息上限（20 MiB，覆盖 16 MiB 载荷加信封开销）。
pub const MAX_CONTROL_MESSAGE_BYTES: usize = 20 * 1024 * 1024;

const SERVICE_NAME: &str = "ferrolap.query.FragmentControl";
const PATH_SUBMIT: &str = "/ferrolap.query.FragmentControl/SubmitFragment";
const PATH_CANCEL: &str = "/ferrolap.query.FragmentControl/CancelFragment";
const PATH_REPORT_STATUS: &str = "/ferrolap.query.FragmentControl/ReportStatus";

/// 可选 gRPC 元数据头：要求计算节点对扫描结果做局部 `GROUP BY SUM`（格式 `"<group_col>,<value_col>"`）。
const HEADER_PARTIAL_GROUP_SUM: &str = "x-ferrolap-partial-group-sum";

/// 服务端记住的近期已取消 query_id 上限，避免内存无限增长。
const CANCELLED_QUERIES_CAP: usize = 1024;

/// 服务端保留的已完成 fragment 状态记录上限。
const COMPLETED_STATUS_CAP: usize = 2048;

/// 控制面 RPC 的最小手写 `prost::Message` 字节信封（无 `build.rs` / 无 `protoc`）。
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct BytesMsg {
    /// 版本化二进制载荷字节。
    #[prost(bytes = "vec", tag = "1")]
    pub payload: ::std::vec::Vec<u8>,
}

impl BytesMsg {
    /// 包装原始载荷字节。
    pub fn new(payload: Vec<u8>) -> Self {
        Self { payload }
    }
}

/// 单个 Fragment 实例在计算节点上的执行状态（供 `ReportStatus` 返回）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FragmentExecState {
    /// 正在执行。
    Running,
    /// 已成功完成。
    Succeeded,
    /// 已被取消。
    Cancelled,
    /// 执行失败。
    Failed,
}

/// `ReportStatus` 返回的单条 Fragment 状态记录。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FragmentStatusEntry {
    /// 所属查询 ID。
    pub query_id: QueryId,
    /// Fragment ID。
    pub fragment_id: FragmentId,
    /// 执行状态。
    pub state: FragmentExecState,
    /// 失败或取消说明（正常完成时为空字符串）。
    pub message: String,
}

// ---------------------------------------------------------------------------
// 内部二进制编解码（小端、首字段 format_version: u32 = 1，仅 std）
// ---------------------------------------------------------------------------

fn write_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}

fn write_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn write_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    let len = u32::try_from(bytes.len()).map_err(|_| {
        Error::new(
            ErrorKind::ResourceExhausted,
            "control payload exceeds u32 length",
        )
    })?;
    write_u32(out, len);
    out.extend_from_slice(bytes);
    Ok(())
}

fn write_string(out: &mut Vec<u8>, s: &str) -> Result<()> {
    write_bytes(out, s.as_bytes())
}

fn read_u8(cur: &mut Cursor<&[u8]>) -> Result<u8> {
    let mut b = [0u8; 1];
    cur.read_exact(&mut b)
        .map_err(|_| Error::invalid_argument("control message truncated while reading u8"))?;
    Ok(b[0])
}

fn read_u32(cur: &mut Cursor<&[u8]>) -> Result<u32> {
    let mut b = [0u8; 4];
    cur.read_exact(&mut b)
        .map_err(|_| Error::invalid_argument("control message truncated while reading u32"))?;
    Ok(u32::from_le_bytes(b))
}

fn read_u64(cur: &mut Cursor<&[u8]>) -> Result<u64> {
    let mut b = [0u8; 8];
    cur.read_exact(&mut b)
        .map_err(|_| Error::invalid_argument("control message truncated while reading u64"))?;
    Ok(u64::from_le_bytes(b))
}

fn read_bytes(cur: &mut Cursor<&[u8]>) -> Result<Vec<u8>> {
    let len = read_u32(cur)? as usize;
    let remaining = cur.get_ref().len().saturating_sub(cur.position() as usize);
    if len > remaining {
        return Err(Error::invalid_argument(format!(
            "control message length {len} exceeds remaining {remaining} bytes"
        )));
    }
    let mut buf = vec![0u8; len];
    cur.read_exact(&mut buf)
        .map_err(|_| Error::invalid_argument("control message truncated while reading bytes"))?;
    Ok(buf)
}

fn read_string(cur: &mut Cursor<&[u8]>) -> Result<String> {
    let raw = read_bytes(cur)?;
    String::from_utf8(raw)
        .map_err(|_| Error::invalid_argument("control message contains invalid utf-8"))
}

fn check_finish(cur: &Cursor<&[u8]>) -> Result<()> {
    let pos = cur.position() as usize;
    let total = cur.get_ref().len();
    if pos != total {
        return Err(Error::invalid_argument(format!(
            "control message has {} trailing bytes",
            total - pos
        )));
    }
    Ok(())
}

fn read_version(cur: &mut Cursor<&[u8]>) -> Result<()> {
    let version = read_u32(cur)?;
    if version != FORMAT_VERSION {
        return Err(Error::invalid_argument(format!(
            "unsupported control format_version {version}, expected {FORMAT_VERSION}"
        )));
    }
    Ok(())
}

fn encode_batches_ipc(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let Some(first) = batches.first() else {
        return Ok(Vec::new());
    };
    let schema = first.schema();
    let mut buf = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut buf, &schema)
            .map_err(|err| Error::internal(format!("arrow ipc writer init: {err}")))?;
        for batch in batches {
            writer
                .write(batch)
                .map_err(|err| Error::internal(format!("arrow ipc write batch: {err}")))?;
        }
        writer
            .finish()
            .map_err(|err| Error::internal(format!("arrow ipc finish: {err}")))?;
    }
    Ok(buf)
}

fn decode_batches_ipc(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let reader = StreamReader::try_new(Cursor::new(bytes), None)
        .map_err(|err| Error::invalid_argument(format!("arrow ipc decode init: {err}")))?;
    let mut out = Vec::new();
    for batch in reader {
        out.push(
            batch
                .map_err(|err| Error::invalid_argument(format!("arrow ipc decode batch: {err}")))?,
        );
    }
    Ok(out)
}

/// 编码 `SubmitFragment` 响应（含 Arrow IPC 结果批次）。
///
/// 在应用层检查 [`MAX_CONTROL_RESULT_BYTES`]（16 MiB），超限返回 [`ErrorKind::ResourceExhausted`]。
fn encode_submit_response(result: &ComputeScanResult) -> Result<Vec<u8>> {
    let ipc_bytes = encode_batches_ipc(&result.batches)?;
    if ipc_bytes.len() > MAX_CONTROL_RESULT_BYTES {
        return Err(Error::new(
            ErrorKind::ResourceExhausted,
            format!(
                "control plane result size {} exceeds MAX_CONTROL_RESULT_BYTES ({MAX_CONTROL_RESULT_BYTES})",
                ipc_bytes.len()
            ),
        ));
    }
    let mut out = Vec::with_capacity(64 + ipc_bytes.len());
    write_u32(&mut out, FORMAT_VERSION);
    write_u32(&mut out, result.fragment_id.0);
    write_string(&mut out, &result.snapshot_path)?;
    write_u32(&mut out, result.schema_version);
    write_u64(&mut out, result.files_seen);
    write_u64(&mut out, result.bytes_seen);
    let present_len = u32::try_from(result.present_paths.len())
        .map_err(|_| Error::new(ErrorKind::ResourceExhausted, "present_paths count overflow"))?;
    write_u32(&mut out, present_len);
    for p in &result.present_paths {
        write_string(&mut out, p)?;
    }
    let missing_len = u32::try_from(result.missing_paths.len())
        .map_err(|_| Error::new(ErrorKind::ResourceExhausted, "missing_paths count overflow"))?;
    write_u32(&mut out, missing_len);
    for p in &result.missing_paths {
        write_string(&mut out, p)?;
    }
    write_bytes(&mut out, &ipc_bytes)?;
    if out.len() > MAX_CONTROL_RESULT_BYTES {
        return Err(Error::new(
            ErrorKind::ResourceExhausted,
            format!(
                "control plane result size {} exceeds MAX_CONTROL_RESULT_BYTES ({MAX_CONTROL_RESULT_BYTES})",
                out.len()
            ),
        ));
    }
    Ok(out)
}

fn decode_submit_response(bytes: &[u8]) -> Result<ComputeScanResult> {
    if bytes.len() > MAX_CONTROL_RESULT_BYTES {
        return Err(Error::new(
            ErrorKind::ResourceExhausted,
            format!(
                "control plane result size {} exceeds MAX_CONTROL_RESULT_BYTES ({MAX_CONTROL_RESULT_BYTES})",
                bytes.len()
            ),
        ));
    }
    let mut cur = Cursor::new(bytes);
    read_version(&mut cur)?;
    let fragment_id = FragmentId(read_u32(&mut cur)?);
    let snapshot_path = read_string(&mut cur)?;
    let schema_version = read_u32(&mut cur)?;
    let files_seen = read_u64(&mut cur)?;
    let bytes_seen = read_u64(&mut cur)?;
    let present_count = read_u32(&mut cur)? as usize;
    let mut present_paths = Vec::with_capacity(present_count.min(1024));
    for _ in 0..present_count {
        present_paths.push(read_string(&mut cur)?);
    }
    let missing_count = read_u32(&mut cur)? as usize;
    let mut missing_paths = Vec::with_capacity(missing_count.min(1024));
    for _ in 0..missing_count {
        missing_paths.push(read_string(&mut cur)?);
    }
    let ipc_bytes = read_bytes(&mut cur)?;
    check_finish(&cur)?;
    let batches = decode_batches_ipc(&ipc_bytes)?;
    Ok(ComputeScanResult {
        fragment_id,
        snapshot_path,
        schema_version,
        files_seen,
        bytes_seen,
        present_paths,
        missing_paths,
        batches,
    })
}

fn encode_cancel_request(query_id: QueryId, reason: &CancelReason) -> Vec<u8> {
    let mut out = Vec::with_capacity(13);
    write_u32(&mut out, FORMAT_VERSION);
    write_u64(&mut out, query_id.0);
    let tag = match reason {
        CancelReason::Client => 0u8,
        CancelReason::FragmentFailed => 1u8,
        CancelReason::Test => 2u8,
    };
    write_u8(&mut out, tag);
    out
}

fn decode_cancel_request(bytes: &[u8]) -> Result<(QueryId, CancelReason)> {
    let mut cur = Cursor::new(bytes);
    read_version(&mut cur)?;
    let query_id = QueryId(read_u64(&mut cur)?);
    let reason = match read_u8(&mut cur)? {
        0 => CancelReason::Client,
        1 => CancelReason::FragmentFailed,
        2 => CancelReason::Test,
        other => {
            return Err(Error::invalid_argument(format!(
                "invalid CancelReason tag {other}"
            )));
        }
    };
    check_finish(&cur)?;
    Ok((query_id, reason))
}

fn encode_cancel_response(cancelled_count: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(8);
    write_u32(&mut out, FORMAT_VERSION);
    write_u32(&mut out, cancelled_count);
    out
}

fn decode_cancel_response(bytes: &[u8]) -> Result<u32> {
    let mut cur = Cursor::new(bytes);
    read_version(&mut cur)?;
    let count = read_u32(&mut cur)?;
    check_finish(&cur)?;
    Ok(count)
}

fn encode_report_status_request(query_id: QueryId, fragment_id: Option<FragmentId>) -> Vec<u8> {
    let mut out = Vec::with_capacity(17);
    write_u32(&mut out, FORMAT_VERSION);
    write_u64(&mut out, query_id.0);
    match fragment_id {
        None => write_u8(&mut out, 0),
        Some(fid) => {
            write_u8(&mut out, 1);
            write_u32(&mut out, fid.0);
        }
    }
    out
}

fn decode_report_status_request(bytes: &[u8]) -> Result<(QueryId, Option<FragmentId>)> {
    let mut cur = Cursor::new(bytes);
    read_version(&mut cur)?;
    let query_id = QueryId(read_u64(&mut cur)?);
    let fragment_id = match read_u8(&mut cur)? {
        0 => None,
        1 => Some(FragmentId(read_u32(&mut cur)?)),
        other => {
            return Err(Error::invalid_argument(format!(
                "invalid ReportStatus fragment_id option tag {other}"
            )));
        }
    };
    check_finish(&cur)?;
    Ok((query_id, fragment_id))
}

fn encode_report_status_response(entries: &[FragmentStatusEntry]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(8 + entries.len() * 24);
    write_u32(&mut out, FORMAT_VERSION);
    let count = u32::try_from(entries.len())
        .map_err(|_| Error::new(ErrorKind::ResourceExhausted, "status entry count overflow"))?;
    write_u32(&mut out, count);
    for entry in entries {
        write_u64(&mut out, entry.query_id.0);
        write_u32(&mut out, entry.fragment_id.0);
        let state_tag = match entry.state {
            FragmentExecState::Running => 0u8,
            FragmentExecState::Succeeded => 1u8,
            FragmentExecState::Cancelled => 2u8,
            FragmentExecState::Failed => 3u8,
        };
        write_u8(&mut out, state_tag);
        write_string(&mut out, &entry.message)?;
    }
    Ok(out)
}

fn decode_report_status_response(bytes: &[u8]) -> Result<Vec<FragmentStatusEntry>> {
    let mut cur = Cursor::new(bytes);
    read_version(&mut cur)?;
    let count = read_u32(&mut cur)? as usize;
    let mut entries = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        let query_id = QueryId(read_u64(&mut cur)?);
        let fragment_id = FragmentId(read_u32(&mut cur)?);
        let state = match read_u8(&mut cur)? {
            0 => FragmentExecState::Running,
            1 => FragmentExecState::Succeeded,
            2 => FragmentExecState::Cancelled,
            3 => FragmentExecState::Failed,
            other => {
                return Err(Error::invalid_argument(format!(
                    "invalid FragmentExecState tag {other}"
                )));
            }
        };
        let message = read_string(&mut cur)?;
        entries.push(FragmentStatusEntry {
            query_id,
            fragment_id,
            state,
            message,
        });
    }
    check_finish(&cur)?;
    Ok(entries)
}

// ---------------------------------------------------------------------------
// 错误映射（ferrolap_common::Error <-> tonic::Status）
// ---------------------------------------------------------------------------

fn error_to_status(err: Error) -> Status {
    let msg = err.message().to_string();
    match err.kind() {
        ErrorKind::Cancelled => Status::cancelled(msg),
        ErrorKind::ResourceExhausted => Status::resource_exhausted(msg),
        ErrorKind::InvalidArgument => Status::invalid_argument(msg),
        ErrorKind::Unsupported => Status::unimplemented(msg),
        ErrorKind::Conflict => Status::aborted(msg),
        ErrorKind::Timeout => Status::deadline_exceeded(msg),
        _ => Status::internal(msg),
    }
}

fn status_to_error(status: Status) -> Error {
    let msg = status.message().to_string();
    match status.code() {
        Code::Cancelled => Error::new(ErrorKind::Cancelled, msg),
        Code::ResourceExhausted | Code::OutOfRange => Error::new(ErrorKind::ResourceExhausted, msg),
        Code::InvalidArgument => Error::invalid_argument(msg),
        Code::Unimplemented => Error::unsupported(msg),
        Code::Aborted => Error::conflict(msg),
        Code::DeadlineExceeded => Error::new(ErrorKind::Timeout, msg),
        code => Error::internal(format!("fragment control rpc ({code}): {msg}")),
    }
}

fn parse_partial_group_sum_header(
    metadata: &tonic::metadata::MetadataMap,
) -> std::result::Result<Option<(usize, usize)>, Status> {
    let Some(val) = metadata.get(HEADER_PARTIAL_GROUP_SUM) else {
        return Ok(None);
    };
    let s = val
        .to_str()
        .map_err(|_| Status::invalid_argument("invalid partial_group_sum header utf-8"))?;
    let mut parts = s.split(',');
    let g_str = parts
        .next()
        .ok_or_else(|| Status::invalid_argument("missing group column in partial_group_sum"))?;
    let v_str = parts
        .next()
        .ok_or_else(|| Status::invalid_argument("missing value column in partial_group_sum"))?;
    if parts.next().is_some() {
        return Err(Status::invalid_argument(
            "too many fields in partial_group_sum header",
        ));
    }
    let g = g_str
        .parse::<usize>()
        .map_err(|_| Status::invalid_argument("invalid group column index"))?;
    let v = v_str
        .parse::<usize>()
        .map_err(|_| Status::invalid_argument("invalid value column index"))?;
    Ok(Some((g, v)))
}

// ---------------------------------------------------------------------------
// 服务端：FragmentControlService + FragmentControlServerHandle
// ---------------------------------------------------------------------------

struct TrackedFragment {
    cancel: CancellationToken,
    state: FragmentExecState,
    message: String,
}

#[derive(Default)]
struct ServiceState {
    fragments: HashMap<(u64, u32), TrackedFragment>,
    completed_order: VecDeque<(u64, u32)>,
    cancelled_queries: HashSet<u64>,
    cancelled_order: VecDeque<u64>,
}

impl ServiceState {
    fn record_cancelled_query(&mut self, query_id: u64) {
        if self.cancelled_queries.insert(query_id) {
            self.cancelled_order.push_back(query_id);
            while self.cancelled_order.len() > CANCELLED_QUERIES_CAP {
                if let Some(old) = self.cancelled_order.pop_front() {
                    self.cancelled_queries.remove(&old);
                }
            }
        }
    }

    fn mark_completed(&mut self, key: (u64, u32), state: FragmentExecState, message: String) {
        if let Some(entry) = self.fragments.get_mut(&key) {
            entry.state = state;
            entry.message = message;
        }
        self.completed_order.push_back(key);
        while self.completed_order.len() > COMPLETED_STATUS_CAP {
            if let Some(old) = self.completed_order.pop_front()
                && let Some(entry) = self.fragments.get(&old)
                && entry.state != FragmentExecState::Running
            {
                self.fragments.remove(&old);
            }
        }
    }
}

/// 手写 `tonic` 控制面 gRPC 服务端（运行在计算节点进程上）。
#[derive(Clone)]
pub struct FragmentControlService {
    executor: Arc<ComputeExecutor>,
    state: Arc<StdMutex<ServiceState>>,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
}

impl FragmentControlService {
    /// 基于给定 [`ComputeExecutor`] 构造控制面服务，显式启用 [`MAX_CONTROL_MESSAGE_BYTES`] 编解码上限。
    pub fn new(executor: Arc<ComputeExecutor>) -> Self {
        Self {
            executor,
            state: Arc::new(StdMutex::new(ServiceState::default())),
            max_decoding_message_size: MAX_CONTROL_MESSAGE_BYTES,
            max_encoding_message_size: MAX_CONTROL_MESSAGE_BYTES,
        }
    }

    /// 返回服务端显式配置的解码消息上限（字节）。
    pub fn max_decoding_message_size(&self) -> usize {
        self.max_decoding_message_size
    }

    /// 返回服务端显式配置的编码消息上限（字节）。
    pub fn max_encoding_message_size(&self) -> usize {
        self.max_encoding_message_size
    }

    async fn handle_submit(
        &self,
        payload: &[u8],
        partial_group_sum: Option<(usize, usize)>,
    ) -> std::result::Result<BytesMsg, Status> {
        let spec = decode_fragment_spec(payload)
            .map_err(|err| Status::invalid_argument(format!("invalid fragment payload: {err}")))?;
        let key = (spec.query_id.0, spec.fragment_id.0);

        let token = {
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let token = CancellationToken::new();
            if st.cancelled_queries.contains(&spec.query_id.0) {
                token.cancel();
                st.fragments.insert(
                    key,
                    TrackedFragment {
                        cancel: token,
                        state: FragmentExecState::Cancelled,
                        message: "query cancelled".into(),
                    },
                );
                st.mark_completed(key, FragmentExecState::Cancelled, "query cancelled".into());
                return Err(Status::cancelled("query cancelled"));
            }
            st.fragments.insert(
                key,
                TrackedFragment {
                    cancel: token.clone(),
                    state: FragmentExecState::Running,
                    message: String::new(),
                },
            );
            token
        };

        let FragmentKind::ScanLeaf {
            snapshot,
            files,
            bucket_scheme_version,
            pushdown,
        } = spec.kind
        else {
            let msg = format!(
                "unsupported fragment kind for SubmitFragment: {:?}",
                spec.kind
            );
            self.state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .mark_completed(key, FragmentExecState::Failed, msg.clone());
            return Err(Status::invalid_argument(msg));
        };

        let req = ComputeExecRequest {
            query_id: spec.query_id,
            fragment_id: spec.fragment_id,
            snapshot,
            files,
            bucket_scheme_version,
            pushdown,
            // 多进程控制面仅服务列存 DUPLICATE KEY 扫描；主键/唯一键行表的可见性扫描仍走单机。
            row_visibility: None,
            cancel: token.clone(),
        };

        let mut scan_result = match self.executor.execute_scan(req).await {
            Ok(res) => res,
            Err(err) => {
                let is_cancelled = *err.kind() == ErrorKind::Cancelled || token.is_cancelled();
                let final_state = if is_cancelled {
                    FragmentExecState::Cancelled
                } else {
                    FragmentExecState::Failed
                };
                self.state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .mark_completed(key, final_state, err.message().to_string());
                return Err(error_to_status(err));
            }
        };

        if token.is_cancelled() {
            self.state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .mark_completed(key, FragmentExecState::Cancelled, "query cancelled".into());
            return Err(Status::cancelled("query cancelled"));
        }

        if let Some((group_col, value_col)) = partial_group_sum {
            match partial_group_sum_batches(&scan_result.batches, group_col, value_col) {
                Ok(partial) => {
                    scan_result.batches = partial;
                }
                Err(err) => {
                    self.state
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .mark_completed(key, FragmentExecState::Failed, err.message().to_string());
                    return Err(error_to_status(err));
                }
            }
        }

        match encode_submit_response(&scan_result) {
            Ok(encoded) => {
                self.state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .mark_completed(key, FragmentExecState::Succeeded, String::new());
                Ok(BytesMsg::new(encoded))
            }
            Err(err) => {
                self.state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .mark_completed(key, FragmentExecState::Failed, err.message().to_string());
                Err(error_to_status(err))
            }
        }
    }

    fn handle_cancel(&self, payload: &[u8]) -> std::result::Result<BytesMsg, Status> {
        let (query_id, _reason) = decode_cancel_request(payload).map_err(error_to_status)?;
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        st.record_cancelled_query(query_id.0);
        let mut cancelled_count = 0u32;
        for ((qid, _fid), entry) in st.fragments.iter_mut() {
            if *qid == query_id.0 {
                entry.cancel.cancel();
                if entry.state == FragmentExecState::Running {
                    entry.state = FragmentExecState::Cancelled;
                    entry.message = "query cancelled".into();
                }
                cancelled_count = cancelled_count.saturating_add(1);
            }
        }
        Ok(BytesMsg::new(encode_cancel_response(cancelled_count)))
    }

    fn handle_report_status(&self, payload: &[u8]) -> std::result::Result<BytesMsg, Status> {
        let (query_id, fragment_id) =
            decode_report_status_request(payload).map_err(error_to_status)?;
        let st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut entries = Vec::new();
        for (&(qid, fid), tracked) in &st.fragments {
            if qid != query_id.0 {
                continue;
            }
            if let Some(target_fid) = fragment_id
                && fid != target_fid.0
            {
                continue;
            }
            entries.push(FragmentStatusEntry {
                query_id: QueryId(qid),
                fragment_id: FragmentId(fid),
                state: tracked.state,
                message: tracked.message.clone(),
            });
        }
        entries.sort_by_key(|e| e.fragment_id.0);
        let bytes = encode_report_status_response(&entries).map_err(error_to_status)?;
        Ok(BytesMsg::new(bytes))
    }
}

impl NamedService for FragmentControlService {
    const NAME: &'static str = SERVICE_NAME;
}

impl Service<http::Request<Body>> for FragmentControlService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let this = self.clone();
        Box::pin(async move {
            let max_dec = this.max_decoding_message_size;
            let max_enc = this.max_encoding_message_size;
            match req.uri().path() {
                PATH_SUBMIT => {
                    let mut grpc =
                        tonic::server::Grpc::new(ProstCodec::<BytesMsg, BytesMsg>::default())
                            .max_decoding_message_size(max_dec)
                            .max_encoding_message_size(max_enc);
                    Ok(grpc.unary(SubmitHandler { service: this }, req).await)
                }
                PATH_CANCEL => {
                    let mut grpc =
                        tonic::server::Grpc::new(ProstCodec::<BytesMsg, BytesMsg>::default())
                            .max_decoding_message_size(max_dec)
                            .max_encoding_message_size(max_enc);
                    Ok(grpc.unary(CancelHandler { service: this }, req).await)
                }
                PATH_REPORT_STATUS => {
                    let mut grpc =
                        tonic::server::Grpc::new(ProstCodec::<BytesMsg, BytesMsg>::default())
                            .max_decoding_message_size(max_dec)
                            .max_encoding_message_size(max_enc);
                    Ok(grpc.unary(ReportStatusHandler { service: this }, req).await)
                }
                _ => {
                    let mut res = http::Response::new(Body::default());
                    *res.status_mut() = http::StatusCode::NOT_FOUND;
                    Ok(res)
                }
            }
        })
    }
}

struct SubmitHandler {
    service: FragmentControlService,
}

impl UnaryService<BytesMsg> for SubmitHandler {
    type Response = BytesMsg;
    type Future = BoxFuture<TonicResponse<Self::Response>, Status>;

    fn call(&mut self, request: TonicRequest<BytesMsg>) -> Self::Future {
        let service = self.service.clone();
        Box::pin(async move {
            let partial = parse_partial_group_sum_header(request.metadata())?;
            let msg = service
                .handle_submit(&request.into_inner().payload, partial)
                .await?;
            Ok(TonicResponse::new(msg))
        })
    }
}

struct CancelHandler {
    service: FragmentControlService,
}

impl UnaryService<BytesMsg> for CancelHandler {
    type Response = BytesMsg;
    type Future = BoxFuture<TonicResponse<Self::Response>, Status>;

    fn call(&mut self, request: TonicRequest<BytesMsg>) -> Self::Future {
        let service = self.service.clone();
        Box::pin(async move {
            let msg = service.handle_cancel(&request.into_inner().payload)?;
            Ok(TonicResponse::new(msg))
        })
    }
}

struct ReportStatusHandler {
    service: FragmentControlService,
}

impl UnaryService<BytesMsg> for ReportStatusHandler {
    type Response = BytesMsg;
    type Future = BoxFuture<TonicResponse<Self::Response>, Status>;

    fn call(&mut self, request: TonicRequest<BytesMsg>) -> Self::Future {
        let service = self.service.clone();
        Box::pin(async move {
            let msg = service.handle_report_status(&request.into_inner().payload)?;
            Ok(TonicResponse::new(msg))
        })
    }
}

/// 运行中的控制面 gRPC 服务句柄。
pub struct FragmentControlServerHandle {
    addr: String,
    socket_addr: SocketAddr,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<JoinHandle<std::result::Result<(), tonic::transport::Error>>>,
}

impl FragmentControlServerHandle {
    /// 绑定 `bind`（为空时使用 `127.0.0.1:0`）并启动 [`FragmentControlService`]。
    pub async fn start_on(
        executor: Arc<ComputeExecutor>,
        bind: Option<SocketAddr>,
    ) -> Result<Self> {
        let bind = bind.unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0)));
        let listener = TcpListener::bind(bind).await.map_err(|err| {
            Error::internal(format!("bind fragment control server {bind}: {err}"))
        })?;
        let socket_addr = listener
            .local_addr()
            .map_err(|err| Error::internal(format!("fragment control local_addr: {err}")))?;
        let addr = format!("{}:{}", socket_addr.ip(), socket_addr.port());
        let service = FragmentControlService::new(executor);
        let max_dec = service.max_decoding_message_size();
        let max_enc = service.max_encoding_message_size();

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let incoming = TcpIncoming::from(listener);
        let join = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        Ok(Self {
            addr,
            socket_addr,
            max_decoding_message_size: max_dec,
            max_encoding_message_size: max_enc,
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        })
    }

    /// 绑定地址字符串（`host:port`）。
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// 绑定的套接字地址。
    pub fn socket_addr(&self) -> SocketAddr {
        self.socket_addr
    }

    /// 服务端显式配置的解码消息上限（字节）。
    pub fn max_decoding_message_size(&self) -> usize {
        self.max_decoding_message_size
    }

    /// 服务端显式配置的编码消息上限（字节）。
    pub fn max_encoding_message_size(&self) -> usize {
        self.max_encoding_message_size
    }

    /// 停止服务并等待监听任务退出。
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = join.await;
        }
    }
}

impl Drop for FragmentControlServerHandle {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            join.abort();
        }
    }
}

// ---------------------------------------------------------------------------
// 客户端：FragmentControlClient
// ---------------------------------------------------------------------------

/// 手写 `tonic` 控制面 gRPC 客户端。
#[derive(Clone, Debug)]
pub struct FragmentControlClient {
    inner: tonic::client::Grpc<tonic::transport::Channel>,
    addr: String,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
}

impl FragmentControlClient {
    /// 连接到目标计算节点的控制面 `host:port`，显式启用 [`MAX_CONTROL_MESSAGE_BYTES`] 上限。
    pub async fn connect(addr: impl AsRef<str>) -> Result<Self> {
        let addr = addr.as_ref().to_string();
        let endpoint_uri = if addr.starts_with("http://") || addr.starts_with("https://") {
            addr.clone()
        } else {
            format!("http://{addr}")
        };
        let endpoint = tonic::transport::Endpoint::from_shared(endpoint_uri).map_err(|err| {
            Error::invalid_argument(format!("invalid rpc endpoint {addr}: {err}"))
        })?;
        let channel = endpoint
            .connect()
            .await
            .map_err(|err| Error::internal(format!("connect fragment control {addr}: {err}")))?;
        let max_dec = MAX_CONTROL_MESSAGE_BYTES;
        let max_enc = MAX_CONTROL_MESSAGE_BYTES;
        let inner = tonic::client::Grpc::new(channel)
            .max_decoding_message_size(max_dec)
            .max_encoding_message_size(max_enc);
        Ok(Self {
            inner,
            addr,
            max_decoding_message_size: max_dec,
            max_encoding_message_size: max_enc,
        })
    }

    /// 远端地址。
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// 客户端显式配置的解码消息上限（字节）。
    pub fn max_decoding_message_size(&self) -> usize {
        self.max_decoding_message_size
    }

    /// 客户端显式配置的编码消息上限（字节）。
    pub fn max_encoding_message_size(&self) -> usize {
        self.max_encoding_message_size
    }

    /// 校验编码后的 `SubmitFragment` 请求不超过 [`MAX_CONTROL_MESSAGE_BYTES`]。
    fn check_submit_request_size(msg: &BytesMsg) -> Result<()> {
        let encoded_len = msg.encoded_len();
        if encoded_len > MAX_CONTROL_MESSAGE_BYTES {
            return Err(Error::new(
                ErrorKind::ResourceExhausted,
                format!(
                    "SubmitFragment request size {encoded_len} exceeds MAX_CONTROL_MESSAGE_BYTES ({MAX_CONTROL_MESSAGE_BYTES})"
                ),
            ));
        }
        Ok(())
    }

    /// 下发单个 [`FragmentSpec`] 并等待执行结果。
    pub async fn submit_fragment(
        &mut self,
        spec: &FragmentSpec,
        partial_group_sum: Option<(usize, usize)>,
    ) -> Result<ComputeScanResult> {
        let payload = encode_fragment_spec(spec)
            .map_err(|err| Error::invalid_argument(format!("encode fragment spec: {err}")))?;
        let msg = BytesMsg::new(payload);
        Self::check_submit_request_size(&msg)?;
        let resp = self.send_submit_msg(msg, partial_group_sum).await?;
        decode_submit_response(&resp.payload)
    }

    /// 直接发送原始载荷至 `SubmitFragment`（供协议错误 / 上限行为测试使用）。
    pub async fn submit_raw_payload(&mut self, payload: Vec<u8>) -> Result<BytesMsg> {
        self.send_submit_msg(BytesMsg::new(payload), None).await
    }

    async fn send_submit_msg(
        &mut self,
        msg: BytesMsg,
        partial_group_sum: Option<(usize, usize)>,
    ) -> Result<BytesMsg> {
        self.inner
            .ready()
            .await
            .map_err(|err| Error::internal(format!("fragment control client not ready: {err}")))?;
        let path = http::uri::PathAndQuery::try_from(PATH_SUBMIT)
            .map_err(|err| Error::internal(err.to_string()))?;
        let mut req = TonicRequest::new(msg);
        if let Some((g, v)) = partial_group_sum {
            let header_val = tonic::metadata::MetadataValue::try_from(format!("{g},{v}"))
                .map_err(|err| Error::internal(err.to_string()))?;
            req.metadata_mut()
                .insert(HEADER_PARTIAL_GROUP_SUM, header_val);
        }
        let codec = ProstCodec::<BytesMsg, BytesMsg>::default();
        let resp: TonicResponse<BytesMsg> = self
            .inner
            .unary(req, path, codec)
            .await
            .map_err(status_to_error)?;
        Ok(resp.into_inner())
    }

    /// 向远端计算节点发送 `CancelFragment` RPC。
    pub async fn cancel_fragment(
        &mut self,
        query_id: QueryId,
        reason: CancelReason,
    ) -> Result<u32> {
        self.inner
            .ready()
            .await
            .map_err(|err| Error::internal(format!("fragment control client not ready: {err}")))?;
        let path = http::uri::PathAndQuery::try_from(PATH_CANCEL)
            .map_err(|err| Error::internal(err.to_string()))?;
        let msg = BytesMsg::new(encode_cancel_request(query_id, &reason));
        let codec = ProstCodec::<BytesMsg, BytesMsg>::default();
        let resp: TonicResponse<BytesMsg> = self
            .inner
            .unary(TonicRequest::new(msg), path, codec)
            .await
            .map_err(status_to_error)?;
        decode_cancel_response(&resp.into_inner().payload)
    }

    /// 向远端计算节点轮询 `ReportStatus` RPC。
    pub async fn report_status(
        &mut self,
        query_id: QueryId,
        fragment_id: Option<FragmentId>,
    ) -> Result<Vec<FragmentStatusEntry>> {
        self.inner
            .ready()
            .await
            .map_err(|err| Error::internal(format!("fragment control client not ready: {err}")))?;
        let path = http::uri::PathAndQuery::try_from(PATH_REPORT_STATUS)
            .map_err(|err| Error::internal(err.to_string()))?;
        let msg = BytesMsg::new(encode_report_status_request(query_id, fragment_id));
        let codec = ProstCodec::<BytesMsg, BytesMsg>::default();
        let resp: TonicResponse<BytesMsg> = self
            .inner
            .unary(TonicRequest::new(msg), path, codec)
            .await
            .map_err(status_to_error)?;
        decode_report_status_response(&resp.into_inner().payload)
    }
}

// ---------------------------------------------------------------------------
// 调度端：GrpcFragmentDispatcher（实现 FragmentDispatcher trait）
// ---------------------------------------------------------------------------

struct RunningGrpcQuery {
    cancel: CancellationToken,
    target_nodes: Vec<NodeId>,
}

struct PreparedRemoteLeaf {
    node: NodeId,
    addr: String,
    spec: FragmentSpec,
}

/// 跨进程控制面 [`FragmentDispatcher`] 实现。
pub struct GrpcFragmentDispatcher {
    node_addrs: Arc<RwLock<HashMap<NodeId, String>>>,
    clients: Arc<Mutex<HashMap<String, FragmentControlClient>>>,
    running: Arc<Mutex<HashMap<u64, RunningGrpcQuery>>>,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
}

impl GrpcFragmentDispatcher {
    /// 由 `NodeId -> rpc addr` 映射构造调度器。
    pub fn new(node_addrs: HashMap<NodeId, String>) -> Self {
        Self {
            node_addrs: Arc::new(RwLock::new(node_addrs)),
            clients: Arc::new(Mutex::new(HashMap::new())),
            running: Arc::new(Mutex::new(HashMap::new())),
            max_decoding_message_size: MAX_CONTROL_MESSAGE_BYTES,
            max_encoding_message_size: MAX_CONTROL_MESSAGE_BYTES,
        }
    }

    /// 从 `NodeRegistry` 返回的活跃 [`NodeInfo`] 列表构造调度器。
    pub fn from_node_infos(nodes: &[NodeInfo]) -> Self {
        let map = nodes
            .iter()
            .filter(|n| !n.addrs.rpc.is_empty())
            .map(|n| (n.node_id, n.addrs.rpc.clone()))
            .collect();
        Self::new(map)
    }

    /// 刷新活跃节点地址表。
    pub fn update_nodes(&self, nodes: &[NodeInfo]) {
        let mut guard = self
            .node_addrs
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        guard.clear();
        for n in nodes {
            if !n.addrs.rpc.is_empty() {
                guard.insert(n.node_id, n.addrs.rpc.clone());
            }
        }
    }

    /// 返回调度器显式配置的解码消息上限（字节）。
    pub fn max_decoding_message_size(&self) -> usize {
        self.max_decoding_message_size
    }

    /// 返回调度器显式配置的编码消息上限（字节）。
    pub fn max_encoding_message_size(&self) -> usize {
        self.max_encoding_message_size
    }

    async fn get_client_for_addr(
        clients: &Arc<Mutex<HashMap<String, FragmentControlClient>>>,
        addr: &str,
    ) -> Result<FragmentControlClient> {
        {
            let guard = clients.lock().await;
            if let Some(existing) = guard.get(addr) {
                return Ok(existing.clone());
            }
        }
        let client = FragmentControlClient::connect(addr).await?;
        let mut guard = clients.lock().await;
        guard.insert(addr.to_string(), client.clone());
        Ok(client)
    }

    fn resolve_addr(&self, node: NodeId) -> Result<String> {
        let guard = self
            .node_addrs
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        guard.get(&node).cloned().ok_or_else(|| {
            Error::invalid_argument(format!(
                "no control-plane rpc address registered for compute node {}",
                node.0
            ))
        })
    }

    /// 轮询指定计算节点上某查询（或指定 Fragment）的在途 / 完成状态。
    pub async fn report_status(
        &self,
        node: NodeId,
        query_id: QueryId,
        fragment_id: Option<FragmentId>,
    ) -> Result<Vec<FragmentStatusEntry>> {
        let addr = self.resolve_addr(node)?;
        let mut client = Self::get_client_for_addr(&self.clients, &addr).await?;
        client.report_status(query_id, fragment_id).await
    }

    /// 与 [`FragmentDispatcher::exec`] 相同，但在计算节点侧执行局部 `GROUP BY SUM`，
    /// 协调端按 `HashPartition` 汇聚并执行 [`Stage2Op::FinalGroupSum`]。
    pub async fn exec_group_sum(
        &self,
        query_id: QueryId,
        dag: &FragmentSpecDag,
        assignments: &[InstanceAssignment],
        group_col: usize,
        value_col: usize,
    ) -> Result<QueryHandle> {
        self.exec_internal(
            query_id,
            dag,
            assignments,
            Stage2Op::FinalGroupSum,
            Some((group_col, value_col)),
        )
        .await
    }

    fn prepare_remote_leaves(
        &self,
        dag: &FragmentSpecDag,
        assignments: &[InstanceAssignment],
    ) -> Result<Vec<PreparedRemoteLeaf>> {
        let mut out = Vec::new();
        for fragment in &dag.fragments {
            let FragmentKind::ScanLeaf {
                snapshot,
                files,
                bucket_scheme_version,
                pushdown,
            } = &fragment.kind
            else {
                continue;
            };
            let assignment = assignments
                .iter()
                .find(|a| a.instance.fragment == fragment.fragment_id);
            let node = assignment
                .map(|a| a.node)
                .or(fragment.pinned_node)
                .ok_or_else(|| {
                    Error::invalid_argument(format!(
                        "scan leaf fragment {} has no target compute node",
                        fragment.fragment_id.0
                    ))
                })?;
            let addr = self.resolve_addr(node)?;
            let assigned_files = match assignment {
                Some(a) if !a.files.is_empty() => a.files.clone(),
                _ => files.clone(),
            };
            let mut spec = fragment.clone();
            spec.pinned_node = Some(node);
            spec.kind = FragmentKind::ScanLeaf {
                snapshot: snapshot.clone(),
                files: assigned_files,
                bucket_scheme_version: *bucket_scheme_version,
                pushdown: pushdown.clone(),
            };
            // 客户端在发送前先校验请求大小不超过 MAX_CONTROL_MESSAGE_BYTES。
            let encoded_spec = encode_fragment_spec(&spec)
                .map_err(|err| Error::invalid_argument(format!("encode fragment spec: {err}")))?;
            FragmentControlClient::check_submit_request_size(&BytesMsg::new(encoded_spec))?;
            out.push(PreparedRemoteLeaf { node, addr, spec });
        }
        Ok(out)
    }

    async fn exec_internal(
        &self,
        query_id: QueryId,
        dag: &FragmentSpecDag,
        assignments: &[InstanceAssignment],
        stage2: Stage2Op,
        partial_group_sum: Option<(usize, usize)>,
    ) -> Result<QueryHandle> {
        let prepared = self.prepare_remote_leaves(dag, assignments)?;
        let hash_spec = dag.edges.iter().find_map(|edge| match &edge.partitioning {
            OutputPartitioning::HashPartition {
                partitions,
                hash_scheme_version,
                key_columns,
            } => Some((*partitions, *hash_scheme_version, key_columns.clone())),
            _ => None,
        });

        let cancel = CancellationToken::new();
        let target_nodes: Vec<NodeId> = {
            let mut uniq = Vec::new();
            let mut seen = HashSet::new();
            for leaf in &prepared {
                if seen.insert(leaf.node) {
                    uniq.push(leaf.node);
                }
            }
            uniq
        };
        self.running.lock().await.insert(
            query_id.0,
            RunningGrpcQuery {
                cancel: cancel.clone(),
                target_nodes,
            },
        );

        let clients = Arc::clone(&self.clients);
        let running = Arc::clone(&self.running);
        let cancel_for_task = cancel.clone();

        let join = tokio::spawn(async move {
            let outcome = run_remote_query(
                query_id,
                prepared,
                hash_spec,
                stage2,
                partial_group_sum,
                clients,
                cancel_for_task,
            )
            .await;
            running.lock().await.remove(&query_id.0);
            outcome
        });

        Ok(QueryHandle::from_join(query_id, cancel, join))
    }
}

async fn run_remote_query(
    query_id: QueryId,
    prepared: Vec<PreparedRemoteLeaf>,
    hash_spec: Option<(u32, u32, Vec<usize>)>,
    stage2: Stage2Op,
    partial_group_sum: Option<(usize, usize)>,
    clients: Arc<Mutex<HashMap<String, FragmentControlClient>>>,
    cancel: CancellationToken,
) -> Result<QueryExecResult> {
    if cancel.is_cancelled() {
        return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
    }

    let mut handles = Vec::with_capacity(prepared.len());
    let unique_addrs: Vec<String> = {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for leaf in &prepared {
            if seen.insert(leaf.addr.clone()) {
                out.push(leaf.addr.clone());
            }
        }
        out
    };

    for leaf in prepared {
        let clients = Arc::clone(&clients);
        let cancel_leaf = cancel.clone();
        handles.push(tokio::spawn(async move {
            let mut client =
                GrpcFragmentDispatcher::get_client_for_addr(&clients, &leaf.addr).await?;
            tokio::select! {
                biased;
                _ = cancel_leaf.cancelled() => {
                    let _ = client.cancel_fragment(query_id, CancelReason::Client).await;
                    Err(Error::new(ErrorKind::Cancelled, "query cancelled"))
                }
                res = client.submit_fragment(&leaf.spec, partial_group_sum) => res,
            }
        }));
    }

    let mut leaf_results = Vec::with_capacity(handles.len());
    let mut first_err: Option<Error> = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(res)) => leaf_results.push(res),
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                    cancel.cancel();
                    for addr in &unique_addrs {
                        if let Ok(mut c) =
                            GrpcFragmentDispatcher::get_client_for_addr(&clients, addr).await
                        {
                            let _ = c
                                .cancel_fragment(query_id, CancelReason::FragmentFailed)
                                .await;
                        }
                    }
                }
            }
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(Error::internal(format!("remote leaf join failed: {err}")));
                    cancel.cancel();
                }
            }
        }
    }

    if let Some(err) = first_err {
        return Err(err);
    }

    // 汇总结果（Gather 或 HashPartition + Stage2）。
    if let Some((partitions, hash_scheme_version, key_columns)) = hash_spec {
        let part_count = partitions as usize;
        let mut per_partition: Vec<Vec<RecordBatch>> = vec![Vec::new(); part_count];
        for leaf in &leaf_results {
            for batch in &leaf.batches {
                let split =
                    hash_partition_batch(batch, &key_columns, partitions, hash_scheme_version)?;
                for (p, part_batch) in split.into_iter().enumerate() {
                    if part_batch.num_rows() > 0 {
                        per_partition[p].push(part_batch);
                    }
                }
            }
        }
        let mut final_partitions = Vec::with_capacity(part_count);
        let mut gathered = Vec::new();
        for part_batches in per_partition {
            let out = match stage2 {
                Stage2Op::Identity => part_batches,
                Stage2Op::FinalGroupSum => {
                    if part_batches.is_empty() {
                        Vec::new()
                    } else {
                        vec![merge_group_sums_i64(&part_batches)?]
                    }
                }
                Stage2Op::HashJoinI64 { .. } => {
                    return Err(Error::unsupported(
                        "Stage2Op::HashJoinI64 is not supported on single-DAG SubmitFragment",
                    ));
                }
            };
            gathered.extend(out.iter().cloned());
            final_partitions.push(out);
        }
        Ok(QueryExecResult {
            leaf_results,
            gathered,
            partitions: final_partitions,
        })
    } else {
        let mut all_batches = Vec::new();
        for leaf in &leaf_results {
            all_batches.extend(leaf.batches.iter().cloned());
        }
        let gathered = if let Some(first) = all_batches.first() {
            vec![concat_batches(first.schema(), &all_batches)?]
        } else {
            Vec::new()
        };
        Ok(QueryExecResult {
            leaf_results,
            gathered,
            partitions: Vec::new(),
        })
    }
}

#[async_trait]
impl FragmentDispatcher for GrpcFragmentDispatcher {
    async fn exec(
        &self,
        query_id: QueryId,
        dag: &FragmentSpecDag,
        assignments: &[InstanceAssignment],
    ) -> Result<QueryHandle> {
        self.exec_internal(query_id, dag, assignments, Stage2Op::Identity, None)
            .await
    }

    async fn cancel(&self, query_id: QueryId, reason: CancelReason) -> Result<()> {
        let target_nodes = {
            let mut running = self.running.lock().await;
            if let Some(entry) = running.remove(&query_id.0) {
                entry.cancel.cancel();
                entry.target_nodes
            } else {
                self.node_addrs
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .keys()
                    .copied()
                    .collect()
            }
        };
        let mut last_err = None;
        for node in target_nodes {
            if let Ok(addr) = self.resolve_addr(node)
                && let Ok(mut client) = Self::get_client_for_addr(&self.clients, &addr).await
                && let Err(err) = client.cancel_fragment(query_id, reason.clone()).await
            {
                last_err = Some(err);
            }
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 单元测试与回环 gRPC 行为测试
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::time::Duration;

    use datafusion::arrow::array::{BinaryArray, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use ferrolap_common::{TableId, Version};
    use ferrolap_storage_api::SegmentFormatId;
    use ferrolap_types::BUCKET_SCHEME_V1;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStoreExt, PutPayload};
    use std::collections::BTreeMap;

    use super::*;
    use crate::distributed::compute::{ScanPushDown, SegmentBatchReader, SharedObjectStore};
    use crate::distributed::fragment::{
        InstanceId, split_scan_gather_dag, split_scan_hash_gather_dag,
    };
    use crate::distributed::plan::{ScanAssignment, ScanFileRef, TableSnapshotRef, bind_scan_plan};
    use crate::distributed::shuffle::batch_row_fingerprints;

    fn i64_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("grp", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]))
    }

    fn i64_batch(ids: &[i64], grps: &[i64], vals: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            i64_schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Int64Array::from(grps.to_vec())),
                Arc::new(Int64Array::from(vals.to_vec())),
            ],
        )
        .unwrap()
    }

    async fn put_mem_ipc(
        store: &SharedObjectStore,
        path: &str,
        batch: &RecordBatch,
    ) -> ScanFileRef {
        let bytes = encode_batches_ipc(std::slice::from_ref(batch)).unwrap();
        let size = bytes.len() as u64;
        store
            .put(&Path::from(path), PutPayload::from(bytes))
            .await
            .unwrap();
        ScanFileRef {
            path: path.to_string(),
            size,
            bucket_id: 0,
            format: SegmentFormatId::MemIpc,
        }
    }

    fn build_gather(
        query_id: QueryId,
        snapshot: TableSnapshotRef,
        per_node: Vec<(NodeId, Vec<ScanFileRef>)>,
        pushdown: ScanPushDown,
    ) -> (FragmentSpecDag, Vec<InstanceAssignment>) {
        let mut scan_assignments = Vec::with_capacity(per_node.len());
        for (node_id, files) in per_node {
            scan_assignments.push(ScanAssignment {
                query_id,
                node_id,
                snapshot: snapshot.clone(),
                files,
                bucket_scheme_version: BUCKET_SCHEME_V1,
                steal_candidates_by_bucket: BTreeMap::new(),
                row_visibility: None,
            });
        }
        let bound = bind_scan_plan(
            snapshot,
            ferrolap_storage_api::ScanPlan {
                file_groups: Vec::new(),
                output_order: None,
                pushdown: Vec::new(),
                pruning: ferrolap_storage_api::PruningMetrics::default(),
                agg_result: None,
                statistics: Default::default(),
            },
        );
        let dag = split_scan_gather_dag(query_id, &bound, &scan_assignments, pushdown);
        let instances = scan_assignments
            .iter()
            .enumerate()
            .map(|(i, a)| InstanceAssignment {
                instance: InstanceId {
                    query: query_id,
                    fragment: FragmentId(i as u32),
                    index: 0,
                },
                node: a.node_id,
                files: a.files.clone(),
                row_visibility: a.row_visibility.clone(),
            })
            .collect();
        (dag, instances)
    }

    fn build_hash_gather(
        query_id: QueryId,
        snapshot: TableSnapshotRef,
        per_node: Vec<(NodeId, Vec<ScanFileRef>)>,
        partitions: u32,
        key_columns: Vec<usize>,
        pushdown: ScanPushDown,
    ) -> (FragmentSpecDag, Vec<InstanceAssignment>) {
        let mut scan_assignments = Vec::with_capacity(per_node.len());
        for (node_id, files) in per_node {
            scan_assignments.push(ScanAssignment {
                query_id,
                node_id,
                snapshot: snapshot.clone(),
                files,
                bucket_scheme_version: BUCKET_SCHEME_V1,
                steal_candidates_by_bucket: BTreeMap::new(),
                row_visibility: None,
            });
        }
        let bound = bind_scan_plan(
            snapshot,
            ferrolap_storage_api::ScanPlan {
                file_groups: Vec::new(),
                output_order: None,
                pushdown: Vec::new(),
                pruning: ferrolap_storage_api::PruningMetrics::default(),
                agg_result: None,
                statistics: Default::default(),
            },
        );
        let dag = split_scan_hash_gather_dag(
            query_id,
            &bound,
            &scan_assignments,
            partitions,
            key_columns,
            pushdown,
        );
        let instances = scan_assignments
            .iter()
            .enumerate()
            .map(|(i, a)| InstanceAssignment {
                instance: InstanceId {
                    query: query_id,
                    fragment: FragmentId(i as u32),
                    index: 0,
                },
                node: a.node_id,
                files: a.files.clone(),
                row_visibility: a.row_visibility.clone(),
            })
            .collect();
        (dag, instances)
    }

    #[test]
    fn wire_codec_rejects_bad_version_and_truncation() {
        let bad_ver = 99u32.to_le_bytes();
        assert_eq!(
            decode_submit_response(&bad_ver).unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );
        assert_eq!(
            decode_cancel_request(&bad_ver).unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );
        assert_eq!(
            decode_cancel_response(&bad_ver).unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );
        assert_eq!(
            decode_report_status_request(&bad_ver).unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );
        assert_eq!(
            decode_report_status_response(&bad_ver).unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );
        assert_eq!(
            decode_submit_response(&[1, 0]).unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn server_and_client_explicit_message_size_limits_are_20mib() {
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let executor = Arc::new(ComputeExecutor::new("c1", store));
        let svc = FragmentControlService::new(Arc::clone(&executor));
        assert_eq!(svc.max_decoding_message_size(), MAX_CONTROL_MESSAGE_BYTES);
        assert_eq!(svc.max_encoding_message_size(), MAX_CONTROL_MESSAGE_BYTES);

        let handle = FragmentControlServerHandle::start_on(executor, None)
            .await
            .unwrap();
        assert_eq!(
            handle.max_decoding_message_size(),
            MAX_CONTROL_MESSAGE_BYTES
        );
        assert_eq!(
            handle.max_encoding_message_size(),
            MAX_CONTROL_MESSAGE_BYTES
        );

        let client = FragmentControlClient::connect(handle.addr()).await.unwrap();
        assert_eq!(
            client.max_decoding_message_size(),
            MAX_CONTROL_MESSAGE_BYTES
        );
        assert_eq!(
            client.max_encoding_message_size(),
            MAX_CONTROL_MESSAGE_BYTES
        );

        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));
        assert_eq!(
            dispatcher.max_decoding_message_size(),
            MAX_CONTROL_MESSAGE_BYTES
        );
        assert_eq!(
            dispatcher.max_encoding_message_size(),
            MAX_CONTROL_MESSAGE_BYTES
        );

        handle.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalid_format_version_returns_protocol_error_without_panic() {
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let executor = Arc::new(ComputeExecutor::new("c1", store));
        let handle = FragmentControlServerHandle::start_on(executor, None)
            .await
            .unwrap();
        let mut client = FragmentControlClient::connect(handle.addr()).await.unwrap();

        let err = client
            .submit_raw_payload(99u32.to_le_bytes().to_vec())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);

        handle.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn medium_result_between_4mib_and_16mib_succeeds_and_matches_standalone() {
        // 构造约 6 MiB 的单批 Arrow IPC 结果（高于 tonic 默认 4 MiB，低于 16 MiB 应用上限）。
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("blob", DataType::Binary, false),
        ]));
        let row_payload = vec![0xABu8; 64 * 1024]; // 64 KiB / row
        let rows = 96usize; // ~6 MiB
        let ids: Vec<i64> = (0..rows as i64).collect();
        let blobs: Vec<&[u8]> = vec![row_payload.as_slice(); rows];
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(BinaryArray::from_vec(blobs)),
            ],
        )
        .unwrap();
        let file = put_mem_ipc(&store, "data/medium.ipc", &batch).await;
        assert!(file.size as usize > 4 * 1024 * 1024);
        assert!((file.size as usize) < MAX_CONTROL_RESULT_BYTES);

        let executor = Arc::new(ComputeExecutor::new("c1", Arc::clone(&store)));
        let handle = FragmentControlServerHandle::start_on(executor, None)
            .await
            .unwrap();
        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));

        let snapshot = TableSnapshotRef {
            table_id: TableId(1),
            version: Version(1),
            snapshot_path: "snap/1".into(),
            schema_version: 1,
        };
        let (dag, assignments) = build_gather(
            QueryId(42),
            snapshot,
            vec![(NodeId(1), vec![file])],
            ScanPushDown::default(),
        );
        let res = dispatcher
            .exec(QueryId(42), &dag, &assignments)
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        assert_eq!(res.gathered.len(), 1);
        assert_eq!(res.gathered[0].num_rows(), rows);
        assert_eq!(
            batch_row_fingerprints(&res.gathered[0]).unwrap(),
            batch_row_fingerprints(&batch).unwrap()
        );

        handle.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn oversized_result_above_16mib_returns_resource_exhausted_at_app_layer() {
        // 构造约 17 MiB 的单批 Arrow IPC 结果，验证应用层在编码前判定并返回 ResourceExhausted。
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("blob", DataType::Binary, false),
        ]));
        let row_payload = vec![0xCDu8; 256 * 1024]; // 256 KiB / row
        let rows = 68usize; // ~17 MiB > 16 MiB
        let ids: Vec<i64> = (0..rows as i64).collect();
        let blobs: Vec<&[u8]> = vec![row_payload.as_slice(); rows];
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(BinaryArray::from_vec(blobs)),
            ],
        )
        .unwrap();
        let file = put_mem_ipc(&store, "data/huge.ipc", &batch).await;
        assert!(file.size as usize > MAX_CONTROL_RESULT_BYTES);

        let executor = Arc::new(ComputeExecutor::new("c1", Arc::clone(&store)));
        let handle = FragmentControlServerHandle::start_on(executor, None)
            .await
            .unwrap();
        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));

        let snapshot = TableSnapshotRef {
            table_id: TableId(1),
            version: Version(1),
            snapshot_path: "snap/1".into(),
            schema_version: 1,
        };
        let (dag, assignments) = build_gather(
            QueryId(43),
            snapshot,
            vec![(NodeId(1), vec![file])],
            ScanPushDown::default(),
        );
        let err = dispatcher
            .exec(QueryId(43), &dag, &assignments)
            .await
            .unwrap()
            .join()
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::ResourceExhausted);
        assert!(
            err.message().contains("MAX_CONTROL_RESULT_BYTES"),
            "expected application-layer limit error, got: {}",
            err.message()
        );

        handle.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn oversized_submit_request_above_20mib_rejected_before_send_and_by_transport() {
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let executor = Arc::new(ComputeExecutor::new("c1", Arc::clone(&store)));
        let handle = FragmentControlServerHandle::start_on(executor, None)
            .await
            .unwrap();
        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));

        // 构造编码后 > 20 MiB 的 FragmentSpec（通过超大 snapshot_path），客户端发送前应直接拦截。
        let huge_path = "p".repeat(MAX_CONTROL_MESSAGE_BYTES + 1024);
        let snapshot = TableSnapshotRef {
            table_id: TableId(1),
            version: Version(1),
            snapshot_path: huge_path,
            schema_version: 1,
        };
        let (dag, assignments) = build_gather(
            QueryId(44),
            snapshot,
            vec![(NodeId(1), vec![])],
            ScanPushDown::default(),
        );
        let err = match dispatcher.exec(QueryId(44), &dag, &assignments).await {
            Ok(_) => panic!("expected oversized request to fail before send"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), &ErrorKind::ResourceExhausted);
        assert!(err.message().contains("MAX_CONTROL_MESSAGE_BYTES"));

        // 验证绕过应用层检查直接发送 > 20 MiB 原始载荷会被客户端编码上限拒绝。
        let mut raw_client = FragmentControlClient::connect(handle.addr()).await.unwrap();
        let client_enc_err = raw_client
            .submit_raw_payload(vec![0u8; MAX_CONTROL_MESSAGE_BYTES + 4096])
            .await
            .unwrap_err();
        assert!(
            matches!(
                client_enc_err.kind(),
                ErrorKind::ResourceExhausted | ErrorKind::Internal
            ),
            "expected client encoding limit rejection, got: {client_enc_err:?}"
        );

        // 用更高编码上限的裸 tonic 客户端发送 > 20 MiB，验证服务端 20 MiB 解码上限生效。
        let endpoint =
            tonic::transport::Endpoint::from_shared(format!("http://{}", handle.addr())).unwrap();
        let channel = endpoint.connect().await.unwrap();
        let mut oversized_sender = tonic::client::Grpc::new(channel)
            .max_encoding_message_size(MAX_CONTROL_MESSAGE_BYTES + 1024 * 1024)
            .max_decoding_message_size(MAX_CONTROL_MESSAGE_BYTES);
        oversized_sender.ready().await.unwrap();
        let path = http::uri::PathAndQuery::try_from(PATH_SUBMIT).unwrap();
        let status = oversized_sender
            .unary::<BytesMsg, BytesMsg, _>(
                TonicRequest::new(BytesMsg::new(vec![0u8; MAX_CONTROL_MESSAGE_BYTES + 4096])),
                path,
                ProstCodec::<BytesMsg, BytesMsg>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(
            status.code(),
            Code::OutOfRange,
            "expected server max_decoding_message_size OutOfRange, got: {status:?}"
        );
        assert!(
            status
                .message()
                .contains(&MAX_CONTROL_MESSAGE_BYTES.to_string()),
            "expected server limit {} in message, got: {}",
            MAX_CONTROL_MESSAGE_BYTES,
            status.message()
        );

        handle.shutdown().await;
    }

    struct SlowReader {
        started: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl SegmentBatchReader for SlowReader {
        async fn read_file(&self, _file: &ScanFileRef) -> Result<Vec<RecordBatch>> {
            self.started.notify_one();
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(Vec::new())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancel_fragment_aborts_slow_scan_and_reports_cancelled_status() {
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let file = put_mem_ipc(&store, "data/slow.ipc", &i64_batch(&[1], &[1], &[10])).await;
        let started = Arc::new(tokio::sync::Notify::new());
        let reader = Arc::new(SlowReader {
            started: Arc::clone(&started),
        });
        let executor = Arc::new(ComputeExecutor::with_reader(
            "c1",
            Arc::clone(&store),
            reader,
        ));
        let handle = FragmentControlServerHandle::start_on(executor, None)
            .await
            .unwrap();
        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));

        let qid = QueryId(99);
        let snapshot = TableSnapshotRef {
            table_id: TableId(1),
            version: Version(1),
            snapshot_path: "snap/1".into(),
            schema_version: 1,
        };
        let (dag, assignments) = build_gather(
            qid,
            snapshot,
            vec![(NodeId(1), vec![file])],
            ScanPushDown::default(),
        );
        let qhandle = dispatcher.exec(qid, &dag, &assignments).await.unwrap();
        started.notified().await;

        dispatcher.cancel(qid, CancelReason::Client).await.unwrap();
        let err = qhandle.join().await.unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Cancelled);

        let statuses = dispatcher
            .report_status(NodeId(1), qid, None)
            .await
            .unwrap();
        assert!(!statuses.is_empty());
        assert!(
            statuses
                .iter()
                .all(|s| s.state == FragmentExecState::Cancelled),
            "expected Cancelled status, got {statuses:?}"
        );

        handle.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_node_grpc_group_sum_matches_standalone() {
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let b1 = i64_batch(&[1, 2, 3], &[10, 20, 10], &[5, 7, 3]);
        let b2 = i64_batch(&[4, 5, 6], &[20, 30, 10], &[11, 2, 4]);
        let f1 = put_mem_ipc(&store, "data/p1.ipc", &b1).await;
        let f2 = put_mem_ipc(&store, "data/p2.ipc", &b2).await;

        let s1 = FragmentControlServerHandle::start_on(
            Arc::new(ComputeExecutor::new("c1", Arc::clone(&store))),
            None,
        )
        .await
        .unwrap();
        let s2 = FragmentControlServerHandle::start_on(
            Arc::new(ComputeExecutor::new("c2", Arc::clone(&store))),
            None,
        )
        .await
        .unwrap();

        let dispatcher = GrpcFragmentDispatcher::new(HashMap::from([
            (NodeId(1), s1.addr().to_string()),
            (NodeId(2), s2.addr().to_string()),
        ]));

        let snapshot = TableSnapshotRef {
            table_id: TableId(7),
            version: Version(1),
            snapshot_path: "snap/7".into(),
            schema_version: 1,
        };
        let (dag, assignments) = build_hash_gather(
            QueryId(77),
            snapshot,
            vec![(NodeId(1), vec![f1]), (NodeId(2), vec![f2])],
            4,
            vec![0],
            ScanPushDown::default(),
        );
        let res = dispatcher
            .exec_group_sum(QueryId(77), &dag, &assignments, 1, 2)
            .await
            .unwrap()
            .join()
            .await
            .unwrap();
        let merged = merge_group_sums_i64(&res.gathered).unwrap();
        let mut expected = std::collections::BTreeMap::new();
        expected.insert(10i64, 5 + 3 + 4);
        expected.insert(20i64, 7 + 11);
        expected.insert(30i64, 2);

        let g_col = merged
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let s_col = merged
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut actual = std::collections::BTreeMap::new();
        for i in 0..merged.num_rows() {
            actual.insert(g_col.value(i), s_col.value(i));
        }
        assert_eq!(actual, expected);

        let st1 = dispatcher
            .report_status(NodeId(1), QueryId(77), Some(FragmentId(0)))
            .await
            .unwrap();
        assert_eq!(st1.len(), 1);
        assert_eq!(st1[0].state, FragmentExecState::Succeeded);

        s1.shutdown().await;
        s2.shutdown().await;
    }
}
