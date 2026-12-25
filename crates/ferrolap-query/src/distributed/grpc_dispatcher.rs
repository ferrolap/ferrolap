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
use crate::distributed::flight_exchange::{
    DEFAULT_EXCHANGE_CHANNEL_CAPACITY, ExchangeTicket, FlightExchangeBridge, FlightExchangeClient,
    FlightExchangeService, build_flight_addr_map,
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

/// 可选 gRPC 元数据头（S1-E4 阶段 B）：要求计算节点把结果发布到本节点 Flight 数据面，
/// 控制面响应只携带轻量元数据。格式：
/// `v1;<flight_addr>;<partitions>;<hash_scheme_version>;<k0>,<k1>,...;<sender_node>;<epoch>;<channel_fragment>`
/// 其中 `flight_addr` 是目标（发布侧）节点在 `NodeAddrs::flight` 登记的地址，
/// `channel_fragment` 是 Flight 通道键 `(query, fragment, partition)` 中使用的 fragment 编号。
const HEADER_FLIGHT_EXCHANGE: &str = "x-ferrolap-flight-exchange";

/// 控制面内联结果阈值（默认 1 MiB）：Gather 结果估算超过该值时改走 Flight 数据面。
pub const CONTROL_INLINE_THRESHOLD_BYTES: u64 = 1024 * 1024;

/// 下发给计算节点的 Flight 数据面发布计划（S1-E4 阶段 B）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlightPublishPlan {
    /// 发布侧计算节点登记的 Flight 地址（`NodeAddrs::flight`）。
    pub flight_addr: String,
    /// 发布的分区数（Gather 为 1）。
    pub partitions: u32,
    /// Hash 分区方案版本（Gather 时忽略）。
    pub hash_scheme_version: u32,
    /// Hash 分区键列（为空表示不重新分区，全部写入分区 0）。
    pub key_columns: Vec<usize>,
    /// 发送侧节点编号（写入 `ExchangeTicket::sender_node`）。
    pub sender_node: u64,
    /// 调度 epoch（写入 `ExchangeTicket::epoch`）。
    pub epoch: u64,
    /// Flight 通道键中的 fragment 编号。
    pub channel_fragment: u32,
}

impl FlightPublishPlan {
    fn encode_header(&self) -> String {
        let keys = self
            .key_columns
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "v1;{};{};{};{};{};{};{}",
            self.flight_addr,
            self.partitions,
            self.hash_scheme_version,
            keys,
            self.sender_node,
            self.epoch,
            self.channel_fragment
        )
    }

    fn decode_header(s: &str) -> std::result::Result<Self, Status> {
        let bad = |what: &str| {
            Status::invalid_argument(format!("invalid flight exchange header: {what}"))
        };
        let parts: Vec<&str> = s.split(';').collect();
        if parts.len() != 8 || parts[0] != "v1" {
            return Err(bad("expected 8 ';'-separated fields starting with v1"));
        }
        let flight_addr = parts[1].trim().to_string();
        if flight_addr.is_empty() || flight_addr.contains(';') {
            return Err(bad("empty flight address"));
        }
        let partitions = parts[2].parse::<u32>().map_err(|_| bad("partitions"))?;
        if partitions == 0 {
            return Err(bad("partitions must be > 0"));
        }
        let hash_scheme_version = parts[3].parse::<u32>().map_err(|_| bad("hash scheme"))?;
        let mut key_columns = Vec::new();
        if !parts[4].is_empty() {
            for k in parts[4].split(',') {
                key_columns.push(k.parse::<usize>().map_err(|_| bad("key column"))?);
            }
        }
        let sender_node = parts[5].parse::<u64>().map_err(|_| bad("sender node"))?;
        let epoch = parts[6].parse::<u64>().map_err(|_| bad("epoch"))?;
        let channel_fragment = parts[7]
            .parse::<u32>()
            .map_err(|_| bad("channel fragment"))?;
        Ok(Self {
            flight_addr,
            partitions,
            hash_scheme_version,
            key_columns,
            sender_node,
            epoch,
            channel_fragment,
        })
    }
}

fn parse_flight_exchange_header(
    metadata: &tonic::metadata::MetadataMap,
) -> std::result::Result<Option<FlightPublishPlan>, Status> {
    let Some(val) = metadata.get(HEADER_FLIGHT_EXCHANGE) else {
        return Ok(None);
    };
    let s = val
        .to_str()
        .map_err(|_| Status::invalid_argument("invalid flight exchange header ascii"))?;
    FlightPublishPlan::decode_header(s).map(Some)
}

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

fn normalize_flight_endpoint(addr: &str) -> String {
    let trimmed = addr.trim();
    trimmed
        .strip_prefix("http://")
        .unwrap_or(trimmed)
        .trim_end_matches('/')
        .to_string()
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
    /// 本计算节点的 Flight 数据面服务（S1-E4 阶段 B）；未挂载时拒绝 Flight 发布请求。
    flight: Option<FlightExchangeService>,
    /// 本计算节点登记的 Flight 地址。
    flight_endpoint: String,
    /// 后台 Flight 发布任务（节点关闭时统一中止）。
    publishers: Arc<StdMutex<Vec<JoinHandle<()>>>>,
}

impl FragmentControlService {
    /// 基于给定 [`ComputeExecutor`] 构造控制面服务，显式启用 [`MAX_CONTROL_MESSAGE_BYTES`] 编解码上限。
    pub fn new(executor: Arc<ComputeExecutor>) -> Self {
        Self {
            executor,
            state: Arc::new(StdMutex::new(ServiceState::default())),
            max_decoding_message_size: MAX_CONTROL_MESSAGE_BYTES,
            max_encoding_message_size: MAX_CONTROL_MESSAGE_BYTES,
            flight: None,
            flight_endpoint: String::new(),
            publishers: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    /// 挂载本计算节点的 Flight 数据面服务与登记地址（S1-E4 阶段 B）。
    pub fn with_flight_exchange(
        mut self,
        flight: FlightExchangeService,
        flight_endpoint: impl Into<String>,
    ) -> Self {
        self.flight = Some(flight);
        self.flight_endpoint = flight_endpoint.into();
        self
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
        flight_plan: Option<FlightPublishPlan>,
    ) -> std::result::Result<BytesMsg, Status> {
        let spec = decode_fragment_spec(payload)
            .map_err(|err| Status::invalid_argument(format!("invalid fragment payload: {err}")))?;
        let key = (spec.query_id.0, spec.fragment_id.0);
        let query_id_for_flight = spec.query_id;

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

        if let Some(plan) = flight_plan {
            // S1-E4 阶段 B：结果发布到本节点 Flight 数据面，控制面响应只带元数据。
            if let Err(err) = self
                .publish_result_over_flight(&query_id_for_flight, &plan, &scan_result, &token)
                .await
            {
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
            scan_result.batches = Vec::new();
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

    /// 把扫描结果按发布计划写入本节点 Flight 通道，并在后台等待 `do_get` 取走。
    ///
    /// 通道在返回前完成注册，因此协调端收到控制面响应后即可 `do_get`。
    /// 写入在后台任务中进行，受通道容量（默认 16 批）自然背压；查询取消时
    /// `CancelFragment` 触发 fragment 令牌并调用 `FlightExchangeService::cancel_query`。
    async fn publish_result_over_flight(
        &self,
        query_id: &QueryId,
        plan: &FlightPublishPlan,
        result: &ComputeScanResult,
        token: &CancellationToken,
    ) -> Result<()> {
        let Some(flight) = self.flight.clone() else {
            return Err(Error::unsupported(
                "compute node has no flight exchange service mounted",
            ));
        };
        if !self.flight_endpoint.is_empty()
            && normalize_flight_endpoint(&plan.flight_addr)
                != normalize_flight_endpoint(&self.flight_endpoint)
        {
            return Err(Error::invalid_argument(format!(
                "flight publish target {} does not match this node's flight address {}",
                plan.flight_addr, self.flight_endpoint
            )));
        }
        let query_id = *query_id;
        let fragment_id = FragmentId(plan.channel_fragment);
        let partitions = plan.partitions as usize;
        let per_partition: Vec<Vec<RecordBatch>> = if plan.key_columns.is_empty() || partitions == 1
        {
            let mut parts: Vec<Vec<RecordBatch>> = (0..partitions).map(|_| Vec::new()).collect();
            parts[0] = result
                .batches
                .iter()
                .filter(|b| b.num_rows() > 0)
                .cloned()
                .collect();
            parts
        } else {
            let mut parts: Vec<Vec<RecordBatch>> = (0..partitions).map(|_| Vec::new()).collect();
            for batch in &result.batches {
                let split = hash_partition_batch(
                    batch,
                    &plan.key_columns,
                    plan.partitions,
                    plan.hash_scheme_version,
                )?;
                for (p, part_batch) in split.into_iter().enumerate() {
                    if part_batch.num_rows() > 0 {
                        parts[p].push(part_batch);
                    }
                }
            }
            parts
        };

        for p in 0..partitions {
            flight
                .register_channel(
                    query_id,
                    fragment_id,
                    p as u32,
                    DEFAULT_EXCHANGE_CHANNEL_CAPACITY,
                    token.child_token(),
                )
                .await?;
        }

        // 发送侧：生产者实例经 `FlightExchangeBridge::open_remote_sender` 取得本地有界句柄，
        // 后台任务用 `FlightExchangeClient::push` 通过 `do_put` 推送到计划中的目标 Flight 地址
        // （本 leaf 的 `InstanceAssignment.node` 对应节点登记的 `NodeAddrs::flight`）。
        let bridge = FlightExchangeBridge::new(FlightExchangeClient::new());
        let mut tasks = Vec::with_capacity(partitions);
        for (p, batches) in per_partition.into_iter().enumerate() {
            let ticket = ExchangeTicket::new(
                query_id,
                fragment_id,
                p as u32,
                NodeId(plan.sender_node),
                plan.epoch,
            );
            let bridged = bridge.open_remote_sender(
                query_id,
                plan.flight_addr.clone(),
                ticket,
                DEFAULT_EXCHANGE_CHANNEL_CAPACITY,
                token.child_token(),
            );
            let producer_cancel = token.clone();
            let flight_for_task = flight.clone();
            #[cfg(test)]
            let start_gate = PUBLISH_START_GATE
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&query_id.0)
                .cloned();
            tasks.push(tokio::spawn(async move {
                #[cfg(test)]
                if let Some(gate) = start_gate {
                    gate.notified().await;
                }
                let mut failed = false;
                for batch in batches {
                    if producer_cancel.is_cancelled() {
                        failed = true;
                        break;
                    }
                    if bridged.handle.send_batch(batch).await.is_err() {
                        failed = true;
                        break;
                    }
                }
                if !failed {
                    let _ = bridged.handle.send_eos().await;
                }
                // 失败时不发送 Eos：push 在出站流末尾附加错误结束标记，
                // 目标节点的 do_put 把该流记为失败，协调端 do_get 以错误结束。
                // 释放本地发送端，使 push 在出错路径上也能结束请求流。
                drop(bridged.handle);
                if let Err(err) = bridged.task.await.unwrap_or_else(|e| {
                    Err(Error::internal(format!("flight push task failed: {e}")))
                }) {
                    // 推送失败：用 fail_query 把该查询在本节点尚未正常结束的 Flight 通道记为失败并关闭发送端，使协调端 `do_get` 以错误结束而不是悬挂。
                    if *err.kind() != ErrorKind::Cancelled {
                        flight_for_task.fail_query(query_id, &err).await;
                    }
                }
            }));
        }
        let mut pubs = self
            .publishers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        pubs.retain(|h| !h.is_finished());
        pubs.extend(tasks);
        Ok(())
    }

    fn handle_cancel(&self, payload: &[u8]) -> std::result::Result<BytesMsg, Status> {
        let (query_id, _reason) = decode_cancel_request(payload).map_err(error_to_status)?;
        if let Some(flight) = self.flight.clone() {
            // 取消信号同时传递到数据面：唤醒阻塞在 Flight 通道上的发布 / 拉取流。
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    flight.cancel_query(query_id).await;
                });
            }
        }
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
            let flight_plan = parse_flight_exchange_header(request.metadata())?;
            let msg = service
                .handle_submit(&request.into_inner().payload, partial, flight_plan)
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
    publishers: Arc<StdMutex<Vec<JoinHandle<()>>>>,
}

impl FragmentControlServerHandle {
    /// 绑定 `bind`（为空时使用 `127.0.0.1:0`）并启动 [`FragmentControlService`]。
    pub async fn start_on(
        executor: Arc<ComputeExecutor>,
        bind: Option<SocketAddr>,
    ) -> Result<Self> {
        Self::start_on_with_flight(executor, bind, None).await
    }

    /// 绑定并启动控制面服务，同时挂载本节点的 Flight 数据面服务（S1-E4 阶段 B）。
    ///
    /// `flight` 为 `Some((service, endpoint))` 时，携带 Flight 发布计划的
    /// `SubmitFragment` 会把结果发布到 `service`，供协调端经 `do_get` 拉取。
    pub async fn start_on_with_flight(
        executor: Arc<ComputeExecutor>,
        bind: Option<SocketAddr>,
        flight: Option<(FlightExchangeService, String)>,
    ) -> Result<Self> {
        let bind = bind.unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0)));
        let listener = TcpListener::bind(bind).await.map_err(|err| {
            Error::internal(format!("bind fragment control server {bind}: {err}"))
        })?;
        let socket_addr = listener
            .local_addr()
            .map_err(|err| Error::internal(format!("fragment control local_addr: {err}")))?;
        let addr = format!("{}:{}", socket_addr.ip(), socket_addr.port());
        let mut service = FragmentControlService::new(executor);
        if let Some((flight_service, endpoint)) = flight {
            service = service.with_flight_exchange(flight_service, endpoint);
        }
        let publishers = Arc::clone(&service.publishers);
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
            publishers,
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
        self.abort_publishers();
    }

    fn abort_publishers(&self) {
        let mut pubs = self
            .publishers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for task in pubs.drain(..) {
            task.abort();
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
        self.abort_publishers();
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

    /// 下发单个 [`FragmentSpec`]，要求计算节点把结果发布到其 Flight 数据面（S1-E4 阶段 B）。
    ///
    /// 响应只包含轻量元数据（批次为空）；结果由调用方按 `ExchangeTicket` 经 `do_get` 拉取。
    pub async fn submit_fragment_flight(
        &mut self,
        spec: &FragmentSpec,
        partial_group_sum: Option<(usize, usize)>,
        plan: &FlightPublishPlan,
    ) -> Result<ComputeScanResult> {
        let payload = encode_fragment_spec(spec)
            .map_err(|err| Error::invalid_argument(format!("encode fragment spec: {err}")))?;
        let msg = BytesMsg::new(payload);
        Self::check_submit_request_size(&msg)?;
        let resp = self
            .send_submit_msg_with_flight(msg, partial_group_sum, Some(plan))
            .await?;
        decode_submit_response(&resp.payload)
    }

    async fn send_submit_msg(
        &mut self,
        msg: BytesMsg,
        partial_group_sum: Option<(usize, usize)>,
    ) -> Result<BytesMsg> {
        self.send_submit_msg_with_flight(msg, partial_group_sum, None)
            .await
    }

    async fn send_submit_msg_with_flight(
        &mut self,
        msg: BytesMsg,
        partial_group_sum: Option<(usize, usize)>,
        flight_plan: Option<&FlightPublishPlan>,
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
        if let Some(plan) = flight_plan {
            let header_val = tonic::metadata::MetadataValue::try_from(plan.encode_header())
                .map_err(|err| {
                    Error::invalid_argument(format!("invalid flight exchange header: {err}"))
                })?;
            req.metadata_mut()
                .insert(HEADER_FLIGHT_EXCHANGE, header_val);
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
    /// Flight 通道键中的 fragment 编号（默认等于 fragment_id；Join 右侧加偏移避免冲突）。
    channel_fragment: u32,
    /// 本 leaf 的 Flight 发布计划；`None` 表示结果经控制面内联返回。
    flight_plan: Option<FlightPublishPlan>,
}

/// 跨进程控制面 [`FragmentDispatcher`] 实现。
pub struct GrpcFragmentDispatcher {
    node_addrs: Arc<RwLock<HashMap<NodeId, String>>>,
    /// `NodeId -> NodeAddrs::flight`，与 `node_addrs` 在同一处刷新（S1-E4 阶段 B）。
    flight_addrs: Arc<RwLock<HashMap<NodeId, String>>>,
    flight_client: FlightExchangeClient,
    /// 经 Flight 数据面成功拉取的分区流数量（诊断 / 验收用）。
    flight_streams: Arc<std::sync::atomic::AtomicU64>,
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
            flight_addrs: Arc::new(RwLock::new(HashMap::new())),
            flight_client: FlightExchangeClient::new(),
            flight_streams: Arc::new(std::sync::atomic::AtomicU64::new(0)),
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
        let dispatcher = Self::new(map);
        dispatcher.update_nodes(nodes);
        dispatcher
    }

    /// 登记 / 覆盖某个计算节点的 Flight 数据面地址（测试与内部编排使用）。
    pub fn set_flight_addr(&self, node: NodeId, flight_addr: impl Into<String>) {
        self.flight_addrs
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(node, flight_addr.into());
    }

    /// 经 Flight 数据面成功拉取的分区流数量。
    pub fn flight_stream_count(&self) -> u64 {
        self.flight_streams
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// 解析目标节点的 Flight 地址；节点不活跃或未发布 Flight 地址时返回 `Unsupported`，
    /// 不回退到控制面 `rpc` 地址。
    pub fn resolve_flight_addr(&self, node: NodeId) -> Result<String> {
        let guard = self
            .flight_addrs
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        match guard.get(&node) {
            Some(addr) if !addr.trim().is_empty() => Ok(addr.clone()),
            _ => Err(Error::unsupported(format!(
                "compute node {} is not active or does not advertise a flight address",
                node.0
            ))),
        }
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
        drop(guard);
        let mut flight = self
            .flight_addrs
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        *flight = build_flight_addr_map(nodes);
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

    /// 决定哪些 leaf 走 Flight 数据面，并生成携带目标 Flight 地址与通道编号的发布计划。
    ///
    /// - 跨节点 shuffle（`OutputPartitioning::HashPartition`）：所有 leaf 走 Flight；
    /// - 否则按扫描文件字节数估算结果大小，超过 [`CONTROL_INLINE_THRESHOLD_BYTES`] 时走 Flight；
    /// - 其余情况保持控制面内联返回。
    ///
    /// 目标节点没有 Flight 地址时返回 `ErrorKind::Unsupported`。
    fn plan_flight_exchange(
        &self,
        prepared: &mut [PreparedRemoteLeaf],
        hash_spec: Option<&(u32, u32, Vec<usize>)>,
        channel_offset: u32,
    ) -> Result<bool> {
        let estimated: u64 = prepared
            .iter()
            .flat_map(|leaf| match &leaf.spec.kind {
                FragmentKind::ScanLeaf { files, .. } => {
                    files.iter().map(|f| f.size).collect::<Vec<_>>()
                }
                _ => Vec::new(),
            })
            .sum();
        let use_flight = hash_spec.is_some() || estimated > CONTROL_INLINE_THRESHOLD_BYTES;
        if !use_flight {
            return Ok(false);
        }
        for leaf in prepared.iter_mut() {
            let flight_addr = self.resolve_flight_addr(leaf.node)?;
            leaf.channel_fragment = leaf.channel_fragment.saturating_add(channel_offset);
            let (partitions, hash_scheme_version, key_columns) = match hash_spec {
                Some((partitions, version, keys)) => (*partitions, *version, keys.clone()),
                None => (1, 0, Vec::new()),
            };
            leaf.flight_plan = Some(FlightPublishPlan {
                flight_addr,
                partitions: partitions.max(1),
                hash_scheme_version,
                key_columns,
                sender_node: leaf.node.0,
                epoch: 0,
                channel_fragment: leaf.channel_fragment,
            });
        }
        Ok(true)
    }

    /// 分布式等值 Hash Join：左右两侧扫描 leaf 在计算节点上按 Join 键 Hash 分区后，
    /// 经 Flight 数据面发布；协调端按分区 `do_get` 拉取并执行分区内 Join。
    #[allow(clippy::too_many_arguments)]
    pub async fn exec_hash_join(
        &self,
        query_id: QueryId,
        left_dag: &FragmentSpecDag,
        left_assignments: &[InstanceAssignment],
        right_dag: &FragmentSpecDag,
        right_assignments: &[InstanceAssignment],
        left_key: usize,
        right_key: usize,
        partitions: u32,
        hash_scheme_version: u32,
    ) -> Result<QueryHandle> {
        if partitions == 0 {
            return Err(Error::invalid_argument("hash join partitions must be > 0"));
        }
        let mut left = self.prepare_remote_leaves(left_dag, left_assignments)?;
        let mut right = self.prepare_remote_leaves(right_dag, right_assignments)?;
        let left_hash = Some((partitions, hash_scheme_version, vec![left_key]));
        let right_hash = Some((partitions, hash_scheme_version, vec![right_key]));
        self.plan_flight_exchange(&mut left, left_hash.as_ref(), 0)?;
        self.plan_flight_exchange(&mut right, right_hash.as_ref(), JOIN_RIGHT_FRAGMENT_OFFSET)?;

        let cancel = CancellationToken::new();
        let target_nodes: Vec<NodeId> = {
            let mut uniq = Vec::new();
            let mut seen = HashSet::new();
            for leaf in left.iter().chain(right.iter()) {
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
        let flight_client = self.flight_client.clone();
        let flight_streams = Arc::clone(&self.flight_streams);
        let join = tokio::spawn(async move {
            let outcome = run_remote_hash_join(
                query_id,
                left,
                right,
                partitions,
                left_key,
                right_key,
                clients,
                cancel_for_task,
                flight_client,
                flight_streams,
            )
            .await;
            running.lock().await.remove(&query_id.0);
            outcome
        });
        Ok(QueryHandle::from_join(query_id, cancel, join))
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
            out.push(PreparedRemoteLeaf {
                node,
                addr,
                spec,
                channel_fragment: fragment.fragment_id.0,
                flight_plan: None,
            });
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
        let mut prepared = self.prepare_remote_leaves(dag, assignments)?;
        let hash_spec = dag_hash_spec(dag);
        self.plan_flight_exchange(&mut prepared, hash_spec.as_ref(), 0)?;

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
        let flight_client = self.flight_client.clone();
        let flight_streams = Arc::clone(&self.flight_streams);

        let join = tokio::spawn(async move {
            let outcome = run_remote_query(
                query_id,
                prepared,
                hash_spec,
                stage2,
                partial_group_sum,
                clients,
                cancel_for_task,
                flight_client,
                flight_streams,
            )
            .await;
            running.lock().await.remove(&query_id.0);
            outcome
        });

        Ok(QueryHandle::from_join(query_id, cancel, join))
    }
}

/// Join 右侧 leaf 的 Flight 通道 fragment 编号偏移，避免与左侧同号 fragment 冲突。
const JOIN_RIGHT_FRAGMENT_OFFSET: u32 = 1_000_000;

fn dag_hash_spec(dag: &FragmentSpecDag) -> Option<(u32, u32, Vec<usize>)> {
    dag.edges.iter().find_map(|edge| match &edge.partitioning {
        OutputPartitioning::HashPartition {
            partitions,
            hash_scheme_version,
            key_columns,
        } => Some((*partitions, *hash_scheme_version, key_columns.clone())),
        _ => None,
    })
}

/// 一个 leaf 经 Flight 拉取到的各分区批次。
struct FlightLeafPartitions {
    meta: ComputeScanResult,
    partitions: Vec<Vec<RecordBatch>>,
}

async fn submit_and_pull_leaf(
    query_id: QueryId,
    leaf: PreparedRemoteLeaf,
    partial_group_sum: Option<(usize, usize)>,
    clients: Arc<Mutex<HashMap<String, FragmentControlClient>>>,
    cancel: CancellationToken,
    flight_client: FlightExchangeClient,
    flight_streams: Arc<std::sync::atomic::AtomicU64>,
) -> Result<FlightLeafPartitions> {
    let mut client = GrpcFragmentDispatcher::get_client_for_addr(&clients, &leaf.addr).await?;
    let plan = leaf.flight_plan.clone();
    let meta = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            let _ = client.cancel_fragment(query_id, CancelReason::Client).await;
            return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
        }
        res = async {
            match &plan {
                Some(plan) => client.submit_fragment_flight(&leaf.spec, partial_group_sum, plan).await,
                None => client.submit_fragment(&leaf.spec, partial_group_sum).await,
            }
        } => res?,
    };
    let Some(plan) = plan else {
        return Ok(FlightLeafPartitions {
            meta,
            partitions: Vec::new(),
        });
    };

    let count = plan.partitions.max(1) as usize;
    let mut pulls = Vec::with_capacity(count);
    for p in 0..count {
        let client = flight_client.clone();
        let cancel_p = cancel.clone();
        let addr = plan.flight_addr.clone();
        let ticket = ExchangeTicket::new(
            query_id,
            FragmentId(leaf.channel_fragment),
            p as u32,
            NodeId(plan.sender_node),
            plan.epoch,
        );
        pulls.push(tokio::spawn(async move {
            let (tx, mut rx) = tokio::sync::mpsc::channel(DEFAULT_EXCHANGE_CHANNEL_CAPACITY);
            let pull_cancel = cancel_p.clone();
            let pull =
                tokio::spawn(async move { client.pull(&addr, &ticket, tx, pull_cancel).await });
            let mut batches = Vec::new();
            while let Some(msg) = rx.recv().await {
                match msg {
                    crate::distributed::exchange::RecordBatchMessage::Batch(batch) => {
                        if batch.num_rows() > 0 {
                            batches.push(batch);
                        }
                    }
                    crate::distributed::exchange::RecordBatchMessage::Eos => break,
                }
            }
            match pull.await {
                Ok(Ok(())) => Ok(batches),
                Ok(Err(err)) => Err(err),
                Err(err) => Err(Error::internal(format!("flight pull task failed: {err}"))),
            }
        }));
    }
    let mut partitions = Vec::with_capacity(count);
    let mut first_err = None;
    for pull in pulls {
        match pull.await {
            Ok(Ok(batches)) => {
                flight_streams.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                partitions.push(batches);
            }
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
                partitions.push(Vec::new());
            }
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(Error::internal(format!("flight pull join failed: {err}")));
                }
                partitions.push(Vec::new());
            }
        }
    }
    if let Some(err) = first_err {
        return Err(err);
    }
    Ok(FlightLeafPartitions { meta, partitions })
}

async fn cancel_remote_nodes(
    query_id: QueryId,
    addrs: &[String],
    clients: &Arc<Mutex<HashMap<String, FragmentControlClient>>>,
    reason: CancelReason,
) {
    for addr in addrs {
        if let Ok(mut c) = GrpcFragmentDispatcher::get_client_for_addr(clients, addr).await {
            let _ = c.cancel_fragment(query_id, reason.clone()).await;
        }
    }
}

fn unique_leaf_addrs<'a>(leaves: impl Iterator<Item = &'a PreparedRemoteLeaf>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for leaf in leaves {
        if seen.insert(leaf.addr.clone()) {
            out.push(leaf.addr.clone());
        }
    }
    out
}

/// 协调端执行的跨节点 Hash Join：左右 leaf 经 Flight 发布各自分区，协调端逐分区拉取并 Join。
#[allow(clippy::too_many_arguments)]
async fn run_remote_hash_join(
    query_id: QueryId,
    left: Vec<PreparedRemoteLeaf>,
    right: Vec<PreparedRemoteLeaf>,
    partitions: u32,
    left_key: usize,
    right_key: usize,
    clients: Arc<Mutex<HashMap<String, FragmentControlClient>>>,
    cancel: CancellationToken,
    flight_client: FlightExchangeClient,
    flight_streams: Arc<std::sync::atomic::AtomicU64>,
) -> Result<QueryExecResult> {
    if cancel.is_cancelled() {
        return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
    }
    let unique_addrs = unique_leaf_addrs(left.iter().chain(right.iter()));
    let mut handles = Vec::with_capacity(left.len() + right.len());
    for (side, leaves) in [(0usize, left), (1usize, right)] {
        for leaf in leaves {
            let clients = Arc::clone(&clients);
            let cancel_leaf = cancel.clone();
            let flight_client = flight_client.clone();
            let flight_streams = Arc::clone(&flight_streams);
            handles.push(tokio::spawn(async move {
                submit_and_pull_leaf(
                    query_id,
                    leaf,
                    None,
                    clients,
                    cancel_leaf,
                    flight_client,
                    flight_streams,
                )
                .await
                .map(|res| (side, res))
            }));
        }
    }
    let n = partitions as usize;
    let mut left_parts: Vec<Vec<RecordBatch>> = (0..n).map(|_| Vec::new()).collect();
    let mut right_parts: Vec<Vec<RecordBatch>> = (0..n).map(|_| Vec::new()).collect();
    let mut leaf_results = Vec::new();
    let mut first_err: Option<Error> = None;
    for handle in handles {
        match handle.await {
            Ok(Ok((side, res))) => {
                let target = if side == 0 {
                    &mut left_parts
                } else {
                    &mut right_parts
                };
                for (p, batches) in res.partitions.into_iter().enumerate() {
                    if p < n {
                        target[p].extend(batches);
                    }
                }
                leaf_results.push(res.meta);
            }
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                    cancel.cancel();
                }
            }
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(Error::internal(format!("remote join leaf failed: {err}")));
                    cancel.cancel();
                }
            }
        }
    }
    if let Some(err) = first_err {
        cancel_remote_nodes(
            query_id,
            &unique_addrs,
            &clients,
            CancelReason::FragmentFailed,
        )
        .await;
        return Err(err);
    }
    if cancel.is_cancelled() {
        return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
    }
    let mut per_partition: Vec<Vec<RecordBatch>> = (0..n).map(|_| Vec::new()).collect();
    for p in 0..n {
        let left_batches = std::mem::take(&mut left_parts[p]);
        let right_batches = std::mem::take(&mut right_parts[p]);
        if left_batches.is_empty() || right_batches.is_empty() {
            continue;
        }
        let left_merged = concat_batches(left_batches[0].schema(), &left_batches)?;
        let right_merged = concat_batches(right_batches[0].schema(), &right_batches)?;
        let joined = crate::distributed::ops::hash_join_i64(
            &left_merged,
            &right_merged,
            left_key,
            right_key,
        )?;
        if joined.num_rows() > 0 {
            per_partition[p].push(joined);
        }
    }
    let gathered: Vec<RecordBatch> = per_partition.iter().flatten().cloned().collect();
    Ok(QueryExecResult {
        leaf_results,
        gathered,
        partitions: per_partition,
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_remote_query(
    query_id: QueryId,
    prepared: Vec<PreparedRemoteLeaf>,
    hash_spec: Option<(u32, u32, Vec<usize>)>,
    stage2: Stage2Op,
    partial_group_sum: Option<(usize, usize)>,
    clients: Arc<Mutex<HashMap<String, FragmentControlClient>>>,
    cancel: CancellationToken,
    flight_client: FlightExchangeClient,
    flight_streams: Arc<std::sync::atomic::AtomicU64>,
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
        let flight_client = flight_client.clone();
        let flight_streams = Arc::clone(&flight_streams);
        handles.push(tokio::spawn(async move {
            submit_and_pull_leaf(
                query_id,
                leaf,
                partial_group_sum,
                clients,
                cancel_leaf,
                flight_client,
                flight_streams,
            )
            .await
        }));
    }

    let mut pulled = Vec::with_capacity(handles.len());
    let mut first_err: Option<Error> = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(res)) => pulled.push(res),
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
        cancel_remote_nodes(
            query_id,
            &unique_addrs,
            &clients,
            CancelReason::FragmentFailed,
        )
        .await;
        return Err(err);
    }
    if cancel.is_cancelled() {
        return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
    }

    let leaf_results: Vec<ComputeScanResult> = pulled.iter().map(|l| l.meta.clone()).collect();

    // 汇总结果（Gather 或 HashPartition + Stage2）。
    if let Some((partitions, hash_scheme_version, key_columns)) = hash_spec {
        let part_count = partitions as usize;
        let mut per_partition: Vec<Vec<RecordBatch>> = vec![Vec::new(); part_count];
        for leaf in &pulled {
            if !leaf.partitions.is_empty() {
                // Flight 路径：计算节点已按 Hash 分区发布，直接按分区合并。
                for (p, batches) in leaf.partitions.iter().enumerate() {
                    if p < part_count {
                        per_partition[p].extend(batches.iter().cloned());
                    }
                }
                continue;
            }
            for batch in &leaf.meta.batches {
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
        for leaf in &pulled {
            if !leaf.partitions.is_empty() {
                for batches in &leaf.partitions {
                    all_batches.extend(batches.iter().cloned());
                }
            } else {
                all_batches.extend(leaf.meta.batches.iter().cloned());
            }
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
static PUBLISH_START_GATE: std::sync::LazyLock<StdMutex<HashMap<u64, Arc<tokio::sync::Notify>>>> =
    std::sync::LazyLock::new(|| StdMutex::new(HashMap::new()));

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
        // S1-E4 阶段 B：估算结果超过 1 MiB 内联阈值，改经 Flight 数据面传输。
        let flight = crate::distributed::flight_exchange::FlightExchangeServerHandle::bind(
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
        let handle = FragmentControlServerHandle::start_on_with_flight(
            executor,
            None,
            Some((flight.service().clone(), flight.endpoint())),
        )
        .await
        .unwrap();
        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));
        dispatcher.set_flight_addr(NodeId(1), flight.endpoint());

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
    async fn oversized_result_above_16mib_is_returned_over_flight() {
        // 构造约 17 MiB 的单批 Arrow IPC 结果，验证阶段 B 经 Flight 数据面返回完整结果。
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
        // S1-E4 阶段 B：估算结果超过 1 MiB 内联阈值，改经 Flight 数据面传输。
        let flight = crate::distributed::flight_exchange::FlightExchangeServerHandle::bind(
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
        let handle = FragmentControlServerHandle::start_on_with_flight(
            executor,
            None,
            Some((flight.service().clone(), flight.endpoint())),
        )
        .await
        .unwrap();
        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));
        dispatcher.set_flight_addr(NodeId(1), flight.endpoint());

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
        // S1-E4 阶段 B：超过 16 MiB 的结果不再受控制面内联上限约束，经 Flight 数据面完整返回。
        let res = dispatcher
            .exec(QueryId(43), &dag, &assignments)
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
        assert!(dispatcher.flight_stream_count() > 0);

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

        // S1-E4 阶段 B：hash shuffle 结果经各节点 Flight 数据面传输。
        let f1s = crate::distributed::flight_exchange::FlightExchangeServerHandle::bind(
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
        let f2s = crate::distributed::flight_exchange::FlightExchangeServerHandle::bind(
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
        let s1 = FragmentControlServerHandle::start_on_with_flight(
            Arc::new(ComputeExecutor::new("c1", Arc::clone(&store))),
            None,
            Some((f1s.service().clone(), f1s.endpoint())),
        )
        .await
        .unwrap();
        let s2 = FragmentControlServerHandle::start_on_with_flight(
            Arc::new(ComputeExecutor::new("c2", Arc::clone(&store))),
            None,
            Some((f2s.service().clone(), f2s.endpoint())),
        )
        .await
        .unwrap();

        let dispatcher = GrpcFragmentDispatcher::new(HashMap::from([
            (NodeId(1), s1.addr().to_string()),
            (NodeId(2), s2.addr().to_string()),
        ]));
        dispatcher.set_flight_addr(NodeId(1), f1s.endpoint());
        dispatcher.set_flight_addr(NodeId(2), f2s.endpoint());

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

    /// 自定义读取器：返回 3 行正常批次，随后返回一个 schema 不同的批次，
    /// 使 Flight 出站 IPC 编码在第二批失败。
    struct MismatchedSchemaReader {
        first: RecordBatch,
        second: RecordBatch,
    }

    #[async_trait]
    impl SegmentBatchReader for MismatchedSchemaReader {
        async fn read_file(&self, _file: &ScanFileRef) -> Result<Vec<RecordBatch>> {
            Ok(vec![self.first.clone(), self.second.clone()])
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn flight_publish_encoding_failure_returns_error_not_partial_rows() {
        // 评审场景：gather 且估算结果超过 1 MiB 内联阈值，走 Flight。
        // 先 3 行正常批次，再一个 schema 不同的批次；重复 25 次，每次都必须返回错误。
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let first = i64_batch(&[1, 2, 3], &[1, 1, 2], &[10, 20, 30]);
        let other_schema = Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int64,
            false,
        )]));
        let second =
            RecordBatch::try_new(other_schema, vec![Arc::new(Int64Array::from(vec![7i64]))])
                .unwrap();
        // 文件本身是合法的大 IPC，只用于让估算大小超过内联阈值。
        let payload = vec![0xABu8; 64 * 1024];
        let rows = 24usize;
        let big_schema = Arc::new(Schema::new(vec![Field::new(
            "blob",
            DataType::Binary,
            false,
        )]));
        let big = RecordBatch::try_new(
            big_schema,
            vec![Arc::new(BinaryArray::from_vec(vec![
                payload.as_slice();
                rows
            ]))],
        )
        .unwrap();
        let file = put_mem_ipc(&store, "data/mismatch.ipc", &big).await;
        assert!(file.size > CONTROL_INLINE_THRESHOLD_BYTES);

        let reader = Arc::new(MismatchedSchemaReader { first, second });
        let executor = Arc::new(ComputeExecutor::with_reader(
            "c1",
            Arc::clone(&store),
            reader,
        ));
        let flight = crate::distributed::flight_exchange::FlightExchangeServerHandle::bind(
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
        let handle = FragmentControlServerHandle::start_on_with_flight(
            executor,
            None,
            Some((flight.service().clone(), flight.endpoint())),
        )
        .await
        .unwrap();
        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));
        dispatcher.set_flight_addr(NodeId(1), flight.endpoint());

        let snapshot = TableSnapshotRef {
            table_id: TableId(1),
            version: Version(1),
            snapshot_path: "snap/1".into(),
            schema_version: 1,
        };
        let repeats = 25u64;
        for i in 0..repeats {
            let qid = QueryId(10_000 + i);
            let (dag, assignments) = build_gather(
                qid,
                snapshot.clone(),
                vec![(NodeId(1), vec![file.clone()])],
                ScanPushDown::default(),
            );
            let outcome = tokio::time::timeout(Duration::from_secs(30), async {
                match dispatcher.exec(qid, &dag, &assignments).await {
                    Ok(h) => h.join().await,
                    Err(err) => Err(err),
                }
            })
            .await
            .unwrap_or_else(|_| panic!("iteration {i}: query hung"));
            match outcome {
                Err(err) => {
                    assert_eq!(
                        err.kind(),
                        &ErrorKind::Internal,
                        "iteration {i}: unexpected error kind: {err:?}"
                    );
                    assert!(
                        err.message().contains("flight exchange schema mismatch"),
                        "iteration {i}: error should carry schema mismatch cause: {}",
                        err.message()
                    );
                }
                Ok(res) => {
                    let rows: usize = res.gathered.iter().map(|b| b.num_rows()).sum();
                    panic!("iteration {i}: encoding failure returned Ok with {rows} rows");
                }
            }
        }
        assert!(
            flight.service().do_put_stream_count() >= repeats,
            "results must have gone through Flight do_put"
        );
        // 失败的通道不应残留在注册表中。
        for _ in 0..100 {
            if flight.service().pending_channel_count().await == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(flight.service().pending_channel_count().await, 0);

        handle.shutdown().await;
        let _ = flight.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn flight_publish_schema_mismatch_with_odd_batch_first_returns_internal_error() {
        // 非阻塞项：schema 不同的批次在第一位，后面是正常批次。
        // 以前 Flight 路径按第一个批次的 schema 解码，可能丢列且不报错。
        // 现在编码前检查 schema 一致性，重复 25 次都必须返回 Internal 且带 schema mismatch。
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let normal = i64_batch(&[1, 2, 3], &[1, 1, 2], &[10, 20, 30]);
        let other_schema = Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int64,
            false,
        )]));
        let odd = RecordBatch::try_new(
            other_schema,
            vec![Arc::new(Int64Array::from(vec![7i64, 8]))],
        )
        .unwrap();
        let payload = vec![0xABu8; 64 * 1024];
        let rows = 24usize;
        let big_schema = Arc::new(Schema::new(vec![Field::new(
            "blob",
            DataType::Binary,
            false,
        )]));
        let big = RecordBatch::try_new(
            big_schema,
            vec![Arc::new(BinaryArray::from_vec(vec![
                payload.as_slice();
                rows
            ]))],
        )
        .unwrap();
        let file = put_mem_ipc(&store, "data/mismatch-first.ipc", &big).await;
        assert!(file.size > CONTROL_INLINE_THRESHOLD_BYTES);

        let reader = Arc::new(MismatchedSchemaReader {
            first: odd,
            second: normal,
        });
        let executor = Arc::new(ComputeExecutor::with_reader(
            "c1",
            Arc::clone(&store),
            reader,
        ));
        let flight = crate::distributed::flight_exchange::FlightExchangeServerHandle::bind(
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
        let handle = FragmentControlServerHandle::start_on_with_flight(
            executor,
            None,
            Some((flight.service().clone(), flight.endpoint())),
        )
        .await
        .unwrap();
        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));
        dispatcher.set_flight_addr(NodeId(1), flight.endpoint());

        let snapshot = TableSnapshotRef {
            table_id: TableId(1),
            version: Version(1),
            snapshot_path: "snap/1".into(),
            schema_version: 1,
        };
        let repeats = 25u64;
        for i in 0..repeats {
            let qid = QueryId(20_000 + i);
            let (dag, assignments) = build_gather(
                qid,
                snapshot.clone(),
                vec![(NodeId(1), vec![file.clone()])],
                ScanPushDown::default(),
            );
            let outcome = tokio::time::timeout(Duration::from_secs(30), async {
                match dispatcher.exec(qid, &dag, &assignments).await {
                    Ok(h) => h.join().await,
                    Err(err) => Err(err),
                }
            })
            .await
            .unwrap_or_else(|_| panic!("iteration {i}: query hung"));
            match outcome {
                Err(err) => {
                    assert_eq!(
                        err.kind(),
                        &ErrorKind::Internal,
                        "iteration {i}: unexpected error kind: {err:?}"
                    );
                    assert!(
                        err.message().contains("flight exchange schema mismatch"),
                        "iteration {i}: error should carry schema mismatch cause: {}",
                        err.message()
                    );
                }
                Ok(res) => {
                    let rows: usize = res.gathered.iter().map(|b| b.num_rows()).sum();
                    panic!("iteration {i}: schema mismatch returned Ok with {rows} rows");
                }
            }
        }
        assert!(flight.service().do_put_stream_count() >= repeats);

        handle.shutdown().await;
        let _ = flight.shutdown().await;
    }

    fn batch_with_schema(
        schema: Arc<Schema>,
        ids: &[i64],
        grps: &[i64],
        vals: &[i64],
    ) -> RecordBatch {
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Int64Array::from(grps.to_vec())),
                Arc::new(Int64Array::from(vals.to_vec())),
            ],
        )
        .unwrap()
    }

    /// 多文件 leaf：两个文件的 schema 只在 metadata 与 nullable 上不同，结果超过 1 MiB 走 Flight。
    /// schema 兼容规则与内联 IPC 一致，查询应成功并与输入逐行一致。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn flight_multi_file_leaf_with_metadata_and_nullable_differences_succeeds() {
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let rows = 120_000i64;
        let ids: Vec<i64> = (0..rows).collect();
        let grps: Vec<i64> = ids.iter().map(|i| i % 7).collect();
        let vals: Vec<i64> = ids.iter().map(|i| i * 3).collect();
        let schema_a = Arc::new(
            Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("grp", DataType::Int64, false),
                Field::new("val", DataType::Int64, false),
            ])
            .with_metadata(std::collections::HashMap::from([(
                "writer".to_string(),
                "v1".to_string(),
            )])),
        );
        let schema_b = Arc::new(
            Schema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("grp", DataType::Int64, true).with_metadata(
                    std::collections::HashMap::from([("unit".to_string(), "x".to_string())]),
                ),
                Field::new("val", DataType::Int64, true),
            ])
            .with_metadata(std::collections::HashMap::from([(
                "writer".to_string(),
                "v2".to_string(),
            )])),
        );
        let half = (rows / 2) as usize;
        let a = batch_with_schema(schema_a, &ids[..half], &grps[..half], &vals[..half]);
        let b = batch_with_schema(schema_b, &ids[half..], &grps[half..], &vals[half..]);
        let fa = put_mem_ipc(&store, "data/multi-a.ipc", &a).await;
        let fb = put_mem_ipc(&store, "data/multi-b.ipc", &b).await;
        assert!(fa.size + fb.size > CONTROL_INLINE_THRESHOLD_BYTES);

        let executor = Arc::new(ComputeExecutor::new("c1", Arc::clone(&store)));
        let flight = crate::distributed::flight_exchange::FlightExchangeServerHandle::bind(
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
        let handle = FragmentControlServerHandle::start_on_with_flight(
            executor,
            None,
            Some((flight.service().clone(), flight.endpoint())),
        )
        .await
        .unwrap();
        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));
        dispatcher.set_flight_addr(NodeId(1), flight.endpoint());
        let snapshot = TableSnapshotRef {
            table_id: TableId(1),
            version: Version(1),
            snapshot_path: "snap/1".into(),
            schema_version: 1,
        };
        let (dag, assignments) = build_gather(
            QueryId(30_001),
            snapshot,
            vec![(NodeId(1), vec![fa, fb])],
            ScanPushDown::default(),
        );
        let res = dispatcher
            .exec(QueryId(30_001), &dag, &assignments)
            .await
            .unwrap()
            .join()
            .await
            .expect("metadata/nullable differences must not fail the Flight path");
        assert!(
            flight.service().do_put_stream_count() >= 1,
            "result must have gone through Flight"
        );
        let mut got = Vec::new();
        for batch in &res.gathered {
            got.extend(batch_row_fingerprints(batch).unwrap());
        }
        let mut want = batch_row_fingerprints(&i64_batch(&ids, &grps, &vals)).unwrap();
        got.sort();
        want.sort();
        assert_eq!(got.len(), rows as usize);
        assert_eq!(got, want);

        handle.shutdown().await;
        let _ = flight.shutdown().await;
    }

    /// hash 路径上的 schema 不一致：重复执行，错误形态必须一致，且都带原始 schema mismatch 信息。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn flight_hash_path_schema_mismatch_reports_consistent_original_error() {
        let store: SharedObjectStore = Arc::new(InMemory::new());
        let normal = i64_batch(&[1, 2, 3, 4], &[1, 1, 2, 2], &[10, 20, 30, 40]);
        // 分区键列 grp 保持 Int64 且取值与正常批次相同，保证不一致的批次落入同一分区。
        let other_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("grp", DataType::Int64, false),
            Field::new("val", DataType::Utf8, false),
        ]));
        let odd = RecordBatch::try_new(
            other_schema,
            vec![
                Arc::new(Int64Array::from(vec![5i64, 6])),
                Arc::new(Int64Array::from(vec![1i64, 2])),
                Arc::new(datafusion::arrow::array::StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();
        let reader = Arc::new(MismatchedSchemaReader {
            first: normal,
            second: odd,
        });
        let executor = Arc::new(ComputeExecutor::with_reader(
            "c1",
            Arc::clone(&store),
            reader,
        ));
        let flight = crate::distributed::flight_exchange::FlightExchangeServerHandle::bind(
            "127.0.0.1:0".parse().unwrap(),
        )
        .await
        .unwrap();
        let handle = FragmentControlServerHandle::start_on_with_flight(
            executor,
            None,
            Some((flight.service().clone(), flight.endpoint())),
        )
        .await
        .unwrap();
        let dispatcher =
            GrpcFragmentDispatcher::new(HashMap::from([(NodeId(1), handle.addr().to_string())]));
        dispatcher.set_flight_addr(NodeId(1), flight.endpoint());
        let snapshot = TableSnapshotRef {
            table_id: TableId(1),
            version: Version(1),
            snapshot_path: "snap/1".into(),
            schema_version: 1,
        };
        let file = put_mem_ipc(
            &store,
            "data/hash-mismatch.ipc",
            &i64_batch(&[1], &[1], &[1]),
        )
        .await;
        let mut messages = std::collections::BTreeSet::new();
        for i in 0..25u64 {
            let qid = QueryId(31_000 + i);
            let (dag, assignments) = build_hash_gather(
                qid,
                snapshot.clone(),
                vec![(NodeId(1), vec![file.clone()])],
                4,
                vec![1],
                ScanPushDown::default(),
            );
            let outcome = tokio::time::timeout(Duration::from_secs(30), async {
                match dispatcher.exec(qid, &dag, &assignments).await {
                    Ok(h) => h.join().await,
                    Err(err) => Err(err),
                }
            })
            .await
            .unwrap_or_else(|_| panic!("iteration {i}: query hung"));
            match outcome {
                Err(err) => {
                    assert_eq!(err.kind(), &ErrorKind::Internal, "iteration {i}: {err:?}");
                    assert!(
                        err.message().contains("flight exchange schema mismatch"),
                        "iteration {i}: {}",
                        err.message()
                    );
                    assert!(
                        !err.message()
                            .contains("sender failed before completing its stream"),
                        "iteration {i}: error must not be wrapped: {}",
                        err.message()
                    );
                    messages.insert(err.message().to_string());
                }
                Ok(res) => {
                    let rows: usize = res.gathered.iter().map(|b| b.num_rows()).sum();
                    panic!("iteration {i}: hash schema mismatch returned Ok with {rows} rows");
                }
            }
        }
        assert_eq!(
            messages.len(),
            1,
            "error message must be consistent: {messages:?}"
        );
        handle.shutdown().await;
        let _ = flight.shutdown().await;
    }

    /// 发布任务在发出任何批次之前被中止（模拟控制面关闭时 abort_publishers）：
    /// 发送端被丢弃且没有 Eos，协调端必须得到错误，而不是把分区当作空分区。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn aborted_publish_task_before_first_batch_makes_query_fail() {
        for i in 0..10u64 {
            let store: SharedObjectStore = Arc::new(InMemory::new());
            let payload = vec![0xABu8; 64 * 1024];
            let rows = 24usize;
            let big_schema = Arc::new(Schema::new(vec![Field::new(
                "blob",
                DataType::Binary,
                false,
            )]));
            let big = RecordBatch::try_new(
                big_schema,
                vec![Arc::new(BinaryArray::from_vec(vec![
                    payload.as_slice();
                    rows
                ]))],
            )
            .unwrap();
            let file = put_mem_ipc(&store, "data/abort.ipc", &big).await;
            assert!(file.size > CONTROL_INLINE_THRESHOLD_BYTES);
            let executor = Arc::new(ComputeExecutor::new("c1", Arc::clone(&store)));
            let flight = crate::distributed::flight_exchange::FlightExchangeServerHandle::bind(
                "127.0.0.1:0".parse().unwrap(),
            )
            .await
            .unwrap();
            let handle = FragmentControlServerHandle::start_on_with_flight(
                executor,
                None,
                Some((flight.service().clone(), flight.endpoint())),
            )
            .await
            .unwrap();
            let dispatcher = GrpcFragmentDispatcher::new(HashMap::from([(
                NodeId(1),
                handle.addr().to_string(),
            )]));
            dispatcher.set_flight_addr(NodeId(1), flight.endpoint());
            let snapshot = TableSnapshotRef {
                table_id: TableId(1),
                version: Version(1),
                snapshot_path: "snap/1".into(),
                schema_version: 1,
            };
            let qid = QueryId(32_000 + i);
            let (dag, assignments) = build_gather(
                qid,
                snapshot,
                vec![(NodeId(1), vec![file])],
                ScanPushDown::default(),
            );
            let gate = Arc::new(tokio::sync::Notify::new());
            PUBLISH_START_GATE
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(qid.0, Arc::clone(&gate));
            let qh = dispatcher.exec(qid, &dag, &assignments).await.unwrap();
            // 等发布任务登记并停在门闩处（尚未发送任何批次）。
            loop {
                let registered = handle
                    .publishers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .len();
                if registered > 0 && flight.service().pending_channel_count().await > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(flight.service().do_put_stream_count(), 0);
            // 与控制面关闭相同的动作：中止全部发布任务；Flight 服务保持运行。
            handle.abort_publishers();
            let outcome = tokio::time::timeout(Duration::from_secs(30), qh.join())
                .await
                .unwrap_or_else(|_| panic!("iteration {i}: query hung"));
            PUBLISH_START_GATE
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&qid.0);
            match outcome {
                Err(err) => {
                    assert_eq!(err.kind(), &ErrorKind::Internal, "iteration {i}: {err:?}");
                    assert!(
                        err.message()
                            .contains("sender dropped before sending any batch or Eos"),
                        "iteration {i}: {}",
                        err.message()
                    );
                }
                Ok(res) => {
                    let rows: usize = res.gathered.iter().map(|b| b.num_rows()).sum();
                    panic!("iteration {i}: aborted publish returned Ok with {rows} rows");
                }
            }
            handle.shutdown().await;
            let _ = flight.shutdown().await;
        }
    }
}
