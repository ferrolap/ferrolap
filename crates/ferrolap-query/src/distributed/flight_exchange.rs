//! Cross-node Arrow Flight data-plane Exchange (phase-1 batch-8 slice S1-E4 stage A).
//!
//! Provides the internal Arrow Flight server, pooled client, ticket codec,
//! active-node Flight address resolution, and `LocalExchangeHandle` bridge for
//! streaming `RecordBatch` partitions across compute nodes.
//!
//! Stage B re-exports these types from `distributed/mod.rs` and wires them into
//! `grpc_dispatcher.rs` and `ferrolap-server/src/cluster.rs`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Schema};
use ferrolap_catalog::{MetaStore, NodeInfo, NodeRegistry, NodeState};
use ferrolap_common::{Error, ErrorKind, NodeId, QueryId, Result};
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, RwLock, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request, Response, Status, Streaming};

use crate::distributed::dispatcher::InstanceAssignment;
use crate::distributed::exchange::{LocalExchangeHandle, RecordBatchMessage};
use crate::distributed::fragment::FragmentId;

/// Explicit gRPC frame decoding/encoding cap for Flight data-plane messages (20 MiB).
pub const MAX_FLIGHT_MESSAGE_BYTES: usize = 20 * 1024 * 1024;

/// Target chunk size used by `FlightDataEncoderBuilder` to split oversized batches (4 MiB).
pub const DEFAULT_TARGET_BATCH_BYTES: usize = 4 * 1024 * 1024;

/// Default bounded channel capacity per Flight exchange partition (16 batches).
pub const DEFAULT_EXCHANGE_CHANNEL_CAPACITY: usize = 16;

/// Default TCP/gRPC connect timeout for pooled Flight channels.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default initial RPC response timeout for Flight calls.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Key identifying one bounded exchange channel in `FlightExchangeService`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ExchangeChannelKey {
    /// Owning query.
    pub query_id: QueryId,
    /// Target fragment.
    pub fragment_id: FragmentId,
    /// Partition index within the fragment.
    pub partition_id: u32,
}

/// Compact JSON ticket carried in `arrow_flight::Ticket` and `FlightDescriptor::cmd`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ExchangeTicket {
    /// Owning query identifier.
    pub query_id: u64,
    /// Target fragment identifier.
    pub fragment_id: u32,
    /// Target partition identifier.
    pub partition_id: u32,
    /// Sender compute node identifier.
    pub sender_node: u64,
    /// Scheduling epoch for stale-stream fencing.
    pub epoch: u64,
}

impl ExchangeTicket {
    /// Creates a new exchange ticket from typed identifiers.
    pub const fn new(
        query_id: QueryId,
        fragment_id: FragmentId,
        partition_id: u32,
        sender_node: NodeId,
        epoch: u64,
    ) -> Self {
        Self {
            query_id: query_id.0,
            fragment_id: fragment_id.0,
            partition_id,
            sender_node: sender_node.0,
            epoch,
        }
    }

    /// Returns the registry channel key addressed by this ticket.
    pub const fn channel_key(&self) -> ExchangeChannelKey {
        ExchangeChannelKey {
            query_id: QueryId(self.query_id),
            fragment_id: FragmentId(self.fragment_id),
            partition_id: self.partition_id,
        }
    }

    /// Encodes this ticket as compact JSON bytes.
    pub fn to_json_bytes(self) -> Result<Bytes> {
        let value = serde_json::json!({
            "query_id": self.query_id,
            "fragment_id": self.fragment_id,
            "partition_id": self.partition_id,
            "sender_node": self.sender_node,
            "epoch": self.epoch,
        });
        let raw = serde_json::to_vec(&value)
            .map_err(|e| Error::internal(format!("encode exchange ticket: {e}")))?;
        Ok(Bytes::from(raw))
    }

    /// Decodes a compact JSON ticket, rejecting malformed payloads or unknown fields.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self> {
        let value: serde_json::Value = serde_json::from_slice(bytes)
            .map_err(|e| Error::invalid_argument(format!("invalid exchange ticket json: {e}")))?;
        let obj = value
            .as_object()
            .ok_or_else(|| Error::invalid_argument("exchange ticket must be a json object"))?;
        if obj.len() != 5 {
            return Err(Error::invalid_argument(format!(
                "exchange ticket must have exactly 5 fields, got {}",
                obj.len()
            )));
        }
        let query_id = read_u64_field(obj, "query_id")?;
        let fragment_id = read_u32_field(obj, "fragment_id")?;
        let partition_id = read_u32_field(obj, "partition_id")?;
        let sender_node = read_u64_field(obj, "sender_node")?;
        let epoch = read_u64_field(obj, "epoch")?;
        Ok(Self {
            query_id,
            fragment_id,
            partition_id,
            sender_node,
            epoch,
        })
    }

    /// Encodes this ticket into an `arrow_flight::Ticket`.
    pub fn to_ticket(self) -> Result<Ticket> {
        Ok(Ticket::new(self.to_json_bytes()?))
    }

    /// Decodes an `arrow_flight::Ticket` into an `ExchangeTicket`.
    pub fn from_ticket(ticket: &Ticket) -> Result<Self> {
        Self::from_json_bytes(ticket.ticket.as_ref())
    }

    /// Encodes this ticket into an `arrow_flight::FlightDescriptor` (`CMD` variant).
    pub fn to_descriptor(self) -> Result<FlightDescriptor> {
        Ok(FlightDescriptor::new_cmd(self.to_json_bytes()?))
    }

    /// Decodes a `CMD` `FlightDescriptor` into an `ExchangeTicket`.
    pub fn from_descriptor(descriptor: &FlightDescriptor) -> Result<Self> {
        if descriptor.r#type != DescriptorType::Cmd as i32 {
            return Err(Error::invalid_argument(format!(
                "expected CMD flight descriptor, got type {}",
                descriptor.r#type
            )));
        }
        Self::from_json_bytes(descriptor.cmd.as_ref())
    }
}

fn read_u64_field(obj: &serde_json::Map<String, serde_json::Value>, key: &str) -> Result<u64> {
    obj.get(key)
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| Error::invalid_argument(format!("exchange ticket missing u64 field {key}")))
}

fn read_u32_field(obj: &serde_json::Map<String, serde_json::Value>, key: &str) -> Result<u32> {
    let raw = read_u64_field(obj, key)?;
    u32::try_from(raw)
        .map_err(|_| Error::invalid_argument(format!("exchange ticket field {key} overflows u32")))
}

/// Builds a `NodeId -> flight_addr` lookup table from active compute nodes.
///
/// Nodes that are not active compute nodes or do not advertise a non-empty
/// `addrs.flight` are omitted rather than falling back to `addrs.rpc`.
pub fn build_flight_addr_map(active_nodes: &[NodeInfo]) -> HashMap<NodeId, String> {
    let mut map = HashMap::new();
    for info in active_nodes {
        if info.state == NodeState::Active && info.roles.has_compute() {
            let flight = info.addrs.flight.trim();
            if !flight.is_empty() {
                map.insert(info.node_id, flight.to_string());
            }
        }
    }
    map
}

/// Resolves a target `NodeId` to its advertised Arrow Flight address.
///
/// Returns `ErrorKind::Unsupported` when the node is not an active compute node
/// or when `addrs.flight` is empty (never falls back to `addrs.rpc`).
pub fn resolve_node_flight_addr(node_id: NodeId, active_nodes: &[NodeInfo]) -> Result<String> {
    let Some(info) = active_nodes.iter().find(|n| n.node_id == node_id) else {
        return Err(Error::unsupported(format!(
            "compute node {} is not active; cannot resolve flight address",
            node_id.0
        )));
    };
    if info.state != NodeState::Active || !info.roles.has_compute() {
        return Err(Error::unsupported(format!(
            "node {} is not an active compute node (state={:?}, compute={})",
            node_id.0,
            info.state,
            info.roles.has_compute()
        )));
    }
    let flight = info.addrs.flight.trim();
    if flight.is_empty() {
        return Err(Error::unsupported(format!(
            "compute node {} does not advertise a flight address",
            node_id.0
        )));
    }
    Ok(flight.to_string())
}

/// Resolves an `InstanceAssignment`'s target node to its advertised Flight address.
pub fn resolve_instance_flight_addr(
    assignment: &InstanceAssignment,
    active_nodes: &[NodeInfo],
) -> Result<String> {
    resolve_node_flight_addr(assignment.node, active_nodes)
}

/// Resolves an `InstanceAssignment`'s target Flight address from `NodeRegistry`.
pub async fn resolve_assignment_flight_addr_from_registry<S: MetaStore>(
    assignment: &InstanceAssignment,
    registry: &NodeRegistry<S>,
) -> Result<String> {
    let active_nodes = registry.list_active_compute_nodes().await?;
    resolve_instance_flight_addr(assignment, &active_nodes)
}

/// 发送侧（`do_put`）结束状态。只有收到发送侧的正常结束标记才记为 [`PutOutcome::Complete`]；
/// 发送侧编码失败、请求流提前结束或出错都记为失败，`do_get` 读到通道关闭时据此区分
/// “正常发完”与“发布失败”，不依赖取消信号的到达时序。
#[derive(Clone, Debug)]
enum PutOutcome {
    Complete,
    Failed(Error),
}

type SharedPutOutcome = Arc<std::sync::Mutex<Option<PutOutcome>>>;

fn set_put_outcome(outcome: &SharedPutOutcome, value: PutOutcome) {
    let mut slot = outcome
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if slot.is_none() {
        *slot = Some(value);
    }
}

fn get_put_outcome(outcome: &SharedPutOutcome) -> Option<PutOutcome> {
    outcome
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

struct ChannelEntry {
    tx: Option<mpsc::Sender<Result<RecordBatch>>>,
    rx: Option<mpsc::Receiver<Result<RecordBatch>>>,
    cancel: CancellationToken,
    outcome: SharedPutOutcome,
}

#[derive(Default)]
struct ChannelRegistry {
    channels: HashMap<ExchangeChannelKey, ChannelEntry>,
    query_cancels: HashMap<QueryId, Vec<CancellationToken>>,
    active_by_query: HashMap<QueryId, usize>,
    active_streams: usize,
}

impl ChannelRegistry {
    fn register_channel(
        &mut self,
        key: ExchangeChannelKey,
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<()> {
        if self.channels.contains_key(&key) {
            return Err(Error::conflict(format!(
                "flight exchange channel already registered for query={} fragment={} partition={}",
                key.query_id.0, key.fragment_id.0, key.partition_id
            )));
        }
        let (tx, rx) = mpsc::channel(capacity.max(1));
        self.query_cancels
            .entry(key.query_id)
            .or_default()
            .push(cancel.clone());
        self.channels.insert(
            key,
            ChannelEntry {
                tx: Some(tx),
                rx: Some(rx),
                cancel,
                outcome: Arc::new(std::sync::Mutex::new(None)),
            },
        );
        Ok(())
    }

    fn take_sender(
        &mut self,
        key: ExchangeChannelKey,
    ) -> std::result::Result<
        (
            mpsc::Sender<Result<RecordBatch>>,
            CancellationToken,
            SharedPutOutcome,
        ),
        Status,
    > {
        let Some(entry) = self.channels.get_mut(&key) else {
            return Err(Status::not_found(format!(
                "unknown flight exchange channel: query={} fragment={} partition={}",
                key.query_id.0, key.fragment_id.0, key.partition_id
            )));
        };
        if entry.cancel.is_cancelled() {
            self.channels.remove(&key);
            self.prune_query_if_idle(key.query_id);
            return Err(Status::cancelled(format!(
                "flight exchange channel cancelled for query {}",
                key.query_id.0
            )));
        }
        let Some(tx) = entry.tx.take() else {
            return Err(Status::failed_precondition(format!(
                "flight exchange sender already attached for query={} fragment={} partition={}",
                key.query_id.0, key.fragment_id.0, key.partition_id
            )));
        };
        let cancel = entry.cancel.clone();
        let outcome = Arc::clone(&entry.outcome);
        if entry.rx.is_none() {
            self.channels.remove(&key);
        }
        self.active_streams += 1;
        *self.active_by_query.entry(key.query_id).or_insert(0) += 1;
        Ok((tx, cancel, outcome))
    }

    fn take_receiver(
        &mut self,
        key: ExchangeChannelKey,
    ) -> std::result::Result<
        (
            mpsc::Receiver<Result<RecordBatch>>,
            CancellationToken,
            SharedPutOutcome,
        ),
        Status,
    > {
        let Some(entry) = self.channels.get_mut(&key) else {
            return Err(Status::not_found(format!(
                "unknown flight exchange channel: query={} fragment={} partition={}",
                key.query_id.0, key.fragment_id.0, key.partition_id
            )));
        };
        if entry.cancel.is_cancelled() {
            self.channels.remove(&key);
            self.prune_query_if_idle(key.query_id);
            return Err(Status::cancelled(format!(
                "flight exchange channel cancelled for query {}",
                key.query_id.0
            )));
        }
        let Some(rx) = entry.rx.take() else {
            return Err(Status::failed_precondition(format!(
                "flight exchange receiver already attached for query={} fragment={} partition={}",
                key.query_id.0, key.fragment_id.0, key.partition_id
            )));
        };
        let cancel = entry.cancel.clone();
        let outcome = Arc::clone(&entry.outcome);
        if entry.tx.is_none() {
            self.channels.remove(&key);
        }
        self.active_streams += 1;
        *self.active_by_query.entry(key.query_id).or_insert(0) += 1;
        Ok((rx, cancel, outcome))
    }

    fn finish_stream(&mut self, key: ExchangeChannelKey, cancelled: bool) {
        self.active_streams = self.active_streams.saturating_sub(1);
        if let Some(count) = self.active_by_query.get_mut(&key.query_id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.active_by_query.remove(&key.query_id);
            }
        }
        if cancelled {
            self.channels.remove(&key);
        }
        self.prune_query_if_idle(key.query_id);
    }

    fn cancel_query(&mut self, query_id: QueryId) {
        if let Some(tokens) = self.query_cancels.remove(&query_id) {
            for token in tokens {
                token.cancel();
            }
        }
        self.channels.retain(|key, entry| {
            if key.query_id == query_id {
                entry.cancel.cancel();
                false
            } else {
                true
            }
        });
    }

    /// 发布失败：把该查询尚未正常结束的通道记为失败，并释放仍留在注册表中的发送端，
    /// 使协调端 do_get 被唤醒后以该失败结束。不取消通道令牌、不移除通道，
    /// 因此即使 do_get 之后才开始，也能取到通道并看到失败结果。
    fn fail_query(&mut self, query_id: QueryId, err: &Error) {
        for (key, entry) in self.channels.iter_mut() {
            if key.query_id != query_id {
                continue;
            }
            let complete = matches!(get_put_outcome(&entry.outcome), Some(PutOutcome::Complete));
            if complete {
                continue;
            }
            set_put_outcome(&entry.outcome, PutOutcome::Failed(err.clone()));
            // 发送端尚未被 do_put 取走时，在这里释放，关闭通道。
            // 已被取走时，由 do_put 结束时释放。
            entry.tx.take();
        }
    }

    fn prune_query_if_idle(&mut self, query_id: QueryId) {
        let has_pending = self.channels.keys().any(|k| k.query_id == query_id);
        let has_active = self.active_by_query.get(&query_id).copied().unwrap_or(0) > 0;
        if !has_pending && !has_active {
            self.query_cancels.remove(&query_id);
        }
    }
}

/// Arrow Flight `FlightService` implementation backed by bounded per-partition channels.
#[derive(Clone)]
pub struct FlightExchangeService {
    registry: Arc<Mutex<ChannelRegistry>>,
    target_batch_bytes: usize,
    default_capacity: usize,
    /// 已接受（ticket 有效且通道已注册）的 `do_put` 次数。
    do_put_streams: Arc<std::sync::atomic::AtomicU64>,
    /// 已接受（ticket 有效且通道已注册）的 `do_get` 次数。
    do_get_streams: Arc<std::sync::atomic::AtomicU64>,
}

impl Default for FlightExchangeService {
    fn default() -> Self {
        Self::new()
    }
}

impl FlightExchangeService {
    /// Creates a new Flight exchange service with default channel capacity (16) and
    /// target batch split size (4 MiB).
    pub fn new() -> Self {
        Self {
            registry: Arc::new(Mutex::new(ChannelRegistry::default())),
            target_batch_bytes: DEFAULT_TARGET_BATCH_BYTES,
            default_capacity: DEFAULT_EXCHANGE_CHANNEL_CAPACITY,
            do_put_streams: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            do_get_streams: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// Overrides the target batch size used when splitting `RecordBatch`es in `do_get`.
    pub fn with_target_batch_bytes(mut self, bytes: usize) -> Self {
        self.target_batch_bytes = bytes.max(1024);
        self
    }

    /// Overrides the default bounded channel capacity.
    pub fn with_default_capacity(mut self, capacity: usize) -> Self {
        self.default_capacity = capacity.max(1);
        self
    }

    /// Registers a bounded exchange channel for `(query_id, fragment_id, partition_id)`.
    pub async fn register_channel(
        &self,
        query_id: QueryId,
        fragment_id: FragmentId,
        partition_id: u32,
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<()> {
        let key = ExchangeChannelKey {
            query_id,
            fragment_id,
            partition_id,
        };
        let mut reg = self.registry.lock().await;
        reg.register_channel(key, capacity, cancel)
    }

    /// Registers a bounded exchange channel using the service's default capacity.
    pub async fn register_channel_default(
        &self,
        query_id: QueryId,
        fragment_id: FragmentId,
        partition_id: u32,
        cancel: CancellationToken,
    ) -> Result<()> {
        self.register_channel(
            query_id,
            fragment_id,
            partition_id,
            self.default_capacity,
            cancel,
        )
        .await
    }

    /// 发布侧推送失败时调用：让该查询在本节点上尚未正常结束的 Flight 通道以 err 失败，
    /// 协调端 do_get 无论先后都能得到这个错误，而不是悬挂或被当作取消。
    pub async fn fail_query(&self, query_id: QueryId, err: &Error) {
        let mut reg = self.registry.lock().await;
        reg.fail_query(query_id, err);
    }

    /// Cancels all channels associated with `query_id` and removes their registry entries.
    pub async fn cancel_query(&self, query_id: QueryId) {
        let mut reg = self.registry.lock().await;
        reg.cancel_query(query_id);
    }

    /// Number of `do_put` streams accepted by this service (diagnostics / acceptance tests).
    pub fn do_put_stream_count(&self) -> u64 {
        self.do_put_streams
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Number of `do_get` streams accepted by this service (diagnostics / acceptance tests).
    pub fn do_get_stream_count(&self) -> u64 {
        self.do_get_streams
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Returns the number of currently pending channel entries in the registry.
    pub async fn pending_channel_count(&self) -> usize {
        self.registry.lock().await.channels.len()
    }

    /// Returns the number of active streaming RPCs (`do_put` + `do_get`).
    pub async fn active_stream_count(&self) -> usize {
        self.registry.lock().await.active_streams
    }

    /// Returns the number of queries currently tracked in the cancellation table.
    pub async fn tracked_query_count(&self) -> usize {
        self.registry.lock().await.query_cancels.len()
    }
}

struct StreamFinishGuard {
    registry: Arc<Mutex<ChannelRegistry>>,
    key: ExchangeChannelKey,
    cancel: CancellationToken,
    finished: bool,
}

impl StreamFinishGuard {
    fn new(
        registry: Arc<Mutex<ChannelRegistry>>,
        key: ExchangeChannelKey,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            registry,
            key,
            cancel,
            finished: false,
        }
    }

    async fn finish(mut self, cancelled: bool) {
        self.finished = true;
        let mut reg = self.registry.lock().await;
        reg.finish_stream(self.key, cancelled || self.cancel.is_cancelled());
    }
}

impl Drop for StreamFinishGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let registry = self.registry.clone();
        let key = self.key;
        let cancelled = self.cancel.is_cancelled();
        if let Ok(mut reg) = registry.try_lock() {
            reg.finish_stream(key, cancelled);
        } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let mut reg = registry.lock().await;
                reg.finish_stream(key, cancelled);
            });
        }
    }
}

type BoxedFlightStream<T> =
    Pin<Box<dyn futures::Stream<Item = std::result::Result<T, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl FlightService for FlightExchangeService {
    type HandshakeStream = BoxedFlightStream<HandshakeResponse>;
    type ListFlightsStream = BoxedFlightStream<FlightInfo>;
    type DoGetStream = BoxedFlightStream<FlightData>;
    type DoPutStream = BoxedFlightStream<PutResult>;
    type DoActionStream = BoxedFlightStream<arrow_flight::Result>;
    type ListActionsStream = BoxedFlightStream<ActionType>;
    type DoExchangeStream = BoxedFlightStream<FlightData>;

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> std::result::Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented(
            "flight exchange does not implement handshake",
        ))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> std::result::Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented(
            "flight exchange does not implement list_flights",
        ))
    }

    async fn get_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented(
            "flight exchange does not implement get_flight_info",
        ))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented(
            "flight exchange does not implement poll_flight_info",
        ))
    }

    async fn get_schema(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented(
            "flight exchange does not implement get_schema",
        ))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> std::result::Result<Response<Self::DoGetStream>, Status> {
        let ticket = ExchangeTicket::from_ticket(request.get_ref())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let key = ticket.channel_key();
        let (rx, cancel, outcome) = {
            let mut reg = self.registry.lock().await;
            reg.take_receiver(key)?
        };
        self.do_get_streams
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let guard = StreamFinishGuard::new(self.registry.clone(), key, cancel.clone());
        let batch_stream = stream::unfold(
            (rx, cancel, Some(guard), outcome),
            |(mut rx, cancel, mut guard, outcome)| async move {
                if cancel.is_cancelled() {
                    if let Some(g) = guard.take() {
                        g.finish(true).await;
                    }
                    return Some((
                        Err(FlightError::Tonic(Box::new(Status::cancelled(
                            "flight exchange do_get cancelled",
                        )))),
                        (rx, cancel, None, outcome),
                    ));
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        if let Some(g) = guard.take() {
                            g.finish(true).await;
                        }
                        Some((
                            Err(FlightError::Tonic(Box::new(Status::cancelled(
                                "flight exchange do_get cancelled",
                            )))),
                            (rx, cancel, None, outcome)
                        ))
                    }
                    next = rx.recv() => match next {
                        Some(Ok(batch)) => Some((Ok(batch), (rx, cancel, guard, outcome))),
                        Some(Err(err)) => {
                            let status = error_to_status(&err);
                            if let Some(g) = guard.take() {
                                g.finish(err.kind() == &ErrorKind::Cancelled).await;
                            }
                            Some((Err(FlightError::Tonic(Box::new(status))), (rx, cancel, None, outcome)))
                        }
                        None => {
                            // 通道关闭：只有发送侧记录了正常结束，才算正常结束；
                            // 否则（发布失败、发送流提前结束、发送侧消失）以错误结束。
                            match get_put_outcome(&outcome) {
                                Some(PutOutcome::Complete) => {
                                    if let Some(g) = guard.take() {
                                        g.finish(false).await;
                                    }
                                    None
                                }
                                other => {
                                    let status = match other {
                                        Some(PutOutcome::Failed(err)) => error_to_status(&err),
                                        _ => Status::internal(
                                            "flight exchange sender ended without completing the stream",
                                        ),
                                    };
                                    if let Some(g) = guard.take() {
                                        g.finish(true).await;
                                    }
                                    Some((
                                        Err(FlightError::Tonic(Box::new(status))),
                                        (rx, cancel, None, outcome),
                                    ))
                                }
                            }
                        }
                    }
                }
            },
        );

        let encoded = FlightDataEncoderBuilder::new()
            .with_max_flight_data_size(self.target_batch_bytes)
            .build(batch_stream)
            .map_err(flight_error_to_status);

        Ok(Response::new(Box::pin(encoded)))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoPutStream>, Status> {
        let mut incoming = request.into_inner();
        let first = match incoming.message().await? {
            Some(msg) => msg,
            None => {
                return Err(Status::invalid_argument(
                    "do_put stream ended before sending flight descriptor",
                ));
            }
        };
        let descriptor = first.flight_descriptor.as_ref().ok_or_else(|| {
            Status::invalid_argument("first do_put FlightData message missing flight_descriptor")
        })?;
        let ticket = ExchangeTicket::from_descriptor(descriptor)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let key = ticket.channel_key();
        let (tx, cancel, outcome) = {
            let mut reg = self.registry.lock().await;
            reg.take_sender(key)?
        };
        self.do_put_streams
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let guard = StreamFinishGuard::new(self.registry.clone(), key, cancel.clone());

        let result_stream = stream::once(async move {
            let res = drive_do_put_stream(first, incoming, tx, cancel.clone(), &outcome).await;
            // 兜底：未记录正常结束的发送流一律记为失败，使接收侧 do_get
            // 不会把通道关闭当成正常结束。已记录的状态不会被覆盖。
            set_put_outcome(
                &outcome,
                PutOutcome::Failed(Error::internal(
                    "flight exchange sender ended without completing the stream",
                )),
            );
            let cancelled = matches!(&res, Err(s) if s.code() == Code::Cancelled);
            guard.finish(cancelled).await;
            res.map(|()| PutResult::default())
        });

        Ok(Response::new(Box::pin(result_stream)))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented(
            "flight exchange does not implement do_exchange",
        ))
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> std::result::Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented(
            "flight exchange does not implement do_action",
        ))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> std::result::Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented(
            "flight exchange does not implement list_actions",
        ))
    }
}

/// 判断同一条 Flight 流内后续批次的 schema 是否与首个批次兼容，规则与控制面内联 IPC 写入一致：
/// - 忽略 schema 与字段的 metadata、字段 nullable；
/// - 按位置比较字段名与数据类型，字段顺序不同视为不兼容；
/// - 首个批次某列为字典类型、后续批次同位置为该字典的值类型时兼容
///   （内联 IPC 会把后续普通数组按字典编码）；反过来首个为普通类型、后续为字典类型时不兼容。
fn flight_schema_compatible(stream: &Schema, batch: &Schema) -> bool {
    if stream.fields().len() != batch.fields().len() {
        return false;
    }
    stream
        .fields()
        .iter()
        .zip(batch.fields().iter())
        .all(|(a, b)| a.name() == b.name() && flight_type_compatible(a.data_type(), b.data_type()))
}

fn flight_type_compatible(stream: &DataType, batch: &DataType) -> bool {
    if stream == batch {
        return true;
    }
    match stream {
        DataType::Dictionary(_, value) => value.as_ref() == batch,
        _ => false,
    }
}

/// 发送侧在出站流末尾附加的结束标记：app_metadata 取下列常量、不带 IPC 负载。
/// 只有收到 FLIGHT_PUT_EOS_OK 的流才算正常结束；收到 FLIGHT_PUT_EOS_ERR
/// 表示发送侧编码失败；两者都没有就结束的流视为提前结束。
const FLIGHT_PUT_EOS_OK: &[u8] = b"ferrolap-flight-put-eos-ok";
const FLIGHT_PUT_EOS_ERR: &[u8] = b"ferrolap-flight-put-eos-err";

fn put_eos_marker(kind: &'static [u8], descriptor: Option<FlightDescriptor>) -> FlightData {
    FlightData {
        flight_descriptor: descriptor,
        app_metadata: Bytes::from_static(kind),
        ..Default::default()
    }
}

/// 错误结束标记：前缀为 FLIGHT_PUT_EOS_ERR，其后可附带原始错误信息（UTF-8）。
fn put_eos_err_marker(message: &str, descriptor: Option<FlightDescriptor>) -> FlightData {
    let mut meta = Vec::with_capacity(FLIGHT_PUT_EOS_ERR.len() + message.len());
    meta.extend_from_slice(FLIGHT_PUT_EOS_ERR);
    meta.extend_from_slice(message.as_bytes());
    FlightData {
        flight_descriptor: descriptor,
        app_metadata: Bytes::from(meta),
        ..Default::default()
    }
}

fn put_eos_kind(data: &FlightData) -> Option<&'static [u8]> {
    if data.app_metadata.as_ref() == FLIGHT_PUT_EOS_OK {
        Some(FLIGHT_PUT_EOS_OK)
    } else if data.app_metadata.starts_with(FLIGHT_PUT_EOS_ERR) {
        Some(FLIGHT_PUT_EOS_ERR)
    } else {
        None
    }
}

/// 取出错误结束标记携带的原始错误信息。
fn put_eos_err_message(data: &FlightData) -> String {
    String::from_utf8_lossy(
        &data.app_metadata[FLIGHT_PUT_EOS_ERR.len().min(data.app_metadata.len())..],
    )
    .into_owned()
}

fn sender_failed_error(message: &str) -> Error {
    if message.is_empty() {
        Error::internal("flight exchange sender failed before completing its stream")
    } else {
        // 直接透出原始错误信息，使协调端看到的错误形态与 fail_query 记录的一致。
        Error::internal(message.to_string())
    }
}

/// 发送侧结束标记的观察结果：0 未收到，1 正常结束，2 发送侧失败（附带原始错误信息）。
#[derive(Default)]
struct EosState {
    kind: u8,
    message: String,
}

type EosFlag = Arc<std::sync::Mutex<EosState>>;

fn set_eos_state(eos: &EosFlag, kind: u8, message: String) {
    let mut st = eos
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    st.kind = kind;
    st.message = message;
}

fn get_eos_state(eos: &EosFlag) -> (u8, String) {
    let st = eos
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    (st.kind, st.message.clone())
}

async fn drive_do_put_stream(
    first: FlightData,
    incoming: Streaming<FlightData>,
    tx: mpsc::Sender<Result<RecordBatch>>,
    cancel: CancellationToken,
    outcome: &SharedPutOutcome,
) -> std::result::Result<(), Status> {
    let eos: EosFlag = Arc::new(std::sync::Mutex::new(EosState::default()));
    let fail = |err: Error| -> Status {
        set_put_outcome(outcome, PutOutcome::Failed(err.clone()));
        let _ = tx.try_send(Err(err.clone()));
        error_to_status(&err)
    };
    if put_eos_kind(&first) == Some(FLIGHT_PUT_EOS_ERR) {
        return Err(fail(sender_failed_error(&put_eos_err_message(&first))));
    }
    let first_is_marker = put_eos_kind(&first) == Some(FLIGHT_PUT_EOS_OK);
    if first_is_marker {
        set_eos_state(&eos, 1, String::new());
    }
    // Descriptor-only marker sent when producer finished with zero batches (immediate Eos).
    let has_first_payload =
        !first_is_marker && (!first.data_header.is_empty() || !first.data_body.is_empty());
    let eos_filter = Arc::clone(&eos);
    let rest = incoming
        .map_err(|status| FlightError::Tonic(Box::new(status)))
        .filter_map(move |item| {
            std::future::ready(match item {
                Ok(data) => match put_eos_kind(&data) {
                    Some(kind) if kind == FLIGHT_PUT_EOS_OK => {
                        set_eos_state(&eos_filter, 1, String::new());
                        None
                    }
                    Some(_) => {
                        let message = put_eos_err_message(&data);
                        set_eos_state(&eos_filter, 2, message);
                        None
                    }
                    None => Some(Ok(data)),
                },
                Err(err) => Some(Err(err)),
            })
        });
    let data_stream: BoxStream<'static, std::result::Result<FlightData, FlightError>> =
        if has_first_payload {
            Box::pin(stream::once(async move { Ok(first) }).chain(rest))
        } else {
            Box::pin(rest)
        };

    let mut batch_stream = FlightRecordBatchStream::new_from_flight_data(data_stream);
    let mut emitted_any = false;

    loop {
        if cancel.is_cancelled() {
            return Err(Status::cancelled("flight exchange do_put cancelled"));
        }
        let next = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(Status::cancelled("flight exchange do_put cancelled"));
            }
            item = batch_stream.next() => item,
        };
        match next {
            Some(Ok(batch)) => {
                emitted_any = true;
                send_batch_with_cancel(&tx, batch, &cancel).await?;
            }
            Some(Err(err)) => {
                let mapped = map_flight_error(&err);
                set_put_outcome(outcome, PutOutcome::Failed(mapped.clone()));
                let _ = tx.try_send(Err(mapped));
                return Err(flight_error_to_status(err));
            }
            None => break,
        }
    }

    // 发送侧没有正常结束：编码失败或请求流提前结束，不能记为完成。
    match get_eos_state(&eos) {
        (1, _) => {}
        (2, message) => {
            return Err(fail(sender_failed_error(&message)));
        }
        _ => {
            return Err(fail(Error::internal(
                "flight exchange sender stream ended before its completion marker",
            )));
        }
    }

    // Preserve empty 0-row batches whose IPC schema was transmitted without row buffers.
    if !emitted_any && let Some(schema) = batch_stream.schema() {
        let empty = RecordBatch::new_empty(schema.clone());
        send_batch_with_cancel(&tx, empty, &cancel).await?;
    }

    set_put_outcome(outcome, PutOutcome::Complete);
    Ok(())
}

async fn send_batch_with_cancel(
    tx: &mpsc::Sender<Result<RecordBatch>>,
    batch: RecordBatch,
    cancel: &CancellationToken,
) -> std::result::Result<(), Status> {
    if cancel.is_cancelled() {
        return Err(Status::cancelled("flight exchange do_put cancelled"));
    }
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(Status::cancelled("flight exchange do_put cancelled")),
        res = tx.send(Ok(batch)) => res.map_err(|_| Status::cancelled("flight exchange consumer dropped")),
    }
}

/// Entry point for starting a `FlightExchangeServerHandle`.
pub struct FlightExchangeServer;

impl FlightExchangeServer {
    /// Binds a TCP listener on `bind_addr` and serves `service` with explicit 20 MiB limits.
    pub async fn start(
        bind_addr: SocketAddr,
        service: FlightExchangeService,
    ) -> Result<FlightExchangeServerHandle> {
        let listener = TcpListener::bind(bind_addr)
            .await
            .map_err(|e| Error::internal(format!("bind flight exchange on {bind_addr}: {e}")))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| Error::internal(format!("flight exchange local_addr: {e}")))?;
        let flight_svc = FlightServiceServer::new(service.clone())
            .max_decoding_message_size(MAX_FLIGHT_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_FLIGHT_MESSAGE_BYTES);

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let incoming = TcpIncoming::from(listener);
        let join = tokio::spawn(async move {
            Server::builder()
                .add_service(flight_svc)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        Ok(FlightExchangeServerHandle {
            addr: local_addr,
            service,
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        })
    }
}

/// Running handle to an Arrow Flight exchange gRPC server.
pub struct FlightExchangeServerHandle {
    addr: SocketAddr,
    service: FlightExchangeService,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<JoinHandle<std::result::Result<(), tonic::transport::Error>>>,
}

impl FlightExchangeServerHandle {
    /// Convenience method that binds a default `FlightExchangeService` on `bind_addr`.
    pub async fn bind(bind_addr: SocketAddr) -> Result<Self> {
        FlightExchangeServer::start(bind_addr, FlightExchangeService::new()).await
    }

    /// Returns the actual bound socket address.
    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Returns the `host:port` endpoint string suitable for `NodeAddrs::flight`.
    pub fn endpoint(&self) -> String {
        self.addr.to_string()
    }

    /// Returns the underlying `FlightExchangeService` for channel registration and cancellation.
    pub fn service(&self) -> &FlightExchangeService {
        &self.service
    }

    /// Gracefully stops the Flight server and awaits its task completion.
    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            match join.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(Error::internal(format!(
                    "flight exchange server error: {e}"
                ))),
                Err(e) => Err(Error::internal(format!(
                    "flight exchange server task join: {e}"
                ))),
            }
        } else {
            Ok(())
        }
    }
}

impl Drop for FlightExchangeServerHandle {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

/// Pooled Arrow Flight data-plane client for streaming `RecordBatchMessage`s.
#[derive(Clone, Debug)]
pub struct FlightExchangeClient {
    pool: Arc<RwLock<HashMap<String, Channel>>>,
    connect_timeout: Duration,
    request_timeout: Duration,
    target_batch_bytes: usize,
    max_message_bytes: usize,
}

impl Default for FlightExchangeClient {
    fn default() -> Self {
        Self::new()
    }
}

impl FlightExchangeClient {
    /// Creates a new Flight exchange client with default timeouts and 20 MiB frame cap.
    pub fn new() -> Self {
        Self {
            pool: Arc::new(RwLock::new(HashMap::new())),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            target_batch_bytes: DEFAULT_TARGET_BATCH_BYTES,
            max_message_bytes: MAX_FLIGHT_MESSAGE_BYTES,
        }
    }

    /// Overrides the connect and initial request timeouts.
    pub fn with_timeouts(mut self, connect_timeout: Duration, request_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self.request_timeout = request_timeout;
        self
    }

    /// Overrides the target batch size used to split outgoing batches in `push`.
    pub fn with_target_batch_bytes(mut self, bytes: usize) -> Self {
        self.target_batch_bytes = bytes.max(1024);
        self
    }

    /// Returns the number of cached `tonic::transport::Channel`s in the pool.
    pub async fn pooled_channel_count(&self) -> usize {
        self.pool.read().await.len()
    }

    async fn get_channel(&self, addr: &str, cancel: &CancellationToken) -> Result<Channel> {
        let uri = normalize_endpoint(addr)?;
        if let Some(ch) = self.pool.read().await.get(&uri).cloned() {
            return Ok(ch);
        }
        if cancel.is_cancelled() {
            return Err(Error::new(
                ErrorKind::Cancelled,
                "flight exchange cancelled",
            ));
        }
        let endpoint = Endpoint::from_shared(uri.clone())
            .map_err(|e| Error::invalid_argument(format!("invalid flight endpoint {addr}: {e}")))?
            .connect_timeout(self.connect_timeout);

        let connect_fut = endpoint.connect();
        let channel = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(Error::new(ErrorKind::Cancelled, "flight exchange connect cancelled"));
            }
            res = tokio::time::timeout(self.connect_timeout, connect_fut) => {
                match res {
                    Ok(Ok(ch)) => ch,
                    Ok(Err(e)) => {
                        return Err(Error::internal(format!("connect flight endpoint {uri}: {e}")));
                    }
                    Err(_) => {
                        return Err(Error::new(
                            ErrorKind::Timeout,
                            format!("timed out connecting to flight endpoint {uri}"),
                        ));
                    }
                }
            }
        };

        let mut guard = self.pool.write().await;
        Ok(guard.entry(uri).or_insert(channel).clone())
    }

    async fn evict_channel(&self, addr: &str) {
        if let Ok(uri) = normalize_endpoint(addr) {
            self.pool.write().await.remove(&uri);
        }
    }

    fn flight_client(&self, channel: Channel) -> FlightServiceClient<Channel> {
        FlightServiceClient::new(channel)
            .max_decoding_message_size(self.max_message_bytes)
            .max_encoding_message_size(self.max_message_bytes)
    }

    /// Streams `RecordBatchMessage`s from `rx` to `addr` via Flight `do_put`.
    ///
    /// Stops after `RecordBatchMessage::Eos` (or channel close) and waits for the
    /// remote `do_put` server to acknowledge receipt of all batches.
    pub async fn push(
        &self,
        addr: &str,
        ticket: &ExchangeTicket,
        mut rx: mpsc::Receiver<RecordBatchMessage>,
        cancel: CancellationToken,
    ) -> Result<()> {
        if cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "flight push cancelled"));
        }
        let descriptor = ticket.to_descriptor()?;
        let channel = self.get_channel(addr, &cancel).await?;
        let mut client = self.flight_client(channel);

        // Read the first message before constructing FlightDataEncoder so an immediate
        // Eos still transmits the ExchangeTicket descriptor to the server.
        let first_msg = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(Error::new(ErrorKind::Cancelled, "flight push cancelled"));
            }
            msg = rx.recv() => msg,
        };

        let (outbound, encode_error) = build_push_stream(
            first_msg,
            rx,
            descriptor,
            self.target_batch_bytes,
            cancel.clone(),
        );

        let req = Request::new(outbound);
        let resp_res = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(Error::new(ErrorKind::Cancelled, "flight push cancelled"));
            }
            res = tokio::time::timeout(self.request_timeout, client.do_put(req)) => res,
        };

        let mut ack_stream = match resp_res {
            Ok(Ok(resp)) => resp.into_inner(),
            Ok(Err(status)) => {
                // A local encoding failure aborts the request stream, which the
                // server may report back as an RPC error; surface the root cause.
                if let Some(err) = take_encode_error(&encode_error) {
                    return Err(err);
                }
                if should_evict_channel(&status) {
                    self.evict_channel(addr).await;
                }
                return Err(status_to_error(status));
            }
            Err(_) => {
                if let Some(err) = take_encode_error(&encode_error) {
                    return Err(err);
                }
                return Err(Error::new(
                    ErrorKind::Timeout,
                    format!("flight do_put timed out waiting for response from {addr}"),
                ));
            }
        };

        loop {
            if cancel.is_cancelled() {
                return Err(Error::new(ErrorKind::Cancelled, "flight push cancelled"));
            }
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(Error::new(ErrorKind::Cancelled, "flight push cancelled"));
                }
                item = ack_stream.message() => item,
            };
            match next {
                Ok(Some(_put_result)) => {}
                Ok(None) => {
                    // The server acknowledged the (possibly truncated) stream; an
                    // encoding failure must still be reported to the caller.
                    if let Some(err) = take_encode_error(&encode_error) {
                        return Err(err);
                    }
                    return Ok(());
                }
                Err(status) => {
                    if let Some(err) = take_encode_error(&encode_error) {
                        return Err(err);
                    }
                    if should_evict_channel(&status) {
                        self.evict_channel(addr).await;
                    }
                    return Err(status_to_error(status));
                }
            }
        }
    }

    /// Streams `RecordBatch`es from `addr` via Flight `do_get` into `tx`,
    /// terminating with `RecordBatchMessage::Eos`.
    pub async fn pull(
        &self,
        addr: &str,
        ticket: &ExchangeTicket,
        tx: mpsc::Sender<RecordBatchMessage>,
        cancel: CancellationToken,
    ) -> Result<()> {
        if cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "flight pull cancelled"));
        }
        let flight_ticket = ticket.to_ticket()?;
        let channel = self.get_channel(addr, &cancel).await?;
        let mut client = self.flight_client(channel);

        let resp_res = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(Error::new(ErrorKind::Cancelled, "flight pull cancelled"));
            }
            res = tokio::time::timeout(
                self.request_timeout,
                client.do_get(Request::new(flight_ticket)),
            ) => res,
        };

        let flight_stream = match resp_res {
            Ok(Ok(resp)) => resp.into_inner(),
            Ok(Err(status)) => {
                if should_evict_channel(&status) {
                    self.evict_channel(addr).await;
                }
                return Err(status_to_error(status));
            }
            Err(_) => {
                return Err(Error::new(
                    ErrorKind::Timeout,
                    format!("flight do_get timed out waiting for response from {addr}"),
                ));
            }
        };

        let mapped_stream = flight_stream.map_err(|status| FlightError::Tonic(Box::new(status)));
        let mut batch_stream = FlightRecordBatchStream::new_from_flight_data(mapped_stream);
        let mut emitted_any = false;

        loop {
            if cancel.is_cancelled() {
                return Err(Error::new(ErrorKind::Cancelled, "flight pull cancelled"));
            }
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(Error::new(ErrorKind::Cancelled, "flight pull cancelled"));
                }
                item = batch_stream.next() => item,
            };
            match next {
                Some(Ok(batch)) => {
                    emitted_any = true;
                    send_message_with_cancel(&tx, RecordBatchMessage::Batch(batch), &cancel)
                        .await?;
                }
                Some(Err(err)) => {
                    if let FlightError::Tonic(ref status) = err
                        && should_evict_channel(status)
                    {
                        self.evict_channel(addr).await;
                    }
                    return Err(map_flight_error(&err));
                }
                None => break,
            }
        }

        if !emitted_any && let Some(schema) = batch_stream.schema() {
            let empty = RecordBatch::new_empty(schema.clone());
            send_message_with_cancel(&tx, RecordBatchMessage::Batch(empty), &cancel).await?;
        }

        send_message_with_cancel(&tx, RecordBatchMessage::Eos, &cancel).await
    }
}

async fn send_message_with_cancel(
    tx: &mpsc::Sender<RecordBatchMessage>,
    msg: RecordBatchMessage,
    cancel: &CancellationToken,
) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(Error::new(ErrorKind::Cancelled, "flight pull cancelled"));
    }
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(Error::new(ErrorKind::Cancelled, "flight pull cancelled")),
        res = tx.send(msg) => res.map_err(|_| Error::new(ErrorKind::Cancelled, "exchange consumer dropped")),
    }
}

/// Result of bridging a remote Flight stream onto a `LocalExchangeHandle`.
pub struct BridgedExchange {
    /// Local handle exposing the existing `send_batch` / `send_eos` / `take_receiver` API.
    pub handle: LocalExchangeHandle,
    /// Background task forwarding batches over Arrow Flight.
    pub task: JoinHandle<Result<()>>,
}

/// Bridges remote Arrow Flight streams onto bounded `LocalExchangeHandle` channels.
#[derive(Clone, Debug)]
pub struct FlightExchangeBridge {
    client: FlightExchangeClient,
}

impl FlightExchangeBridge {
    /// Creates a new bridge backed by the given pooled `FlightExchangeClient`.
    pub const fn new(client: FlightExchangeClient) -> Self {
        Self { client }
    }

    /// Returns a reference to the underlying `FlightExchangeClient`.
    pub const fn client(&self) -> &FlightExchangeClient {
        &self.client
    }

    /// Opens a sender-side bridge: local producers write via `handle.send_batch` /
    /// `handle.send_eos`, while a background task forwards to `target_addr` via `do_put`.
    pub fn open_remote_sender(
        &self,
        query_id: QueryId,
        target_addr: impl Into<String>,
        ticket: ExchangeTicket,
        capacity: usize,
        cancel: CancellationToken,
    ) -> BridgedExchange {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        let handle = LocalExchangeHandle::from_parts(query_id, tx, None, cancel.clone());
        let client = self.client.clone();
        let addr = target_addr.into();
        let task = tokio::spawn(async move {
            let result = client.push(&addr, &ticket, rx, cancel.clone()).await;
            if result.is_err() {
                cancel.cancel();
            }
            result
        });
        BridgedExchange { handle, task }
    }

    /// Opens a receiver-side bridge: a background task pulls from `source_addr` via
    /// `do_get` and writes into the local bounded channel; local consumers call
    /// `handle.take_receiver()` and `handle.recv_message()`.
    pub fn open_remote_receiver(
        &self,
        query_id: QueryId,
        source_addr: impl Into<String>,
        ticket: ExchangeTicket,
        capacity: usize,
        cancel: CancellationToken,
    ) -> BridgedExchange {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        // Keep the real tx solely owned by the background pull task so the local
        // receiver observes channel closure immediately if the task exits.
        let (dummy_tx, _dropped_rx) = mpsc::channel(1);
        let handle = LocalExchangeHandle::from_parts(query_id, dummy_tx, Some(rx), cancel.clone());
        let client = self.client.clone();
        let addr = source_addr.into();
        let task = tokio::spawn(async move {
            let result = client.pull(&addr, &ticket, tx, cancel.clone()).await;
            if result.is_err() {
                cancel.cancel();
            }
            result
        });
        BridgedExchange { handle, task }
    }
}

fn normalize_endpoint(addr: &str) -> Result<String> {
    let trimmed = addr.trim();
    if trimmed.is_empty() {
        return Err(Error::invalid_argument("flight endpoint address is empty"));
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        Ok(trimmed.to_string())
    } else {
        Ok(format!("http://{trimmed}"))
    }
}

fn should_evict_channel(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable | Code::Unknown | Code::Internal
    )
}

fn status_to_error(status: Status) -> Error {
    let msg = format!("flight rpc {}: {}", status.code(), status.message());
    match status.code() {
        Code::Cancelled => Error::new(ErrorKind::Cancelled, msg),
        Code::DeadlineExceeded => Error::new(ErrorKind::Timeout, msg),
        Code::InvalidArgument | Code::NotFound => Error::new(ErrorKind::InvalidArgument, msg),
        Code::Unimplemented => Error::new(ErrorKind::Unsupported, msg),
        Code::ResourceExhausted => Error::new(ErrorKind::ResourceExhausted, msg),
        _ => Error::internal(msg),
    }
}

fn error_to_status(err: &Error) -> Status {
    match err.kind() {
        ErrorKind::Cancelled => Status::cancelled(err.to_string()),
        ErrorKind::Timeout => Status::deadline_exceeded(err.to_string()),
        ErrorKind::InvalidArgument => Status::invalid_argument(err.to_string()),
        ErrorKind::Unsupported => Status::unimplemented(err.to_string()),
        ErrorKind::ResourceExhausted => Status::resource_exhausted(err.to_string()),
        _ => Status::internal(err.to_string()),
    }
}

fn flight_error_to_status(err: FlightError) -> Status {
    match err {
        FlightError::Tonic(status) => *status,
        FlightError::DecodeError(msg) | FlightError::ProtocolError(msg) => {
            Status::invalid_argument(msg)
        }
        other => Status::internal(other.to_string()),
    }
}

fn map_flight_error(err: &FlightError) -> Error {
    match err {
        FlightError::Tonic(status) => status_to_error((**status).clone()),
        FlightError::DecodeError(msg) | FlightError::ProtocolError(msg) => {
            Error::invalid_argument(format!("flight protocol/decode error: {msg}"))
        }
        other => Error::internal(format!("flight error: {other}")),
    }
}

fn build_push_stream(
    first_msg: Option<RecordBatchMessage>,
    rx: mpsc::Receiver<RecordBatchMessage>,
    descriptor: FlightDescriptor,
    target_batch_bytes: usize,
    cancel: CancellationToken,
) -> (OutboundFlightStream, EncodeErrorSlot) {
    let encode_error: EncodeErrorSlot = Arc::new(std::sync::Mutex::new(None));
    match first_msg {
        // 本地发送端被丢弃，且一条消息（批次或 Eos）都没有发出：生产者未正常结束
        // （例如发布任务被中止或 panic）。附加错误标记，不能当作正常的空流。
        None => {
            let marker = FlightData {
                flight_descriptor: Some(descriptor),
                ..Default::default()
            };
            let eos = put_eos_err_marker(
                "flight exchange sender dropped before sending any batch or Eos",
                None,
            );
            (
                OutboundFlightStream(Box::pin(stream::iter([marker, eos]))),
                encode_error,
            )
        }
        // 零批次但显式收到 Eos：正常的空流。
        Some(RecordBatchMessage::Eos) => {
            let marker = FlightData {
                flight_descriptor: Some(descriptor.clone()),
                ..Default::default()
            };
            let eos = put_eos_marker(FLIGHT_PUT_EOS_OK, Some(descriptor));
            (
                OutboundFlightStream(Box::pin(stream::iter([marker, eos]))),
                encode_error,
            )
        }
        Some(RecordBatchMessage::Batch(first_batch)) => {
            let eos_received = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let eos_flag_in = Arc::clone(&eos_received);
            let stream_schema = first_batch.schema();
            let schema_slot = encode_error.clone();
            let batch_stream = stream::unfold(
                (Some(first_batch), rx, cancel.clone()),
                move |(mut first, mut rx, cancel)| {
                    let eos_flag_in = Arc::clone(&eos_flag_in);
                    let stream_schema = Arc::clone(&stream_schema);
                    let schema_slot = schema_slot.clone();
                    async move {
                        if cancel.is_cancelled() {
                            return None;
                        }
                        if let Some(batch) = first.take() {
                            return Some((Ok(batch), (None, rx, cancel)));
                        }
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => None,
                            msg = rx.recv() => match msg {
                                Some(RecordBatchMessage::Batch(batch)) => {
                                    // 同一条流内 schema 必须一致。编码器会沿用第一个批次的 schema，
                                    // 不一致的后续批次可能被静默改写或丢列，因此在编码前显式报错。
                                    if !flight_schema_compatible(&stream_schema, &batch.schema()) {
                                        let err = Error::internal(format!(
                                            "flight exchange schema mismatch: batch schema {:?} differs from stream schema {:?}",
                                            batch.schema(),
                                            stream_schema
                                        ));
                                        let mut slot = schema_slot
                                            .lock()
                                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                                        if slot.is_none() {
                                            *slot = Some(err.clone());
                                        }
                                        return Some((Err(FlightError::ExternalError(Box::new(err))), (None, rx, cancel)));
                                    }
                                    Some((Ok(batch), (None, rx, cancel)))
                                }
                                Some(RecordBatchMessage::Eos) => {
                                    eos_flag_in.store(true, std::sync::atomic::Ordering::SeqCst);
                                    None
                                }
                                // 本地发送端被丢弃而没有 Eos：生产者未正常结束。
                                None => None,
                            }
                        }
                    }
                },
            );
            let encode_error_slot = encode_error.clone();
            let encoded = FlightDataEncoderBuilder::new()
                .with_max_flight_data_size(target_batch_bytes)
                .with_flight_descriptor(Some(descriptor))
                .build(batch_stream)
                .filter_map(move |item| {
                    std::future::ready(match item {
                        Ok(data) => Some(data),
                        Err(err) => {
                            // Record the encoding failure so `push` reports it, and stop the
                            // outbound stream instead of silently dropping the failed batch.
                            // The encoder yields nothing after an error, so the stream ends here.
                            let mut slot = encode_error_slot
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if slot.is_none() {
                                *slot = Some(map_flight_error(&err));
                            }
                            None
                        }
                    })
                });
            // 出站流末尾附加结束标记：编码失败时附加错误标记，否则附加正常结束标记。
            // 接收侧 do_put 据此区分“正常发完”与“发布失败/提前结束”。
            let tail_slot = encode_error.clone();
            let tail_cancel = cancel;
            let tail = stream::once(async move {
                let failed = tail_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_some();
                if failed {
                    let message = tail_slot
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .as_ref()
                        .map(|err| err.message().to_string())
                        .unwrap_or_default();
                    Some(put_eos_err_marker(&message, None))
                } else if !eos_received.load(std::sync::atomic::Ordering::SeqCst) {
                    // 生产者没有发送 Eos 就结束（失败、被中止或被丢弃）：附加错误标记，
                    // 接收侧不得把该流记为正常完成。
                    Some(put_eos_err_marker(
                        "flight exchange sender ended without sending Eos",
                        None,
                    ))
                } else if tail_cancel.is_cancelled() {
                    // 取消：不附加正常结束标记，接收侧按提前结束处理。
                    None
                } else {
                    Some(put_eos_marker(FLIGHT_PUT_EOS_OK, None))
                }
            })
            .filter_map(std::future::ready);
            (
                OutboundFlightStream(Box::pin(encoded.chain(tail))),
                encode_error,
            )
        }
    }
}

/// Shared slot recording the first outbound IPC/Flight encoding failure of a `push`.
type EncodeErrorSlot = Arc<std::sync::Mutex<Option<Error>>>;

fn take_encode_error(slot: &EncodeErrorSlot) -> Option<Error> {
    slot.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
}

struct OutboundFlightStream(BoxStream<'static, FlightData>);

impl futures::Stream for OutboundFlightStream {
    type Item = FlightData;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.0.as_mut().poll_next(cx)
    }
}
