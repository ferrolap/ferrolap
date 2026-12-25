//! 多节点内部编排入口（S1-E3）：`RoleSet::metadata_only()` 与 `RoleSet::compute_only()`。
//!
//! 定位（`docs/design/phase1-batch6-slices.md` §3）：
//! - 单机默认 `ferrolapd --config` 路径保持不变，不新增用户可见配置键。
//! - 本模块提供内部多进程 / 多节点编排原语：
//!   1. [`MetadataNodeHandle`] / [`MetadataCluster`]：以 `RoleSet::metadata_only()`
//!      启动 Raft 元数据集群并提供 [`MetaClient`] 与 [`NodeRegistry`]；
//!   2. [`ComputeNodeHandle`]：以 `RoleSet::compute_only()` 启动独立计算节点，先自检共享
//!      `ObjectStore` 可读写，通过后启动 [`FragmentControlServerHandle`]（20 MiB 编解码上限），
//!      向 `NodeRegistry` 注册（`Joining -> Active`）并按 `TTL / 3` 周期续期租约；
//!      S1-E4 阶段 B：同时启动 [`FlightExchangeServerHandle`]，把实际监听地址写入 `NodeAddrs::flight`；
//!      正常退出主动 `lease_revoke`，异常终止则等待租约到期由 `NodeRegistry` 自动摘除；
//!   3. [`ClusterQueryCoordinator`]：读取 `NodeRegistry` 活跃计算节点集合，经
//!      [`GrpcFragmentDispatcher`] 下发分布式查询；无活跃计算节点或算子不支持时静默回退单机
//!      并记录 [`DistributedPathStats`]。

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ferrolap_catalog::{
    BuildInfo, DEFAULT_NODE_LEASE_TTL, LeaseId, MetaStore, NodeAddrs, NodeInfo, NodeRegistry,
    NodeResources, RoleSet,
};
use ferrolap_common::{Config, Error, NodeId, QueryId, Result};
use ferrolap_meta_raft::{
    MetaClient, MetaNode, NodeAddrs as RaftNodeAddrs, start_three_node_cluster,
};
use ferrolap_protocol::QueryOutput;
use ferrolap_session::distributed::{
    CancellationToken, ComputeExecutor, FlightExchangeServerHandle, FragmentControlServerHandle,
    GrpcFragmentDispatcher, RemoteJoinResult, RemoteSqlResult, SegmentBatchReader,
    SharedObjectStore, execute_distributed_hash_join_on_nodes, execute_distributed_sql_on_nodes,
    is_select_sql,
};
use ferrolap_session::{DistributedPathStats, Engine};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStoreExt, PutPayload};
use tokio::task::JoinHandle;

use crate::open_columnar_engine;

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

/// 单个 `RoleSet::metadata_only()` 元数据节点句柄。
pub struct MetadataNodeHandle {
    node: MetaNode,
}

impl MetadataNodeHandle {
    /// 启动单个 Raft 元数据节点（默认绑定 `127.0.0.1:0`）。
    pub async fn start(
        id: u64,
        data_dir: impl AsRef<Path>,
        addrs: RaftNodeAddrs,
        bind: Option<SocketAddr>,
    ) -> Result<Self> {
        let node = MetaNode::start_on(id, data_dir, addrs, bind)
            .await
            .map_err(|err| Error::internal(format!("start metadata node {id}: {err}")))?;
        Ok(Self { node })
    }

    /// 节点角色集合（固定为 [`RoleSet::metadata_only`]）。
    pub const fn roles(&self) -> RoleSet {
        RoleSet::metadata_only()
    }

    /// Raft 节点 ID。
    pub fn id(&self) -> u64 {
        self.node.id
    }

    /// 控制面 / Raft 监听地址（`host:port`）。
    pub fn addr(&self) -> &str {
        &self.node.addr
    }

    /// 优雅关闭该元数据节点。
    pub async fn shutdown(self) {
        let _ = self.node.shutdown().await;
    }
}

/// 3 节点 `RoleSet::metadata_only()` Raft 元数据集群句柄。
pub struct MetadataCluster {
    nodes: Vec<MetaNode>,
}

impl MetadataCluster {
    /// 在 `data_dir` 下启动 3 节点回环 Raft 元数据集群并等待选主完成。
    pub async fn start_three_node(data_dir: impl AsRef<Path>) -> Result<Self> {
        let nodes = start_three_node_cluster(data_dir.as_ref())
            .await
            .map_err(|err| Error::internal(format!("start 3-node metadata cluster: {err}")))?;
        Ok(Self {
            nodes: nodes.into(),
        })
    }

    /// 集群中元数据节点的角色集合（固定为 [`RoleSet::metadata_only`]）。
    pub const fn roles(&self) -> RoleSet {
        RoleSet::metadata_only()
    }

    /// 所有元数据节点的监听地址列表。
    pub fn endpoints(&self) -> Vec<String> {
        self.nodes.iter().map(|n| n.addr.clone()).collect()
    }

    /// 构造指向本集群的 [`MetaClient`]。
    pub fn meta_client(&self) -> Arc<MetaClient> {
        Arc::new(MetaClient::new(self.endpoints()))
    }

    /// 构造基于本集群的 [`NodeRegistry`]。
    pub fn node_registry(&self) -> NodeRegistry<MetaClient> {
        NodeRegistry::new(self.meta_client())
    }

    /// 优雅关闭全部元数据节点。
    pub async fn shutdown(self) {
        for node in self.nodes {
            let _ = node.shutdown().await;
        }
    }
}

/// 独立 `RoleSet::compute_only()` 计算节点启动参数。
pub struct ComputeNodeConfig {
    /// Raft 元数据集群地址列表（`host:port`）。
    pub meta_endpoints: Vec<String>,
    /// 共享对象存储（计算节点只访问共享对象存储，执行路径不持有 MetaStore）。
    pub shared_store: SharedObjectStore,
    /// 可选自定义段读取器（为空时使用默认 [`ferrolap_session::distributed::ObjectStoreSegmentReader`]）。
    pub reader: Option<Arc<dyn SegmentBatchReader>>,
    /// 节点成员租约 TTL（默认 [`DEFAULT_NODE_LEASE_TTL`]）。
    pub lease_ttl: Duration,
    /// 控制面 gRPC 绑定地址（为空时使用 `127.0.0.1:0`）。
    pub bind_addr: Option<SocketAddr>,
    /// Flight 数据面绑定地址（为空时使用 `127.0.0.1:0`）。内部编排参数，不对应配置键。
    pub flight_bind_addr: Option<SocketAddr>,
    /// 计算组名称（阶段 1 默认 `"default"`）。
    pub compute_group: String,
}

impl ComputeNodeConfig {
    /// 使用默认租约 TTL、随机回环端口与 `"default"` 计算组构造配置。
    pub fn new(meta_endpoints: Vec<String>, shared_store: SharedObjectStore) -> Self {
        Self {
            meta_endpoints,
            shared_store,
            reader: None,
            lease_ttl: DEFAULT_NODE_LEASE_TTL,
            bind_addr: None,
            flight_bind_addr: None,
            compute_group: "default".into(),
        }
    }
}

/// 运行中的 `RoleSet::compute_only()` 计算节点句柄。
pub struct ComputeNodeHandle {
    node_id: NodeId,
    started_ms: u64,
    lease_id: LeaseId,
    registry: NodeRegistry<MetaClient>,
    control_server: Option<FragmentControlServerHandle>,
    flight_server: Option<FlightExchangeServerHandle>,
    flight_addr: String,
    heartbeat_cancel: CancellationToken,
    heartbeat_join: Option<JoinHandle<()>>,
}

impl ComputeNodeHandle {
    /// 启动独立计算节点：
    /// 1. 自检共享对象存储可读写（写入、校验并清理探测对象）；
    /// 2. 启动 [`FragmentControlServerHandle`]（20 MiB 编解码上限）；
    /// 3. 经 [`MetaClient`] + [`NodeRegistry`] 注册 `Joining -> Active`；
    /// 4. 拉起 `TTL / 3` 周期的心跳租约续期循环。
    pub async fn start(config: ComputeNodeConfig) -> Result<Self> {
        probe_shared_object_store(&config.shared_store).await?;

        let meta_client = Arc::new(MetaClient::new(config.meta_endpoints));
        let registry = NodeRegistry::new(Arc::clone(&meta_client));
        let node_id = registry.allocate_node_id().await?;
        let started_ms = now_epoch_ms();

        let label = format!("compute-{}", node_id.0);
        let executor = match config.reader {
            Some(reader) => ComputeExecutor::with_reader(label, config.shared_store, reader),
            None => ComputeExecutor::new(label, config.shared_store),
        };
        let flight_bind = config
            .flight_bind_addr
            .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0)));
        let flight_server = FlightExchangeServerHandle::bind(flight_bind).await?;
        let flight_addr = flight_server.endpoint();
        let control_server = FragmentControlServerHandle::start_on_with_flight(
            Arc::new(executor),
            config.bind_addr,
            Some((flight_server.service().clone(), flight_addr.clone())),
        )
        .await?;
        let rpc_addr = control_server.addr().to_string();

        let info = NodeInfo::joining(
            node_id,
            started_ms,
            RoleSet::compute_only(),
            config.compute_group,
            NodeAddrs {
                rpc: rpc_addr,
                flight: flight_addr.clone(),
                mysql: String::new(),
                http: String::new(),
            },
            NodeResources::default(),
            "",
            BuildInfo {
                version: env!("CARGO_PKG_VERSION").into(),
                git_sha: String::new(),
            },
        );
        let lease = registry.register(info, config.lease_ttl).await?;
        registry.mark_active(node_id, started_ms, lease.id).await?;

        let heartbeat_cancel = CancellationToken::new();
        let interval = (config.lease_ttl / 3).max(Duration::from_millis(20));
        let hb_registry = NodeRegistry::new(meta_client);
        let hb_lease = lease.id;
        let hb_cancel = heartbeat_cancel.clone();
        let heartbeat_join = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = hb_cancel.cancelled() => break,
                    _ = tokio::time::sleep(interval) => {
                        let _ = hb_registry.keep_alive(hb_lease).await;
                    }
                }
            }
        });

        Ok(Self {
            node_id,
            started_ms,
            lease_id: lease.id,
            registry,
            control_server: Some(control_server),
            flight_server: Some(flight_server),
            flight_addr,
            heartbeat_cancel,
            heartbeat_join: Some(heartbeat_join),
        })
    }

    /// 节点角色集合（固定为 [`RoleSet::compute_only`]）。
    pub const fn roles(&self) -> RoleSet {
        RoleSet::compute_only()
    }

    /// 分配到的节点 ID。
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// 启动世代时间戳（毫秒）。
    pub fn started_ms(&self) -> u64 {
        self.started_ms
    }

    /// 成员租约 ID。
    pub fn lease_id(&self) -> LeaseId {
        self.lease_id
    }

    /// Flight 数据面监听地址（`host:port`），与注册到 `NodeAddrs::flight` 的值一致。
    pub fn flight_addr(&self) -> &str {
        &self.flight_addr
    }

    /// 本节点 Flight 数据面服务（用于诊断注册表状态）。
    pub fn flight_service(&self) -> Option<&ferrolap_session::distributed::FlightExchangeService> {
        self.flight_server
            .as_ref()
            .map(FlightExchangeServerHandle::service)
    }

    /// 控制面 gRPC 监听地址（`host:port`）。
    pub fn rpc_addr(&self) -> &str {
        self.control_server
            .as_ref()
            .map_or("", FragmentControlServerHandle::addr)
    }

    /// 正常退出：停止续期循环、主动 `lease_revoke`，并关闭控制面 gRPC 服务。
    pub async fn shutdown_graceful(mut self) -> Result<()> {
        self.heartbeat_cancel.cancel();
        if let Some(join) = self.heartbeat_join.take() {
            let _ = join.await;
        }
        let revoke_res = self.registry.revoke(self.lease_id).await;
        if let Some(server) = self.control_server.take() {
            server.shutdown().await;
        }
        if let Some(server) = self.flight_server.take() {
            let _ = server.shutdown().await;
        }
        revoke_res
    }

    /// 模拟异常终止（如被 kill）：直接中止续期循环并关闭 gRPC 服务，不调用 `lease_revoke`，
    /// 由租约 TTL 到期后自动从 `NodeRegistry` 不可见。
    pub async fn kill_ungraceful(mut self) {
        self.heartbeat_cancel.cancel();
        if let Some(join) = self.heartbeat_join.take() {
            join.abort();
            let _ = join.await;
        }
        if let Some(server) = self.control_server.take() {
            server.shutdown().await;
        }
        if let Some(server) = self.flight_server.take() {
            let _ = server.shutdown().await;
        }
    }
}

impl Drop for ComputeNodeHandle {
    fn drop(&mut self) {
        self.heartbeat_cancel.cancel();
        if let Some(join) = self.heartbeat_join.take() {
            join.abort();
        }
    }
}

/// 自检共享对象存储可读写（写入探测对象 -> 读回校验 -> 删除清理）。
async fn probe_shared_object_store(store: &SharedObjectStore) -> Result<()> {
    static PROBE_SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
    let probe_path = ObjectPath::from(format!(
        ".ferrolap-node-probe/probe-{}-{seq}",
        now_epoch_ms()
    ));
    let payload = b"ferrolap-compute-probe";
    store
        .put(&probe_path, PutPayload::from(&payload[..]))
        .await
        .map_err(|err| Error::internal(format!("shared object store probe write failed: {err}")))?;
    let got = store
        .get(&probe_path)
        .await
        .map_err(|err| Error::internal(format!("shared object store probe get failed: {err}")))?
        .bytes()
        .await
        .map_err(|err| Error::internal(format!("shared object store probe bytes failed: {err}")))?;
    let _ = store.delete(&probe_path).await;
    if got.as_ref() != payload {
        return Err(Error::internal(
            "shared object store probe payload mismatch",
        ));
    }
    Ok(())
}

/// 多节点编排查询输出。
pub enum ClusterSqlOutput {
    /// 经 [`GrpcFragmentDispatcher`] 在活跃计算节点上执行完成。
    Distributed(RemoteSqlResult),
    /// 经协调侧单机引擎执行完成（DDL/DML，或无活跃计算节点 / 不支持算子时的静默回退）。
    Standalone(QueryOutput),
}

/// 多节点编排查询协调入口：按 `NodeRegistry` 活跃计算节点集合分发查询。
pub struct ClusterQueryCoordinator {
    engine: Arc<Engine>,
    meta_client: Arc<MetaClient>,
    registry: NodeRegistry<MetaClient>,
    shared_store: SharedObjectStore,
    default_db: String,
    path_stats: Arc<DistributedPathStats>,
    next_query_id: AtomicU64,
}

impl ClusterQueryCoordinator {
    /// 在 Raft [`MetaClient`] 与共享 `ObjectStore` 上组装多节点查询协调器。
    pub fn open(
        config: &Config,
        meta_client: Arc<MetaClient>,
        shared_store: SharedObjectStore,
        default_db: impl Into<String>,
    ) -> Result<Self> {
        let meta_dyn: Arc<dyn MetaStore> = meta_client.clone();
        let engine = Arc::new(open_columnar_engine(
            config,
            meta_dyn,
            Arc::clone(&shared_store),
        )?);
        let registry = NodeRegistry::new(Arc::clone(&meta_client));
        Ok(Self {
            engine,
            meta_client,
            registry,
            shared_store,
            default_db: default_db.into(),
            path_stats: Arc::new(DistributedPathStats::new()),
            next_query_id: AtomicU64::new(1),
        })
    }

    /// 底层单机引擎句柄（用于 DDL/DML 或与单机结果逐行对比）。
    pub fn engine(&self) -> &Arc<Engine> {
        &self.engine
    }

    /// 节点注册表句柄。
    pub fn registry(&self) -> &NodeRegistry<MetaClient> {
        &self.registry
    }

    /// 分布式路径与回退计数器。
    pub fn path_stats(&self) -> &Arc<DistributedPathStats> {
        &self.path_stats
    }

    /// 在活跃计算节点上执行两表 Int64 等值 Hash Join，数据面经 `NodeAddrs::flight` 传输
    /// （S1-E4 阶段 B）。SQL 文本中的 JOIN 仍按既有规则回退单机。
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_distributed_hash_join(
        &self,
        left_table: &str,
        right_table: &str,
        left_key: &str,
        right_key: &str,
    ) -> Result<RemoteJoinResult> {
        let active_nodes = self.registry.list_active_compute_nodes().await?;
        let dispatcher = GrpcFragmentDispatcher::from_node_infos(&active_nodes);
        let qid = QueryId(self.next_query_id.fetch_add(1, Ordering::SeqCst));
        execute_distributed_hash_join_on_nodes(
            left_table,
            right_table,
            left_key,
            right_key,
            &self.default_db,
            &self.meta_client,
            &self.shared_store,
            &active_nodes,
            &dispatcher,
            qid,
        )
        .await
    }

    /// 强制走单机路径执行 SQL（供验收测试与分布式结果对比）。
    pub async fn execute_standalone(&self, sql: &str) -> Result<QueryOutput> {
        self.engine.execute_sql(sql).await
    }

    /// 按 `NodeRegistry` 活跃计算节点集合执行 SQL：
    /// - `SELECT` 且活跃计算节点非空、在分布式子集内：走 [`GrpcFragmentDispatcher`]；
    /// - 活跃计算节点为空：静默回退单机并累加 `fallback_no_nodes`；
    /// - 不在分布式子集的 `SELECT`：静默回退单机并累加 `fallback_unsupported`；
    /// - 非 `SELECT`（DDL / DML）：直接走单机引擎。
    pub async fn execute_sql(&self, sql: &str) -> Result<ClusterSqlOutput> {
        if !is_select_sql(sql) {
            let out = self.engine.execute_sql(sql).await?;
            return Ok(ClusterSqlOutput::Standalone(out));
        }

        let active_nodes = self.registry.list_active_compute_nodes().await?;
        if active_nodes.is_empty() {
            self.path_stats
                .fallback_no_nodes
                .fetch_add(1, Ordering::SeqCst);
            let out = self.engine.execute_sql(sql).await?;
            return Ok(ClusterSqlOutput::Standalone(out));
        }

        let dispatcher = GrpcFragmentDispatcher::from_node_infos(&active_nodes);
        let qid = QueryId(self.next_query_id.fetch_add(1, Ordering::SeqCst));

        match execute_distributed_sql_on_nodes(
            sql,
            &self.default_db,
            &self.meta_client,
            &self.shared_store,
            &active_nodes,
            &dispatcher,
            qid,
        )
        .await?
        {
            Some(result) => {
                self.path_stats
                    .distributed_ok
                    .fetch_add(1, Ordering::SeqCst);
                Ok(ClusterSqlOutput::Distributed(result))
            }
            None => {
                self.path_stats
                    .fallback_unsupported
                    .fetch_add(1, Ordering::SeqCst);
                let out = self.engine.execute_sql(sql).await?;
                Ok(ClusterSqlOutput::Standalone(out))
            }
        }
    }
}
