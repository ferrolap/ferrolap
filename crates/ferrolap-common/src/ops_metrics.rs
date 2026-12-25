//! 连接、查询、导入与 Compaction 计数。
//!
//! `/metrics` 只读这些原子量，不加载 Snapshot。已有的缓存、表头和 GC 系列
//! 仍由 `ferrolap-http` 按原样渲染。本模块新增的系列名在 M6 冻结：
//! counter 以 `_total` 结尾，时间用 `_seconds`，并写 `# TYPE`。
//!
//! 导入系列沿用接入设计 §14.1 的 `ferrolap_load_*` 与 `job_kind`，只冻结
//! `stream_load` / `insert` / `files`。Compaction 用 `ferrolap_compaction_*`，
//! 标签 `kind` 为 `data` 或 `manifest_merge`。

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use crate::{AlreadyExistsTarget, ErrorKind};

/// 接受连接的前端。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireProtocol {
    /// MySQL 协议端口。
    Mysql,
    /// HTTP 端口。
    Http,
}

const PROTOCOLS: [WireProtocol; 2] = [WireProtocol::Mysql, WireProtocol::Http];

/// 拒绝连接的原因。枚举是封闭的。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    /// 认证失败。
    AccessDenied,
    /// 连接数达到上限。
    Limit,
    /// 进程正在关闭，不再接受连接。
    Closing,
    /// 握手或请求无法解析。
    Invalid,
}

const REJECT_REASONS: [RejectReason; 4] = [
    RejectReason::AccessDenied,
    RejectReason::Limit,
    RejectReason::Closing,
    RejectReason::Invalid,
];

/// 查询语句类别。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StmtKind {
    /// `SELECT` 及查询形态。
    Select,
    /// `INSERT`。
    Insert,
    /// DDL。
    Ddl,
    /// 其余语句。
    Other,
}

const STMT_KINDS: [StmtKind; 4] = [
    StmtKind::Select,
    StmtKind::Insert,
    StmtKind::Ddl,
    StmtKind::Other,
];

/// `ferrolap_queries_total` 的 `status`。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryStatus {
    /// 语句成功。
    Ok,
    /// 语句失败。
    Error,
    /// 语句被取消。
    Cancelled,
    /// 语句超时。
    Timeout,
}

const QUERY_STATUSES: [QueryStatus; 4] = [
    QueryStatus::Ok,
    QueryStatus::Error,
    QueryStatus::Cancelled,
    QueryStatus::Timeout,
];

/// 导入作业。取值与接入设计 §14.1 的 `job_kind` 一致。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadJob {
    /// HTTP Stream Load。
    StreamLoad,
    /// SQL `INSERT`。
    Insert,
    /// `FILES()`。
    Files,
}

const LOAD_JOBS: [LoadJob; 3] = [LoadJob::StreamLoad, LoadJob::Insert, LoadJob::Files];

/// `ferrolap_load_requests_total` 的 `status`。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadStatus {
    /// 成功。
    Success,
    /// 失败。
    Fail,
    /// HTTP `Label Already Exists`。
    LabelExists,
    /// 资源不足。
    ResourceExhausted,
}

const LOAD_STATUSES: [LoadStatus; 4] = [
    LoadStatus::Success,
    LoadStatus::Fail,
    LoadStatus::LabelExists,
    LoadStatus::ResourceExhausted,
];

/// `ferrolap_load_duration_seconds` 的 `phase`。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadPhase {
    /// 读请求体或源数据。
    Read,
    /// 写入。
    Write,
    /// 提交。
    Commit,
}

const LOAD_PHASES: [LoadPhase; 3] = [LoadPhase::Read, LoadPhase::Write, LoadPhase::Commit];

/// Compaction 家族的 `kind`。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionKind {
    /// 数据文件合并。
    Data,
    /// Manifest 合并。
    ManifestMerge,
}

const COMPACTION_KINDS: [CompactionKind; 2] = [CompactionKind::Data, CompactionKind::ManifestMerge];

/// Compaction 请求结果。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionStatus {
    /// 已启动，调用方不等待结束。
    Started,
    /// 该表已有任务，本次没有再启动。
    AlreadyRunning,
    /// 任务完成。
    Success,
    /// 没有启动或执行失败。
    Fail,
}

const COMPACTION_STATUSES: [CompactionStatus; 4] = [
    CompactionStatus::Started,
    CompactionStatus::AlreadyRunning,
    CompactionStatus::Success,
    CompactionStatus::Fail,
];

/// 查询耗时直方图上界（秒）。含 120 与 600，不含更长的导入超时。
const QUERY_BOUNDS_NANOS: [u64; 16] = [
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    2_500_000_000,
    5_000_000_000,
    10_000_000_000,
    30_000_000_000,
    60_000_000_000,
    120_000_000_000,
    300_000_000_000,
    600_000_000_000,
];

const QUERY_BOUND_LABELS: [&str; 16] = [
    "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30", "60",
    "120", "300", "600",
];

struct HistogramSample {
    buckets: [u64; QUERY_BOUNDS_NANOS.len()],
    sum_nanos: u64,
    count: u64,
}

/// 桶、sum 与 count 放在同一把锁里，一次刮取读到同一次更新后的快照。
struct Histogram {
    inner: Mutex<HistogramSample>,
}

impl Histogram {
    fn new() -> Self {
        Self {
            inner: Mutex::new(HistogramSample {
                buckets: [0; QUERY_BOUNDS_NANOS.len()],
                sum_nanos: 0,
                count: 0,
            }),
        }
    }

    fn observe(&self, elapsed: Duration) {
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        let mut sample = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        sample.count = sample.count.saturating_add(1);
        sample.sum_nanos = sample.sum_nanos.saturating_add(nanos);
        for (bucket, bound) in sample.buckets.iter_mut().zip(QUERY_BOUNDS_NANOS) {
            if nanos <= bound {
                *bucket = bucket.saturating_add(1);
            }
        }
    }

    fn snapshot(&self) -> HistogramSample {
        let sample = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        HistogramSample {
            buckets: sample.buckets,
            sum_nanos: sample.sum_nanos,
            count: sample.count,
        }
    }
}

fn zeros<const N: usize>() -> [AtomicU64; N] {
    std::array::from_fn(|_| AtomicU64::new(0))
}

/// 进程级运维计数。
pub struct OpsMetrics {
    connections: [AtomicU64; PROTOCOLS.len()],
    accepted: [AtomicU64; PROTOCOLS.len()],
    rejected: [[AtomicU64; REJECT_REASONS.len()]; PROTOCOLS.len()],
    queries: [[[AtomicU64; QUERY_STATUSES.len()]; STMT_KINDS.len()]; PROTOCOLS.len()],
    query_duration: [Histogram; STMT_KINDS.len()],
    load_requests: [[AtomicU64; LOAD_STATUSES.len()]; LOAD_JOBS.len()],
    load_rows: [AtomicU64; LOAD_JOBS.len()],
    load_filtered_rows: [AtomicU64; LOAD_JOBS.len()],
    load_null_converted_rows: [AtomicU64; LOAD_JOBS.len()],
    load_bytes: [AtomicU64; LOAD_JOBS.len()],
    load_in_flight: [AtomicU64; LOAD_JOBS.len()],
    load_duration: [[Histogram; LOAD_PHASES.len()]; LOAD_JOBS.len()],
    timeout_clamped: AtomicU64,
    compaction_requests: [[AtomicU64; COMPACTION_STATUSES.len()]; COMPACTION_KINDS.len()],
    compaction_in_flight: [AtomicU64; COMPACTION_KINDS.len()],
    /// M9-6B：Iceberg manifest 级裁剪计数（manifests_total, manifests_pruned）。
    iceberg_manifests: [AtomicU64; 2],
    /// M9-6B：Iceberg 数据文件级裁剪计数（files_total, files_pruned）。
    iceberg_files: [AtomicU64; 2],
    /// M9-6B：Iceberg 元数据缓存计数（hits, misses, evictions）。
    iceberg_cache: [AtomicU64; 3],
    /// S1-F4：行存 PkIndex 解码缓存命中 / 未命中计数。
    row_pk_index_cache: [AtomicU64; 2],
    /// S1-F4：行存 RowSegment 页缓存命中 / 未命中计数。
    row_page_cache: [AtomicU64; 2],
    /// S1-F4：行存缓存 gauge（pk_entries, pk_capacity, page_entries, page_capacity）。
    row_cache_gauges: [AtomicU64; 4],
    /// S1-C4：Raft 元数据节点角色（[`META_RAFT_ROLES`] 下标；`META_RAFT_ROLE_UNSET` 表示尚未发布）。
    meta_raft_role: AtomicU64,
    /// S1-C4：Raft 元数据 gauge（current_term, last_applied_index, voters, learners）。
    meta_raft_gauges: [AtomicU64; 4],
    /// S1-C4：`MetaClient::watch` 成功重连次数。
    meta_raft_watch_reconnects: AtomicU64,
    /// S1-C4：保护角色与 gauge 作为一组写入和读取，避免 render 看到新旧混合的状态。
    meta_raft_status_lock: Mutex<()>,
}

/// S1-C4：`ferrolap_meta_raft_role` 的 `role` 标签取值，顺序固定。
pub const META_RAFT_ROLES: [&str; 5] = ["leader", "follower", "learner", "candidate", "shutdown"];

const META_RAFT_ROLE_UNSET: u64 = u64::MAX;

impl OpsMetrics {
    /// 全部为零。
    pub fn new() -> Self {
        Self {
            connections: zeros(),
            accepted: zeros(),
            rejected: std::array::from_fn(|_| zeros()),
            queries: std::array::from_fn(|_| std::array::from_fn(|_| zeros())),
            query_duration: std::array::from_fn(|_| Histogram::new()),
            load_requests: std::array::from_fn(|_| zeros()),
            load_rows: zeros(),
            load_filtered_rows: zeros(),
            load_null_converted_rows: zeros(),
            load_bytes: zeros(),
            load_in_flight: zeros(),
            load_duration: std::array::from_fn(|_| std::array::from_fn(|_| Histogram::new())),
            timeout_clamped: AtomicU64::new(0),
            compaction_requests: std::array::from_fn(|_| zeros()),
            compaction_in_flight: zeros(),
            iceberg_manifests: zeros(),
            iceberg_files: zeros(),
            iceberg_cache: zeros(),
            row_pk_index_cache: zeros(),
            row_page_cache: zeros(),
            row_cache_gauges: zeros(),
            meta_raft_role: AtomicU64::new(META_RAFT_ROLE_UNSET),
            meta_raft_gauges: zeros(),
            meta_raft_watch_reconnects: AtomicU64::new(0),
            meta_raft_status_lock: Mutex::new(()),
        }
    }

    /// 接受一条连接，当前连接数加一。
    pub fn connection_accepted(&self, protocol: WireProtocol) {
        self.accepted[protocol.index()].fetch_add(1, Ordering::Relaxed);
        self.connections[protocol.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// 连接结束，当前连接数减一，不低于零。
    pub fn connection_closed(&self, protocol: WireProtocol) {
        saturating_dec(&self.connections[protocol.index()]);
    }

    /// 拒绝一条连接。
    pub fn connection_rejected(&self, protocol: WireProtocol, reason: RejectReason) {
        self.rejected[protocol.index()][reason.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// 记一次已结束的语句。QPS 由采集端对 `ferrolap_queries_total` 做 `rate()`。
    pub fn record_query(
        &self,
        protocol: WireProtocol,
        kind: StmtKind,
        status: QueryStatus,
        elapsed: Duration,
    ) {
        self.queries[protocol.index()][kind.index()][status.index()]
            .fetch_add(1, Ordering::Relaxed);
        self.query_duration[kind.index()].observe(elapsed);
    }

    /// 把语句结果收成查询状态。
    pub fn query_status(kind: &ErrorKind) -> QueryStatus {
        match kind {
            ErrorKind::Cancelled => QueryStatus::Cancelled,
            ErrorKind::Timeout => QueryStatus::Timeout,
            _ => QueryStatus::Error,
        }
    }

    /// 记一次导入请求的终态。
    pub fn record_load_request(&self, job: LoadJob, status: LoadStatus) {
        self.load_requests[job.index()][status.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// 累加已知的导入行数与字节。
    pub fn add_load_volume(
        &self,
        job: LoadJob,
        total_rows: u64,
        filtered_rows: u64,
        null_converted_rows: u64,
        bytes: u64,
    ) {
        let index = job.index();
        self.load_rows[index].fetch_add(total_rows, Ordering::Relaxed);
        self.load_filtered_rows[index].fetch_add(filtered_rows, Ordering::Relaxed);
        self.load_null_converted_rows[index].fetch_add(null_converted_rows, Ordering::Relaxed);
        self.load_bytes[index].fetch_add(bytes, Ordering::Relaxed);
    }

    /// 导入开始。必须与 [`Self::load_finished`] 成对。
    pub fn load_started(&self, job: LoadJob) {
        self.load_in_flight[job.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// 导入结束。
    pub fn load_finished(&self, job: LoadJob) {
        saturating_dec(&self.load_in_flight[job.index()]);
    }

    /// 记一个导入阶段的耗时。
    pub fn record_load_phase(&self, job: LoadJob, phase: LoadPhase, elapsed: Duration) {
        self.load_duration[job.index()][phase.index()].observe(elapsed);
    }

    /// `timeout` 被截到上限。
    pub fn record_timeout_clamped(&self) {
        self.timeout_clamped.fetch_add(1, Ordering::Relaxed);
    }

    /// 记一次 Compaction 或 Manifest 合并的立即结果。
    pub fn record_compaction(&self, kind: CompactionKind, status: CompactionStatus) {
        self.compaction_requests[kind.index()][status.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// Compaction 或 Manifest 合并开始运行。
    pub fn compaction_started(&self, kind: CompactionKind) {
        self.compaction_in_flight[kind.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// Compaction 或 Manifest 合并结束。
    pub fn compaction_finished(&self, kind: CompactionKind) {
        saturating_dec(&self.compaction_in_flight[kind.index()]);
    }

    /// M9-6B：累加一次 Iceberg 外部表扫描的 manifest / 文件级裁剪计数。
    pub fn record_iceberg_prune(
        &self,
        manifests_total: u64,
        manifests_pruned: u64,
        files_total: u64,
        files_pruned: u64,
    ) {
        self.iceberg_manifests[0].fetch_add(manifests_total, Ordering::Relaxed);
        self.iceberg_manifests[1].fetch_add(manifests_pruned, Ordering::Relaxed);
        self.iceberg_files[0].fetch_add(files_total, Ordering::Relaxed);
        self.iceberg_files[1].fetch_add(files_pruned, Ordering::Relaxed);
    }

    /// M9-6B：记一次 Iceberg 元数据缓存命中。
    pub fn record_iceberg_cache_hit(&self) {
        self.iceberg_cache[0].fetch_add(1, Ordering::Relaxed);
    }

    /// M9-6B：记一次 Iceberg 元数据缓存未命中（含表位置缓存 TTL 过期）。
    pub fn record_iceberg_cache_miss(&self) {
        self.iceberg_cache[1].fetch_add(1, Ordering::Relaxed);
    }

    /// M9-6B：累加 Iceberg 元数据缓存因容量上限被淘汰的条目数。
    pub fn add_iceberg_cache_evictions(&self, count: u64) {
        self.iceberg_cache[2].fetch_add(count, Ordering::Relaxed);
    }

    /// M9-6B：Iceberg 指标快照，依次为 manifests_total、manifests_pruned、
    /// files_total、files_pruned、cache_hits、cache_misses、cache_evictions。
    pub fn iceberg_snapshot(&self) -> [u64; 7] {
        [
            self.iceberg_manifests[0].load(Ordering::Relaxed),
            self.iceberg_manifests[1].load(Ordering::Relaxed),
            self.iceberg_files[0].load(Ordering::Relaxed),
            self.iceberg_files[1].load(Ordering::Relaxed),
            self.iceberg_cache[0].load(Ordering::Relaxed),
            self.iceberg_cache[1].load(Ordering::Relaxed),
            self.iceberg_cache[2].load(Ordering::Relaxed),
        ]
    }

    /// S1-F4：记一次行存 PkIndex 解码缓存命中。
    pub fn record_row_pk_index_cache_hit(&self) {
        self.row_pk_index_cache[0].fetch_add(1, Ordering::Relaxed);
    }

    /// S1-F4：记一次行存 PkIndex 解码缓存未命中。
    pub fn record_row_pk_index_cache_miss(&self) {
        self.row_pk_index_cache[1].fetch_add(1, Ordering::Relaxed);
    }

    /// S1-F4：记一次行存 RowSegment 页缓存命中。
    pub fn record_row_page_cache_hit(&self) {
        self.row_page_cache[0].fetch_add(1, Ordering::Relaxed);
    }

    /// S1-F4：记一次行存 RowSegment 页缓存未命中。
    pub fn record_row_page_cache_miss(&self) {
        self.row_page_cache[1].fetch_add(1, Ordering::Relaxed);
    }

    /// S1-F4：设置行存缓存条目数与容量 gauge。
    pub fn set_row_cache_gauges(
        &self,
        pk_entries: u64,
        pk_capacity: u64,
        page_entries: u64,
        page_capacity: u64,
    ) {
        for (slot, value) in
            self.row_cache_gauges
                .iter()
                .zip([pk_entries, pk_capacity, page_entries, page_capacity])
        {
            slot.store(value, Ordering::Relaxed);
        }
    }

    /// S1-F4：行存缓存指标快照，依次为 PkIndex 命中、未命中、条目数、容量，
    /// 页命中、未命中、条目数、容量。
    pub fn row_cache_snapshot(&self) -> [u64; 8] {
        [
            self.row_pk_index_cache[0].load(Ordering::Relaxed),
            self.row_pk_index_cache[1].load(Ordering::Relaxed),
            self.row_cache_gauges[0].load(Ordering::Relaxed),
            self.row_cache_gauges[1].load(Ordering::Relaxed),
            self.row_page_cache[0].load(Ordering::Relaxed),
            self.row_page_cache[1].load(Ordering::Relaxed),
            self.row_cache_gauges[2].load(Ordering::Relaxed),
            self.row_cache_gauges[3].load(Ordering::Relaxed),
        ]
    }

    /// S1-C4：发布 Raft 元数据节点状态。
    ///
    /// `role` 取 [`META_RAFT_ROLES`] 之一；未知取值时所有 `role` 标签输出 0。
    /// `last_applied_index` 为 `None` 时输出 0。不改动重连计数。
    pub fn set_meta_raft_status(
        &self,
        role: &str,
        current_term: u64,
        last_applied_index: Option<u64>,
        voters: u64,
        learners: u64,
    ) {
        let role_index = META_RAFT_ROLES
            .iter()
            .position(|known| *known == role)
            .map_or(META_RAFT_ROLE_UNSET, |index| index as u64);
        let _guard = self
            .meta_raft_status_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.meta_raft_role.store(role_index, Ordering::Relaxed);
        for (slot, value) in self.meta_raft_gauges.iter().zip([
            current_term,
            last_applied_index.unwrap_or(0),
            voters,
            learners,
        ]) {
            slot.store(value, Ordering::Relaxed);
        }
    }

    /// S1-C4：记录一次 `MetaClient::watch` 成功重连。
    pub fn record_meta_raft_watch_reconnect(&self) {
        self.meta_raft_watch_reconnects
            .fetch_add(1, Ordering::Relaxed);
    }

    /// S1-C4：Raft 元数据 watch 成功重连计数。
    pub fn meta_raft_watch_reconnects(&self) -> u64 {
        self.meta_raft_watch_reconnects.load(Ordering::Relaxed)
    }

    /// Prometheus 文本。不改存储系列。
    pub fn render(&self) -> String {
        let mut text = String::new();
        push_type(&mut text, "ferrolap_connections", "gauge");
        for protocol in PROTOCOLS {
            push_labeled(
                &mut text,
                "ferrolap_connections",
                &format!("protocol=\"{}\"", protocol.as_str()),
                self.connections[protocol.index()].load(Ordering::Relaxed),
            );
        }
        push_type(&mut text, "ferrolap_connections_accepted_total", "counter");
        for protocol in PROTOCOLS {
            push_labeled(
                &mut text,
                "ferrolap_connections_accepted_total",
                &format!("protocol=\"{}\"", protocol.as_str()),
                self.accepted[protocol.index()].load(Ordering::Relaxed),
            );
        }
        push_type(&mut text, "ferrolap_connections_rejected_total", "counter");
        for protocol in PROTOCOLS {
            for reason in REJECT_REASONS {
                push_labeled(
                    &mut text,
                    "ferrolap_connections_rejected_total",
                    &format!(
                        "protocol=\"{}\",reason=\"{}\"",
                        protocol.as_str(),
                        reason.as_str()
                    ),
                    self.rejected[protocol.index()][reason.index()].load(Ordering::Relaxed),
                );
            }
        }

        push_type(&mut text, "ferrolap_queries_total", "counter");
        for protocol in PROTOCOLS {
            for kind in STMT_KINDS {
                for status in QUERY_STATUSES {
                    push_labeled(
                        &mut text,
                        "ferrolap_queries_total",
                        &format!(
                            "protocol=\"{}\",stmt_kind=\"{}\",status=\"{}\"",
                            protocol.as_str(),
                            kind.as_str(),
                            status.as_str()
                        ),
                        self.queries[protocol.index()][kind.index()][status.index()]
                            .load(Ordering::Relaxed),
                    );
                }
            }
        }
        push_type(&mut text, "ferrolap_query_duration_seconds", "histogram");
        for kind in STMT_KINDS {
            render_histogram(
                &mut text,
                "ferrolap_query_duration_seconds",
                &format!("stmt_kind=\"{}\"", kind.as_str()),
                &self.query_duration[kind.index()],
            );
        }

        push_type(&mut text, "ferrolap_load_requests_total", "counter");
        for job in LOAD_JOBS {
            for status in LOAD_STATUSES {
                push_labeled(
                    &mut text,
                    "ferrolap_load_requests_total",
                    &format!(
                        "job_kind=\"{}\",status=\"{}\"",
                        job.as_str(),
                        status.as_str()
                    ),
                    self.load_requests[job.index()][status.index()].load(Ordering::Relaxed),
                );
            }
        }
        render_job_counter(&mut text, "ferrolap_load_rows_total", &self.load_rows);
        render_job_counter(
            &mut text,
            "ferrolap_load_filtered_rows_total",
            &self.load_filtered_rows,
        );
        render_job_counter(
            &mut text,
            "ferrolap_load_null_converted_rows_total",
            &self.load_null_converted_rows,
        );
        render_job_counter(&mut text, "ferrolap_load_bytes_total", &self.load_bytes);
        push_type(&mut text, "ferrolap_load_in_flight", "gauge");
        for job in LOAD_JOBS {
            push_labeled(
                &mut text,
                "ferrolap_load_in_flight",
                &format!("job_kind=\"{}\"", job.as_str()),
                self.load_in_flight[job.index()].load(Ordering::Relaxed),
            );
        }
        push_type(&mut text, "ferrolap_load_duration_seconds", "histogram");
        for job in LOAD_JOBS {
            for phase in LOAD_PHASES {
                render_histogram(
                    &mut text,
                    "ferrolap_load_duration_seconds",
                    &format!("job_kind=\"{}\",phase=\"{}\"", job.as_str(), phase.as_str()),
                    &self.load_duration[job.index()][phase.index()],
                );
            }
        }
        push_type(&mut text, "ferrolap_load_timeout_clamped_total", "counter");
        push_sample(
            &mut text,
            "ferrolap_load_timeout_clamped_total",
            self.timeout_clamped.load(Ordering::Relaxed),
        );

        push_type(&mut text, "ferrolap_compaction_requests_total", "counter");
        for kind in COMPACTION_KINDS {
            for status in COMPACTION_STATUSES {
                push_labeled(
                    &mut text,
                    "ferrolap_compaction_requests_total",
                    &format!("kind=\"{}\",status=\"{}\"", kind.as_str(), status.as_str()),
                    self.compaction_requests[kind.index()][status.index()].load(Ordering::Relaxed),
                );
            }
        }
        push_type(&mut text, "ferrolap_compaction_in_flight", "gauge");
        for kind in COMPACTION_KINDS {
            push_labeled(
                &mut text,
                "ferrolap_compaction_in_flight",
                &format!("kind=\"{}\"", kind.as_str()),
                self.compaction_in_flight[kind.index()].load(Ordering::Relaxed),
            );
        }
        let iceberg = self.iceberg_snapshot();
        for (name, value) in [
            "ferrolap_iceberg_manifests_total",
            "ferrolap_iceberg_manifests_pruned_total",
            "ferrolap_iceberg_files_total",
            "ferrolap_iceberg_files_pruned_total",
            "ferrolap_iceberg_cache_hits_total",
            "ferrolap_iceberg_cache_misses_total",
            "ferrolap_iceberg_cache_evictions_total",
        ]
        .into_iter()
        .zip(iceberg)
        {
            push_type(&mut text, name, "counter");
            push_sample(&mut text, name, value);
        }
        let row = self.row_cache_snapshot();
        for ((name, ty), value) in [
            ("ferrolap_row_pk_index_cache_hits_total", "counter"),
            ("ferrolap_row_pk_index_cache_misses_total", "counter"),
            ("ferrolap_row_pk_index_cache_entries", "gauge"),
            ("ferrolap_row_pk_index_cache_capacity", "gauge"),
            ("ferrolap_row_page_cache_hits_total", "counter"),
            ("ferrolap_row_page_cache_misses_total", "counter"),
            ("ferrolap_row_page_cache_entries", "gauge"),
            ("ferrolap_row_page_cache_capacity", "gauge"),
        ]
        .into_iter()
        .zip(row)
        {
            push_type(&mut text, name, ty);
            push_sample(&mut text, name, value);
        }
        let _raft_guard = self
            .meta_raft_status_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let role_index = self.meta_raft_role.load(Ordering::Relaxed);
        push_type(&mut text, "ferrolap_meta_raft_role", "gauge");
        for (index, role) in META_RAFT_ROLES.iter().enumerate() {
            push_labeled(
                &mut text,
                "ferrolap_meta_raft_role",
                &format!("role=\"{role}\""),
                u64::from(role_index == index as u64),
            );
        }
        for (name, slot) in [
            "ferrolap_meta_raft_current_term",
            "ferrolap_meta_raft_last_applied_index",
            "ferrolap_meta_raft_voters",
            "ferrolap_meta_raft_learners",
        ]
        .into_iter()
        .zip(self.meta_raft_gauges.iter())
        {
            push_type(&mut text, name, "gauge");
            push_sample(&mut text, name, slot.load(Ordering::Relaxed));
        }
        push_type(
            &mut text,
            "ferrolap_meta_raft_watch_reconnects_total",
            "counter",
        );
        push_sample(
            &mut text,
            "ferrolap_meta_raft_watch_reconnects_total",
            self.meta_raft_watch_reconnects.load(Ordering::Relaxed),
        );
        text
    }
}

impl Default for OpsMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl LoadStatus {
    fn index(self) -> usize {
        match self {
            Self::Success => 0,
            Self::Fail => 1,
            Self::LabelExists => 2,
            Self::ResourceExhausted => 3,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Fail => "fail",
            Self::LabelExists => "label_exists",
            Self::ResourceExhausted => "resource_exhausted",
        }
    }

    /// 把错误种类收成导入状态。
    pub fn from_error_kind(kind: &ErrorKind) -> Self {
        match kind {
            ErrorKind::ResourceExhausted => Self::ResourceExhausted,
            ErrorKind::AlreadyExists(AlreadyExistsTarget::Label { .. }) => Self::LabelExists,
            _ => Self::Fail,
        }
    }
}

impl WireProtocol {
    fn index(self) -> usize {
        match self {
            Self::Mysql => 0,
            Self::Http => 1,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Mysql => "mysql",
            Self::Http => "http",
        }
    }
}

impl RejectReason {
    fn index(self) -> usize {
        match self {
            Self::AccessDenied => 0,
            Self::Limit => 1,
            Self::Closing => 2,
            Self::Invalid => 3,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::AccessDenied => "access_denied",
            Self::Limit => "limit",
            Self::Closing => "closing",
            Self::Invalid => "invalid",
        }
    }
}

impl StmtKind {
    fn index(self) -> usize {
        match self {
            Self::Select => 0,
            Self::Insert => 1,
            Self::Ddl => 2,
            Self::Other => 3,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Select => "select",
            Self::Insert => "insert",
            Self::Ddl => "ddl",
            Self::Other => "other",
        }
    }
}

impl QueryStatus {
    fn index(self) -> usize {
        match self {
            Self::Ok => 0,
            Self::Error => 1,
            Self::Cancelled => 2,
            Self::Timeout => 3,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
            Self::Timeout => "timeout",
        }
    }
}

impl LoadJob {
    fn index(self) -> usize {
        match self {
            Self::StreamLoad => 0,
            Self::Insert => 1,
            Self::Files => 2,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::StreamLoad => "stream_load",
            Self::Insert => "insert",
            Self::Files => "files",
        }
    }
}

impl LoadPhase {
    fn index(self) -> usize {
        match self {
            Self::Read => 0,
            Self::Write => 1,
            Self::Commit => 2,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Commit => "commit",
        }
    }
}

impl CompactionKind {
    fn index(self) -> usize {
        match self {
            Self::Data => 0,
            Self::ManifestMerge => 1,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::ManifestMerge => "manifest_merge",
        }
    }
}

impl CompactionStatus {
    fn index(self) -> usize {
        match self {
            Self::Started => 0,
            Self::AlreadyRunning => 1,
            Self::Success => 2,
            Self::Fail => 3,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::AlreadyRunning => "already_running",
            Self::Success => "success",
            Self::Fail => "fail",
        }
    }
}

fn saturating_dec(counter: &AtomicU64) {
    let mut current = counter.load(Ordering::Relaxed);
    while current > 0 {
        match counter.compare_exchange_weak(
            current,
            current - 1,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(actual) => current = actual,
        }
    }
}

fn render_job_counter(text: &mut String, name: &str, values: &[AtomicU64; LOAD_JOBS.len()]) {
    push_type(text, name, "counter");
    for job in LOAD_JOBS {
        push_labeled(
            text,
            name,
            &format!("job_kind=\"{}\"", job.as_str()),
            values[job.index()].load(Ordering::Relaxed),
        );
    }
}

fn render_histogram(text: &mut String, name: &str, labels: &str, histogram: &Histogram) {
    let sample = histogram.snapshot();
    for (bound, bucket) in QUERY_BOUND_LABELS.iter().zip(sample.buckets) {
        text.push_str(name);
        text.push_str("_bucket{");
        text.push_str(labels);
        text.push_str(",le=\"");
        text.push_str(bound);
        text.push_str("\"} ");
        text.push_str(&bucket.to_string());
        text.push('\n');
    }
    text.push_str(name);
    text.push_str("_bucket{");
    text.push_str(labels);
    text.push_str(",le=\"+Inf\"} ");
    text.push_str(&sample.count.to_string());
    text.push('\n');
    text.push_str(name);
    text.push_str("_sum{");
    text.push_str(labels);
    text.push_str("} ");
    text.push_str(&format_seconds(sample.sum_nanos));
    text.push('\n');
    text.push_str(name);
    text.push_str("_count{");
    text.push_str(labels);
    text.push_str("} ");
    text.push_str(&sample.count.to_string());
    text.push('\n');
}

fn format_seconds(nanos: u64) -> String {
    let secs = nanos / 1_000_000_000;
    let frac = nanos % 1_000_000_000;
    if frac == 0 {
        return secs.to_string();
    }
    let mut text = format!("{secs}.{frac:09}");
    while text.ends_with('0') {
        text.pop();
    }
    text
}

fn push_type(text: &mut String, name: &str, ty: &str) {
    text.push_str("# TYPE ");
    text.push_str(name);
    text.push(' ');
    text.push_str(ty);
    text.push('\n');
}

fn push_sample(text: &mut String, name: &str, value: u64) {
    text.push_str(name);
    text.push(' ');
    text.push_str(&value.to_string());
    text.push('\n');
}

fn push_labeled(text: &mut String, name: &str, labels: &str, value: u64) {
    text.push_str(name);
    text.push('{');
    text.push_str(labels);
    text.push_str("} ");
    text.push_str(&value.to_string());
    text.push('\n');
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn new_series_stay_zero_and_move_without_storage_names() {
        let metrics = OpsMetrics::new();
        let text = metrics.render();
        assert!(text.lines().all(|line| !line.starts_with(' ')), "{text}");
        for line in [
            "# TYPE ferrolap_connections gauge",
            "ferrolap_connections{protocol=\"mysql\"} 0",
            "ferrolap_connections{protocol=\"http\"} 0",
            "ferrolap_connections_accepted_total{protocol=\"mysql\"} 0",
            "ferrolap_connections_rejected_total{protocol=\"mysql\",reason=\"limit\"} 0",
            "ferrolap_connections_rejected_total{protocol=\"http\",reason=\"access_denied\"} 0",
            "ferrolap_queries_total{protocol=\"mysql\",stmt_kind=\"select\",status=\"ok\"} 0",
            "ferrolap_query_duration_seconds_bucket{stmt_kind=\"select\",le=\"0.005\"} 0",
            "ferrolap_query_duration_seconds_bucket{stmt_kind=\"insert\",le=\"120\"} 0",
            "ferrolap_query_duration_seconds_bucket{stmt_kind=\"ddl\",le=\"600\"} 0",
            "ferrolap_query_duration_seconds_bucket{stmt_kind=\"other\",le=\"+Inf\"} 0",
            "ferrolap_load_requests_total{job_kind=\"stream_load\",status=\"success\"} 0",
            "ferrolap_load_requests_total{job_kind=\"insert\",status=\"fail\"} 0",
            "ferrolap_load_requests_total{job_kind=\"files\",status=\"label_exists\"} 0",
            "ferrolap_load_rows_total{job_kind=\"files\"} 0",
            "ferrolap_compaction_requests_total{kind=\"data\",status=\"started\"} 0",
            "ferrolap_compaction_requests_total{kind=\"manifest_merge\",status=\"success\"} 0",
            "ferrolap_compaction_in_flight{kind=\"manifest_merge\"} 0",
        ] {
            assert!(
                text.lines().any(|candidate| candidate == line),
                "{line}\n{text}"
            );
        }
        assert!(!text.contains("ferrolap_snapshot_cache"), "{text}");
        assert!(!text.contains("process_"), "{text}");
        assert!(!text.contains("ferrolap_build_info"), "{text}");
        assert!(!text.contains("job_kind=\"routine\""), "{text}");
        assert!(!text.contains("le=\"1800\""), "{text}");

        metrics.connection_accepted(WireProtocol::Http);
        metrics.connection_rejected(WireProtocol::Mysql, RejectReason::Limit);
        metrics.record_query(
            WireProtocol::Mysql,
            StmtKind::Select,
            QueryStatus::Ok,
            Duration::from_millis(20),
        );
        metrics.record_load_request(LoadJob::StreamLoad, LoadStatus::LabelExists);
        metrics.record_compaction(CompactionKind::Data, CompactionStatus::AlreadyRunning);
        metrics.compaction_started(CompactionKind::ManifestMerge);
        let text = metrics.render();
        assert!(
            text.contains("ferrolap_connections{protocol=\"http\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("ferrolap_connections_accepted_total{protocol=\"http\"} 1"),
            "{text}"
        );
        assert!(
            text.contains(
                "ferrolap_connections_rejected_total{protocol=\"mysql\",reason=\"limit\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "ferrolap_queries_total{protocol=\"mysql\",stmt_kind=\"select\",status=\"ok\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "ferrolap_query_duration_seconds_bucket{stmt_kind=\"select\",le=\"0.01\"} 0"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "ferrolap_query_duration_seconds_bucket{stmt_kind=\"select\",le=\"0.025\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "ferrolap_load_requests_total{job_kind=\"stream_load\",status=\"label_exists\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "ferrolap_compaction_requests_total{kind=\"data\",status=\"already_running\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains("ferrolap_compaction_in_flight{kind=\"manifest_merge\"} 1"),
            "{text}"
        );
        metrics.connection_closed(WireProtocol::Http);
        metrics.connection_closed(WireProtocol::Http);
        metrics.compaction_finished(CompactionKind::ManifestMerge);
        metrics.compaction_finished(CompactionKind::ManifestMerge);
        let text = metrics.render();
        assert!(
            text.contains("ferrolap_connections{protocol=\"http\"} 0"),
            "{text}"
        );
        assert!(
            text.contains("ferrolap_compaction_in_flight{kind=\"manifest_merge\"} 0"),
            "{text}"
        );
    }

    #[test]
    fn histogram_buckets_stay_consistent_with_concurrent_observations() {
        use std::sync::atomic::AtomicBool;
        use std::thread;

        let metrics = Arc::new(OpsMetrics::new());
        let stop = Arc::new(AtomicBool::new(false));
        let writers: Vec<_> = (0..4)
            .map(|seed| {
                let metrics = Arc::clone(&metrics);
                let stop = Arc::clone(&stop);
                thread::spawn(move || {
                    let mut n = seed;
                    while !stop.load(Ordering::Relaxed) {
                        metrics.record_query(
                            WireProtocol::Mysql,
                            StmtKind::Select,
                            QueryStatus::Ok,
                            Duration::from_nanos(n % 700_000_000_000),
                        );
                        n = n.wrapping_add(17);
                    }
                })
            })
            .collect();
        for _ in 0..100 {
            assert_histogram_monotonic(&metrics.render());
        }
        stop.store(true, Ordering::Relaxed);
        for writer in writers {
            writer.join().unwrap();
        }
        assert_histogram_monotonic(&metrics.render());
    }

    fn assert_histogram_monotonic(text: &str) {
        let prefix = "ferrolap_query_duration_seconds_bucket{stmt_kind=\"select\",le=\"";
        let mut previous = 0u64;
        let mut saw_inf = false;
        for line in text.lines() {
            let Some(rest) = line.strip_prefix(prefix) else {
                continue;
            };
            let (bound, value) = rest.split_once("\"} ").unwrap();
            let value: u64 = value.parse().unwrap();
            assert!(value >= previous, "{bound} {value} < {previous}\n{text}");
            previous = value;
            if bound == "+Inf" {
                saw_inf = true;
                let count_line = format!(
                    "ferrolap_query_duration_seconds_count{{stmt_kind=\"select\"}} {value}"
                );
                assert!(text.lines().any(|line| line == count_line), "{text}");
            }
        }
        assert!(saw_inf, "{text}");
    }
}
