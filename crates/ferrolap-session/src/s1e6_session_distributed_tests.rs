//! S1-E6：会话 `execute_sql` 经内部开关接入进程内分布式执行。
//!
//! ## 分布式子集（走分布式路径，路径计数器 `distributed_ok`）
//! - `SELECT * FROM t WHERE col = N`（BIGINT 列）
//! - `SELECT g, SUM(v) AS alias FROM t GROUP BY g`
//! - `SELECT a.id, a.val, b.val FROM a JOIN b ON a.id = b.id`（显式投影）
//!
//! ## 回退单机（路径计数器区分）
//! - 默认会话（未开内部开关），即使 NodeRegistry 已有条目
//! - 内部开关已开但活跃计算节点为空 → `fallback_no_nodes`
//! - `SELECT * FROM a JOIN b ...`、带 ORDER BY、非 Int64 过滤列等 → `fallback_unsupported`
//!
//! `ScanPushDown` 仍仅 `projection` + `filter_i64_eq`。

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow::array::{Array, RecordBatch, StringArray, UInt64Array};
use async_trait::async_trait;
use ferrolap_catalog::{
    BuildInfo, MemMetaStore, NodeAddrs, NodeInfo, NodeRegistry, NodeResources, NodeState, RoleSet,
};
use ferrolap_common::{Config, ErrorKind, NodeId, Result};
use ferrolap_protocol::QueryOutput;
use ferrolap_query::distributed::{
    CancelReason, FragmentDispatcher, ObjectStoreSegmentReader, ScanFileRef, SegmentBatchReader,
    batch_row_fingerprints, concat_batches,
};
use futures::StreamExt;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::{DistributedSqlRuntime, Engine};

fn active_node(id: u64) -> NodeInfo {
    NodeInfo {
        format_version: 1,
        node_id: NodeId(id),
        roles: RoleSet::compute_only(),
        compute_group: "default".into(),
        addrs: NodeAddrs::default(),
        resources: NodeResources::default(),
        zone: String::new(),
        build: BuildInfo::default(),
        state: NodeState::Active,
        started_ms: 1_000 + id,
    }
}

fn joining_node(id: u64) -> NodeInfo {
    let mut n = active_node(id);
    n.state = NodeState::Joining;
    n
}

fn enable_distributed(engine: &Engine, node_ids: &[u64]) -> Arc<crate::DistributedPathStats> {
    let store = engine.shared_object_store();
    let nodes: Vec<_> = node_ids.iter().copied().map(active_node).collect();
    let runtime = DistributedSqlRuntime::new_with_shared_store(store, nodes, None);
    let stats = Arc::clone(&runtime.path_stats);
    engine.enable_in_process_distributed_sql(runtime);
    stats
}

async fn collect_rows(output: QueryOutput) -> (Arc<arrow::datatypes::Schema>, Vec<RecordBatch>) {
    let QueryOutput::Rows { schema, mut stream } = output else {
        panic!("expected rows");
    };
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches.push(batch.unwrap());
    }
    (schema, batches)
}

fn sorted_fps(batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    if batches.is_empty() {
        return Vec::new();
    }
    let merged = concat_batches(batches[0].schema(), batches).unwrap();
    let mut fps = batch_row_fingerprints(&merged).unwrap();
    fps.sort();
    fps
}

async fn seed_tables(session: &crate::EmbeddedSession<'_>) {
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (id BIGINT, grp BIGINT, val BIGINT)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO t VALUES (1,10,100),(2,10,200),(3,20,300),(4,20,400),(5,10,50)")
        .await
        .unwrap();
    session
        .execute_sql("CREATE TABLE u (id BIGINT, val BIGINT)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO u VALUES (1,11),(2,22),(9,99)")
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_default_path_unchanged_with_or_without_nodes() {
    let meta = Arc::new(MemMetaStore::new());
    let engine = Engine::open_with_config_and_store(&Config::default(), meta.clone()).unwrap();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;

    let filter_sql = "SELECT * FROM t WHERE grp = 10";
    let baseline = collect_rows(session.execute_sql(filter_sql).await.unwrap()).await;

    // NodeRegistry 为空：默认会话仍单机。
    let empty_reg = collect_rows(session.execute_sql(filter_sql).await.unwrap()).await;
    assert_eq!(sorted_fps(&baseline.1), sorted_fps(&empty_reg.1));
    assert!(engine.distributed_sql_path_stats().is_none());

    // NodeRegistry 已有活跃计算节点条目：仍不因注册表切换分布式路径。
    let registry = NodeRegistry::new(meta);
    let lease = registry
        .register(joining_node(101), Duration::from_secs(60))
        .await
        .unwrap();
    registry
        .mark_active(NodeId(101), 1_101, lease.id)
        .await
        .unwrap();
    let lease2 = registry
        .register(joining_node(102), Duration::from_secs(60))
        .await
        .unwrap();
    registry
        .mark_active(NodeId(102), 1_102, lease2.id)
        .await
        .unwrap();
    let active = registry.list_active_compute_nodes().await.unwrap();
    assert!(
        active.len() >= 2,
        "fixture must leave non-empty NodeRegistry"
    );

    let with_reg = collect_rows(session.execute_sql(filter_sql).await.unwrap()).await;
    assert_eq!(sorted_fps(&baseline.1), sorted_fps(&with_reg.1));
    assert!(
        engine.distributed_sql_path_stats().is_none(),
        "internal switch still off"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_execute_sql_filter_agg_join_match_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;

    let filter_sql = "SELECT * FROM t WHERE grp = 10";
    let agg_sql = "SELECT grp, SUM(val) AS total FROM t GROUP BY grp";
    let join_sql = "SELECT t.id, t.val, u.val FROM t JOIN u ON t.id = u.id";

    let filter_base = collect_rows(session.execute_sql(filter_sql).await.unwrap()).await;
    let agg_base = collect_rows(session.execute_sql(agg_sql).await.unwrap()).await;
    let join_base = collect_rows(session.execute_sql(join_sql).await.unwrap()).await;

    let stats = enable_distributed(&engine, &[1, 2, 3]);

    let filter_dist = collect_rows(session.execute_sql(filter_sql).await.unwrap()).await;
    assert!(
        stats.distributed_ok() >= 1,
        "filter should take distributed path"
    );
    assert_eq!(sorted_fps(&filter_base.1), sorted_fps(&filter_dist.1));

    let before_agg = stats.distributed_ok();
    let agg_dist = collect_rows(session.execute_sql(agg_sql).await.unwrap()).await;
    assert!(
        stats.distributed_ok() > before_agg,
        "agg should be distributed"
    );
    assert_eq!(sorted_fps(&agg_base.1), sorted_fps(&agg_dist.1));

    let before_join = stats.distributed_ok();
    let join_dist = collect_rows(session.execute_sql(join_sql).await.unwrap()).await;
    assert!(
        stats.distributed_ok() > before_join,
        "join should be distributed"
    );
    assert_eq!(sorted_fps(&join_base.1), sorted_fps(&join_dist.1));

    engine.disable_in_process_distributed_sql();
    let stats1 = enable_distributed(&engine, &[7]);
    let filter_one = collect_rows(session.execute_sql(filter_sql).await.unwrap()).await;
    assert!(stats1.distributed_ok() >= 1);
    assert_eq!(sorted_fps(&filter_base.1), sorted_fps(&filter_one.1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_empty_nodes_and_unsupported_fallback() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;

    let filter_sql = "SELECT * FROM t WHERE grp = 10";
    let base = collect_rows(session.execute_sql(filter_sql).await.unwrap()).await;

    let runtime = DistributedSqlRuntime::new_with_shared_store(
        engine.shared_object_store(),
        Vec::new(),
        None,
    );
    let stats = Arc::clone(&runtime.path_stats);
    engine.enable_in_process_distributed_sql(runtime);

    let got = collect_rows(session.execute_sql(filter_sql).await.unwrap()).await;
    assert_eq!(stats.fallback_no_nodes(), 1);
    assert_eq!(stats.distributed_ok(), 0);
    assert_eq!(sorted_fps(&base.1), sorted_fps(&got.1));

    let stats2 = enable_distributed(&engine, &[1, 2]);
    let unsupported = "SELECT * FROM t JOIN u ON t.id = u.id";
    let before = stats2.fallback_unsupported();
    let u_base = collect_rows(session.execute_sql(unsupported).await.unwrap()).await;
    assert!(stats2.fallback_unsupported() > before);
    engine.disable_in_process_distributed_sql();
    let u_single = collect_rows(session.execute_sql(unsupported).await.unwrap()).await;
    assert_eq!(sorted_fps(&u_base.1), sorted_fps(&u_single.1));
}

/// 阻塞在 read_file 直到被取消或显式放行；用于验证 in-flight fragment 取消。
struct GateReader {
    inner: Arc<dyn SegmentBatchReader>,
    entered: Arc<Notify>,
    entered_count: Arc<AtomicUsize>,
    release: Arc<Notify>,
}

#[async_trait]
impl SegmentBatchReader for GateReader {
    async fn read_file(&self, file: &ScanFileRef) -> Result<Vec<RecordBatch>> {
        self.entered_count.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_waiters();
        // 挂起直到显式放行；in-flight 取消靠 ComputeExecutor 对 cancel 与 read_file 竞速。
        self.release.notified().await;
        self.inner.read_file(file).await
    }
}

fn enable_distributed_gated(
    engine: &Engine,
    node_ids: &[u64],
) -> (Arc<crate::DistributedPathStats>, Arc<GateReader>) {
    let store = engine.shared_object_store();
    let gate = Arc::new(GateReader {
        inner: Arc::new(ObjectStoreSegmentReader::new(Arc::clone(&store))),
        entered: Arc::new(Notify::new()),
        entered_count: Arc::new(AtomicUsize::new(0)),
        release: Arc::new(Notify::new()),
    });
    let nodes: Vec<_> = node_ids.iter().copied().map(active_node).collect();
    let reader: Arc<dyn SegmentBatchReader> = Arc::clone(&gate) as _;
    let runtime = DistributedSqlRuntime::new_with_shared_store(store, nodes, Some(reader));
    let stats = Arc::clone(&runtime.path_stats);
    engine.enable_in_process_distributed_sql(runtime);
    (stats, gate)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_session_cancel_cleans_distributed_fragments() {
    use ferrolap_common::QueryId;
    use ferrolap_sql::{ParsedStatement, parse_statements};
    use sqlparser::ast::Statement;

    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;
    let (_stats, gate) = enable_distributed_gated(&engine, &[1, 2]);
    let runtime = engine.distributed_sql_runtime().expect("enabled");

    let mut stmts = parse_statements("SELECT * FROM t WHERE grp = 10").unwrap();
    let ParsedStatement::Sql(ast) = stmts.pop().unwrap() else {
        panic!("expected SQL");
    };
    let statement = match *ast {
        s @ Statement::Query(_) => s,
        other => panic!("expected Query, got {other:?}"),
    };

    // 1) 预取消令牌仍须立刻 Abort。
    let pre = CancellationToken::new();
    pre.cancel();
    let err =
        match crate::distributed_sql::try_distributed_query(&engine, &statement, Some("db"), pre)
            .await
        {
            Err(err) => err,
            Ok(_) => panic!("pre-cancelled token must abort distributed exec"),
        };
    assert_eq!(err.kind(), &ErrorKind::Cancelled);

    // 2) 扫描已进入 read_file（in-flight）时取消：须打断 fragment 并清理。
    gate.entered_count.store(0, Ordering::SeqCst);
    let cancel = CancellationToken::new();
    let mut inflight = Box::pin(crate::distributed_sql::try_distributed_query(
        &engine,
        &statement,
        Some("db"),
        cancel.clone(),
    ));
    let wait_enter = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if gate.entered_count.load(Ordering::SeqCst) >= 1 {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("gate not entered in time");
            }
            tokio::select! {
                _ = gate.entered.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
    };
    tokio::select! {
        _ = wait_enter => {}
        _ = &mut inflight => panic!("query finished before gate entered"),
    }
    assert!(
        gate.entered_count.load(Ordering::SeqCst) >= 1,
        "in-flight cancel requires an entered scan"
    );
    cancel.cancel();
    let err = match inflight.await {
        Err(err) => err,
        Ok(_) => panic!("in-flight cancel must abort distributed exec"),
    };
    assert_eq!(err.kind(), &ErrorKind::Cancelled);

    // 取消后 dispatcher.cancel 可安全再入（含从未登记的 query_id）。
    runtime
        .dispatcher
        .cancel(QueryId(99_001), CancelReason::Client)
        .await
        .unwrap();

    // 换回无门闩运行时，确认清理后仍可再跑分布式查询。
    let _stats = enable_distributed(&engine, &[1, 2]);
    let out = session
        .execute_sql("SELECT * FROM t WHERE grp = 10")
        .await
        .unwrap();
    let rows = collect_rows(out).await;
    assert!(!sorted_fps(&rows.1).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_kill_query_cancels_inflight_join_fragments() {
    let engine = Engine::open();
    let worker = engine.open_embedded_session();
    seed_tables(&worker).await;
    let (_stats, gate) = enable_distributed_gated(&engine, &[1, 2, 3]);

    let join_sql = "SELECT t.id, t.val, u.val FROM t JOIN u ON t.id = u.id";
    let mut running = Box::pin(worker.execute_sql(join_sql));

    // 等到 JOIN 两侧至少各有一次 scan 进入（或合计 >=2）。
    let wait_enter = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if gate.entered_count.load(Ordering::SeqCst) >= 2 {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!(
                    "JOIN sides not entered in time (entered={})",
                    gate.entered_count.load(Ordering::SeqCst)
                );
            }
            tokio::select! {
                _ = gate.entered.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
    };
    tokio::select! {
        _ = wait_enter => {}
        _ = &mut running => panic!("JOIN finished before both sides entered gate"),
    }

    let control = engine.open_embedded_session();
    let processes = collect_rows(control.execute_sql("SHOW PROCESSLIST").await.unwrap()).await;
    let query_ids = processes
        .1
        .first()
        .expect("processlist batch")
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("query id col");
    let states = processes
        .1
        .first()
        .unwrap()
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("state col");
    let mut killed = None;
    for i in 0..query_ids.len() {
        if query_ids.is_valid(i) && states.value(i) == "Running" {
            killed = Some(query_ids.value(i));
            break;
        }
    }
    let qid = killed.expect("running distributed JOIN must appear in PROCESSLIST");
    control
        .execute_sql(&format!("KILL QUERY {qid}"))
        .await
        .unwrap();

    let err = match running.await {
        Err(err) => err,
        Ok(_) => panic!("KILL QUERY must cancel in-flight distributed JOIN"),
    };
    assert_eq!(
        err.kind(),
        &ErrorKind::Cancelled,
        "KILL QUERY must use statement ctx.cancel → distributed fragments"
    );

    // 清理后可再执行（无门闩）。
    let _ = enable_distributed(&engine, &[1, 2]);
    let out = worker.execute_sql(join_sql).await.unwrap();
    let rows = collect_rows(out).await;
    assert!(!sorted_fps(&rows.1).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_resource_exhausted_missing_executor_is_not_silent_fallback() {
    // 节点列表非空但 dispatcher 没有对应 executor → ResourceExhausted 必须上抛，不能当「无节点」回退。
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;

    let nodes = vec![active_node(1), active_node(2)];
    // 空 executor map + 非空 nodes
    let dispatcher = Arc::new(ferrolap_query::distributed::InProcessDispatcher::new(
        std::collections::HashMap::new(),
        Arc::new(ferrolap_query::distributed::LocalChannelExchange::new(8)),
    ));
    let runtime = DistributedSqlRuntime::new(dispatcher, nodes);
    let stats = Arc::clone(&runtime.path_stats);
    engine.enable_in_process_distributed_sql(runtime);

    let err = match session.execute_sql("SELECT * FROM t WHERE grp = 10").await {
        Err(err) => err,
        Ok(_) => panic!("missing executor must not fall back silently"),
    };
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted);
    assert!(
        err.message().contains("no compute executor for node"),
        "unexpected: {}",
        err.message()
    );
    assert_eq!(stats.fallback_no_nodes(), 0);
    assert_eq!(stats.distributed_ok(), 0);
}

/// 一次查询的可比较结果：成功时为列定义 + 行指纹多重集，失败时为错误种类 + 消息。
#[derive(Debug, PartialEq)]
enum QueryOutcome {
    Rows {
        columns: Vec<(String, String, bool)>,
        rows: Vec<Vec<u8>>,
        row_count: usize,
    },
    Err {
        kind: String,
        message: String,
    },
}

async fn run_outcome(session: &crate::EmbeddedSession<'_>, sql: &str) -> QueryOutcome {
    match session.execute_sql(sql).await {
        Ok(output) => {
            let (schema, batches) = collect_rows(output).await;
            let row_count = batches.iter().map(|b| b.num_rows()).sum();
            let rows = if batches.is_empty() {
                Vec::new()
            } else {
                let merged = concat_batches(batches[0].schema(), &batches).unwrap();
                batch_row_fingerprints(&merged).unwrap()
            };
            // 只比较列名、类型和可空性；字段 metadata 中键的顺序不稳定，不参与比较。
            let columns = schema
                .fields()
                .iter()
                .map(|f| {
                    (
                        f.name().clone(),
                        format!("{:?}", f.data_type()),
                        f.is_nullable(),
                    )
                })
                .collect();
            let mut rows = rows;
            // 单机路径的输出行序在多次执行间不保证稳定，按行指纹排序后比较多重集。
            rows.sort();
            QueryOutcome::Rows {
                columns,
                rows,
                row_count,
            }
        }
        Err(err) => QueryOutcome::Err {
            kind: format!("{:?}", err.kind()),
            message: err.message().to_string(),
        },
    }
}

/// 评审阻塞项：开关打开且有活跃节点时，视图、information_schema、三段式外部目录名
/// 等无法解析为分布式内部表的查询必须静默回退单机，结果或错误与默认会话一致。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_switch_on_view_infoschema_external_catalog_fallback_matches_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;
    session
        .execute_sql("CREATE VIEW v AS SELECT id, val FROM t WHERE grp = 10")
        .await
        .unwrap();

    let cases = [
        "SELECT * FROM v",
        "SELECT * FROM db.v",
        "SELECT * FROM information_schema.tables",
        "SELECT * FROM ice.ns.t",
        "SELECT id FROM ice.ns.t",
        "SELECT * FROM missing_table_xyz",
    ];

    // 默认单机会话基线。
    let mut baseline = Vec::new();
    for sql in cases {
        baseline.push(run_outcome(&session, sql).await);
    }
    match &baseline[0] {
        QueryOutcome::Rows { row_count, .. } => {
            assert_eq!(*row_count, 3, "view must return rows on the default path")
        }
        other => panic!("view should succeed by default, got {other:?}"),
    }
    assert!(
        matches!(&baseline[2], QueryOutcome::Rows { row_count, .. } if *row_count > 0),
        "information_schema.tables should succeed by default, got {:?}",
        baseline[2]
    );
    assert!(
        matches!(&baseline[3], QueryOutcome::Err { .. }),
        "unregistered external catalog should error by default, got {:?}",
        baseline[3]
    );
    assert!(engine.distributed_sql_path_stats().is_none());

    // 开关打开 + 2 个活跃节点。
    let stats = enable_distributed(&engine, &[1, 2]);
    for (sql, base) in cases.iter().zip(baseline.iter()) {
        let fb_before = stats.fallback_unsupported();
        let ok_before = stats.distributed_ok();
        let got = run_outcome(&session, sql).await;
        assert_eq!(&got, base, "{sql}: switch-on result must match single node");
        assert_eq!(
            stats.fallback_unsupported(),
            fb_before + 1,
            "{sql}: must be counted as unsupported fallback"
        );
        assert_eq!(
            stats.distributed_ok(),
            ok_before,
            "{sql}: must not count as distributed success"
        );
    }
    assert_eq!(stats.fallback_no_nodes(), 0);

    // 回退后分布式子集内的查询仍走分布式路径。
    let ok_before = stats.distributed_ok();
    let _ = collect_rows(
        session
            .execute_sql("SELECT * FROM t WHERE grp = 10")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(stats.distributed_ok(), ok_before + 1);
}

/// JOIN 一侧是视图或三段式外部名时，同样按不支持回退单机。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_switch_on_join_with_view_or_external_name_falls_back() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;
    session
        .execute_sql("CREATE VIEW v AS SELECT id, val FROM t WHERE grp = 10")
        .await
        .unwrap();

    let cases = [
        "SELECT t.id, t.val, v.val FROM t JOIN v ON t.id = v.id",
        "SELECT v.id, v.val, t.val FROM v JOIN t ON v.id = t.id",
        "SELECT t.id, t.val, x.id FROM t JOIN ice.ns.t AS x ON t.id = x.id",
        "SELECT * FROM t JOIN v ON t.id = v.id",
    ];
    let mut baseline = Vec::new();
    for sql in cases {
        baseline.push(run_outcome(&session, sql).await);
    }
    assert!(
        matches!(&baseline[0], QueryOutcome::Rows { row_count, .. } if *row_count > 0),
        "join with view should succeed by default, got {:?}",
        baseline[0]
    );

    let stats = enable_distributed(&engine, &[1, 2]);
    for (sql, base) in cases.iter().zip(baseline.iter()) {
        let fb_before = stats.fallback_unsupported();
        let ok_before = stats.distributed_ok();
        let got = run_outcome(&session, sql).await;
        assert_eq!(&got, base, "{sql}: switch-on result must match single node");
        assert_eq!(
            stats.fallback_unsupported(),
            fb_before + 1,
            "{sql}: must be counted as unsupported fallback"
        );
        assert_eq!(stats.distributed_ok(), ok_before, "{sql}");
    }
}

// ---------------------------------------------------------------------------
// 评审更正后的阻塞项 2 / 3 / 4
// ---------------------------------------------------------------------------

/// read_file future 被丢弃（含正常返回）时计数。
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// 永不返回的 reader；记录进入次数与其 future 被丢弃次数。
struct HangReader {
    entered: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

#[async_trait]
impl SegmentBatchReader for HangReader {
    async fn read_file(&self, _file: &ScanFileRef) -> Result<Vec<RecordBatch>> {
        let _counter = DropCounter(Arc::clone(&self.dropped));
        self.entered.fetch_add(1, Ordering::SeqCst);
        self.notify.notify_waiters();
        std::future::pending::<()>().await;
        unreachable!()
    }
}

struct HangStats {
    entered: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

fn enable_distributed_hanging(engine: &Engine, node_ids: &[u64]) -> HangStats {
    let stats = HangStats {
        entered: Arc::new(AtomicUsize::new(0)),
        dropped: Arc::new(AtomicUsize::new(0)),
        notify: Arc::new(Notify::new()),
    };
    let reader: Arc<dyn SegmentBatchReader> = Arc::new(HangReader {
        entered: Arc::clone(&stats.entered),
        dropped: Arc::clone(&stats.dropped),
        notify: Arc::clone(&stats.notify),
    });
    let nodes: Vec<_> = node_ids.iter().copied().map(active_node).collect();
    let runtime = DistributedSqlRuntime::new_with_shared_store(
        engine.shared_object_store(),
        nodes,
        Some(reader),
    );
    engine.enable_in_process_distributed_sql(runtime);
    stats
}

async fn wait_entered(stats: &HangStats, n: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if stats.entered.load(Ordering::SeqCst) >= n {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "scan not entered in time (entered={})",
                stats.entered.load(Ordering::SeqCst)
            );
        }
        tokio::select! {
            _ = stats.notify.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
    }
}

/// 500ms 后所有已进入的 read_file future 都应已被丢弃。
async fn assert_reads_dropped(stats: &HangStats, case: &str) {
    tokio::time::sleep(Duration::from_millis(500)).await;
    let entered = stats.entered.load(Ordering::SeqCst);
    let dropped = stats.dropped.load(Ordering::SeqCst);
    assert!(entered >= 1, "{case}: scan must have entered read_file");
    assert_eq!(
        dropped, entered,
        "{case}: in-flight distributed reads must be dropped after cancel"
    );
}

async fn running_query_id(control: &crate::EmbeddedSession<'_>) -> u64 {
    let processes = collect_rows(control.execute_sql("SHOW PROCESSLIST").await.unwrap()).await;
    let batch = processes.1.first().expect("processlist batch");
    let query_ids = batch
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("query id col");
    let states = batch
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("state col");
    for i in 0..query_ids.len() {
        if query_ids.is_valid(i) && states.value(i) == "Running" {
            return query_ids.value(i);
        }
    }
    panic!("running distributed query must appear in PROCESSLIST");
}

const HANG_JOIN_SQL: &str = "SELECT t.id, t.val, u.val FROM t JOIN u ON t.id = u.id";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_execute_sql_future_drop_cancels_distributed_reads() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;
    let stats = enable_distributed_hanging(&engine, &[1, 2]);

    let mut fut = Box::pin(session.execute_sql(HANG_JOIN_SQL));
    tokio::select! {
        _ = wait_entered(&stats, 2) => {}
        _ = &mut fut => panic!("query finished unexpectedly"),
    }
    drop(fut);
    assert_reads_dropped(&stats, "drop execute_sql future").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_execute_sql_kill_query_cancels_distributed_reads() {
    let engine = Engine::open();
    let worker = engine.open_embedded_session();
    seed_tables(&worker).await;
    let stats = enable_distributed_hanging(&engine, &[1, 2]);

    let mut running = Box::pin(worker.execute_sql(HANG_JOIN_SQL));
    tokio::select! {
        _ = wait_entered(&stats, 2) => {}
        _ = &mut running => panic!("JOIN finished unexpectedly"),
    }
    let control = engine.open_embedded_session();
    let qid = running_query_id(&control).await;
    control
        .execute_sql(&format!("KILL QUERY {qid}"))
        .await
        .unwrap();
    let err = match running.await {
        Err(err) => err,
        Ok(_) => panic!("KILL QUERY must cancel in-flight distributed JOIN"),
    };
    assert_eq!(err.kind(), &ErrorKind::Cancelled);
    assert_reads_dropped(&stats, "KILL QUERY").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_execute_sql_timeout_cancels_distributed_reads() {
    let mut config = Config::default();
    config.query.query_timeout = "1s".into();
    let engine = Engine::open_with_config(&config).unwrap();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;
    let stats = enable_distributed_hanging(&engine, &[1, 2]);

    let err = match session.execute_sql("SELECT * FROM t WHERE grp = 10").await {
        Err(err) => err,
        Ok(_) => panic!("hanging distributed scan must time out"),
    };
    assert_eq!(err.kind(), &ErrorKind::Timeout, "{}", err.message());
    assert_reads_dropped(&stats, "query_timeout").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_join_projecting_right_key_matches_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;

    let cases = [
        "SELECT t.id, u.id FROM t JOIN u ON t.id = u.id",
        "SELECT u.id FROM t JOIN u ON t.id = u.id",
        "SELECT u.id, t.val, u.val FROM t JOIN u ON t.id = u.id",
        "SELECT t.id, t.val, u.val FROM t JOIN u ON t.id = u.id",
    ];
    let mut baseline = Vec::new();
    for sql in cases {
        let base = run_outcome(&session, sql).await;
        assert!(
            matches!(&base, QueryOutcome::Rows { row_count, .. } if *row_count == 2),
            "{sql}: default path should return 2 rows, got {base:?}"
        );
        baseline.push(base);
    }

    let stats = enable_distributed(&engine, &[1, 2]);
    for (sql, base) in cases.iter().zip(baseline.iter()) {
        let ok_before = stats.distributed_ok();
        let got = run_outcome(&session, sql).await;
        assert_eq!(
            &got, base,
            "{sql}: distributed result must match single node"
        );
        assert_eq!(
            stats.distributed_ok(),
            ok_before + 1,
            "{sql}: should run on the distributed path"
        );
    }
}

/// 真实 INSERT 后表 snapshot 中的 manifest 种类。
async fn snapshot_manifest_kinds(engine: &Engine, db: &str, table: &str) -> Vec<String> {
    use ferrolap_catalog::{ReadOptions, table_head_key};
    use object_store::ObjectStoreExt;
    let meta = engine.load_target(db, table).await.unwrap();
    let raw = engine
        .metadata_store()
        .get(table_head_key(meta.id).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .expect("table head");
    let head = ferrolap_storage_api::decode_table_head(&raw).unwrap();
    let store = engine.shared_object_store();
    let bytes = store
        .get(&object_store::path::Path::from(head.snapshot_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot = ferrolap_storage_api::decode_snapshot(&head.snapshot_path, &bytes).unwrap();
    snapshot
        .manifests
        .iter()
        .map(|m| format!("{:?}", m.kind))
        .collect()
}

fn enable_distributed_runtime(engine: &Engine) -> Arc<DistributedSqlRuntime> {
    let store = engine.shared_object_store();
    let reader: Arc<dyn SegmentBatchReader> =
        Arc::new(ObjectStoreSegmentReader::new(Arc::clone(&store)));
    let nodes = vec![active_node(1), active_node(2)];
    let runtime = DistributedSqlRuntime::new_with_shared_store(store, nodes, Some(reader));
    engine.enable_in_process_distributed_sql(Arc::clone(&runtime));
    runtime
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_real_row_pk_table_with_injected_reader_matches_single_node_after_delete() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE r (id BIGINT NOT NULL, grp BIGINT, val BIGINT) PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO r VALUES (1,10,100),(2,10,200),(3,20,300)")
        .await
        .unwrap();
    let kinds = snapshot_manifest_kinds(&engine, "db", "r").await;
    assert!(
        kinds.iter().any(|k| k == "PkIndex"),
        "real row PK INSERT must write a PkIndex manifest, got {kinds:?}"
    );

    let queries = [
        "SELECT * FROM r",
        "SELECT * FROM r WHERE grp = 10",
        "SELECT grp, SUM(val) AS total FROM r GROUP BY grp",
    ];

    // 依次：INSERT 后、DELETE 后、UPDATE 后。
    for phase in ["after insert", "after delete", "after update"] {
        match phase {
            "after delete" => {
                session
                    .execute_sql("DELETE FROM r WHERE id = 2")
                    .await
                    .unwrap();
            }
            "after update" => {
                session
                    .execute_sql("UPDATE r SET grp = 30, val = 999 WHERE id = 1")
                    .await
                    .unwrap();
            }
            _ => {}
        }
        engine.disable_in_process_distributed_sql();
        let mut baseline = Vec::new();
        for sql in queries {
            let base = run_outcome(&session, sql).await;
            assert!(
                matches!(&base, QueryOutcome::Rows { .. }),
                "{phase} {sql}: default path failed: {base:?}"
            );
            baseline.push(base);
        }
        let expected_rows = if phase == "after insert" { 3 } else { 2 };
        assert!(
            matches!(&baseline[0], QueryOutcome::Rows { row_count, .. } if *row_count == expected_rows),
            "{phase}: {:?}",
            baseline[0]
        );

        // 注入 reader：即使注入，含 PkIndex 的主键行表也整体回退单机。
        let runtime = enable_distributed_runtime(&engine);
        let stats = Arc::clone(&runtime.path_stats);
        for (sql, base) in queries.iter().zip(baseline.iter()) {
            let fb_before = stats.fallback_unsupported();
            let got = run_outcome(&session, sql).await;
            assert_eq!(
                &got, base,
                "{phase} {sql}: switch-on result must match single node"
            );
            assert_eq!(
                stats.fallback_unsupported(),
                fb_before + 1,
                "{phase} {sql}: must fall back"
            );
        }
        assert_eq!(stats.distributed_ok(), 0, "{phase}");
    }
}

// ---------------------------------------------------------------------------
// 复审 72d1c98 的阻塞项 1–4 与 runtime 外丢弃兜底
// ---------------------------------------------------------------------------

/// 默认单机会话取基线，再打开内部开关（2 个活跃节点）逐条比较结果或错误。
///
/// `run_outcome` 比较列名、类型、可空性以及排序后的行指纹多重集。
/// `expect_distributed` 为 true 时断言该查询计入 `distributed_ok`，否则断言计入
/// `fallback_unsupported` 且 `distributed_ok` 不增加。
async fn assert_switch_on_matches_single_node(
    engine: &Engine,
    session: &crate::EmbeddedSession<'_>,
    cases: &[(&str, bool)],
) {
    engine.disable_in_process_distributed_sql();
    let mut baseline = Vec::new();
    for (sql, _) in cases {
        baseline.push(run_outcome(session, sql).await);
    }
    let stats = enable_distributed(engine, &[1, 2]);
    for ((sql, expect_distributed), base) in cases.iter().zip(baseline.iter()) {
        let ok_before = stats.distributed_ok();
        let fb_before = stats.fallback_unsupported();
        let got = run_outcome(session, sql).await;
        assert_eq!(
            &got, base,
            "{sql}: switch-on result/schema must match single node"
        );
        if *expect_distributed {
            assert_eq!(
                stats.distributed_ok(),
                ok_before + 1,
                "{sql}: should run on the distributed path"
            );
            assert_eq!(stats.fallback_unsupported(), fb_before, "{sql}");
        } else {
            assert_eq!(
                stats.fallback_unsupported(),
                fb_before + 1,
                "{sql}: must be counted as unsupported fallback"
            );
            assert_eq!(
                stats.distributed_ok(),
                ok_before,
                "{sql}: must not count as distributed success"
            );
        }
    }
    assert_eq!(stats.fallback_no_nodes(), 0);
    engine.disable_in_process_distributed_sql();
}

/// 阻塞项 1：分组内 SUM 全为 NULL 时保留该组且 SUM 为 NULL；SUM 输出列名沿用 SQL 原文。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_group_sum_all_null_group_and_column_name_match_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;
    for s in [
        "CREATE TABLE n (id BIGINT, grp BIGINT, val BIGINT)",
        "INSERT INTO n VALUES (1, NULL, 5), (2, 10, NULL), (3, 20, 1), (4, 20, NULL), (5, 30, NULL), (6, 30, NULL)",
        "CREATE TABLE nn (id BIGINT NOT NULL, grp BIGINT NOT NULL, val BIGINT NOT NULL)",
        "INSERT INTO nn VALUES (1, 10, 5), (2, 20, 7)",
        "CREATE TABLE e (id BIGINT, grp BIGINT, val BIGINT)",
    ] {
        session.execute_sql(s).await.unwrap();
    }

    let repro = run_outcome(&session, "SELECT n.grp, SUM(n.val) FROM n GROUP BY n.grp").await;
    assert!(
        matches!(&repro, QueryOutcome::Rows { columns, row_count, .. }
            if *row_count == 4 && columns[1].0 == "SUM(n.val)"),
        "baseline must keep the all-NULL groups: {repro:?}"
    );

    let cases = [
        // 全 NULL 组（grp=10、grp=30）与 NULL 分组键
        ("SELECT n.grp, SUM(n.val) FROM n GROUP BY n.grp", true),
        ("SELECT grp, SUM(val) FROM n GROUP BY grp", true),
        // 部分 NULL（grp=20）
        ("SELECT grp, sum(val) FROM n GROUP BY grp", true),
        ("SELECT grp, SUM(`VAL`) FROM n GROUP BY grp", true),
        (
            "SELECT n.grp AS g, SUM(n.val) AS s FROM n GROUP BY n.grp",
            true,
        ),
        ("SELECT t.grp, SUM(t.val) FROM t GROUP BY t.grp", true),
        ("SELECT grp, SUM(val) AS total FROM t GROUP BY grp", true),
        ("SELECT GRP, SUM(VAL) FROM t GROUP BY grp", true),
        // NOT NULL 分组列：输出可空性为 false
        ("SELECT grp, SUM(val) FROM nn GROUP BY grp", true),
        // 空表上的 GROUP BY
        ("SELECT grp, SUM(val) FROM e GROUP BY grp", true),
        // 重复输出表达式名：单机报错，回退单机
        ("SELECT grp, SUM(val) AS grp FROM t GROUP BY grp", false),
        ("SELECT grp AS s, SUM(val) AS s FROM t GROUP BY grp", false),
    ];
    assert_switch_on_matches_single_node(&engine, &session, &cases).await;
}

/// 阻塞项 2：空表（从未写入、TRUNCATE 后的主键行表）的 SELECT * 也要带与单机一致的 schema。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_empty_table_select_star_schema_matches_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;
    for s in [
        "CREATE TABLE e (id BIGINT, grp BIGINT, val BIGINT)",
        "CREATE TABLE en (id BIGINT NOT NULL, grp BIGINT NOT NULL, val BIGINT)",
        "CREATE TABLE pe (id BIGINT NOT NULL, grp BIGINT, val BIGINT) PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        "CREATE TABLE pt (id BIGINT NOT NULL, grp BIGINT, val BIGINT) PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        "INSERT INTO pt VALUES (1, 10, 5), (2, 20, 6)",
        "TRUNCATE TABLE pt",
    ] {
        session.execute_sql(s).await.unwrap();
    }
    let kinds = snapshot_manifest_kinds(&engine, "db", "pt").await;
    assert!(
        !kinds.iter().any(|k| k == "PkIndex"),
        "truncated PK row table should have no PkIndex manifest, got {kinds:?}"
    );

    let cases = [
        ("SELECT * FROM e", true),
        ("SELECT * FROM e WHERE grp = 1", true),
        ("SELECT * FROM en", true),
        ("SELECT * FROM pe", true),
        ("SELECT * FROM pt", true),
        ("SELECT * FROM pt WHERE grp = 1", true),
        ("SELECT grp, SUM(val) FROM pt GROUP BY grp", true),
    ];
    assert_switch_on_matches_single_node(&engine, &session, &cases).await;
}

/// 阻塞项 3：限定符大小写与单机一致；单机报错的形态回退单机。列名本身不区分大小写。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_qualifier_case_matches_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;
    for s in [
        "CREATE TABLE n (id BIGINT, grp BIGINT, val BIGINT)",
        "INSERT INTO n VALUES (1, NULL, 5), (2, 10, NULL), (3, 20, 1), (4, 20, NULL)",
    ] {
        session.execute_sql(s).await.unwrap();
    }

    let base = run_outcome(&session, "SELECT U.ID FROM t JOIN u ON t.id = u.id").await;
    assert!(
        matches!(&base, QueryOutcome::Err { kind, .. } if kind == "ColumnNotFound"),
        "baseline must reject U.ID: {base:?}"
    );

    let cases = [
        ("SELECT U.ID FROM t JOIN u ON t.id = u.id", false),
        ("SELECT u.id, U.val FROM t JOIN u ON t.id = u.id", false),
        ("SELECT u.id FROM t JOIN u ON t.id = U.id", false),
        ("SELECT u.id FROM t JOIN u ON T.id = u.id", false),
        ("SELECT T.id, u.val FROM t JOIN u ON t.id = u.id", false),
        ("SELECT `U`.id FROM t JOIN u ON t.id = u.id", false),
        // 列名不区分大小写，单机成功
        ("SELECT u.ID FROM t JOIN u ON t.id = u.id", true),
        ("SELECT u.id FROM t JOIN u ON t.ID = u.id", true),
        // 别名限定符不区分大小写；有别名时表名被遮蔽
        ("SELECT x.id, u.val FROM t AS x JOIN u ON x.id = u.id", true),
        ("SELECT X.id, u.val FROM t AS x JOIN u ON x.id = u.id", true),
        (
            "SELECT x.id, u.val FROM t AS x JOIN u ON t.id = u.id",
            false,
        ),
        ("SELECT X.grp, SUM(x.val) FROM n AS x GROUP BY x.grp", true),
        ("SELECT n.grp, SUM(n.val) FROM n AS x GROUP BY n.grp", false),
        // 单表查询中的限定符
        ("SELECT N.grp, SUM(n.val) FROM n GROUP BY n.grp", false),
        ("SELECT n.grp, SUM(N.val) FROM n GROUP BY n.grp", false),
        ("SELECT n.grp, SUM(n.val) FROM n GROUP BY N.grp", false),
        ("SELECT * FROM n WHERE N.grp = 1", false),
        ("SELECT * FROM n WHERE n.GRP = 20", true),
        ("SELECT n.grp, SUM(n.val) FROM n GROUP BY n.grp", true),
    ];
    assert_switch_on_matches_single_node(&engine, &session, &cases).await;
}

/// 阻塞项 4：重复输出列名单机报错，开关打开后回退单机给出同样错误。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_duplicate_output_names_fall_back_to_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;

    let base = run_outcome(&session, "SELECT u.id, u.id FROM t JOIN u ON u.id = t.id").await;
    assert!(
        matches!(&base, QueryOutcome::Err { message, .. } if message.contains("Projections require unique expression names")),
        "baseline must reject duplicate projection names: {base:?}"
    );

    let cases = [
        ("SELECT u.id, u.id FROM t JOIN u ON u.id = t.id", false),
        ("SELECT t.id, t.id FROM t JOIN u ON t.id = u.id", false),
        (
            "SELECT t.id AS x, u.id AS x FROM t JOIN u ON t.id = u.id",
            false,
        ),
        (
            "SELECT u.id, u.id AS id FROM t JOIN u ON t.id = u.id",
            false,
        ),
        // 输出列名相同但表达式名不同，单机允许
        ("SELECT t.id, u.id FROM t JOIN u ON t.id = u.id", true),
        (
            "SELECT u.id AS id, u.val FROM t JOIN u ON t.id = u.id",
            true,
        ),
        (
            "SELECT u.id AS x, u.id AS X FROM t JOIN u ON t.id = u.id",
            true,
        ),
        ("SELECT u.id, u.ID FROM t JOIN u ON t.id = u.id", true),
    ];
    assert_switch_on_matches_single_node(&engine, &session, &cases).await;
}

/// 建议兜底：分布式查询 future 在 runtime 之外被丢弃时，dispatcher running 与 exchange
/// channel 也要被清理。
#[test]
fn s1e6_drop_outside_runtime_clears_dispatcher_running_and_channels() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    rt.block_on(seed_tables(&session));
    let hang = enable_distributed_hanging(&engine, &[1, 2]);
    let dispatcher = Arc::clone(
        &engine
            .distributed_sql_runtime()
            .expect("distributed enabled")
            .dispatcher,
    );

    let mut fut = Box::pin(session.execute_sql(HANG_JOIN_SQL));
    rt.block_on(async {
        tokio::select! {
            _ = wait_entered(&hang, 2) => {}
            _ = &mut fut => panic!("query finished unexpectedly"),
        }
    });
    assert_eq!(
        rt.block_on(dispatcher.running_query_count()),
        1,
        "in-flight JOIN must be registered as running"
    );
    assert!(dispatcher.exchange_channel_count() > 0);

    // 在任何 runtime 之外丢弃 future。
    assert!(tokio::runtime::Handle::try_current().is_err());
    drop(fut);

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let running = rt.block_on(dispatcher.running_query_count());
        let channels = dispatcher.exchange_channel_count();
        if running == 0 && channels == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "drop outside runtime left running={running} channels={channels}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    rt.block_on(assert_reads_dropped(&hang, "drop outside runtime"));
}

// ---------------------------------------------------------------------------
// 复审 f2e7314 的阻塞项：GROUP BY + SUM 溢出语义
// ---------------------------------------------------------------------------

/// 把查询结果渲染成按行排序的 `grp,sum` 文本，便于直接核对回绕后的数值。
async fn sorted_text_rows(session: &crate::EmbeddedSession<'_>, sql: &str) -> Vec<String> {
    use arrow::array::Int64Array;
    let output = session.execute_sql(sql).await.expect("query must succeed");
    let (_, batches) = collect_rows(output).await;
    let mut rows = Vec::new();
    for batch in &batches {
        let g = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("grp Int64");
        let s = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum Int64");
        for i in 0..batch.num_rows() {
            let gv = if g.is_null(i) {
                "NULL".to_string()
            } else {
                g.value(i).to_string()
            };
            let sv = if s.is_null(i) {
                "NULL".to_string()
            } else {
                s.value(i).to_string()
            };
            rows.push(format!("{gv},{sv}"));
        }
    }
    rows.sort();
    rows
}

/// 表 snapshot 中各数据文件的 (bucket_id, 行数)。
async fn snapshot_file_buckets(engine: &Engine, db: &str, table: &str) -> Vec<(u32, u64)> {
    use object_store::ObjectStoreExt;
    let meta = engine.load_target(db, table).await.unwrap();
    let raw = engine
        .metadata_store()
        .get(
            ferrolap_catalog::table_head_key(meta.id).as_slice(),
            ferrolap_catalog::ReadOptions::default(),
        )
        .await
        .unwrap()
        .expect("table head");
    let head = ferrolap_storage_api::decode_table_head(&raw).unwrap();
    let store = engine.shared_object_store();
    let bytes = store
        .get(&object_store::path::Path::from(head.snapshot_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot = ferrolap_storage_api::decode_snapshot(&head.snapshot_path, &bytes).unwrap();
    let mut out = Vec::new();
    for mref in &snapshot.manifests {
        let mb = store
            .get(&object_store::path::Path::from(mref.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = ferrolap_storage_api::decode_manifest(&mref.path, &mb).unwrap();
        for f in &manifest.files {
            out.push((f.bucket_id, f.num_rows));
        }
    }
    out
}

/// 阻塞项：SUM 溢出时单机按二补码回绕；分布式 partial 与 merge 都必须回绕。
///
/// - `big`：评审复现，4 行一次写入同一 segment，溢出发生在 partial 内；
/// - `split`：每行单独写入一个 segment，同一分组的各行分散在不同文件（按 HASH(id)
///   分桶后分布到不同 bucket，从而分配到不同节点），每个 partial 自身不溢出，
///   溢出只发生在 merge；另含一个全 NULL 分组，确认 NULL 语义不变。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_group_sum_overflow_wraps_like_single_node_with_one_and_three_nodes() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    session
        .execute_sql("CREATE TABLE big (id BIGINT, grp BIGINT, val BIGINT)")
        .await
        .unwrap();
    session
        .execute_sql(
            "INSERT INTO big VALUES (1,1,9223372036854775807),(2,1,10),(3,2,-9223372036854775808),(4,2,-10)",
        )
        .await
        .unwrap();
    session
        .execute_sql(
            "CREATE TABLE split (id BIGINT, grp BIGINT, val BIGINT) DISTRIBUTED BY HASH (id) BUCKETS 8",
        )
        .await
        .unwrap();
    for s in [
        "INSERT INTO split VALUES (1, 1, 9223372036854775807)",
        "INSERT INTO split VALUES (2, 1, 4)",
        "INSERT INTO split VALUES (3, 1, 6)",
        "INSERT INTO split VALUES (4, 2, -9223372036854775808)",
        "INSERT INTO split VALUES (5, 2, -4)",
        "INSERT INTO split VALUES (6, 2, -6)",
        "INSERT INTO split VALUES (7, 3, 9223372036854775807)",
        "INSERT INTO split VALUES (8, 3, 9223372036854775807)",
        "INSERT INTO split VALUES (9, 4, NULL)",
        "INSERT INTO split VALUES (10, 4, NULL)",
    ] {
        session.execute_sql(s).await.unwrap();
    }

    let split_files = snapshot_file_buckets(&engine, "db", "split").await;
    let mut split_buckets: Vec<u32> = split_files.iter().map(|(b, _)| *b).collect();
    split_buckets.sort_unstable();
    split_buckets.dedup();
    println!("split files (bucket, rows) = {split_files:?}, distinct buckets = {split_buckets:?}");
    assert_eq!(
        split_files.len(),
        10,
        "each INSERT must write its own segment"
    );

    let queries = [
        "SELECT grp, SUM(val) FROM big GROUP BY grp",
        "SELECT big.grp, SUM(big.val) AS total FROM big GROUP BY big.grp",
        "SELECT grp, SUM(val) FROM split GROUP BY grp",
        "SELECT split.grp, SUM(split.val) FROM split GROUP BY split.grp",
    ];

    // 1. 单机基线
    engine.disable_in_process_distributed_sql();
    let mut baseline = Vec::new();
    let mut baseline_text = Vec::new();
    for sql in queries {
        baseline.push(run_outcome(&session, sql).await);
        baseline_text.push(sorted_text_rows(&session, sql).await);
    }
    println!("baseline = {baseline_text:?}");
    assert_eq!(
        baseline_text[0],
        vec![
            "1,-9223372036854775799".to_string(),
            "2,9223372036854775798".to_string()
        ],
        "single-node SUM must wrap on i64 overflow"
    );
    assert_eq!(
        baseline_text[2],
        vec![
            "1,-9223372036854775799".to_string(),
            "2,9223372036854775798".to_string(),
            "3,-2".to_string(),
            "4,NULL".to_string(),
        ]
    );

    // 2. 打开内部开关，分别用 1 个和 3 个活跃节点比较
    for nodes in [&[1u64][..], &[1u64, 2, 3][..]] {
        let stats = enable_distributed(&engine, nodes);
        for ((sql, base), text) in queries
            .iter()
            .zip(baseline.iter())
            .zip(baseline_text.iter())
        {
            let ok_before = stats.distributed_ok();
            let got = run_outcome(&session, sql).await;
            let got_text = sorted_text_rows(&session, sql).await;
            println!("nodes={} {sql}: {got_text:?}", nodes.len());
            assert_eq!(
                &got, base,
                "nodes={nodes:?} {sql}: rows/column names/types/nullability must match single node"
            );
            assert_eq!(&got_text, text, "nodes={nodes:?} {sql}");
            assert_eq!(
                stats.distributed_ok(),
                ok_before + 2,
                "nodes={nodes:?} {sql}: both executions must run on the distributed path"
            );
        }
        assert_eq!(stats.fallback_unsupported(), 0, "nodes={nodes:?}");
        assert_eq!(stats.fallback_no_nodes(), 0, "nodes={nodes:?}");
        engine.disable_in_process_distributed_sql();
    }
}

// ---------------------------------------------------------------------------
// S1-E7：分布式单表扫描支持显式列投影
// ---------------------------------------------------------------------------

async fn seed_s1e7_tables(session: &crate::EmbeddedSession<'_>) {
    seed_tables(session).await;
    for s in [
        // a 含 NULL；b 为过滤列
        "CREATE TABLE m (id BIGINT, a BIGINT, b BIGINT, s VARCHAR(10), nn BIGINT NOT NULL)",
        "INSERT INTO m VALUES (1, 10, 1, 'x', 5), (2, 20, 2, 'y', 6), (3, NULL, 2, NULL, 7), (4, 40, 3, 'z', 8), (5, 20, 2, 'w', 9)",
        // 目录列名为大写 `A`
        "CREATE TABLE q (`A` BIGINT, b BIGINT)",
        "INSERT INTO q VALUES (1, 2), (3, 2), (4, 5)",
        // 空表
        "CREATE TABLE e7 (a BIGINT, b BIGINT)",
    ] {
        session.execute_sql(s).await.unwrap();
    }
}

/// 与 `assert_switch_on_matches_single_node` 相同，但使用指定的计算节点集合。
async fn assert_switch_on_matches_single_node_with(
    engine: &Engine,
    session: &crate::EmbeddedSession<'_>,
    nodes: &[u64],
    cases: &[(&str, bool)],
) {
    engine.disable_in_process_distributed_sql();
    let mut baseline = Vec::new();
    for (sql, _) in cases {
        baseline.push(run_outcome(session, sql).await);
    }
    let stats = enable_distributed(engine, nodes);
    for ((sql, expect_distributed), base) in cases.iter().zip(baseline.iter()) {
        let ok_before = stats.distributed_ok();
        let fb_before = stats.fallback_unsupported();
        let got = run_outcome(session, sql).await;
        assert_eq!(
            &got, base,
            "{sql} (nodes={nodes:?}): switch-on result/schema must match single node"
        );
        if *expect_distributed {
            assert_eq!(
                stats.distributed_ok(),
                ok_before + 1,
                "{sql} (nodes={nodes:?}): should run on the distributed path"
            );
            assert_eq!(stats.fallback_unsupported(), fb_before, "{sql}");
        } else {
            assert_eq!(
                stats.fallback_unsupported(),
                fb_before + 1,
                "{sql} (nodes={nodes:?}): must be counted as unsupported fallback"
            );
            assert_eq!(
                stats.distributed_ok(),
                ok_before,
                "{sql} (nodes={nodes:?}): must not count as distributed success"
            );
        }
    }
    assert_eq!(stats.fallback_no_nodes(), 0);
    engine.disable_in_process_distributed_sql();
}

fn outcome_columns(outcome: &QueryOutcome) -> Vec<String> {
    match outcome {
        QueryOutcome::Rows { columns, .. } => columns.iter().map(|c| c.0.clone()).collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// §3.4：显式列投影（换序、别名、同列多别名、限定列名）走分布式路径，列顺序、列名与单机一致；
/// 1 个计算节点与 3 个计算节点结果一致。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e7_explicit_projection_matches_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_s1e7_tables(&session).await;

    let cases = [
        ("SELECT b, a FROM m", true),
        ("SELECT a AS x FROM m WHERE b = 2", true),
        ("SELECT a, b AS y FROM m", true),
        ("SELECT a FROM m WHERE a = 20", true),
        ("SELECT a FROM m", true),
        ("SELECT b, a FROM m WHERE b = 2", true),
        ("SELECT a x FROM m", true),
        ("SELECT a AS `X`, b y FROM m", true),
        ("SELECT a AS x, a AS y FROM m", true),
        ("SELECT a AS x, a AS y FROM m WHERE b = 2", true),
        ("SELECT a, a AS x FROM m", true),
        ("SELECT b, a, b AS c FROM m", true),
        ("SELECT nn, a FROM m", true),
        // 书写大小写保留在输出列名中
        ("SELECT A FROM m", true),
        ("SELECT `A` FROM m", true),
        ("SELECT a, A FROM m", true),
        ("SELECT a AS x, a AS X FROM m", true),
        ("SELECT a AS X, b AS x FROM m", true),
        ("SELECT a AS A, a FROM m", true),
        // 限定列名与表别名
        ("SELECT m.b, m.a FROM m", true),
        ("SELECT z.b, a FROM m AS z WHERE z.b = 2", true),
        ("SELECT Z.a AS x FROM m AS z", true),
        ("SELECT b, a FROM db.m", true),
        // 负数字面量与反向比较
        ("SELECT b, a FROM m WHERE b = -2", true),
        ("SELECT a, b FROM m WHERE -2 = b", true),
        // 目录列为大写
        ("SELECT a, b FROM q", true),
        ("SELECT A, a FROM q", true),
        ("SELECT a AS A, a FROM q", true),
        ("SELECT A AS `A`, a FROM q", true),
        ("SELECT q.A, a FROM q WHERE b = 2", true),
        // 空表：输出 schema 仍与单机一致
        ("SELECT b, a FROM e7", true),
        ("SELECT a AS x FROM e7 WHERE b = 2", true),
    ];
    assert_switch_on_matches_single_node_with(&engine, &session, &[1, 2, 3], &cases).await;
    assert_switch_on_matches_single_node_with(&engine, &session, &[7], &cases).await;

    // 输出列名与顺序的直接断言。
    let stats = enable_distributed(&engine, &[1, 2]);
    let got = run_outcome(&session, "SELECT b, a FROM m").await;
    assert_eq!(outcome_columns(&got), vec!["b", "a"]);
    let got = run_outcome(&session, "SELECT a AS x, a AS y FROM m WHERE b = 2").await;
    assert_eq!(outcome_columns(&got), vec!["x", "y"]);
    assert!(
        matches!(&got, QueryOutcome::Rows { row_count: 3, .. }),
        "{got:?}"
    );
    assert_eq!(stats.distributed_ok(), 2);
}

/// §3.4：过滤列不在输出列中时走分布式路径，只返回 b = 2 的行，输出不含 b 列。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e7_filter_column_not_in_output_matches_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_s1e7_tables(&session).await;

    let cases = [
        ("SELECT a FROM m WHERE b = 2", true),
        ("SELECT a AS x FROM m WHERE b = 2", true),
        ("SELECT id, a FROM m WHERE b = 2", true),
        ("SELECT a, id FROM m WHERE 2 = b", true),
        ("SELECT a AS x, a AS y FROM m WHERE b = 2", true),
        ("SELECT nn FROM m WHERE b = 2", true),
        ("SELECT a FROM m WHERE b = 7", true),
        ("SELECT `A` FROM q WHERE b = 2", true),
        ("SELECT a FROM e7 WHERE b = 2", true),
    ];
    assert_switch_on_matches_single_node_with(&engine, &session, &[1, 2, 3], &cases).await;
    assert_switch_on_matches_single_node_with(&engine, &session, &[7], &cases).await;

    let stats = enable_distributed(&engine, &[1, 2, 3]);
    for (sql, name) in [
        ("SELECT a FROM m WHERE b = 2", "a"),
        ("SELECT a AS x FROM m WHERE b = 2", "x"),
    ] {
        let before = stats.distributed_ok();
        let (schema, batches) = collect_rows(session.execute_sql(sql).await.unwrap()).await;
        assert_eq!(stats.distributed_ok(), before + 1, "{sql}");
        assert_eq!(
            schema.fields().len(),
            1,
            "{sql}: filter column must not be output"
        );
        assert_eq!(schema.field(0).name(), name, "{sql}");
        let merged = concat_batches(schema.clone(), &batches).unwrap();
        let values = merged
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        let mut got: Vec<Option<i64>> = (0..values.len())
            .map(|i| values.is_valid(i).then(|| values.value(i)))
            .collect();
        got.sort();
        // b = 2 的行：id=2 (a=20)、id=3 (a=NULL)、id=5 (a=20)
        assert_eq!(got, vec![None, Some(20), Some(20)], "{sql}");
    }
}

/// §3.4：输出表达式名重复时回退单机，由单机给出错误；单机允许的同名输出列仍走分布式。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e7_duplicate_output_names_fall_back_to_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_s1e7_tables(&session).await;

    let base = run_outcome(&session, "SELECT a, a FROM m").await;
    assert!(
        matches!(&base, QueryOutcome::Err { message, .. } if message.contains("Projections require unique expression names")),
        "baseline must reject duplicate projection names: {base:?}"
    );

    let cases = [
        ("SELECT a, a FROM m", false),
        ("SELECT a AS x, b AS x FROM m", false),
        ("SELECT m.a, a FROM m", false),
        ("SELECT a, a AS a FROM m", false),
        ("SELECT A AS a, a FROM m", false),
        ("SELECT a, z.a FROM m AS z", false),
        ("SELECT A, `A` FROM q", false),
        ("SELECT a AS A, A FROM q", false),
        ("SELECT A AS a, a FROM q", false),
        ("SELECT q.a, a FROM q", false),
        ("SELECT a, a FROM m WHERE b = 2", false),
        // `*` 与显式列混用
        ("SELECT *, a FROM m", false),
        ("SELECT a, * FROM m", false),
        // 输出列名相同但表达式名不同，单机允许
        ("SELECT a AS x, a AS y FROM m", true),
    ];
    assert_switch_on_matches_single_node_with(&engine, &session, &[1, 2], &cases).await;
}

/// §3.4：表达式、非 Int64 列、ORDER BY、LIMIT、DISTINCT、聚合、其它过滤形式回退单机。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e7_unsupported_explicit_projection_falls_back() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_s1e7_tables(&session).await;

    let cases = [
        ("SELECT a + 1 FROM m", false),
        ("SELECT a + 1, b FROM m", false),
        ("SELECT s FROM m", false),
        ("SELECT a, s FROM m", false),
        ("SELECT s FROM m WHERE b = 2", false),
        ("SELECT a FROM m WHERE s = 'x'", false),
        ("SELECT a FROM m ORDER BY a", false),
        ("SELECT a FROM m LIMIT 1", false),
        ("SELECT DISTINCT a FROM m", false),
        ("SELECT SUM(a) FROM m", false),
        ("SELECT COUNT(*) FROM m", false),
        ("SELECT (a) FROM m", false),
        ("SELECT 1 FROM m", false),
        ("SELECT a FROM m WHERE b = 2 AND a = 20", false),
        ("SELECT a FROM m WHERE b <> 2", false),
        ("SELECT missing FROM m", false),
        ("SELECT M.a FROM m", false),
        ("SELECT m.a FROM m AS z", false),
        ("SELECT a FROM m WHERE M.b = 2", false),
        ("SELECT m.* FROM m", false),
    ];
    assert_switch_on_matches_single_node_with(&engine, &session, &[1, 2], &cases).await;
}

/// §3.4：主键行表的显式列查询仍整体回退单机。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e7_primary_key_row_table_explicit_projection_falls_back() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE r (id BIGINT NOT NULL, grp BIGINT, val BIGINT) PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO r VALUES (1,10,100),(2,10,200),(3,20,300)")
        .await
        .unwrap();
    session
        .execute_sql("DELETE FROM r WHERE id = 2")
        .await
        .unwrap();
    let kinds = snapshot_manifest_kinds(&engine, "db", "r").await;
    assert!(kinds.iter().any(|k| k == "PkIndex"), "{kinds:?}");

    let cases = [
        ("SELECT grp, val FROM r", false),
        ("SELECT val FROM r WHERE grp = 10", false),
        ("SELECT val AS v FROM r WHERE grp = 10", false),
        ("SELECT id FROM r WHERE val = 100", false),
    ];
    assert_switch_on_matches_single_node_with(&engine, &session, &[1, 2], &cases).await;
}

/// §3.4：未启用内部开关的默认会话行为不变（即使 NodeRegistry 已有活跃计算节点）。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e7_default_session_explicit_projection_unchanged() {
    let meta = Arc::new(MemMetaStore::new());
    let engine = Engine::open_with_config_and_store(&Config::default(), meta.clone()).unwrap();
    let session = engine.open_embedded_session();
    seed_s1e7_tables(&session).await;

    let queries = [
        "SELECT b, a FROM m",
        "SELECT a AS x FROM m WHERE b = 2",
        "SELECT a FROM m WHERE b = 2",
        "SELECT a, a FROM m",
    ];
    let mut baseline = Vec::new();
    for sql in queries {
        baseline.push(run_outcome(&session, sql).await);
    }

    let registry = NodeRegistry::new(meta);
    for id in [101, 102] {
        let lease = registry
            .register(joining_node(id), Duration::from_secs(60))
            .await
            .unwrap();
        registry
            .mark_active(NodeId(id), 1_000 + id, lease.id)
            .await
            .unwrap();
    }
    assert!(registry.list_active_compute_nodes().await.unwrap().len() >= 2);

    for (sql, base) in queries.iter().zip(baseline.iter()) {
        let got = run_outcome(&session, sql).await;
        assert_eq!(&got, base, "{sql}");
    }
    assert!(engine.distributed_sql_path_stats().is_none());

    // 打开开关后关闭，显式列查询恢复默认路径且结果不变。
    let stats = enable_distributed(&engine, &[1, 2]);
    let _ = run_outcome(&session, "SELECT b, a FROM m").await;
    assert_eq!(stats.distributed_ok(), 1);
    engine.disable_in_process_distributed_sql();
    assert!(engine.distributed_sql_path_stats().is_none());
    for (sql, base) in queries.iter().zip(baseline.iter()) {
        let got = run_outcome(&session, sql).await;
        assert_eq!(&got, base, "{sql}");
    }
}

/// 别名与另一输出列同名但一个保留关系限定、一个不保留时，单机报 AmbiguousColumn，回退单机。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e7_qualified_unqualified_name_conflict_falls_back() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_s1e7_tables(&session).await;

    let base = run_outcome(&session, "SELECT a AS b, b FROM m").await;
    assert!(
        matches!(&base, QueryOutcome::Err { kind, .. } if kind == "AmbiguousColumn"),
        "baseline must reject qualified/unqualified conflict: {base:?}"
    );

    let cases = [
        ("SELECT a AS b, b FROM m", false),
        ("SELECT b, a AS b FROM m", false),
        ("SELECT A AS b, b FROM m", false),
        ("SELECT a AS b, `b` FROM m", false),
        ("SELECT a AS b, b AS b FROM m", false),
        ("SELECT a AS b, id, b FROM m", false),
        ("SELECT a AS b, b FROM m AS z", false),
        ("SELECT b AS A, A FROM q", false),
        ("SELECT a AS b, b FROM q", false),
        ("SELECT a AS b, b FROM m WHERE b = 2", false),
        // 大小写不同不冲突；另一列已起别名时不保留限定
        ("SELECT a AS B, b FROM m", true),
        ("SELECT a AS b, B FROM m", true),
        ("SELECT a AS b, b AS c FROM m", true),
        ("SELECT a AS b FROM m", true),
        ("SELECT a AS b, a FROM m", true),
        ("SELECT b AS a, A FROM q", true),
    ];
    assert_switch_on_matches_single_node_with(&engine, &session, &[1, 2], &cases).await;
}
