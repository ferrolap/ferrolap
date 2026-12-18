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
        .execute_sql(
            "INSERT INTO t VALUES (1,10,100),(2,10,200),(3,20,300),(4,20,400),(5,10,50)",
        )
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
    assert!(stats.distributed_ok() > before_agg, "agg should be distributed");
    assert_eq!(sorted_fps(&agg_base.1), sorted_fps(&agg_dist.1));

    let before_join = stats.distributed_ok();
    let join_dist = collect_rows(session.execute_sql(join_sql).await.unwrap()).await;
    assert!(stats.distributed_ok() > before_join, "join should be distributed");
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
    let runtime =
        DistributedSqlRuntime::new_with_shared_store(store, nodes, Some(reader));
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
    let err = match crate::distributed_sql::try_distributed_query(
        &engine,
        &statement,
        Some("db"),
        pre,
    )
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
    let dispatcher = Arc::new(
        ferrolap_query::distributed::InProcessDispatcher::new(
            std::collections::HashMap::new(),
            Arc::new(ferrolap_query::distributed::LocalChannelExchange::new(8)),
        ),
    );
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
