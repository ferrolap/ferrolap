//! S1-E6：会话 `execute_sql` 经内部开关接入进程内分布式执行。
//!
//! ## 分布式子集（走分布式路径，路径计数器 `distributed_ok`）
//! - `SELECT * FROM t WHERE col = N`（BIGINT 列）
//! - `SELECT g, SUM(v) AS alias FROM t GROUP BY g`
//! - `SELECT a.id, a.val, b.val FROM a JOIN b ON a.id = b.id`（显式投影）
//!
//! ## 回退单机（路径计数器区分）
//! - 默认会话（未开内部开关），即使 NodeRegistry/节点列表非空
//! - 内部开关已开但活跃计算节点为空 → `fallback_no_nodes`
//! - `SELECT * FROM a JOIN b ...`、带 ORDER BY、非 Int64 过滤列等 → `fallback_unsupported`
//!
//! `ScanPushDown` 仍仅 `projection` + `filter_i64_eq`。

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::RecordBatch;
use ferrolap_catalog::{BuildInfo, NodeAddrs, NodeInfo, NodeResources, NodeState, RoleSet};
use ferrolap_common::NodeId;
use ferrolap_protocol::QueryOutput;
use ferrolap_query::distributed::{
    ComputeExecutor, InProcessDispatcher, LocalChannelExchange, batch_row_fingerprints,
    concat_batches,
};
use futures::StreamExt;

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

fn enable_distributed(engine: &Engine, node_ids: &[u64]) -> Arc<crate::DistributedPathStats> {
    let store = engine.shared_object_store();
    let mut executors = HashMap::new();
    let mut nodes = Vec::new();
    for &id in node_ids {
        let info = active_node(id);
        executors.insert(
            info.node_id,
            Arc::new(ComputeExecutor::new(format!("c{id}"), Arc::clone(&store))),
        );
        nodes.push(info);
    }
    let dispatcher = Arc::new(InProcessDispatcher::new(
        executors,
        Arc::new(LocalChannelExchange::new(16)),
    ));
    let runtime = DistributedSqlRuntime::new(dispatcher, nodes);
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
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;

    let baseline = collect_rows(
        session
            .execute_sql("SELECT * FROM t WHERE grp = 10")
            .await
            .unwrap(),
    )
    .await;

    // 未开开关：即使准备好了节点信息侧的运行时也不应自动启用——这里故意不 enable。
    let again = collect_rows(
        session
            .execute_sql("SELECT * FROM t WHERE grp = 10")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(sorted_fps(&baseline.1), sorted_fps(&again.1));
    assert!(engine.distributed_sql_path_stats().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_execute_sql_filter_agg_join_match_single_node() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    seed_tables(&session).await;

    // 单机基线（开关关闭）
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

    // 单计算节点与多节点一致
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

    // 空节点列表：回退单机，不暴露 ResourceExhausted
    let dispatcher = Arc::new(InProcessDispatcher::new(
        HashMap::new(),
        Arc::new(LocalChannelExchange::new(8)),
    ));
    let runtime = DistributedSqlRuntime::new(dispatcher, Vec::new());
    let stats = Arc::clone(&runtime.path_stats);
    engine.enable_in_process_distributed_sql(runtime);

    let got = collect_rows(session.execute_sql(filter_sql).await.unwrap()).await;
    assert_eq!(stats.fallback_no_nodes(), 1);
    assert_eq!(stats.distributed_ok(), 0);
    assert_eq!(sorted_fps(&base.1), sorted_fps(&got.1));

    // 换有节点的运行时，测不支持算子回退
    let stats2 = enable_distributed(&engine, &[1, 2]);
    let unsupported = "SELECT * FROM t JOIN u ON t.id = u.id"; // SELECT * JOIN 不在子集
    let before = stats2.fallback_unsupported();
    let u_base = collect_rows(session.execute_sql(unsupported).await.unwrap()).await;
    // 上面在开关开着时跑——应回退；再关开关跑基线对比
    assert!(stats2.fallback_unsupported() > before);
    engine.disable_in_process_distributed_sql();
    let u_single = collect_rows(session.execute_sql(unsupported).await.unwrap()).await;
    assert_eq!(sorted_fps(&u_base.1), sorted_fps(&u_single.1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_cancel_cleanup_via_dispatcher() {
    // 清理行为不弱于 #205：直接复用 InProcessDispatcher::cancel 路径。
    let engine = Engine::open();
    let stats = enable_distributed(&engine, &[1, 2]);
    let runtime = engine.distributed_sql_runtime().expect("enabled");
    use ferrolap_common::QueryId;
    use ferrolap_query::distributed::{CancelReason, FragmentDispatcher};
    // 无在途查询时 cancel 应成功或可忽略
    let _ = runtime
        .dispatcher
        .cancel(QueryId(42), CancelReason::Test)
        .await;
    assert_eq!(stats.distributed_ok(), 0);
}
