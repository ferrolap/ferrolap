//! S1-E4 阶段 B 端到端验收测试（`docs/design/phase1-batch8-slices.md` §2.3 第 3 条）：
//! - 3 节点 Raft 元数据集群 + 2 个独立计算节点；计算节点启动 Flight 数据面服务并把实际地址登记到
//!   `NodeAddrs::flight`；
//! - 跨节点 hash shuffle 聚合与 Hash Join 的数据面完全经 `NodeAddrs::flight` 传输：发送侧经
//!   `do_put` 推送到目标节点 Flight 服务，协调端经 `do_get` 拉取；以各节点 Flight 服务接受的
//!   `do_put` / `do_get` 流计数证明数据确实经过 Flight；
//! - 结果与单机执行逐行一致；
//! - 杀死发送侧计算节点后，协调节点在限定时间内返回明确错误且不挂起；
//! - 不支持的远程 SQL 仍回退单机，结果与单机一致。

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::RecordBatch;
use ferrolap_common::Config;
use ferrolap_protocol::QueryOutput;
use ferrolap_server::cluster::{
    ClusterQueryCoordinator, ClusterSqlOutput, ComputeNodeConfig, ComputeNodeHandle,
    MetadataCluster,
};
use ferrolap_session::distributed::{SharedObjectStore, batch_row_fingerprints};
use ferrolap_storage_api::DurableLocalFileSystem;
use futures::StreamExt;

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("ferrolap-s1e4b-e2e-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn standalone_fingerprints(out: QueryOutput) -> Vec<Vec<u8>> {
    match out {
        QueryOutput::Rows { mut stream, .. } => {
            let mut fps = Vec::new();
            while let Some(item) = stream.next().await {
                let batch = item.expect("standalone batch");
                fps.extend(batch_row_fingerprints(&batch).expect("fingerprints"));
            }
            fps.sort();
            fps
        }
        QueryOutput::Affected { .. } => panic!("expected Rows output"),
    }
}

fn batch_fingerprints(batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    let mut fps = Vec::new();
    for batch in batches {
        fps.extend(batch_row_fingerprints(batch).expect("fingerprints"));
    }
    fps.sort();
    fps
}

fn flight_counts(nodes: &[&ComputeNodeHandle]) -> (u64, u64) {
    let mut puts = 0;
    let mut gets = 0;
    for node in nodes {
        let svc = node.flight_service().expect("flight service mounted");
        puts += svc.do_put_stream_count();
        gets += svc.do_get_stream_count();
    }
    (puts, gets)
}

async fn distributed_fingerprints(coord: &ClusterQueryCoordinator, sql: &str) -> Vec<Vec<u8>> {
    match coord.execute_sql(sql).await.expect("distributed sql") {
        ClusterSqlOutput::Distributed(res) => batch_fingerprints(&res.batches),
        ClusterSqlOutput::Standalone(_) => panic!("expected distributed path for: {sql}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_meta_two_compute_flight_shuffle_aggregation_and_join_match_standalone() {
    let root = temp_dir("cluster");
    let meta_dir = root.join("meta");
    let shared_obj_dir = root.join("shared-objects");
    std::fs::create_dir_all(&shared_obj_dir).unwrap();

    let meta_cluster = MetadataCluster::start_three_node(&meta_dir)
        .await
        .expect("start 3-node metadata cluster");
    let endpoints = meta_cluster.endpoints();
    assert_eq!(endpoints.len(), 3);
    let shared_store: SharedObjectStore =
        Arc::new(DurableLocalFileSystem::open(&shared_obj_dir).expect("open shared local store"));

    let compute1 = ComputeNodeHandle::start(ComputeNodeConfig::new(
        endpoints.clone(),
        Arc::clone(&shared_store),
    ))
    .await
    .expect("start compute1");
    let compute2 = ComputeNodeHandle::start(ComputeNodeConfig::new(
        endpoints.clone(),
        Arc::clone(&shared_store),
    ))
    .await
    .expect("start compute2");

    // 计算节点登记了非空 Flight 地址，且与控制面 rpc 地址不同。
    let registry = meta_cluster.node_registry();
    let active = registry
        .list_active_compute_nodes()
        .await
        .expect("list active compute nodes");
    assert_eq!(active.len(), 2);
    for node in &active {
        assert!(
            !node.addrs.flight.is_empty(),
            "compute node {} must advertise NodeAddrs::flight",
            node.node_id.0
        );
        assert_ne!(node.addrs.flight, node.addrs.rpc);
    }
    let advertised: Vec<String> = active.iter().map(|n| n.addrs.flight.clone()).collect();
    assert!(advertised.contains(&compute1.flight_addr().to_string()));
    assert!(advertised.contains(&compute2.flight_addr().to_string()));
    assert_ne!(compute1.flight_addr(), compute2.flight_addr());

    let config = Config::default();
    let coord = ClusterQueryCoordinator::open(
        &config,
        meta_cluster.meta_client(),
        Arc::clone(&shared_store),
        "s1e4b",
    )
    .expect("open coordinator");

    coord
        .execute_sql("CREATE DATABASE s1e4b")
        .await
        .expect("create db");
    coord
        .execute_sql(
            "CREATE TABLE s1e4b.metrics (id BIGINT, grp BIGINT, val BIGINT) \
             DUPLICATE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 4",
        )
        .await
        .expect("create metrics");
    coord
        .execute_sql(
            "CREATE TABLE s1e4b.dims (grp BIGINT, label BIGINT) \
             DUPLICATE KEY (grp) DISTRIBUTED BY HASH(grp) BUCKETS 4",
        )
        .await
        .expect("create dims");
    for i in 0..6 {
        let base = i * 10;
        let values: Vec<String> = (1..=10)
            .map(|k| {
                let id = base + k;
                format!("({id}, {}, {})", (id % 7) * 10, id * 3)
            })
            .collect();
        coord
            .execute_sql(&format!(
                "INSERT INTO s1e4b.metrics VALUES {}",
                values.join(", ")
            ))
            .await
            .expect("insert metrics");
    }
    coord
        .execute_sql(
            "INSERT INTO s1e4b.dims VALUES (0, 100), (10, 110), (20, 120), (30, 130), (40, 140), (50, 150)",
        )
        .await
        .expect("insert dims");

    let nodes = [&compute1, &compute2];

    // 1. 跨节点 hash shuffle 聚合。
    let before = flight_counts(&nodes);
    let group_sql = "SELECT grp, SUM(val) AS total FROM s1e4b.metrics GROUP BY grp";
    let dist = distributed_fingerprints(&coord, group_sql).await;
    let standalone =
        standalone_fingerprints(coord.execute_standalone(group_sql).await.unwrap()).await;
    assert!(!standalone.is_empty());
    assert_eq!(
        dist, standalone,
        "hash shuffle aggregation must match standalone"
    );
    let after = flight_counts(&nodes);
    assert!(
        after.0 > before.0,
        "aggregation shuffle must push partitions via Flight do_put: {before:?} -> {after:?}"
    );
    assert!(
        after.1 > before.1,
        "aggregation shuffle must pull partitions via Flight do_get: {before:?} -> {after:?}"
    );

    // 2. 跨节点 Hash Join。
    let before = flight_counts(&nodes);
    let join = coord
        .execute_distributed_hash_join("s1e4b.metrics", "s1e4b.dims", "grp", "grp")
        .await
        .expect("distributed hash join");
    assert!(join.assignments_count >= 2);
    let join_fps = batch_fingerprints(&join.batches);
    let join_sql = "SELECT m.id, m.grp, m.val, d.label FROM s1e4b.metrics m JOIN s1e4b.dims d ON m.grp = d.grp";
    let standalone_join =
        standalone_fingerprints(coord.execute_standalone(join_sql).await.unwrap()).await;
    assert!(!standalone_join.is_empty());
    assert_eq!(join_fps, standalone_join, "hash join must match standalone");
    let after = flight_counts(&nodes);
    assert!(after.0 > before.0, "join shuffle must use Flight do_put");
    assert!(after.1 > before.1, "join shuffle must use Flight do_get");

    // 3. SQL 文本中的 JOIN 不在远程 SQL 子集内，仍回退单机且结果一致。
    match coord.execute_sql(join_sql).await.expect("join sql") {
        ClusterSqlOutput::Standalone(out) => {
            let got = standalone_fingerprints(out).await;
            assert_eq!(got, standalone_join);
        }
        ClusterSqlOutput::Distributed(_) => panic!("JOIN SQL must keep falling back to standalone"),
    }

    // 4. 杀死发送侧计算节点：节点仍在活跃列表中（租约未到期），协调端必须返回明确错误且不挂起。
    compute2.kill_ungraceful().await;
    let still_listed = registry
        .list_active_compute_nodes()
        .await
        .expect("list active");
    assert_eq!(
        still_listed.len(),
        2,
        "killed node stays registered until lease expiry"
    );
    let agg = tokio::time::timeout(Duration::from_secs(60), coord.execute_sql(group_sql))
        .await
        .expect("aggregation after killing sender must not hang");
    let err = match agg {
        Err(err) => err,
        Ok(_) => panic!("aggregation after killing sender must fail"),
    };
    assert!(!err.message().is_empty(), "error must be explicit");

    let join_after_kill = tokio::time::timeout(
        Duration::from_secs(60),
        coord.execute_distributed_hash_join("s1e4b.metrics", "s1e4b.dims", "grp", "grp"),
    )
    .await
    .expect("join after killing sender must not hang");
    assert!(
        join_after_kill.is_err(),
        "join after killing sender must fail"
    );

    compute1
        .shutdown_graceful()
        .await
        .expect("shutdown compute1");
    coord.engine().shut_down();
    meta_cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}
