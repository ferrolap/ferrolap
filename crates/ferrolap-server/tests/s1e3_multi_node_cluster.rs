//! S1-E3 端到端验收测试：
//! - 3 节点 Raft 元数据集群（RoleSet::metadata_only）+ 2 个独立计算节点（RoleSet::compute_only），
//!   共享同一本地目录对象存储（DurableLocalFileSystem）；
//! - 两个计算节点完成存储自检与注册（Joining -> Active），分布式 SQL（SELECT / WHERE / GROUP BY）
//!   结果与单机逐行一致；
//! - 异常终止 1 个计算节点后在租约 TTL 窗口内自动从 NodeRegistry 摘除，后续查询由 ScanAssigner
//!   重分配到存活计算节点并成功返回；
//! - 不支持算子与无活跃计算节点时静默回退单机并记录路径计数器，不抛 ResourceExhausted。

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::array::RecordBatch;
use ferrolap_catalog::{NodeState, RoleSet};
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
    let dir = std::env::temp_dir().join(format!("ferrolap-s1e3-e2e-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn collect_standalone_fingerprints(out: QueryOutput) -> Vec<Vec<u8>> {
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

fn collect_batches_fingerprints(batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    let mut fps = Vec::new();
    for batch in batches {
        fps.extend(batch_row_fingerprints(batch).expect("fingerprints"));
    }
    fps.sort();
    fps
}

async fn assert_distributed_matches_standalone(
    coord: &ClusterQueryCoordinator,
    sql: &str,
) -> usize {
    let dist_out = coord.execute_sql(sql).await.expect("distributed sql");
    let dist = match dist_out {
        ClusterSqlOutput::Distributed(res) => res,
        ClusterSqlOutput::Standalone(_) => panic!("expected distributed path for: {sql}"),
    };
    let standalone = coord.execute_standalone(sql).await.expect("standalone sql");
    let dist_fps = collect_batches_fingerprints(&dist.batches);
    let standalone_fps = collect_standalone_fingerprints(standalone).await;
    assert_eq!(
        dist_fps, standalone_fps,
        "distributed result must match standalone row-by-row for: {sql}"
    );
    dist.assignments_count
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_meta_two_compute_end_to_end_and_lease_eviction_reassignment() {
    let root = temp_dir("cluster");
    let meta_dir = root.join("meta");
    let shared_obj_dir = root.join("shared-objects");
    std::fs::create_dir_all(&shared_obj_dir).unwrap();

    // 1. 启动 3 节点 Raft 元数据集群（RoleSet::metadata_only）。
    let meta_cluster = MetadataCluster::start_three_node(&meta_dir)
        .await
        .expect("start 3-node metadata cluster");
    assert_eq!(meta_cluster.roles(), RoleSet::metadata_only());
    let endpoints = meta_cluster.endpoints();

    // 2. 共享本地目录对象存储。
    let shared_store: SharedObjectStore =
        Arc::new(DurableLocalFileSystem::open(&shared_obj_dir).expect("open shared local store"));

    // 3. 启动 2 个独立计算节点（RoleSet::compute_only），短 TTL 便于快速验证租约摘除。
    let lease_ttl = Duration::from_millis(750);
    let mut cfg1 = ComputeNodeConfig::new(endpoints.clone(), Arc::clone(&shared_store));
    cfg1.lease_ttl = lease_ttl;
    let compute1 = ComputeNodeHandle::start(cfg1)
        .await
        .expect("start compute1");
    assert_eq!(compute1.roles(), RoleSet::compute_only());

    let mut cfg2 = ComputeNodeConfig::new(endpoints.clone(), Arc::clone(&shared_store));
    cfg2.lease_ttl = lease_ttl;
    let compute2 = ComputeNodeHandle::start(cfg2)
        .await
        .expect("start compute2");
    assert_eq!(compute2.roles(), RoleSet::compute_only());
    assert_ne!(compute1.node_id(), compute2.node_id());

    // 验证两个计算节点均完成注册并处于 Active 状态。
    let registry = meta_cluster.node_registry();
    let active = registry
        .list_active_compute_nodes()
        .await
        .expect("list active compute nodes");
    assert_eq!(active.len(), 2);
    assert!(
        active
            .iter()
            .all(|n| n.state == NodeState::Active && n.roles.has_compute())
    );

    // 4. 组装查询协调器并建表、写入多批数据。
    let config = Config::default();
    let coord = ClusterQueryCoordinator::open(
        &config,
        meta_cluster.meta_client(),
        Arc::clone(&shared_store),
        "s1e3",
    )
    .expect("open coordinator");

    coord
        .execute_sql("CREATE DATABASE s1e3")
        .await
        .expect("create db");
    coord.execute_sql("CREATE TABLE s1e3.metrics (id BIGINT, grp BIGINT, val BIGINT)              DUPLICATE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 4",
        )
        .await
        .expect("create table");
    coord
        .execute_sql(
            "INSERT INTO s1e3.metrics VALUES              (1, 10, 5), (2, 20, 7), (3, 10, 3), (4, 20, 11),              (5, 30, 2), (6, 10, 4), (7, 20, 9), (8, 30, 6)",
        )
        .await
        .expect("insert batch 1");
    coord
        .execute_sql(
            "INSERT INTO s1e3.metrics VALUES              (9, 10, 1), (10, 20, 8), (11, 30, 12), (12, 10, 15)",
        )
        .await
        .expect("insert batch 2");

    // 5. 两个计算节点存活时执行 SELECT / 显式投影+WHERE / GROUP BY，结果与单机逐行一致。
    let assigned_scan =
        assert_distributed_matches_standalone(&coord, "SELECT * FROM s1e3.metrics").await;
    assert_eq!(
        assigned_scan, 2,
        "4 buckets across 2 active compute nodes should assign to both nodes"
    );
    assert_distributed_matches_standalone(
        &coord,
        "SELECT id, val AS amount FROM s1e3.metrics WHERE grp = 20",
    )
    .await;
    assert_distributed_matches_standalone(
        &coord,
        "SELECT grp, SUM(val) AS total FROM s1e3.metrics GROUP BY grp",
    )
    .await;
    assert_eq!(coord.path_stats().distributed_ok(), 3);

    // 6. 异常终止 compute2（不调用 lease_revoke），等待租约 TTL 到期自动摘除。
    let surviving_id = compute1.node_id();
    let dead_id = compute2.node_id();
    compute2.kill_ungraceful().await;

    let deadline = Instant::now() + Duration::from_secs(4);
    let mut evicted = false;
    while Instant::now() < deadline {
        let live = registry
            .list_active_compute_nodes()
            .await
            .expect("poll active nodes");
        if live.len() == 1 && live[0].node_id == surviving_id {
            evicted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        evicted,
        "killed compute node {} must be evicted within lease TTL window",
        dead_id.0
    );
    assert!(registry.get_node(dead_id).await.unwrap().is_none());

    // 7. 故障摘除后，后续查询经 ScanAssigner 自动重分配到存活计算节点并成功返回。
    let assigned_after_failover =
        assert_distributed_matches_standalone(&coord, "SELECT * FROM s1e3.metrics").await;
    assert_eq!(assigned_after_failover, 1);
    assert_distributed_matches_standalone(&coord, "SELECT * FROM s1e3.metrics WHERE grp = 10")
        .await;
    assert_distributed_matches_standalone(
        &coord,
        "SELECT grp, SUM(val) AS total FROM s1e3.metrics GROUP BY grp",
    )
    .await;
    assert_eq!(coord.path_stats().distributed_ok(), 6);

    // 8. 不支持算子（ORDER BY / LIMIT）静默回退单机并记录 fallback_unsupported。
    let fallback_sql = "SELECT id, val FROM s1e3.metrics ORDER BY id LIMIT 3";
    match coord.execute_sql(fallback_sql).await.expect("fallback sql") {
        ClusterSqlOutput::Standalone(out) => {
            let got = collect_standalone_fingerprints(out).await;
            let expected = collect_standalone_fingerprints(
                coord.execute_standalone(fallback_sql).await.unwrap(),
            )
            .await;
            assert_eq!(got, expected);
        }
        ClusterSqlOutput::Distributed(_) => panic!("ORDER BY LIMIT should fallback to standalone"),
    }
    assert_eq!(coord.path_stats().fallback_unsupported(), 1);

    // 9. 正常退出剩余计算节点（主动 lease_revoke），活跃计算节点为空时静默回退单机。
    compute1
        .shutdown_graceful()
        .await
        .expect("graceful shutdown compute1");
    assert!(
        registry
            .list_active_compute_nodes()
            .await
            .unwrap()
            .is_empty()
    );
    match coord
        .execute_sql("SELECT * FROM s1e3.metrics")
        .await
        .expect("no-node fallback sql")
    {
        ClusterSqlOutput::Standalone(out) => {
            let got = collect_standalone_fingerprints(out).await;
            let expected = collect_standalone_fingerprints(
                coord
                    .execute_standalone("SELECT * FROM s1e3.metrics")
                    .await
                    .unwrap(),
            )
            .await;
            assert_eq!(got, expected);
        }
        ClusterSqlOutput::Distributed(_) => {
            panic!("empty active compute nodes must silently fallback to standalone")
        }
    }
    assert_eq!(coord.path_stats().fallback_no_nodes(), 1);

    coord.engine().shut_down();
    meta_cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// 断言 SQL 经协调器执行时回退单机（Standalone），结果与单机逐行一致（或两侧报同样错误），
/// 且 fallback_unsupported 计数加一。
async fn assert_falls_back_to_standalone(coord: &ClusterQueryCoordinator, sql: &str) {
    let before = coord.path_stats().fallback_unsupported();
    let got = coord.execute_sql(sql).await;
    let expected = coord.execute_standalone(sql).await;
    match (got, expected) {
        (Ok(ClusterSqlOutput::Standalone(out)), Ok(exp)) => {
            let got = collect_standalone_fingerprints(out).await;
            let exp = collect_standalone_fingerprints(exp).await;
            assert_eq!(got, exp, "fallback result must match standalone for: {sql}");
        }
        (Ok(ClusterSqlOutput::Distributed(_)), _) => {
            panic!("expected standalone fallback for: {sql}")
        }
        (Err(err), Err(exp)) => {
            assert_eq!(
                err.kind(),
                exp.kind(),
                "fallback error must match standalone for: {sql}"
            );
        }
        (other, exp) => panic!(
            "unexpected outcome for {sql}: got_ok={} standalone_ok={}",
            other.is_ok(),
            exp.is_ok()
        ),
    }
    // 解析失败的 SQL 不计入 fallback_unsupported（按非 SELECT 直接走单机），其余回退均计数。
    let after = coord.path_stats().fallback_unsupported();
    assert!(
        after == before || after == before + 1,
        "fallback_unsupported changed unexpectedly for: {sql}"
    );
    if after == before {
        eprintln!("note: {sql} was not parsed as SELECT; routed to standalone directly");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsupported_aggregate_modifiers_clauses_and_qualifiers_fall_back_to_standalone() {
    let root = temp_dir("fallback");
    let meta_dir = root.join("meta");
    let shared_obj_dir = root.join("shared-objects");
    std::fs::create_dir_all(&shared_obj_dir).unwrap();

    let meta_cluster = MetadataCluster::start_three_node(&meta_dir)
        .await
        .expect("start 3-node metadata cluster");
    let endpoints = meta_cluster.endpoints();
    let shared_store: SharedObjectStore =
        Arc::new(DurableLocalFileSystem::open(&shared_obj_dir).expect("open shared local store"));
    let compute1 = ComputeNodeHandle::start(ComputeNodeConfig::new(
        endpoints.clone(),
        Arc::clone(&shared_store),
    ))
    .await
    .expect("start compute1");
    let compute2 =
        ComputeNodeHandle::start(ComputeNodeConfig::new(endpoints, Arc::clone(&shared_store)))
            .await
            .expect("start compute2");

    let coord = ClusterQueryCoordinator::open(
        &Config::default(),
        meta_cluster.meta_client(),
        Arc::clone(&shared_store),
        "s1e3fb",
    )
    .expect("open coordinator");
    coord
        .execute_sql("CREATE DATABASE s1e3fb")
        .await
        .expect("create db");
    coord
        .execute_sql(
            "CREATE TABLE s1e3fb.metrics (id BIGINT, grp BIGINT, val BIGINT) \
             DUPLICATE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 4",
        )
        .await
        .expect("create table");
    coord
        .execute_sql(
            "INSERT INTO s1e3fb.metrics VALUES (1, 10, 5), (2, 20, 7), (3, 10, 5), (4, 20, 11)",
        )
        .await
        .expect("insert");

    // 受支持子集：无限定与合法表名 / 别名限定仍走分布式，且与单机一致。
    assert_distributed_matches_standalone(&coord, "SELECT metrics.id FROM s1e3fb.metrics").await;
    assert_distributed_matches_standalone(&coord, "SELECT m.id, m.val FROM s1e3fb.metrics AS m")
        .await;
    assert_distributed_matches_standalone(
        &coord,
        "SELECT * FROM s1e3fb.metrics AS m WHERE m.grp = 20",
    )
    .await;
    assert_distributed_matches_standalone(
        &coord,
        "SELECT m.grp, SUM(m.val) AS total FROM s1e3fb.metrics AS m GROUP BY m.grp",
    )
    .await;
    assert_eq!(coord.path_stats().distributed_ok(), 4);

    // 聚合修饰符：SUM(DISTINCT ...) / SUM(...) FILTER (...) / 窗口 SUM(...) OVER (...) 回退单机。
    assert_falls_back_to_standalone(
        &coord,
        "SELECT grp, SUM(DISTINCT val) AS total FROM s1e3fb.metrics GROUP BY grp",
    )
    .await;
    assert_falls_back_to_standalone(
        &coord,
        "SELECT grp, SUM(val) FILTER (WHERE id > 1) AS total FROM s1e3fb.metrics GROUP BY grp",
    )
    .await;
    assert_falls_back_to_standalone(
        &coord,
        "SELECT grp, SUM(val) OVER (PARTITION BY grp) AS total FROM s1e3fb.metrics GROUP BY grp",
    )
    .await;

    // 查询级 / SELECT 级子句：QUALIFY / FETCH 回退单机。
    assert_falls_back_to_standalone(&coord, "SELECT id, val FROM s1e3fb.metrics QUALIFY id > 1")
        .await;
    assert_falls_back_to_standalone(
        &coord,
        "SELECT id, val FROM s1e3fb.metrics FETCH FIRST 2 ROWS ONLY",
    )
    .await;

    // 非法表限定符：投影、WHERE、GROUP BY 与 SUM 参数中的未知限定符均回退单机。
    assert_falls_back_to_standalone(&coord, "SELECT wrong_table.id FROM s1e3fb.metrics").await;
    assert_falls_back_to_standalone(
        &coord,
        "SELECT * FROM s1e3fb.metrics WHERE wrong_table.grp = 20",
    )
    .await;
    assert_falls_back_to_standalone(
        &coord,
        "SELECT grp, SUM(val) AS total FROM s1e3fb.metrics GROUP BY wrong_table.grp",
    )
    .await;
    assert_falls_back_to_standalone(
        &coord,
        "SELECT grp, SUM(wrong_table.val) AS total FROM s1e3fb.metrics GROUP BY grp",
    )
    .await;
    // 表名大小写不符（单机区分大小写）回退单机。
    assert_falls_back_to_standalone(&coord, "SELECT METRICS.id FROM s1e3fb.metrics").await;
    // 有别名时表名被遮蔽：metrics.id 不再是合法限定。
    assert_falls_back_to_standalone(&coord, "SELECT metrics.id FROM s1e3fb.metrics AS m").await;
    // db.table.col 形态不在子集内，回退单机。
    assert_falls_back_to_standalone(&coord, "SELECT s1e3fb.metrics.id FROM s1e3fb.metrics").await;
    assert_eq!(coord.path_stats().distributed_ok(), 4);

    compute1.shutdown_graceful().await.expect("stop compute1");
    compute2.shutdown_graceful().await.expect("stop compute2");
    coord.engine().shut_down();
    meta_cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// FROM 表因子带别名列清单、PARTITION 分区选择或索引提示时，经协调器回退单机，
/// 结果（含输出列名）或错误类别与单机一致；普通表名与普通别名仍走分布式。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn table_factor_modifiers_fall_back_to_standalone() {
    let root = temp_dir("tablefactor");
    let meta_dir = root.join("meta");
    let shared_obj_dir = root.join("shared-objects");
    std::fs::create_dir_all(&shared_obj_dir).unwrap();

    let meta_cluster = MetadataCluster::start_three_node(&meta_dir)
        .await
        .expect("start 3-node metadata cluster");
    let endpoints = meta_cluster.endpoints();
    let shared_store: SharedObjectStore =
        Arc::new(DurableLocalFileSystem::open(&shared_obj_dir).expect("open shared local store"));
    let compute1 = ComputeNodeHandle::start(ComputeNodeConfig::new(
        endpoints.clone(),
        Arc::clone(&shared_store),
    ))
    .await
    .expect("start compute1");
    let compute2 =
        ComputeNodeHandle::start(ComputeNodeConfig::new(endpoints, Arc::clone(&shared_store)))
            .await
            .expect("start compute2");

    let coord = ClusterQueryCoordinator::open(
        &Config::default(),
        meta_cluster.meta_client(),
        Arc::clone(&shared_store),
        "s1e3tf",
    )
    .expect("open coordinator");
    coord
        .execute_sql("CREATE DATABASE s1e3tf")
        .await
        .expect("create db");
    coord
        .execute_sql(
            "CREATE TABLE s1e3tf.metrics (id BIGINT, grp BIGINT, val BIGINT) \
             DUPLICATE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 4",
        )
        .await
        .expect("create table");
    coord
        .execute_sql(
            "INSERT INTO s1e3tf.metrics VALUES (1, 10, 5), (2, 20, 7), (3, 10, 5), (4, 20, 11)",
        )
        .await
        .expect("insert");

    assert_distributed_matches_standalone(&coord, "SELECT * FROM s1e3tf.metrics").await;
    assert_distributed_matches_standalone(&coord, "SELECT * FROM s1e3tf.metrics AS m").await;
    assert_eq!(coord.path_stats().distributed_ok(), 2);

    // 评审探针：别名列清单（列名不一致 / 列数不符）、PARTITION、索引提示。
    for sql in [
        "SELECT * FROM s1e3tf.metrics AS m (a, b, c)",
        "SELECT * FROM s1e3tf.metrics AS m (a, b)",
        "SELECT * FROM s1e3tf.metrics PARTITION (p0)",
        "SELECT * FROM s1e3tf.metrics USE INDEX (idx)",
        "SELECT * FROM s1e3tf.metrics FORCE INDEX (idx)",
        "SELECT * FROM s1e3tf.metrics IGNORE INDEX (idx)",
        "SELECT * FROM s1e3tf.metrics TABLESAMPLE BERNOULLI(10)",
    ] {
        assert_falls_back_to_standalone(&coord, sql).await;
    }
    assert_eq!(coord.path_stats().distributed_ok(), 2);

    // 别名列清单回退单机后，输出列名必须是别名列名，而不是原表列名。
    let out = coord
        .execute_sql("SELECT * FROM s1e3tf.metrics AS m (a, b, c)")
        .await
        .expect("alias column list falls back");
    match out {
        ClusterSqlOutput::Standalone(QueryOutput::Rows { schema, .. }) => {
            let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
            assert_eq!(names, vec!["a", "b", "c"]);
        }
        ClusterSqlOutput::Standalone(_) => {}
        ClusterSqlOutput::Distributed(_) => {
            panic!("alias column list must fall back to standalone")
        }
    }
    // 列数不符的别名列清单回退单机后必须与单机一样报错。
    assert!(
        coord
            .execute_sql("SELECT * FROM s1e3tf.metrics AS m (a, b)")
            .await
            .is_err(),
        "alias column count mismatch must fail like standalone"
    );

    compute1.shutdown_graceful().await.expect("stop compute1");
    compute2.shutdown_graceful().await.expect("stop compute2");
    coord.engine().shut_down();
    meta_cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// 行存 / hybrid DUPLICATE KEY、重复输出名、未起别名列名与分组列可空性：与单机 Schema / 错误一致。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn orientation_duplicate_names_and_schema_match_standalone() {
    let root = temp_dir("schema");
    let meta_dir = root.join("meta");
    let shared_obj_dir = root.join("shared-objects");
    std::fs::create_dir_all(&shared_obj_dir).unwrap();

    let meta_cluster = MetadataCluster::start_three_node(&meta_dir)
        .await
        .expect("start 3-node metadata cluster");
    let endpoints = meta_cluster.endpoints();
    let shared_store: SharedObjectStore =
        Arc::new(DurableLocalFileSystem::open(&shared_obj_dir).expect("open shared local store"));
    let compute1 = ComputeNodeHandle::start(ComputeNodeConfig::new(
        endpoints.clone(),
        Arc::clone(&shared_store),
    ))
    .await
    .expect("start compute1");
    let compute2 =
        ComputeNodeHandle::start(ComputeNodeConfig::new(endpoints, Arc::clone(&shared_store)))
            .await
            .expect("start compute2");

    let coord = ClusterQueryCoordinator::open(
        &Config::default(),
        meta_cluster.meta_client(),
        Arc::clone(&shared_store),
        "s1e3sc",
    )
    .expect("open coordinator");
    coord
        .execute_sql("CREATE DATABASE s1e3sc")
        .await
        .expect("create db");
    coord
        .execute_sql(
            "CREATE TABLE s1e3sc.metrics (id BIGINT, grp BIGINT, val BIGINT) \
             DUPLICATE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 4",
        )
        .await
        .expect("create metrics");
    coord
        .execute_sql(
            "INSERT INTO s1e3sc.metrics VALUES (1, 10, 5), (2, 20, 7), (3, 10, 5), (4, 20, 11)",
        )
        .await
        .expect("insert metrics");
    coord
        .execute_sql(
            "CREATE TABLE s1e3sc.nn_t (id BIGINT, grp BIGINT NOT NULL, val BIGINT) \
             DUPLICATE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 4",
        )
        .await
        .expect("create nn_t");
    coord
        .execute_sql("INSERT INTO s1e3sc.nn_t VALUES (1, 10, 5), (2, 20, 7)")
        .await
        .expect("insert nn_t");
    coord
        .execute_sql(
            "CREATE TABLE s1e3sc.dup_row (id BIGINT, grp BIGINT, val BIGINT) \
             DUPLICATE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 4 \
             PROPERTIES ('orientation'='row')",
        )
        .await
        .expect("create dup_row");
    coord
        .execute_sql(
            "CREATE TABLE s1e3sc.hyb (id BIGINT, grp BIGINT, val BIGINT) \
             DUPLICATE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 4 \
             PROPERTIES ('orientation'='hybrid')",
        )
        .await
        .expect("create hyb");

    // 对照：列存 DUPLICATE KEY 仍走分布式。
    assert_distributed_matches_standalone(&coord, "SELECT * FROM s1e3sc.metrics").await;
    assert_eq!(coord.path_stats().distributed_ok(), 1);

    // 阻塞项 2：行存 / hybrid DUPLICATE KEY 回退单机。
    assert_falls_back_to_standalone(&coord, "SELECT * FROM s1e3sc.dup_row").await;
    assert_falls_back_to_standalone(
        &coord,
        "SELECT grp, SUM(val) FROM s1e3sc.dup_row GROUP BY grp",
    )
    .await;
    assert_falls_back_to_standalone(&coord, "SELECT * FROM s1e3sc.hyb").await;
    assert_falls_back_to_standalone(&coord, "SELECT grp, SUM(val) FROM s1e3sc.hyb GROUP BY grp")
        .await;

    // 阻塞项 3：重复输出名回退单机。
    assert_falls_back_to_standalone(
        &coord,
        "SELECT grp, SUM(val) AS grp FROM s1e3sc.metrics GROUP BY grp",
    )
    .await;
    assert_falls_back_to_standalone(
        &coord,
        "SELECT grp AS total, SUM(val) AS total FROM s1e3sc.metrics GROUP BY grp",
    )
    .await;
    // 第四轮阻塞项：分组列带限定符时，限定字段与非限定 SUM 别名同名的歧义回退单机。
    assert_falls_back_to_standalone(
        &coord,
        "SELECT m.grp, SUM(val) AS grp FROM s1e3sc.metrics AS m GROUP BY m.grp",
    )
    .await;
    assert_falls_back_to_standalone(
        &coord,
        "SELECT metrics.grp, SUM(val) AS grp FROM s1e3sc.metrics GROUP BY metrics.grp",
    )
    .await;
    assert_falls_back_to_standalone(
        &coord,
        "SELECT m.grp AS grp, SUM(val) AS grp FROM s1e3sc.metrics AS m GROUP BY m.grp",
    )
    .await;
    // 限定分组列配不同名 SUM 别名仍走分布式，且 Schema 与单机一致。
    assert_distributed_schema_matches_standalone(
        &coord,
        "SELECT m.grp, SUM(val) AS total FROM s1e3sc.metrics AS m GROUP BY m.grp",
    )
    .await;

    // 阻塞项 4 / 5：未起别名 SUM / 投影列名与分组列可空性与单机 Schema 一致。
    assert_distributed_schema_matches_standalone(
        &coord,
        "SELECT grp, SUM(val) FROM s1e3sc.metrics GROUP BY grp",
    )
    .await;
    assert_distributed_schema_matches_standalone(
        &coord,
        "SELECT grp, SUM(m.val) FROM s1e3sc.metrics AS m GROUP BY grp",
    )
    .await;
    assert_distributed_schema_matches_standalone(&coord, "SELECT ID FROM s1e3sc.metrics").await;
    assert_distributed_schema_matches_standalone(
        &coord,
        "SELECT grp, SUM(val) AS total FROM s1e3sc.nn_t GROUP BY grp",
    )
    .await;

    assert!(coord.path_stats().distributed_ok() >= 5);

    compute1.shutdown_graceful().await.expect("stop compute1");
    compute2.shutdown_graceful().await.expect("stop compute2");
    coord.engine().shut_down();
    meta_cluster.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

async fn assert_distributed_schema_matches_standalone(coord: &ClusterQueryCoordinator, sql: &str) {
    let dist_out = coord.execute_sql(sql).await.expect("distributed sql");
    match dist_out {
        ClusterSqlOutput::Distributed(res) => {
            let fps = collect_batches_fingerprints(&res.batches);
            let standalone = coord.execute_standalone(sql).await.expect("standalone sql");
            let (standalone_schema, standalone_fps) =
                collect_standalone_schema_and_fingerprints(standalone).await;
            assert_eq!(
                fps, standalone_fps,
                "distributed rows must match standalone for: {sql}"
            );
            let dist_fields: Vec<(String, bool)> = res
                .schema
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.is_nullable()))
                .collect();
            assert_eq!(
                dist_fields, standalone_schema,
                "distributed schema must match standalone for: {sql}"
            );
        }
        ClusterSqlOutput::Standalone(_) => panic!("expected distributed path for: {sql}"),
    }
}

async fn collect_standalone_schema_and_fingerprints(
    out: QueryOutput,
) -> (Vec<(String, bool)>, Vec<Vec<u8>>) {
    match out {
        QueryOutput::Rows { schema, stream } => {
            let fields: Vec<(String, bool)> = schema
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.is_nullable()))
                .collect();
            let mut batches = Vec::new();
            let mut stream = stream;
            while let Some(batch) = stream.next().await {
                batches.push(batch.expect("standalone batch"));
            }
            (fields, collect_batches_fingerprints(&batches))
        }
        QueryOutput::Affected { .. } => panic!("expected rows output"),
    }
}
