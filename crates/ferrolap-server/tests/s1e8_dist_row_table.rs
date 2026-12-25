//! S1-E8：主键 / 唯一键行表可见性扫描抽象与分布式执行端到端验收。
//!
//! 覆盖 `docs/design/phase1-batch6-slices.md` §5.4 全部验收标准：
//! 1. 可见性正确性：PRIMARY KEY 与 UNIQUE KEY 行表多批 INSERT、按主键 UPDATE（旧版本）
//!    与 DELETE（墓碑），在 2-3 个计算节点上执行 distributed SQL 子集（SELECT *、WHERE、
//!    S1-E7 显式列投影与别名、GROUP BY、JOIN），路径计数器确认走分布式路径，结果与单机
//!    逐行一致（无墓碑、无旧版本、无重复行），含全删（全墓碑）边界；
//! 2. 分桶分布一致性：按 S1-F2 分桶写入多段后，各计算节点只读取分给自己的 RowSegment
//!    （互不重叠、并集覆盖全部数据段），跨节点 GROUP BY 与 JOIN 结果与单机一致；
//! 3. 未注入保护：未注入 reader（默认 ObjectStoreSegmentReader）以及注入只实现 read_file
//!    的 reader（supports_row_visibility 默认 false）时，主键 / 唯一键行表查询一律静默回退
//!    单机并记录 fallback_unsupported，绝不调用裸 read_file 暴露墓碑，也不报错。

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::Array;
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use async_trait::async_trait;
use ferrolap_catalog::{
    BuildInfo, CatalogStore, MetaCatalogStore, NodeAddrs, NodeInfo, NodeResources, NodeState,
    ReadOptions, RoleSet, table_head_key,
};
use ferrolap_common::{Error, NodeId, Result, TableId};
use ferrolap_protocol::QueryOutput;
use ferrolap_server::Server;
use ferrolap_session::distributed::{
    ObjectStoreSegmentReader, RowVisibilityContext, ScanFileRef, SegmentBatchReader,
    SharedObjectStore,
};
use ferrolap_session::{DistributedSqlRuntime, Engine};
use ferrolap_storage_api::{
    ManifestKind, SegmentFormatId, decode_manifest, decode_snapshot, decode_table_head,
};
use ferrolap_storage_row::{decode_row_segment, scan_visible_row_segments};
use futures::StreamExt;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-s1e8-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    fn config(&self) -> PathBuf {
        let path = self.0.join("ferrolap.toml");
        fs::write(
            &path,
            format!(
                "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\n",
                self.data().display()
            ),
        )
        .unwrap();
        path
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn start(config: &Path) -> Arc<Server> {
    ferrolap_server::run_with(Some(config)).expect("ferrolapd assembles")
}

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
        started_ms: id,
    }
}

/// 组装层注入的可观测可见性读取器：
/// - Parquet / MemIpc 委托 `ObjectStoreSegmentReader`；
/// - 主键 / 唯一键行表经 `scan_visible_row_segments` 只读输出本节点分配段的 live 行；
/// - 记录每次 `read_visible_files` 调用实际收到的 `RowSegment` 路径列表供分桶分配断言。
struct ServerRowVisibilityReader {
    inner: ObjectStoreSegmentReader,
    store: SharedObjectStore,
    visibility_calls: Mutex<Vec<Vec<String>>>,
}

impl ServerRowVisibilityReader {
    fn new(store: SharedObjectStore) -> Self {
        Self {
            inner: ObjectStoreSegmentReader::new(Arc::clone(&store)),
            store,
            visibility_calls: Mutex::new(Vec::new()),
        }
    }

    fn take_calls(&self) -> Vec<Vec<String>> {
        std::mem::take(&mut *self.visibility_calls.lock().unwrap())
    }
}

#[async_trait]
impl SegmentBatchReader for ServerRowVisibilityReader {
    async fn read_file(&self, file: &ScanFileRef) -> Result<Vec<RecordBatch>> {
        match file.format {
            SegmentFormatId::ParquetV0 | SegmentFormatId::MemIpc => {
                self.inner.read_file(file).await
            }
            SegmentFormatId::RowSegmentV0 => {
                let bytes = self
                    .store
                    .get(&ObjectPath::from(file.path.as_str()))
                    .await
                    .map_err(|err| Error::internal(format!("get {}: {err}", file.path)))?
                    .bytes()
                    .await
                    .map_err(|err| Error::internal(format!("bytes {}: {err}", file.path)))?;
                decode_row_segment(bytes.as_ref())?.read_all_pages()
            }
            other => Err(Error::unsupported(format!("unsupported {other:?}"))),
        }
    }

    fn supports_row_visibility(&self) -> bool {
        true
    }

    async fn read_visible_files(
        &self,
        files: &[ScanFileRef],
        visibility: &RowVisibilityContext,
    ) -> Result<Vec<RecordBatch>> {
        let target_paths: Vec<String> = files.iter().map(|f| f.path.clone()).collect();
        self.visibility_calls
            .lock()
            .unwrap()
            .push(target_paths.clone());
        let pk_paths: Vec<String> = visibility
            .pk_index_files
            .iter()
            .map(|f| f.path.clone())
            .collect();
        scan_visible_row_segments(
            self.store.as_ref(),
            &visibility.schema,
            &pk_paths,
            &target_paths,
        )
        .await
    }
}

/// 仅实现 `read_file` 的旧式 reader（`supports_row_visibility` 默认返回 `false`）。
struct ReadFileOnlyRowReader {
    inner: ObjectStoreSegmentReader,
    store: SharedObjectStore,
    read_file_calls: AtomicUsize,
}

#[async_trait]
impl SegmentBatchReader for ReadFileOnlyRowReader {
    async fn read_file(&self, file: &ScanFileRef) -> Result<Vec<RecordBatch>> {
        self.read_file_calls.fetch_add(1, Ordering::SeqCst);
        match file.format {
            SegmentFormatId::ParquetV0 | SegmentFormatId::MemIpc => {
                self.inner.read_file(file).await
            }
            SegmentFormatId::RowSegmentV0 => {
                let bytes = self
                    .store
                    .get(&ObjectPath::from(file.path.as_str()))
                    .await
                    .map_err(|err| Error::internal(format!("get {}: {err}", file.path)))?
                    .bytes()
                    .await
                    .map_err(|err| Error::internal(format!("bytes {}: {err}", file.path)))?;
                decode_row_segment(bytes.as_ref())?.read_all_pages()
            }
            other => Err(Error::unsupported(format!("unsupported {other:?}"))),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct QueryResultSnapshot {
    columns: Vec<(String, DataType, bool)>,
    rows_multiset: BTreeMap<Vec<String>, usize>,
}

async fn run_select(engine: &Engine, db: &str, sql: &str) -> QueryResultSnapshot {
    let session = engine.open_embedded_session();
    session.execute_sql(&format!("USE {db}")).await.unwrap();
    let QueryOutput::Rows { schema, mut stream } = session.execute_sql(sql).await.unwrap() else {
        panic!("expected Rows for {sql}");
    };
    let columns = schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
        .collect();
    let mut rows_multiset: BTreeMap<Vec<String>, usize> = BTreeMap::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        for r in 0..batch.num_rows() {
            let row: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| {
                    if c.is_null(r) {
                        "NULL".to_owned()
                    } else {
                        array_value_to_string(c, r).unwrap()
                    }
                })
                .collect();
            *rows_multiset.entry(row).or_insert(0) += 1;
        }
    }
    QueryResultSnapshot {
        columns,
        rows_multiset,
    }
}

async fn exec_ddl_dml(engine: &Engine, db: &str, sql: &str) {
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!("CREATE DATABASE IF NOT EXISTS {db}"))
        .await
        .unwrap();
    session.execute_sql(&format!("USE {db}")).await.unwrap();
    session.execute_sql(sql).await.unwrap();
}

async fn snapshot_row_segment_paths(engine: &Engine, db: &str, table: &str) -> BTreeSet<String> {
    let catalog = MetaCatalogStore::new(engine.metadata_store());
    let db_meta = catalog.database_by_name(db).await.unwrap().unwrap();
    let tbl_meta = catalog
        .table_by_name(db_meta.id, table)
        .await
        .unwrap()
        .unwrap();
    let table_id: TableId = tbl_meta.id;
    let raw = engine
        .metadata_store()
        .get(table_head_key(table_id).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let head = decode_table_head(&raw).unwrap();
    let store = engine.shared_object_store();
    let snap_bytes = store
        .get(&ObjectPath::from(head.snapshot_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot = decode_snapshot(&head.snapshot_path, &snap_bytes).unwrap();
    let mut paths = BTreeSet::new();
    for mref in &snapshot.manifests {
        let bytes = store
            .get(&ObjectPath::from(mref.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = decode_manifest(&mref.path, &bytes).unwrap();
        if manifest.kind == ManifestKind::RowSegment {
            for f in manifest.files {
                paths.insert(f.path);
            }
        }
    }
    paths
}

#[tokio::test(flavor = "multi_thread")]
async fn s1e8_pk_and_uk_row_tables_visibility_insert_update_delete_distributed_matches_single() {
    let dir = ScratchDir::new("vis");
    let server = start(&dir.config());
    let engine: &Engine = &server;
    let db = "S1E8_VIS";

    // 同时覆盖 PRIMARY KEY 与 UNIQUE KEY 行表（多桶分布式写入）。
    exec_ddl_dml(
        engine,
        db,
        "CREATE TABLE pk_t (id BIGINT NOT NULL, grp BIGINT, val BIGINT)          PRIMARY KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 6 PROPERTIES ('orientation'='row')",
    )
    .await;
    exec_ddl_dml(
        engine,
        db,
        "CREATE TABLE uk_t (id BIGINT NOT NULL, grp BIGINT, val BIGINT)          UNIQUE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 6 PROPERTIES ('orientation'='row')",
    )
    .await;

    // 多批 INSERT、按主键 UPDATE（旧版本）与 DELETE（墓碑）。
    for tbl in ["pk_t", "uk_t"] {
        exec_ddl_dml(
            engine,
            db,
            &format!(
                "INSERT INTO {tbl} VALUES                  (1, 10, 100), (2, 10, 200), (3, 20, 300), (4, 20, 400),                  (5, 30, 500), (6, 30, 600)"
            ),
        )
        .await;
        exec_ddl_dml(
            engine,
            db,
            &format!(
                "INSERT INTO {tbl} VALUES                  (7, 10, 700), (8, 20, 800), (9, 30, 900), (10, 40, 1000)"
            ),
        )
        .await;
        // UPDATE 产生旧版本（覆盖同桶新段中的行）
        exec_ddl_dml(
            engine,
            db,
            &format!("UPDATE {tbl} SET grp = 40, val = 1111 WHERE id = 1"),
        )
        .await;
        exec_ddl_dml(
            engine,
            db,
            &format!("UPDATE {tbl} SET grp = 20, val = 8888 WHERE id = 8"),
        )
        .await;
        // DELETE 产生墓碑
        exec_ddl_dml(engine, db, &format!("DELETE FROM {tbl} WHERE id = 2")).await;
        exec_ddl_dml(engine, db, &format!("DELETE FROM {tbl} WHERE id = 5")).await;
        exec_ddl_dml(engine, db, &format!("DELETE FROM {tbl} WHERE id = 9")).await;
    }

    let queries = [
        "SELECT * FROM pk_t",
        "SELECT * FROM pk_t WHERE grp = 40",
        "SELECT id, val AS amount FROM pk_t WHERE grp = 20",
        "SELECT grp, SUM(val) AS total FROM pk_t GROUP BY grp",
        "SELECT * FROM uk_t",
        "SELECT id, val AS amount FROM uk_t WHERE grp = 10",
        "SELECT grp, SUM(val) AS total FROM uk_t GROUP BY grp",
        "SELECT pk_t.id, pk_t.val AS pv, uk_t.val AS uv FROM pk_t JOIN uk_t ON pk_t.id = uk_t.id",
    ];

    // 1. 单机基线
    engine.disable_in_process_distributed_sql();
    let mut baselines = Vec::with_capacity(queries.len());
    for sql in queries {
        baselines.push(run_select(engine, db, sql).await);
    }
    // 确认无墓碑与旧版本：10 行删 3 行剩 7 行，无重复。
    let total_pk_rows: usize = baselines[0].rows_multiset.values().sum();
    assert_eq!(total_pk_rows, 7);

    // 2. 开启 3 节点内部分布式路径并注入可见性读取器
    let store = engine.shared_object_store();
    let reader = Arc::new(ServerRowVisibilityReader::new(Arc::clone(&store)));
    let nodes = vec![active_node(1), active_node(2), active_node(3)];
    let runtime = DistributedSqlRuntime::new_with_shared_store(
        Arc::clone(&store),
        nodes,
        Some(Arc::clone(&reader) as Arc<dyn SegmentBatchReader>),
    );
    assert!(runtime.supports_row_visibility());
    engine.enable_in_process_distributed_sql(Arc::clone(&runtime));

    for (sql, base) in queries.iter().zip(baselines.iter()) {
        let ok_before = runtime.path_stats.distributed_ok();
        let got = run_select(engine, db, sql).await;
        assert_eq!(&got, base, "distributed result mismatch for: {sql}");
        assert_eq!(
            runtime.path_stats.distributed_ok(),
            ok_before + 1,
            "query must take distributed path: {sql}"
        );
    }
    assert_eq!(runtime.path_stats.fallback_unsupported(), 0);
    assert_eq!(runtime.path_stats.fallback_no_nodes(), 0);

    // 3. 边界：删光所有行（全墓碑）仍走分布式且返回 0 行 + 正确 schema
    exec_ddl_dml(engine, db, "DELETE FROM pk_t WHERE id IN (1,3,4,6,7,8,10)").await;
    engine.disable_in_process_distributed_sql();
    let empty_base = run_select(engine, db, "SELECT * FROM pk_t").await;
    assert!(empty_base.rows_multiset.is_empty());

    engine.enable_in_process_distributed_sql(Arc::clone(&runtime));
    let ok_before = runtime.path_stats.distributed_ok();
    let empty_got = run_select(engine, db, "SELECT * FROM pk_t").await;
    assert_eq!(empty_got, empty_base);
    assert_eq!(runtime.path_stats.distributed_ok(), ok_before + 1);

    server.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn s1e8_bucketed_row_segments_disjoint_assignment_across_nodes_and_cross_node_join() {
    let dir = ScratchDir::new("bucket");
    let server = start(&dir.config());
    let engine: &Engine = &server;
    let db = "S1E8_BKT";

    exec_ddl_dml(
        engine,
        db,
        "CREATE TABLE left_pk (id BIGINT NOT NULL, grp BIGINT, val BIGINT)          PRIMARY KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 6 PROPERTIES ('orientation'='row')",
    )
    .await;
    // 右表使用列存 DUPLICATE KEY，验证 PK 行表 × 列存表的跨节点 JOIN 同样一致。
    exec_ddl_dml(
        engine,
        db,
        "CREATE TABLE right_col (id BIGINT NOT NULL, weight BIGINT NOT NULL)          DUPLICATE KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 6",
    )
    .await;

    // 写入足够多的主键以覆盖全部 6 个桶，且分两批写入 + 更新 + 删除。
    let mut batch1 = Vec::new();
    let mut batch2 = Vec::new();
    let mut col_vals = Vec::new();
    for id in 1..=24_i64 {
        batch1.push(format!("({id}, {}, {})", id % 4, id * 10));
        col_vals.push(format!("({id}, {})", id * 100));
    }
    for id in 25..=36_i64 {
        batch2.push(format!("({id}, {}, {})", id % 4, id * 10));
        col_vals.push(format!("({id}, {})", id * 100));
    }
    exec_ddl_dml(
        engine,
        db,
        &format!("INSERT INTO left_pk VALUES {}", batch1.join(",")),
    )
    .await;
    exec_ddl_dml(
        engine,
        db,
        &format!("INSERT INTO left_pk VALUES {}", batch2.join(",")),
    )
    .await;
    exec_ddl_dml(
        engine,
        db,
        &format!("INSERT INTO right_col VALUES {}", col_vals.join(",")),
    )
    .await;
    exec_ddl_dml(
        engine,
        db,
        "UPDATE left_pk SET grp = 3, val = 9999 WHERE id = 3",
    )
    .await;
    exec_ddl_dml(engine, db, "DELETE FROM left_pk WHERE id = 7").await;
    exec_ddl_dml(engine, db, "DELETE FROM left_pk WHERE id = 19").await;

    let all_segments = snapshot_row_segment_paths(engine, db, "left_pk").await;
    assert!(
        all_segments.len() >= 6,
        "expected >= 6 bucketed RowSegments, got {}",
        all_segments.len()
    );

    // 单机基线
    engine.disable_in_process_distributed_sql();
    let base_scan = run_select(engine, db, "SELECT * FROM left_pk").await;
    let base_group = run_select(
        engine,
        db,
        "SELECT grp, SUM(val) AS total FROM left_pk GROUP BY grp",
    )
    .await;
    let base_join = run_select(
        engine,
        db,
        "SELECT left_pk.id, left_pk.val, right_col.weight          FROM left_pk JOIN right_col ON left_pk.id = right_col.id",
    )
    .await;

    // 3 计算节点分布式执行
    let store = engine.shared_object_store();
    let reader = Arc::new(ServerRowVisibilityReader::new(Arc::clone(&store)));
    let nodes = vec![active_node(1), active_node(2), active_node(3)];
    let runtime = DistributedSqlRuntime::new_with_shared_store(
        Arc::clone(&store),
        nodes,
        Some(Arc::clone(&reader) as Arc<dyn SegmentBatchReader>),
    );
    engine.enable_in_process_distributed_sql(Arc::clone(&runtime));

    // 验证单表扫描时各计算节点只读取分给自己的 RowSegment（互不重叠、并集等于全量段）
    let _ = reader.take_calls();
    let got_scan = run_select(engine, db, "SELECT * FROM left_pk").await;
    assert_eq!(got_scan, base_scan);
    let calls = reader.take_calls();
    assert!(
        calls.len() >= 2,
        "expected multiple compute nodes to participate, got {} leaf calls",
        calls.len()
    );
    let mut union = BTreeSet::new();
    for node_files in &calls {
        assert!(!node_files.is_empty());
        for f in node_files {
            assert!(
                union.insert(f.clone()),
                "RowSegment {f} was assigned to more than one compute node"
            );
        }
    }
    assert_eq!(
        union, all_segments,
        "union of per-node assigned RowSegments must equal snapshot RowSegments"
    );

    // 验证跨节点 GROUP BY 与 JOIN 结果与单机完全一致
    let got_group = run_select(
        engine,
        db,
        "SELECT grp, SUM(val) AS total FROM left_pk GROUP BY grp",
    )
    .await;
    assert_eq!(got_group, base_group);

    let got_join = run_select(
        engine,
        db,
        "SELECT left_pk.id, left_pk.val, right_col.weight          FROM left_pk JOIN right_col ON left_pk.id = right_col.id",
    )
    .await;
    assert_eq!(got_join, base_join);
    assert_eq!(runtime.path_stats.distributed_ok(), 3);
    assert_eq!(runtime.path_stats.fallback_unsupported(), 0);

    server.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn s1e8_uninjected_or_read_file_only_reader_falls_back_silently_without_exposing_tombstones()
{
    let dir = ScratchDir::new("fallback");
    let server = start(&dir.config());
    let engine: &Engine = &server;
    let db = "S1E8_FB";

    exec_ddl_dml(
        engine,
        db,
        "CREATE TABLE r (id BIGINT NOT NULL, grp BIGINT, val BIGINT)          PRIMARY KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 4 PROPERTIES ('orientation'='row')",
    )
    .await;
    exec_ddl_dml(
        engine,
        db,
        "INSERT INTO r VALUES (1, 10, 100), (2, 10, 200), (3, 20, 300)",
    )
    .await;
    exec_ddl_dml(engine, db, "UPDATE r SET grp = 10, val = 999 WHERE id = 1").await;
    exec_ddl_dml(engine, db, "DELETE FROM r WHERE id = 2").await;

    engine.disable_in_process_distributed_sql();
    let base_star = run_select(engine, db, "SELECT * FROM r").await;
    let base_group = run_select(
        engine,
        db,
        "SELECT grp, SUM(val) AS total FROM r GROUP BY grp",
    )
    .await;
    assert_eq!(base_star.rows_multiset.values().sum::<usize>(), 2);

    let store = engine.shared_object_store();
    let nodes = vec![active_node(1), active_node(2)];

    // 情况 1：未注入 reader（None -> 默认 ObjectStoreSegmentReader）
    let rt_none =
        DistributedSqlRuntime::new_with_shared_store(Arc::clone(&store), nodes.clone(), None);
    assert!(!rt_none.supports_row_visibility());
    engine.enable_in_process_distributed_sql(Arc::clone(&rt_none));
    assert_eq!(run_select(engine, db, "SELECT * FROM r").await, base_star);
    assert_eq!(
        run_select(
            engine,
            db,
            "SELECT grp, SUM(val) AS total FROM r GROUP BY grp"
        )
        .await,
        base_group
    );
    assert_eq!(rt_none.path_stats.distributed_ok(), 0);
    assert_eq!(rt_none.path_stats.fallback_unsupported(), 2);

    // 情况 2：注入只实现 read_file 的 reader（supports_row_visibility 默认 false）
    let bare_reader = Arc::new(ReadFileOnlyRowReader {
        inner: ObjectStoreSegmentReader::new(Arc::clone(&store)),
        store: Arc::clone(&store),
        read_file_calls: AtomicUsize::new(0),
    });
    assert!(!bare_reader.supports_row_visibility());
    let rt_bare = DistributedSqlRuntime::new_with_shared_store(
        Arc::clone(&store),
        nodes,
        Some(Arc::clone(&bare_reader) as Arc<dyn SegmentBatchReader>),
    );
    assert!(!rt_bare.supports_row_visibility());
    engine.enable_in_process_distributed_sql(Arc::clone(&rt_bare));
    assert_eq!(run_select(engine, db, "SELECT * FROM r").await, base_star);
    assert_eq!(
        run_select(
            engine,
            db,
            "SELECT grp, SUM(val) AS total FROM r GROUP BY grp"
        )
        .await,
        base_group
    );
    assert_eq!(rt_bare.path_stats.distributed_ok(), 0);
    assert_eq!(rt_bare.path_stats.fallback_unsupported(), 2);
    assert_eq!(
        bare_reader.read_file_calls.load(Ordering::SeqCst),
        0,
        "bare read_file must never be called for PK row tables"
    );

    server.close();
}
