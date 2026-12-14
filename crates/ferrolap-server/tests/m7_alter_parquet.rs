//! M7：ALTER TABLE ADD/DROP COLUMN 在 Parquet 列存生产路径上的端到端覆盖。
//!
//! `ferrolapd` 装配使用 `ColumnarFormat` + `build_parquet_exec`；数据文件是
//! Parquet，而不是现有 `MemEngine::column` / Arrow IPC 用例。本文件只加测试，
//! 不改生产代码；为直接读取 Parquet 数据文件，在 `ferrolap-server` 的测试依赖中加入了工作区已固定的 `parquet`。

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::array::{Array, Int32Array};
use arrow::util::display::array_value_to_string;
use ferrolap_catalog::{CatalogStore, MetaCatalogStore, ReadOptions, table_head_key};
use ferrolap_common::TableId;
use ferrolap_protocol::QueryOutput;
use ferrolap_server::Server;
use ferrolap_session::Engine;
use ferrolap_storage_api::{Snapshot, decode_manifest, decode_snapshot, decode_table_head};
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
            "ferrolap-m7-alter-parquet-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    fn config(&self, extra: &str) -> PathBuf {
        let path = self.0.join("ferrolap.toml");
        let body = format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\nbackend = \"local\"\n{}",
            self.data().display(),
            extra,
        );
        fs::write(&path, body).unwrap();
        path
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn start(config: &std::path::Path) -> Arc<Server> {
    ferrolap_server::run_with(Some(config)).expect("ferrolapd assembles")
}
async fn sql(engine: &Engine, sql: &str) -> Vec<Vec<String>> {
    let session = engine.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE IF NOT EXISTS M7")
        .await
        .unwrap();
    session.execute_sql("USE M7").await.unwrap();
    match session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
    {
        QueryOutput::Affected { rows, .. } => vec![vec![rows.to_string()]],
        QueryOutput::Rows { mut stream, .. } => {
            let mut rows = Vec::new();
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                for row in 0..batch.num_rows() {
                    rows.push(
                        batch
                            .columns()
                            .iter()
                            .map(|column| {
                                if column.is_null(row) {
                                    "NULL".to_owned()
                                } else {
                                    array_value_to_string(column, row).unwrap()
                                }
                            })
                            .collect(),
                    );
                }
            }
            rows
        }
    }
}

async fn exec_rows(engine: &Engine, sql: &str) -> QueryOutput {
    let session = engine.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE IF NOT EXISTS M7")
        .await
        .unwrap();
    session.execute_sql("USE M7").await.unwrap();
    session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

async fn table_id(engine: &Engine) -> TableId {
    let catalog = MetaCatalogStore::new(engine.metadata_store());
    let db = catalog.database_by_name("M7").await.unwrap().unwrap();
    catalog.table_by_name(db.id, "T").await.unwrap().unwrap().id
}

async fn table_meta(engine: &Engine) -> ferrolap_catalog::TableMeta {
    let catalog = MetaCatalogStore::new(engine.metadata_store());
    let db = catalog.database_by_name("M7").await.unwrap().unwrap();
    catalog.table_by_name(db.id, "T").await.unwrap().unwrap()
}

async fn snapshot(engine: &Engine, table: TableId) -> Snapshot {
    let raw = engine
        .metadata_store()
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .expect("table head");
    let head = decode_table_head(&raw).unwrap();
    let bytes = engine
        .object_store()
        .get(&ObjectPath::from(head.snapshot_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    decode_snapshot(&head.snapshot_path, &bytes).unwrap()
}

/// 当前 Snapshot 中每个数据文件：(路径, 所属 Manifest 的 schema_version)。
async fn data_files_with_schema_version(engine: &Engine, table: TableId) -> Vec<(String, u32)> {
    let current = snapshot(engine, table).await;
    let mut files = Vec::new();
    for reference in &current.manifests {
        let bytes = engine
            .object_store()
            .get(&ObjectPath::from(reference.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = decode_manifest(&reference.path, &bytes).unwrap();
        for file in manifest.files {
            files.push((file.path, manifest.schema_version));
        }
    }
    files.sort();
    files
}

/// 断言对象是 Parquet：路径以 `.parquet` 结尾，且魔数是 `PAR1`。
async fn assert_parquet_object(engine: &Engine, path: &str) {
    assert!(
        path.ends_with(".parquet"),
        "数据文件路径须为 .parquet：{path}"
    );
    let bytes = engine
        .object_store()
        .get(&ObjectPath::from(path))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(
        bytes.len() >= 4,
        "Parquet 文件过短：{path} len={}",
        bytes.len()
    );
    assert_eq!(
        &bytes[..4],
        b"PAR1",
        "对象 {path} 魔数不是 PAR1（前 4 字节 {:?})",
        &bytes[..4.min(bytes.len())]
    );
}

/// 直接读 Parquet 数据文件中某个 INT 列的值；文件没有该列时返回 None。
async fn parquet_int_column(engine: &Engine, path: &str, column: &str) -> Option<Vec<Option<i32>>> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let bytes = engine
        .object_store()
        .get(&ObjectPath::from(path))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap();
    let mut values = Vec::new();
    let mut present = false;
    for batch in reader {
        let batch = batch.unwrap();
        let Ok(index) = batch.schema().index_of(column) else {
            continue;
        };
        present = true;
        let col = batch
            .column(index)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for i in 0..col.len() {
            values.push((!col.is_null(i)).then(|| col.value(i)));
        }
    }
    present.then_some(values)
}

const CREATE: &str = "CREATE TABLE T (Id INT NOT NULL, Name STRING) DUPLICATE KEY (Id) DISTRIBUTED BY HASH (Id) BUCKETS 1";

/// 插入旧行后 ADD / DROP / 重加同名列：读路径走 Parquet，旧行新列为 NULL，
/// DROP 后列不可见，重加后不读出旧值。
#[tokio::test(flavor = "multi_thread")]
async fn alter_add_drop_readd_on_parquet_columnar() {
    let dir = ScratchDir::new("basic");
    let config = dir.config("");
    let server = start(&config);
    assert!(
        server.reads_parquet_directly(),
        "须走 ferrolapd 的 Parquet 扫描装配"
    );

    sql(&server, CREATE).await;
    sql(&server, "INSERT INTO T VALUES (1, 'old')").await;

    sql(&server, "ALTER TABLE T ADD COLUMN Extra INT").await;
    assert_eq!(
        sql(&server, "SELECT Id, Extra FROM T ORDER BY Id").await,
        [["1", "NULL"]],
        "旧行的新列须为 NULL"
    );

    sql(
        &server,
        "INSERT INTO T (Id, Name, Extra) VALUES (2, 'mid', 99)",
    )
    .await;
    assert_eq!(
        sql(&server, "SELECT Id, Extra FROM T ORDER BY Id").await,
        [["1", "NULL"], ["2", "99"]]
    );

    let table = table_id(&server).await;
    let files_before_drop = data_files_with_schema_version(&server, table).await;
    assert!(!files_before_drop.is_empty(), "{files_before_drop:?}");
    for (path, _) in &files_before_drop {
        assert_parquet_object(&server, path).await;
    }

    sql(&server, "ALTER TABLE T DROP COLUMN Extra").await;
    let QueryOutput::Rows { schema, mut stream } = exec_rows(&server, "SELECT * FROM T").await
    else {
        panic!("expected rows");
    };
    while let Some(batch) = stream.next().await {
        let _ = batch.unwrap();
    }
    assert!(
        schema.fields().iter().all(|f| f.name() != "Extra"),
        "DROP 后 SELECT * 不得含 Extra: {schema:?}"
    );

    sql(&server, "ALTER TABLE T ADD COLUMN Extra INT").await;
    let meta = table_meta(&server).await;
    let extra = meta
        .columns
        .iter()
        .find(|c| c.name == "Extra")
        .expect("re-added Extra");
    assert!(
        extra.id.0 > 3,
        "重加列不得复用旧 field id，got {}",
        extra.id.0
    );
    assert_eq!(
        sql(&server, "SELECT Id, Extra FROM T ORDER BY Id").await,
        [["1", "NULL"], ["2", "NULL"]],
        "重加同名列不得读出删除前写入的旧值"
    );

    let files_after = data_files_with_schema_version(&server, table).await;
    for (path, _) in &files_after {
        assert_parquet_object(&server, path).await;
    }
    server.close();
}

/// Compaction 按 (bucket, tier, schema_version) 分组；被替换的输入文件须含
/// 删除前写入的 Extra 旧值，替换后重加列全是 NULL。
#[tokio::test(flavor = "multi_thread")]
async fn alter_survives_compaction_on_parquet_columnar() {
    // enabled 默认 false，避免后台在 ADMIN 前先合并；显式压低 min_merge_count。
    let dir = ScratchDir::new("compact");
    let config = dir.config("[storage.compaction]\nmin_merge_count = 2\nmax_merge_count = 16\n");
    let server = start(&config);
    assert!(server.reads_parquet_directly());

    sql(&server, CREATE).await;
    // schema_version 0 只写 1 个文件，低于 min_merge_count，不会形成可合并的更小版本分组。
    sql(&server, "INSERT INTO T VALUES (1, 'v0')").await;

    sql(&server, "ALTER TABLE T ADD COLUMN Extra INT").await;
    let version_with_extra = table_meta(&server).await.schema_version;
    assert_eq!(version_with_extra, 1);

    // Extra 存在期间写 3 个文件，每个都带 Extra 的旧值。
    for (id, extra) in [(2, 50), (3, 51), (4, 52)] {
        sql(
            &server,
            &format!("INSERT INTO T (Id, Name, Extra) VALUES ({id}, 'x', {extra})"),
        )
        .await;
    }
    assert_eq!(
        sql(&server, "SELECT Id, Extra FROM T ORDER BY Id").await,
        [["1", "NULL"], ["2", "50"], ["3", "51"], ["4", "52"],],
        "删除前须能读到 Extra 旧值"
    );

    let table = table_id(&server).await;
    let before = data_files_with_schema_version(&server, table).await;
    let v0: Vec<_> = before.iter().filter(|(_, v)| *v == 0).collect();
    let extra_era: Vec<_> = before
        .iter()
        .filter(|(_, v)| *v == version_with_extra)
        .map(|(p, _)| p.clone())
        .collect();
    assert_eq!(v0.len(), 1, "{before:?}");
    assert_eq!(extra_era.len(), 3, "{before:?}");
    assert_eq!(before.len(), 4, "{before:?}");

    for path in &extra_era {
        assert_parquet_object(&server, path).await;
    }
    assert_parquet_object(&server, &v0[0].0).await;

    // 直接读这 3 个 schema_version 1 的 Parquet 输入文件，确认文件本身保存了 Extra 旧值。
    let mut old_values = Vec::new();
    for path in &extra_era {
        let values = parquet_int_column(&server, path, "Extra")
            .await
            .unwrap_or_else(|| panic!("Extra 存在期间写入的文件应含 Extra 列: {path}"));
        old_values.extend(values.into_iter().flatten());
    }
    old_values.sort_unstable();
    assert_eq!(old_values, [50, 51, 52]);

    sql(&server, "ALTER TABLE T DROP COLUMN Extra").await;
    sql(&server, "ALTER TABLE T ADD COLUMN Extra INT").await;

    let snap_before = snapshot(&server, table).await;
    let num_files_before = snap_before.summary.num_files;
    assert_eq!(num_files_before, 4);

    let rows = sql(&server, "ADMIN COMPACT TABLE T").await;
    assert_eq!(rows[0][0], "STARTED", "Compaction 必须真正启动: {rows:?}");

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let after = data_files_with_schema_version(&server, table).await;
        let replaced = extra_era
            .iter()
            .all(|path| after.iter().all(|(p, _)| p != path));
        let snap = snapshot(&server, table).await;
        if replaced && snap.summary.num_files < num_files_before {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Compaction 未在限时内替换含 Extra 旧值的输入文件: before={before:?} after={after:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let after = data_files_with_schema_version(&server, table).await;
    for path in &extra_era {
        assert!(
            after.iter().all(|(p, _)| p != path),
            "含 Extra 旧值的输入文件 {path} 应被 Compaction 替换: {after:?}"
        );
    }
    assert!(
        after.iter().any(|(p, v)| p == &v0[0].0 && *v == 0),
        "{after:?}"
    );
    let outputs: Vec<_> = after
        .iter()
        .filter(|(p, _)| before.iter().all(|(q, _)| q != p))
        .collect();
    assert_eq!(outputs.len(), 1, "{after:?}");
    assert_eq!(outputs[0].1, version_with_extra, "{after:?}");
    assert_eq!(after.len(), 2, "{after:?}");
    for (path, _) in &after {
        assert_parquet_object(&server, path).await;
    }

    assert_eq!(
        sql(&server, "SELECT Id, Extra FROM T ORDER BY Id").await,
        [["1", "NULL"], ["2", "NULL"], ["3", "NULL"], ["4", "NULL"],],
        "被替换文件中的 Extra 旧值 50/51/52 不得出现在重加的同名列"
    );
    server.close();
}

/// 删除列后不重加，再经 Compaction：被替换的输入文件须含删除前写入的 Extra
/// 旧值；Compaction 之后 Extra 仍不可见。
#[tokio::test(flavor = "multi_thread")]
async fn alter_drop_without_readd_stays_hidden_across_compaction_on_parquet_columnar() {
    // enabled 默认 false，避免后台在 ADMIN 前先合并；显式压低 min_merge_count。
    let dir = ScratchDir::new("drop-compact");
    let config = dir.config("[storage.compaction]\nmin_merge_count = 2\nmax_merge_count = 16\n");
    let server = start(&config);
    assert!(
        server.reads_parquet_directly(),
        "须走 ferrolapd 的 Parquet 扫描装配"
    );

    sql(&server, CREATE).await;
    // schema_version 0 只写 1 个文件，低于 min_merge_count，不会形成可合并的更小版本分组。
    sql(&server, "INSERT INTO T VALUES (1, 'v0')").await;

    sql(&server, "ALTER TABLE T ADD COLUMN Extra INT").await;
    let version_with_extra = table_meta(&server).await.schema_version;
    assert_eq!(version_with_extra, 1);

    // Extra 存在期间写 3 个文件，每个都带 Extra 的旧值。
    for (id, extra) in [(2, 50), (3, 51), (4, 52)] {
        sql(
            &server,
            &format!("INSERT INTO T (Id, Name, Extra) VALUES ({id}, 'x', {extra})"),
        )
        .await;
    }
    assert_eq!(
        sql(&server, "SELECT Id, Extra FROM T ORDER BY Id").await,
        [["1", "NULL"], ["2", "50"], ["3", "51"], ["4", "52"]],
        "删除前须能读到 Extra 旧值"
    );

    let table = table_id(&server).await;
    let before = data_files_with_schema_version(&server, table).await;
    let v0: Vec<_> = before.iter().filter(|(_, v)| *v == 0).collect();
    let extra_era: Vec<_> = before
        .iter()
        .filter(|(_, v)| *v == version_with_extra)
        .map(|(p, _)| p.clone())
        .collect();
    assert_eq!(v0.len(), 1, "{before:?}");
    assert_eq!(extra_era.len(), 3, "{before:?}");
    assert_eq!(before.len(), 4, "{before:?}");

    for path in &extra_era {
        assert_parquet_object(&server, path).await;
    }
    assert_parquet_object(&server, &v0[0].0).await;

    // 直接读这 3 个 schema_version 1 的 Parquet 输入文件，确认文件本身保存了 Extra 旧值。
    let mut old_values = Vec::new();
    for path in &extra_era {
        let values = parquet_int_column(&server, path, "Extra")
            .await
            .unwrap_or_else(|| panic!("Extra 存在期间写入的文件应含 Extra 列: {path}"));
        old_values.extend(values.into_iter().flatten());
    }
    old_values.sort_unstable();
    assert_eq!(old_values, [50, 51, 52]);

    // 删除后不重加。
    sql(&server, "ALTER TABLE T DROP COLUMN Extra").await;
    let meta = table_meta(&server).await;
    assert!(
        meta.columns.iter().all(|c| c.name != "Extra"),
        "DROP 后表结构不得含 Extra: {:?}",
        meta.columns
    );

    let snap_before = snapshot(&server, table).await;
    let num_files_before = snap_before.summary.num_files;
    assert_eq!(num_files_before, 4);

    let rows = sql(&server, "ADMIN COMPACT TABLE T").await;
    assert_eq!(rows[0][0], "STARTED", "Compaction 必须真正启动: {rows:?}");

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let after = data_files_with_schema_version(&server, table).await;
        let replaced = extra_era
            .iter()
            .all(|path| after.iter().all(|(p, _)| p != path));
        let snap = snapshot(&server, table).await;
        if replaced && snap.summary.num_files < num_files_before {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Compaction 未在限时内替换含 Extra 旧值的输入文件: before={before:?} after={after:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let after = data_files_with_schema_version(&server, table).await;
    for path in &extra_era {
        assert!(
            after.iter().all(|(p, _)| p != path),
            "含 Extra 旧值的输入文件 {path} 应被 Compaction 替换: {after:?}"
        );
    }
    assert!(
        after.iter().any(|(p, v)| p == &v0[0].0 && *v == 0),
        "{after:?}"
    );
    let outputs: Vec<_> = after
        .iter()
        .filter(|(p, _)| before.iter().all(|(q, _)| q != p))
        .collect();
    assert!(
        !outputs.is_empty(),
        "Compaction 应产生新的输出文件: {after:?}"
    );
    assert!(
        after.len() < before.len(),
        "Compaction 后文件数应减少: before={before:?} after={after:?}"
    );
    for (path, _) in &after {
        assert_parquet_object(&server, path).await;
    }

    // Compaction 之后 SELECT * 仍不含已删除且未重加的 Extra。
    let QueryOutput::Rows { schema, mut stream } = exec_rows(&server, "SELECT * FROM T").await
    else {
        panic!("expected rows");
    };
    while let Some(batch) = stream.next().await {
        let _ = batch.unwrap();
    }
    assert_eq!(
        schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        ["Id", "Name"],
        "Compaction 后 SELECT * 不得含已删除的 Extra: {schema:?}"
    );
    assert_eq!(
        sql(&server, "SELECT * FROM T ORDER BY Id").await,
        [["1", "v0"], ["2", "x"], ["3", "x"], ["4", "x"]],
        "Compaction 后各行数据须保持"
    );

    // 直接查询已删除列应报列不存在。
    let session = server.open_embedded_session();
    session.execute_sql("USE M7").await.unwrap();
    let err = session
        .execute_sql("SELECT Extra FROM T")
        .await
        .err()
        .expect("Compaction 后引用已删除且未重加的列应失败");
    assert_eq!(
        err.kind(),
        &ferrolap_common::ErrorKind::ColumnNotFound,
        "{err}"
    );
    server.close();
}
