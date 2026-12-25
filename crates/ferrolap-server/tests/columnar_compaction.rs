//! M6 P0 S6：列存生产路径上的 size-tiered 数据 Compaction。
//!
//! 覆盖：`enabled = false` 时 `ADMIN COMPACT TABLE` 仍可手动触发并立即返回；
//! 合并按 bucket 独立、可见行集合不变、重启后数据仍在；`enabled = true` 时
//! 同步收口后文件数下降。单行写入用 INSERT 模拟（Stream Load 主路径尚未落地）。

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::util::display::array_value_to_string;
use ferrolap_catalog::{CatalogStore, MetaCatalogStore, ReadOptions, table_head_key};
use ferrolap_common::TableId;
use ferrolap_protocol::QueryOutput;
use ferrolap_server::Server;
use ferrolap_session::Engine;
use ferrolap_storage_api::{Snapshot, decode_snapshot, decode_table_head};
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
            "ferrolap-m6-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn config(&self, extra: &str) -> PathBuf {
        let path = self.0.join("ferrolap.toml");
        fs::write(
            &path,
            format!(
                "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\nbackend = \"local\"\n{extra}",
                self.0.join("data").display()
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

fn start(config: &std::path::Path) -> Arc<Server> {
    ferrolap_server::run_with(Some(config)).expect("ferrolapd assembles")
}

async fn sql(engine: &Engine, sql: &str) -> Vec<Vec<String>> {
    let session = engine.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE IF NOT EXISTS M6")
        .await
        .unwrap();
    session.execute_sql("USE M6").await.unwrap();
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
                            .map(|column| array_value_to_string(column, row).unwrap())
                            .collect(),
                    );
                }
            }
            rows
        }
    }
}

async fn ids(engine: &Engine) -> Vec<i64> {
    sql(engine, "SELECT Id FROM T ORDER BY Id")
        .await
        .into_iter()
        .map(|row| row[0].parse().unwrap())
        .collect()
}

async fn table_id(engine: &Engine) -> TableId {
    let catalog = MetaCatalogStore::new(engine.metadata_store());
    let db = catalog.database_by_name("M6").await.unwrap().unwrap();
    catalog.table_by_name(db.id, "T").await.unwrap().unwrap().id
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

/// 当前 Snapshot 中各 bucket 的数据文件数。
async fn files_per_bucket(engine: &Engine, table: TableId) -> BTreeMap<u32, usize> {
    let current = snapshot(engine, table).await;
    let mut out = BTreeMap::new();
    for reference in &current.manifests {
        let bytes = engine
            .object_store()
            .get(&ObjectPath::from(reference.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = ferrolap_storage_api::decode_manifest(&reference.path, &bytes).unwrap();
        for file in manifest.files {
            *out.entry(file.bucket_id).or_insert(0) += 1;
        }
    }
    out
}

const CREATE: &str = "CREATE TABLE T (Id BIGINT NOT NULL, V INT) DUPLICATE KEY (Id) DISTRIBUTED BY HASH (Id) BUCKETS 2";

/// 默认关闭时手动触发仍可用；按 bucket 独立合并，行集合不变，重启后仍在。
#[tokio::test(flavor = "multi_thread")]
async fn admin_compact_on_columnar_table_when_disabled() {
    let dir = ScratchDir::new("manual");
    let config = dir.config("");
    let server = start(&config);
    sql(&server, CREATE).await;
    // 乱序单行写入，验证合并后按排序键归并。
    let order = [7, 3, 11, 1, 9, 5, 15, 13, 2, 8, 4, 6, 10, 12, 14, 16];
    for id in order {
        sql(
            &server,
            &format!("INSERT INTO T VALUES ({id}, {})", id * 10),
        )
        .await;
    }
    let table = table_id(&server).await;
    let before = files_per_bucket(&server, table).await;
    assert_eq!(before.values().sum::<usize>(), order.len());
    let rows = sql(&server, "ADMIN COMPACT TABLE T").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], "STARTED", "{rows:?}");
    assert!(!rows[0][1].is_empty(), "{rows:?}");
    assert!(
        before.values().all(|n| *n >= 4),
        "每个 bucket 应至少 4 个文件：{before:?}"
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let after = files_per_bucket(&server, table).await;
        if after.values().all(|n| *n < 4) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Compaction 未在期限内收口：{before:?} → {after:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut expected: Vec<i64> = order.iter().map(|id| i64::from(*id)).collect();
    expected.sort_unstable();
    assert_eq!(ids(&server).await, expected);
    assert_eq!(
        sql(&server, "SELECT SUM(V) FROM T").await,
        [[(expected.iter().sum::<i64>() * 10).to_string()]]
    );
    // 同一表无可合并文件时再次触发返回 OK，不启动事务。
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let again = sql(&server, "ADMIN COMPACT TABLE T").await;
        if again[0][0] == "OK" {
            assert!(again[0][1].is_empty());
            break;
        }
        assert!(Instant::now() < deadline, "{again:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    server.close();
    drop(server);
    let server = start(&config);
    assert_eq!(ids(&server).await, expected);
}

/// 开启自动 Compaction 后同步收口，文件数下降、行数不变。
#[tokio::test(flavor = "multi_thread")]
async fn enabled_compaction_reduces_columnar_files() {
    let dir = ScratchDir::new("auto");
    let config = dir.config("[storage.compaction]\nenabled = true\n");
    let server = start(&config);
    sql(&server, CREATE).await;
    const N: i64 = 40;
    for id in 0..N {
        sql(&server, &format!("INSERT INTO T VALUES ({id}, 1)")).await;
    }
    server.compact_due_tables().await.unwrap();
    let table = table_id(&server).await;
    let files: usize = files_per_bucket(&server, table).await.values().sum();
    assert!(files < N as usize, "开启后应合并小文件，得到 {files}");
    assert_eq!(ids(&server).await, (0..N).collect::<Vec<_>>());
}

/// 不存在的表手动触发返回 TableNotFound。
#[tokio::test(flavor = "multi_thread")]
async fn admin_compact_unknown_table_fails() {
    let dir = ScratchDir::new("missing");
    let server = start(&dir.config(""));
    let session = server.open_embedded_session();
    session.execute_sql("CREATE DATABASE M6").await.unwrap();
    session.execute_sql("USE M6").await.unwrap();
    let error = session
        .execute_sql("ADMIN COMPACT TABLE Nope")
        .await
        .err()
        .expect("missing table");
    assert_eq!(error.kind(), &ferrolap_common::ErrorKind::TableNotFound);
}
