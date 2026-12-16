//! #102：`ferrolapd` 对 S4 GC / S5a Manifest 合并后台的接入与优雅退出。
//!
//! 覆盖：带 `data_dir` 启动恢复后 Manifest 合并后台按配置运行；关闭时
//! `Server::close` 能汇合后台并释放 `LOCK`；本地后端挂接 staging GC 后可同步收集。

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
use ferrolap_storage_api::{decode_snapshot, decode_table_head};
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
            "ferrolap-102-{tag}-{}-{nanos}-{}",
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
                "[server]\nlisten_host = \"127.0.0.1\"\n[mysql]\nport = 0\n[http]\nport = 0\n[storage]\ndata_dir = \"{}\"\nbackend = \"local\"\n{extra}",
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
        .execute_sql("CREATE DATABASE IF NOT EXISTS M102")
        .await
        .unwrap();
    session.execute_sql("USE M102").await.unwrap();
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

async fn table_id(engine: &Engine) -> TableId {
    let catalog = MetaCatalogStore::new(engine.metadata_store());
    let db = catalog.database_by_name("M102").await.unwrap().unwrap();
    catalog.table_by_name(db.id, "T").await.unwrap().unwrap().id
}

async fn manifest_count(engine: &Engine, table: TableId) -> usize {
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
    decode_snapshot(&head.snapshot_path, &bytes)
        .unwrap()
        .manifests
        .len()
}

const CREATE: &str = "CREATE TABLE T (Id INT NOT NULL)";

/// `ferrolapd` 恢复后 Manifest 合并后台应按 `max_manifests` 把溢出压回上限。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ferrolapd_recover_starts_manifest_merge_background() {
    let dir = ScratchDir::new("merge-bg");
    let config = dir.config("[storage.compaction]\nmax_manifests = 4\n");
    let server = start(&config);
    sql(&server, CREATE).await;
    for id in 1..=40 {
        sql(&server, &format!("INSERT INTO T VALUES ({id})")).await;
    }
    let table = table_id(&server).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let count = manifest_count(&server, table).await;
        if count <= 4 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "后台 Manifest 合并超时，仍有 {count} 份"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        sql(&server, "SELECT COUNT(*) FROM T").await,
        [["40".to_string()]]
    );
    server.close();
    assert!(server.is_closed());
    // LOCK 已释放，同一目录可再次打开。
    let _reopen = start(&config);
}

/// `manifest_merge = false` 时恢复不得拉起合并后台；溢出份数保持到显式关闭。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ferrolapd_respects_manifest_merge_disabled() {
    let dir = ScratchDir::new("merge-off");
    let config = dir.config("[storage.compaction]\nmanifest_merge = false\nmax_manifests = 4\n");
    let server = start(&config);
    sql(&server, CREATE).await;
    for id in 1..=12 {
        sql(&server, &format!("INSERT INTO T VALUES ({id})")).await;
    }
    let table = table_id(&server).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(manifest_count(&server, table).await, 12);
    // 同步收口入口在关闭前也应因配置直接返回零合并。
    let stats = server.merge_due_manifests().await.unwrap();
    assert_eq!(stats.merges_committed, 0);
    assert_eq!(manifest_count(&server, table).await, 12);
    server.close();
    assert!(server.is_closed());
}

/// 本地后端启动后挂接 staging GC；`close` 汇合后台后可再次打开同一 `data_dir`。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ferrolapd_local_staging_gc_and_close_joins_background() {
    let dir = ScratchDir::new("gc-close");
    let config = dir.config("");
    let server = start(&config);
    // 未写入时同步收集应成功（全零），证明挂接与后台运行时可用。
    let stats = server.collect_staged_orphans().await.unwrap();
    assert_eq!(stats.deleted, 0);
    let started = Instant::now();
    server.close();
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "close 汇合后台超时: {:?}",
        started.elapsed()
    );
    assert!(server.is_closed());
    let _reopen = start(&config);
}
