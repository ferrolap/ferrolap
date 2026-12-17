//! S1-D1 / S1-D2：行存 Compaction、墓碑物理回收与 GC 联调（持久化 E2E）。

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::array::Array;
use arrow::util::display::array_value_to_string;
use ferrolap_catalog::{CatalogStore, MetaCatalogStore, ReadOptions, table_head_key};
use ferrolap_common::TableId;
use ferrolap_protocol::QueryOutput;
use ferrolap_server::Server;
use ferrolap_session::{DataCompactionStart, Engine};
use ferrolap_storage_api::{ManifestKind, decode_snapshot, decode_table_head};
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
            "ferrolap-s1d-{tag}-{}-{nanos}-{}",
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
        fs::write(
            &path,
            format!(
                "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\n{extra}",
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

async fn exec(engine: &Engine, sql: &str) -> Result<Vec<Vec<String>>, ferrolap_common::Error> {
    let session = engine.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE IF NOT EXISTS S1D")
        .await?;
    session.execute_sql("USE S1D").await?;
    match session.execute_sql(sql).await? {
        QueryOutput::Affected { rows, .. } => Ok(vec![vec![rows.to_string()]]),
        QueryOutput::Rows { mut stream, .. } => {
            let mut rows = Vec::new();
            while let Some(batch) = stream.next().await {
                let batch = batch?;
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
            Ok(rows)
        }
    }
}

async fn sql(engine: &Engine, statement: &str) -> Vec<Vec<String>> {
    exec(engine, statement)
        .await
        .unwrap_or_else(|error| panic!("{statement}: {error}"))
}

async fn affected(engine: &Engine, statement: &str) -> u64 {
    let rows = sql(engine, statement).await;
    assert_eq!(rows.len(), 1, "{statement} -> {rows:?}");
    rows[0][0]
        .parse()
        .unwrap_or_else(|_| panic!("{statement} -> {rows:?}"))
}

fn local_objects(root: &Path) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                out.push(
                    path.strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
    }
    let mut out = Vec::new();
    walk(root, root, &mut out);
    out.sort();
    out
}

fn count_suffix(objects: &[String], suffix: &str) -> usize {
    objects.iter().filter(|p| p.ends_with(suffix)).count()
}

async fn table_id(engine: &Engine, name: &str) -> TableId {
    let catalog = MetaCatalogStore::new(engine.metadata_store());
    let db = catalog.database_by_name("S1D").await.unwrap().unwrap();
    catalog
        .table_by_name(db.id, name)
        .await
        .unwrap()
        .unwrap()
        .id
}

async fn wait_compact_idle(engine: &Engine, table: TableId) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let catalog = MetaCatalogStore::new(engine.metadata_store());
        let meta = catalog.get_table(table).await.unwrap().expect("table");
        match engine.start_data_compaction(&meta).await.unwrap() {
            DataCompactionStart::NotNeeded => return,
            DataCompactionStart::AlreadyRunning { .. } => {
                assert!(Instant::now() < deadline, "compaction still running");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            DataCompactionStart::Started { .. } => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

async fn row_file_counts(engine: &Engine, table: TableId) -> (usize, usize, u64) {
    let raw = engine
        .metadata_store()
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .expect("head");
    let head = decode_table_head(&raw).unwrap();
    let bytes = engine
        .object_store()
        .get(&ObjectPath::from(head.snapshot_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot = decode_snapshot(&head.snapshot_path, &bytes).unwrap();
    let mut segments = 0usize;
    let mut indexes = 0usize;
    for reference in &snapshot.manifests {
        let mb = engine
            .object_store()
            .get(&ObjectPath::from(reference.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = ferrolap_storage_api::decode_manifest(&reference.path, &mb).unwrap();
        match manifest.kind {
            ManifestKind::RowSegment => segments += manifest.files.len(),
            ManifestKind::PkIndex => indexes += manifest.files.len(),
            _ => {}
        }
    }
    (segments, indexes, snapshot.summary.num_rows)
}

#[tokio::test(flavor = "multi_thread")]
async fn persistent_row_compaction_tombstone_gc_and_restart() {
    let dir = ScratchDir::new("compact-gc");
    let config = dir.config("backend = \"local\"\n");
    let server = start(&config);
    let engine = server.engine_handle();

    sql(
        &engine,
        "CREATE TABLE Orders (Id INT NOT NULL, Label VARCHAR(20), Amount BIGINT) PRIMARY KEY (Id) PROPERTIES ('orientation'='row')",
    )
    .await;

    for i in 1..=6 {
        assert_eq!(
            affected(
                &engine,
                &format!("INSERT INTO Orders VALUES ({i}, 'v{i}', {i}0)")
            )
            .await,
            1
        );
    }
    assert_eq!(
        affected(
            &engine,
            "UPDATE Orders SET Label = 'v2', Amount = 200 WHERE Id = 2"
        )
        .await,
        1
    );
    assert_eq!(
        affected(&engine, "DELETE FROM Orders WHERE Id IN (3, 5)").await,
        2
    );

    let table = table_id(&engine, "Orders").await;
    let (seg_before, pk_before, _) = row_file_counts(&engine, table).await;
    assert!(
        seg_before >= 2 || pk_before >= 2,
        "写入后应产生多段或墓碑增量: seg={seg_before} pk={pk_before}"
    );
    let objects_before = local_objects(&dir.data());
    assert!(
        count_suffix(&objects_before, ".row") >= 2 || count_suffix(&objects_before, ".pkidx") >= 2
    );

    let started = sql(&engine, "ADMIN COMPACT TABLE Orders").await;
    assert_eq!(started[0][0], "STARTED", "{started:?}");

    let again = sql(&engine, "ADMIN COMPACT TABLE Orders").await;
    assert!(
        again[0][0] == "RUNNING" || again[0][0] == "STARTED" || again[0][0] == "OK",
        "{again:?}"
    );

    wait_compact_idle(&engine, table).await;

    let (seg_after, pk_after, num_rows) = row_file_counts(&engine, table).await;
    assert_eq!(seg_after, 1, "RowSegment 应收敛为 1");
    assert_eq!(pk_after, 1, "PkIndex 应收敛为 1");
    assert_eq!(num_rows, 4);

    let rows = sql(&engine, "SELECT Id, Label, Amount FROM Orders ORDER BY Id").await;
    assert_eq!(
        rows,
        [
            ["1", "v1", "10"],
            ["2", "v2", "200"],
            ["4", "v4", "40"],
            ["6", "v6", "60"],
        ]
    );
    assert_eq!(
        sql(&engine, "SELECT Amount FROM Orders WHERE Id = 2").await,
        [["200"]]
    );
    assert!(
        sql(&engine, "SELECT Amount FROM Orders WHERE Id = 3")
            .await
            .is_empty()
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let again = sql(&engine, "ADMIN COMPACT TABLE Orders").await;
        if again[0][0] == "OK" {
            break;
        }
        assert!(Instant::now() < deadline, "{again:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let raw = engine
        .metadata_store()
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let head = decode_table_head(&raw).unwrap();
    assert_eq!(
        affected(&engine, "INSERT INTO Orders VALUES (7, 'v7', 70)").await,
        1
    );
    let old_snapshot = head.snapshot_path.clone();
    let pin = engine.snapshot_pins().pin(table, old_snapshot.clone());

    let retention = Duration::from_secs(1);
    let grace = Duration::from_secs(1);
    let margin = Duration::from_secs(1);
    let future = SystemTime::now() + retention + grace + margin + Duration::from_secs(5);
    engine
        .collect_table_gc_at(future, retention, grace, margin)
        .await
        .unwrap();
    assert!(
        engine
            .object_store()
            .head(&ObjectPath::from(old_snapshot.as_str()))
            .await
            .is_ok(),
        "pin 期间旧 snapshot 必须保留"
    );
    drop(pin);

    engine
        .collect_table_gc_at(future, retention, grace, margin)
        .await
        .unwrap();

    assert_eq!(
        sql(&engine, "SELECT Id FROM Orders ORDER BY Id").await,
        [["1"], ["2"], ["4"], ["6"], ["7"]]
    );

    server.close();
    drop(server);

    let server = start(&config);
    let engine = server.engine_handle();
    assert_eq!(
        sql(&engine, "SELECT Id, Amount FROM Orders ORDER BY Id").await,
        [
            ["1", "10"],
            ["2", "200"],
            ["4", "40"],
            ["6", "60"],
            ["7", "70"],
        ]
    );
    let (seg, pk, n) = row_file_counts(&engine, table_id(&engine, "Orders").await).await;
    assert_eq!(n, 5);
    assert!(seg >= 1 && pk >= 1, "seg={seg} pk={pk}");
}

#[tokio::test(flavor = "multi_thread")]
async fn persistent_row_compaction_not_needed_for_single_clean_segment() {
    let dir = ScratchDir::new("not-needed");
    let server = start(&dir.config("backend = \"local\"\n"));
    let engine = server.engine_handle();
    sql(
        &engine,
        "CREATE TABLE T (Id INT NOT NULL, V INT) PRIMARY KEY (Id) PROPERTIES ('orientation'='row')",
    )
    .await;
    assert_eq!(affected(&engine, "INSERT INTO T VALUES (1, 10)").await, 1);
    let table = table_id(&engine, "T").await;
    let (seg, pk, _) = row_file_counts(&engine, table).await;
    assert_eq!(seg, 1);
    assert_eq!(pk, 1);
    let again = sql(&engine, "ADMIN COMPACT TABLE T").await;
    assert_eq!(again[0][0], "OK", "{again:?}");
}
