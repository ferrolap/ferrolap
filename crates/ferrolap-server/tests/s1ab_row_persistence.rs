//! S1-AB：持久化行存（RowFormat）经 MultiFormat 接入 ferrolapd 的端到端验收。
//!
//! 覆盖 PRIMARY KEY 表的 INSERT / 冲突 / EXPLAIN 点查 / UPDATE / DELETE，
//! 以及同实例中列存表共存与重启后可见性、墓碑持久化。

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::util::display::array_value_to_string;
use ferrolap_common::{AlreadyExistsTarget, ErrorKind};
use ferrolap_protocol::QueryOutput;
use ferrolap_protocol_mysql::map_error_kind;
use ferrolap_server::Server;
use ferrolap_session::Engine;
use futures::StreamExt;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-s1ab-{tag}-{}-{nanos}-{}",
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
        .execute_sql("CREATE DATABASE IF NOT EXISTS S1AB")
        .await?;
    session.execute_sql("USE S1AB").await?;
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
    assert_eq!(rows[0].len(), 1, "{statement} -> {rows:?}");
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

#[tokio::test(flavor = "multi_thread")]
async fn persistent_row_table_dml_point_lookup_and_restart() {
    let dir = ScratchDir::new("row-restart");
    let config = dir.config("backend = \"local\"\n");
    let server = start(&config);
    assert!(
        server.reads_parquet_directly(),
        "持久化路径仍应挂接 parquet_scan（列存零回归）"
    );
    let engine = server.engine_handle();

    sql(
        &engine,
        "CREATE TABLE Orders (Id INT NOT NULL, Label VARCHAR(20), Amount BIGINT) PRIMARY KEY (Id)",
    )
    .await;

    assert_eq!(
        affected(
            &engine,
            "INSERT INTO Orders VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)"
        )
        .await,
        3
    );

    let dup = exec(&engine, "INSERT INTO Orders VALUES (1, 'x', 99)")
        .await
        .expect_err("duplicate primary key must fail");
    assert_eq!(
        dup.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey),
        "{dup}"
    );
    let mapped = map_error_kind(dup.kind());
    assert_eq!(mapped.errno, 1062, "{mapped:?}");
    assert_eq!(mapped.sqlstate, "23000", "{mapped:?}");

    let plan = sql(&engine, "EXPLAIN SELECT Label FROM Orders WHERE Id = 1").await;
    let plan_text = plan
        .iter()
        .flatten()
        .cloned()
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("PointLookupExec"),
        "expected PointLookupExec, got {plan_text}"
    );

    assert_eq!(
        sql(&engine, "SELECT Label, Amount FROM Orders WHERE Id = 2").await,
        [["b", "20"]]
    );
    assert_eq!(
        sql(
            &engine,
            "SELECT Id, Label FROM Orders WHERE Id IN (3, 1) ORDER BY Id"
        )
        .await,
        [["1", "a"], ["3", "c"]]
    );

    assert_eq!(
        affected(
            &engine,
            "UPDATE Orders SET Label = 'ax', Amount = 15 WHERE Id = 1"
        )
        .await,
        1
    );
    assert_eq!(
        affected(
            &engine,
            "UPDATE Orders SET Label = 'z', Amount = 1 WHERE Id = 99"
        )
        .await,
        0
    );
    assert_eq!(
        sql(&engine, "SELECT Id FROM Orders WHERE Id = 99").await,
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        sql(&engine, "SELECT Label, Amount FROM Orders WHERE Id = 1").await,
        [["ax", "15"]]
    );

    assert_eq!(
        affected(&engine, "DELETE FROM Orders WHERE Id = 2").await,
        1
    );
    assert_eq!(
        affected(&engine, "DELETE FROM Orders WHERE Id = 2").await,
        0
    );
    assert_eq!(
        affected(&engine, "DELETE FROM Orders WHERE Id = 99").await,
        0
    );
    assert_eq!(
        sql(&engine, "SELECT Id, Label FROM Orders ORDER BY Id").await,
        [["1", "ax"], ["3", "c"]]
    );

    let objects_before = local_objects(&dir.data().join("storage"));
    assert!(
        objects_before
            .iter()
            .any(|p| p.ends_with(".row") || p.ends_with(".pkidx")),
        "expected row segment / pk index objects, got {objects_before:?}"
    );

    server.close();
    drop(server);

    let server = start(&config);
    assert!(server.reads_parquet_directly());
    let engine = server.engine_handle();

    assert_eq!(
        sql(&engine, "SELECT Id, Label, Amount FROM Orders ORDER BY Id").await,
        [["1", "ax", "15"], ["3", "c", "30"]]
    );
    assert_eq!(
        sql(&engine, "SELECT Label FROM Orders WHERE Id = 1").await,
        [["ax"]]
    );
    assert_eq!(
        sql(
            &engine,
            "SELECT Id FROM Orders WHERE Id IN (2, 3, 1) ORDER BY Id"
        )
        .await,
        [["1"], ["3"]]
    );
    assert_eq!(
        affected(&engine, "DELETE FROM Orders WHERE Id = 2").await,
        0
    );
    assert_eq!(
        affected(&engine, "INSERT INTO Orders VALUES (2, 'reborn', 200)").await,
        1
    );
    assert_eq!(
        sql(&engine, "SELECT Id, Label FROM Orders ORDER BY Id").await,
        [["1", "ax"], ["2", "reborn"], ["3", "c"]]
    );
    server.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn persistent_row_and_column_tables_coexist_across_restart() {
    let dir = ScratchDir::new("row-col-coexist");
    let config = dir.config("backend = \"local\"\n");
    let server = start(&config);
    assert!(server.reads_parquet_directly());
    let engine = server.engine_handle();

    sql(
        &engine,
        "CREATE TABLE Events (Id INT NOT NULL, Tag STRING) DUPLICATE KEY (Id)",
    )
    .await;
    sql(
        &engine,
        "CREATE TABLE Users (Id INT NOT NULL, Name VARCHAR(32)) PRIMARY KEY (Id)",
    )
    .await;

    assert_eq!(
        affected(&engine, "INSERT INTO Events VALUES (1, 'e1'), (2, 'e2')").await,
        2
    );
    assert_eq!(
        affected(
            &engine,
            "INSERT INTO Users VALUES (10, 'alice'), (20, 'bob')"
        )
        .await,
        2
    );
    assert_eq!(
        sql(&engine, "SELECT Id, Tag FROM Events ORDER BY Id").await,
        [["1", "e1"], ["2", "e2"]]
    );
    assert_eq!(
        sql(&engine, "SELECT Id, Name FROM Users ORDER BY Id").await,
        [["10", "alice"], ["20", "bob"]]
    );

    let plan = sql(&engine, "EXPLAIN SELECT Name FROM Users WHERE Id = 10").await;
    let plan_text = plan
        .iter()
        .flatten()
        .cloned()
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("PointLookupExec"),
        "row table should use PointLookupExec, got {plan_text}"
    );

    let objects = local_objects(&dir.data().join("storage"));
    assert!(
        objects.iter().any(|p| p.ends_with(".parquet")),
        "column table should write parquet, got {objects:?}"
    );
    assert!(
        objects
            .iter()
            .any(|p| p.ends_with(".row") || p.ends_with(".pkidx")),
        "row table should write row/pkidx, got {objects:?}"
    );

    assert_eq!(
        affected(&engine, "DELETE FROM Users WHERE Id = 20").await,
        1
    );

    server.close();
    drop(server);

    let server = start(&config);
    assert!(server.reads_parquet_directly());
    let engine = server.engine_handle();

    assert_eq!(
        sql(&engine, "SELECT Id, Tag FROM Events ORDER BY Id").await,
        [["1", "e1"], ["2", "e2"]]
    );
    assert_eq!(
        sql(&engine, "SELECT Id, Name FROM Users ORDER BY Id").await,
        [["10", "alice"]]
    );
    assert_eq!(
        affected(&engine, "INSERT INTO Events VALUES (3, 'e3')").await,
        1
    );
    assert_eq!(
        affected(&engine, "INSERT INTO Users VALUES (20, 'bob2')").await,
        1
    );
    assert_eq!(
        sql(&engine, "SELECT Id FROM Events ORDER BY Id").await,
        [["1"], ["2"], ["3"]]
    );
    assert_eq!(
        sql(&engine, "SELECT Id, Name FROM Users ORDER BY Id").await,
        [["10", "alice"], ["20", "bob2"]]
    );
    server.close();
}

/// 两会话并发 `INSERT` 同一新主键（S1-AB 评审 B1）：每轮恰好一方成功，
/// 另一方返回 1062 / 23000；并发 UPDATE / DELETE 不受唯一键复检影响；
/// 重启后每个主键仍只有一条记录。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn persistent_concurrent_insert_same_primary_key_rejects_loser() {
    const ROUNDS: i64 = 40;
    let dir = ScratchDir::new("row-concurrent-insert");
    let config = dir.config("backend = \"local\"\n");
    let server = start(&config);
    let engine = server.engine_handle();

    sql(
        &engine,
        "CREATE TABLE Race (Id INT NOT NULL, Label VARCHAR(20)) PRIMARY KEY (Id)",
    )
    .await;

    for round in 0..ROUNDS {
        let key = 1000 + round;
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for side in ['a', 'b'] {
            let engine = Arc::clone(&engine);
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                let session = engine.open_embedded_session();
                session.execute_sql("USE S1AB").await?;
                let statement = format!("INSERT INTO Race VALUES ({key}, '{side}')");
                barrier.wait().await;
                session.execute_sql(&statement).await
            }));
        }
        let mut ok = 0;
        let mut dup = 0;
        for task in tasks {
            match task.await.expect("insert task joins") {
                Ok(QueryOutput::Affected { rows: 1, .. }) => ok += 1,
                Ok(_other) => panic!("round {round}: unexpected output"),
                Err(error) => {
                    assert_eq!(
                        error.kind(),
                        &ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey),
                        "round {round}: {error}"
                    );
                    let mapped = map_error_kind(error.kind());
                    assert_eq!(mapped.errno, 1062, "round {round}: {mapped:?}");
                    assert_eq!(mapped.sqlstate, "23000", "round {round}: {mapped:?}");
                    dup += 1;
                }
            }
        }
        assert_eq!((ok, dup), (1, 1), "round {round}");
        assert_eq!(
            sql(
                &engine,
                &format!("SELECT COUNT(*) FROM Race WHERE Id = {key}")
            )
            .await,
            [["1"]],
            "round {round}"
        );
    }

    // 并发 UPDATE 同一已存在主键：覆盖语义，双方都成功。
    for round in 0..10 {
        let key = 1000 + round;
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = Vec::new();
        for side in ['x', 'y'] {
            let engine = Arc::clone(&engine);
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                let session = engine.open_embedded_session();
                session.execute_sql("USE S1AB").await?;
                let statement = format!("UPDATE Race SET Label = '{side}' WHERE Id = {key}");
                barrier.wait().await;
                session.execute_sql(&statement).await
            }));
        }
        for task in tasks {
            match task.await.expect("update task joins") {
                Ok(QueryOutput::Affected { .. }) => {}
                Ok(_other) => panic!("round {round}: unexpected output"),
                Err(error) => panic!("round {round}: concurrent UPDATE failed: {error}"),
            }
        }
    }

    // 删除后重新 INSERT 同一主键：墓碑不算存活，允许插入。
    assert_eq!(
        affected(&engine, "DELETE FROM Race WHERE Id = 1000").await,
        1
    );
    assert_eq!(
        affected(&engine, "INSERT INTO Race VALUES (1000, 'reborn')").await,
        1
    );
    // 顺序重复 INSERT 仍返回 1062 / 23000。
    let dup = exec(&engine, "INSERT INTO Race VALUES (1000, 'again')")
        .await
        .expect_err("duplicate primary key must fail");
    assert_eq!(map_error_kind(dup.kind()).errno, 1062, "{dup}");

    let expected = sql(&engine, "SELECT Id, Label FROM Race ORDER BY Id").await;
    assert_eq!(expected.len() as i64, ROUNDS);

    server.close();
    drop(server);

    let server = start(&config);
    let engine = server.engine_handle();
    assert_eq!(
        sql(&engine, "SELECT Id, Label FROM Race ORDER BY Id").await,
        expected
    );
    assert_eq!(
        sql(
            &engine,
            "SELECT Id FROM Race GROUP BY Id HAVING COUNT(*) > 1"
        )
        .await,
        Vec::<Vec<String>>::new()
    );
    server.close();
}
