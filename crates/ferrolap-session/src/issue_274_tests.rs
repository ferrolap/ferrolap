//! #274：EXPLAIN 后接 DDL 不得执行，必须返回 Unsupported。

use ferrolap_catalog::{CatalogStore, ReadOptions, table_head_key};
use ferrolap_common::{ErrorKind, TableId};
use ferrolap_protocol::QueryOutput;
use ferrolap_storage_api::{decode_snapshot, decode_table_head};
use futures::StreamExt;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;

use super::Engine;

async fn rows(session: &super::EmbeddedSession<'_>, sql: &str) -> Vec<Vec<String>> {
    let output = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let QueryOutput::Rows { mut stream, .. } = output else {
        return Vec::new();
    };
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        for row in 0..batch.num_rows() {
            let mut values = Vec::new();
            for column in batch.columns() {
                let text = arrow::util::display::array_value_to_string(column, row).unwrap();
                values.push(text);
            }
            out.push(values);
        }
    }
    out
}

async fn setup(engine: &Engine) -> super::EmbeddedSession<'_> {
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE d",
        "CREATE DATABASE d3",
        "USE d",
        "CREATE TABLE t (id INT NOT NULL, v INT) PRIMARY KEY (id)",
        "INSERT INTO t VALUES (1, 10), (2, 20)",
        "CREATE TABLE t2 (id INT NOT NULL, v INT) PRIMARY KEY (id)",
        "INSERT INTO t2 VALUES (1, 10), (2, 20)",
        "CREATE VIEW vw2 AS SELECT id FROM t",
        "CREATE EXTERNAL CATALOG ice2 PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='/tmp/ferrolap-274-wh')",
    ] {
        session
            .execute_sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    session
}

/// 所有可观察的目录与数据状态。
async fn state(session: &super::EmbeddedSession<'_>) -> Vec<Vec<Vec<String>>> {
    let mut snapshot = Vec::new();
    for sql in [
        "SHOW DATABASES",
        "SHOW TABLES",
        "SHOW CREATE TABLE t",
        "SELECT id, v FROM t ORDER BY id",
        "SELECT id, v FROM t2 ORDER BY id",
        "SELECT table_name, view_definition FROM information_schema.views ORDER BY table_name",
        "SHOW EXTERNAL CATALOGS",
    ] {
        snapshot.push(rows(session, sql).await);
    }
    snapshot
}

async fn table_id(engine: &Engine, name: &str) -> TableId {
    let db = engine
        .catalog
        .list_databases()
        .await
        .unwrap()
        .into_iter()
        .find(|db| db.name == "d")
        .unwrap();
    engine
        .catalog
        .list_tables(db.id)
        .await
        .unwrap()
        .into_iter()
        .find(|table| table.name == name)
        .unwrap()
        .id
}

async fn head_and_files(engine: &Engine, table: TableId) -> (Vec<u8>, u32) {
    let raw = engine
        .metadata
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .expect("table head");
    let head = decode_table_head(&raw).unwrap();
    let bytes = engine
        .objects
        .get(&ObjectPath::from(head.snapshot_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let files = decode_snapshot(&head.snapshot_path, &bytes)
        .unwrap()
        .summary
        .num_files;
    (raw.to_vec(), files)
}

fn inflight(engine: &Engine, table: TableId) -> bool {
    engine
        .compaction_inflight
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(&table)
}

async fn assert_unsupported(session: &super::EmbeddedSession<'_>, sql: &str) {
    let error = match session.execute_sql(sql).await {
        Ok(_) => panic!("{sql}: expected Unsupported, got success"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), &ErrorKind::Unsupported, "{sql}: {error}");
}

#[tokio::test]
async fn explain_ddl_is_rejected_without_side_effects() {
    let engine = Engine::open();
    let session = setup(&engine).await;
    let before = state(&session).await;
    for sql in [
        "EXPLAIN CREATE TABLE u (a INT)",
        "EXPLAIN DROP TABLE t",
        "explain drop table t",
        "EXPLAIN /* c */ DROP TABLE t",
        "EXPLAIN DROP TABLE IF EXISTS t",
        "EXPLAIN TRUNCATE TABLE t",
        "EXPLAIN TRUNCATE t",
        "EXPLAIN ALTER TABLE t ADD COLUMN c INT",
        "EXPLAIN ALTER TABLE t DROP COLUMN v",
        "EXPLAIN CREATE DATABASE d2",
        "EXPLAIN DROP DATABASE d3",
        "EXPLAIN CREATE VIEW vw AS SELECT id FROM t",
        "EXPLAIN CREATE OR REPLACE VIEW vw2 AS SELECT v FROM t",
        "EXPLAIN DROP VIEW vw2",
        "EXPLAIN CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='/tmp/ferrolap-274-wh2')",
        "EXPLAIN DROP EXTERNAL CATALOG ice2",
        "EXPLAIN ADMIN COMPACT TABLE t",
        "DESC DROP TABLE t",
        "DESCRIBE DROP TABLE t",
        "/* lead */ EXPLAIN DROP TABLE t",
        "EXPLAIN ANALYZE DROP TABLE t",
        "EXPLAIN VERBOSE DROP TABLE t",
        "EXPLAIN INSERT INTO t2 VALUES (3, 30)",
        "EXPLAIN UPDATE t2 SET v = 99 WHERE id = 1",
        "EXPLAIN DELETE FROM t2 WHERE id = 1",
        "EXPLAIN REPLACE INTO t2 VALUES (1, 11)",
        "EXPLAIN ANALYZE INSERT INTO t2 VALUES (4, 40)",
    ] {
        assert_unsupported(&session, sql).await;
        assert_eq!(state(&session).await, before, "{sql} changed state");
    }
    let tables = rows(&session, "SHOW TABLES").await;
    assert!(tables.iter().any(|row| row[0] == "t"), "{tables:?}");
    assert!(!tables.iter().any(|row| row[0] == "u"), "{tables:?}");
}

#[tokio::test]
async fn explain_admin_compact_does_not_start_compaction() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE d",
        "USE d",
        "CREATE TABLE t (id INT NOT NULL)",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    for id in 1..=8 {
        session
            .execute_sql(&format!("INSERT INTO t VALUES ({id})"))
            .await
            .unwrap();
    }
    let table = table_id(&engine, "t").await;
    let before = head_and_files(&engine, table).await;
    assert_eq!(before.1, 8);
    assert_unsupported(&session, "EXPLAIN ADMIN COMPACT TABLE t").await;
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!inflight(&engine, table), "compaction started");
    assert_eq!(head_and_files(&engine, table).await, before);
    // 对照：直接执行 ADMIN COMPACT TABLE 会启动合并，文件数随之减少。
    session.execute_sql("ADMIN COMPACT TABLE t").await.unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while head_and_files(&engine, table).await.1 >= 8 {
        assert!(tokio::time::Instant::now() < deadline, "compaction timeout");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn explain_select_forms_still_return_plans() {
    let engine = Engine::open();
    let session = setup(&engine).await;
    for sql in [
        "EXPLAIN SELECT id FROM t",
        "EXPLAIN ANALYZE SELECT id FROM t",
        "EXPLAIN VERBOSE SELECT id FROM t",
        "EXPLAIN WITH c AS (SELECT id FROM t) SELECT * FROM c",
        "EXPLAIN (SELECT id FROM t)",
        "EXPLAIN SELECT 1; ",
    ] {
        let sql = sql.trim_end_matches("; ");
        let plan = rows(&session, sql).await;
        assert!(!plan.is_empty(), "{sql}");
        let joined = plan
            .iter()
            .map(|row| row.join(" "))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(joined.to_lowercase().contains("plan"), "{sql}: {joined}");
    }
}

#[tokio::test]
async fn top_level_ddl_still_executes_after_other_statements() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE d",
        "USE d",
        "CREATE TABLE a (id INT NOT NULL) PRIMARY KEY (id)",
        "CREATE TABLE b (id INT NOT NULL) PRIMARY KEY (id)",
        "INSERT INTO b VALUES (1)",
        "TRUNCATE TABLE b",
        "ALTER TABLE a ADD COLUMN c INT",
        "DROP TABLE a",
    ] {
        session
            .execute_sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    let tables = rows(&session, "SHOW TABLES").await;
    assert_eq!(tables.len(), 1, "{tables:?}");
}
