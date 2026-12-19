//! `INSERT ... SELECT FROM FILES()` and a plain `SELECT` from the same source.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::{Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use ferrolap_catalog::{CatalogStore, ReadOptions, TxnKind, TxnManager, table_head_key};
use ferrolap_common::{Config, Error, ErrorKind, TxnId, TxnState, files_messages as msg};
use ferrolap_protocol::QueryOutput;
use ferrolap_storage_api::decode_table_head;
use futures::StreamExt;
use parquet::arrow::ArrowWriter;

use super::Engine;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ferrolap-files-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn engine_allowing(dirs: &[PathBuf]) -> Engine {
    let mut config = Config::default();
    config.storage.files_allowed_dirs = dirs
        .iter()
        .map(|dir| dir.to_string_lossy().into_owned())
        .collect();
    Engine::open_with_config(&config).unwrap()
}

async fn exec(session: &super::EmbeddedSession<'_>, sql: &str) {
    session.execute_sql(sql).await.unwrap();
}

fn expect_err(result: Result<QueryOutput, Error>) -> Error {
    match result {
        Err(error) => error,
        Ok(_) => panic!("expected an error"),
    }
}

async fn affected(session: &super::EmbeddedSession<'_>, sql: &str) -> u64 {
    match session.execute_sql(sql).await.unwrap() {
        QueryOutput::Affected { rows, .. } => rows,
        QueryOutput::Rows { .. } => panic!("expected affected rows, got a result set"),
    }
}

async fn rows(session: &super::EmbeddedSession<'_>, sql: &str) -> RecordBatch {
    let QueryOutput::Rows { mut stream, .. } = session.execute_sql(sql).await.unwrap() else {
        panic!("expected rows for {sql}");
    };
    let batch = stream.next().await.unwrap().unwrap();
    assert!(stream.next().await.is_none(), "{sql}");
    batch
}

fn ints(batch: &RecordBatch, column: usize) -> Vec<i64> {
    let array = batch.column(column);
    if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        return values.values().iter().copied().map(i64::from).collect();
    }
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        return values.values().to_vec();
    }
    // S1-L3：CSV 源列统一为可空 Utf8 文本。
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        return values
            .iter()
            .map(|value| value.unwrap().parse::<i64>().unwrap())
            .collect();
    }
    panic!("column {column} is {:?}", array.data_type());
}

fn texts(batch: &RecordBatch, column: usize) -> Vec<String> {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap_or_else(|| panic!("column {column} is {:?}", batch.column(column).data_type()))
        .iter()
        .map(|value| value.unwrap().to_owned())
        .collect()
}

async fn version(engine: &Engine, table: &str) -> u64 {
    let database = engine.database("FilesDb").await.unwrap();
    let table = engine
        .catalog
        .table_by_name(database.id, table)
        .await
        .unwrap()
        .unwrap();
    let head = engine
        .metadata
        .get(table_head_key(table.id).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    decode_table_head(&head).unwrap().version.0
}

async fn visible_inserts(engine: &Engine) -> usize {
    let mut found = 0;
    for id in 1..16 {
        let Some(info) = engine.transactions.get(TxnId(id)).await.unwrap() else {
            continue;
        };
        if info.kind == TxnKind::Insert && info.state == TxnState::Visible {
            found += 1;
        }
    }
    found
}

fn write_csv(path: &Path) {
    // No header row. The default separator is a tab, and the first row is data.
    write_text(path, "1\talpha\n2\tbeta\n");
}

fn write_text(path: &Path, body: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, body).unwrap();
}

fn write_parquet(path: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("note", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![7, 8])),
            Arc::new(StringArray::from(vec!["p", "q"])),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(File::create(path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn files_sql(path: &Path, format: &str, columns: &str, tail: &str) -> String {
    format!(
        "SELECT {columns} FROM FILES('path'='{}', 'format'='{format}') {tail}",
        path.display()
    )
}

#[tokio::test]
async fn insert_select_from_files_reads_csv_and_parquet_in_one_commit() {
    let root = TempDir::new();
    let allowed = root.0.join("allowed");
    let nested = allowed.join("nested");
    fs::create_dir_all(&nested).unwrap();
    let csv = allowed.join("rows.csv");
    write_csv(&csv);
    let csv_via_dotdot = nested.join("../rows.csv");
    let parquet = allowed.join("rows.parquet");
    write_parquet(&parquet);

    let engine = engine_allowing(&[allowed]);
    let session = engine.open_embedded_session();
    exec(&session, "CREATE DATABASE FilesDb").await;
    exec(&session, "USE FilesDb").await;

    let scanned = rows(
        &session,
        &files_sql(
            &csv_via_dotdot,
            "csv",
            "column_1, column_2",
            "ORDER BY column_1",
        ),
    )
    .await;
    assert_eq!(ints(&scanned, 0), vec![1, 2]);
    assert_eq!(texts(&scanned, 1), vec!["alpha", "beta"]);
    assert_eq!(engine.insert_publish_count.load(Ordering::SeqCst), 0);

    exec(
        &session,
        "CREATE TABLE T (id INT NOT NULL, note VARCHAR(20))",
    )
    .await;
    let before = version(&engine, "T").await;
    let inserted = format!(
        "INSERT INTO T {}",
        files_sql(&csv_via_dotdot, "csv", "column_1, column_2", "")
    );
    assert_eq!(affected(&session, &inserted).await, 2);
    assert_eq!(engine.insert_publish_count.load(Ordering::SeqCst), 1);
    assert_eq!(version(&engine, "T").await, before + 1);
    assert_eq!(visible_inserts(&engine).await, 1);
    let stored = rows(&session, "SELECT id, note FROM T ORDER BY id").await;
    assert_eq!(ints(&stored, 0), vec![1, 2]);
    assert_eq!(texts(&stored, 1), vec!["alpha", "beta"]);

    exec(
        &session,
        "CREATE TABLE P (id INT NOT NULL, note VARCHAR(20))",
    )
    .await;
    let before = version(&engine, "P").await;
    let publishes = engine.insert_publish_count.load(Ordering::SeqCst);
    let inserted = format!(
        "INSERT INTO P {}",
        files_sql(&parquet, "PARQUET", "id, note", "")
    );
    assert_eq!(affected(&session, &inserted).await, 2);
    assert_eq!(
        engine.insert_publish_count.load(Ordering::SeqCst),
        publishes + 1
    );
    assert_eq!(version(&engine, "P").await, before + 1);
    assert_eq!(visible_inserts(&engine).await, 2);
    let stored = rows(&session, "SELECT id, note FROM P ORDER BY id").await;
    assert_eq!(ints(&stored, 0), vec![7, 8]);
    assert_eq!(texts(&stored, 1), vec!["p", "q"]);
}

#[tokio::test]
async fn csv_names_with_glob_characters_read_only_that_file() {
    let root = TempDir::new();
    let allowed = root.0.join("allowed");
    fs::create_dir_all(&allowed).unwrap();
    let star = allowed.join("only*.csv");
    let star_sibling = allowed.join("only-extra.csv");
    let question = allowed.join("a?.csv");
    let question_sibling = allowed.join("ab.csv");
    let bracket = allowed.join("a[b].csv");
    let bracket_sibling = allowed.join("ac.csv");
    write_text(&star, "1\tstar\n");
    write_text(&star_sibling, "2\tstar-sibling\n");
    write_text(&question, "3\tquestion\n");
    write_text(&question_sibling, "4\tquestion-sibling\n");
    write_text(&bracket, "5\tbracket\n");
    write_text(&bracket_sibling, "6\tbracket-sibling\n");
    // The SQL text of these links has no glob character. Canonicalizing them
    // lands on a file whose name contains `*`, `?`, or `[`.
    let link_star = allowed.join("safe-star.csv");
    let link_question = allowed.join("safe-question.csv");
    let link_bracket = allowed.join("safe-bracket.csv");
    std::os::unix::fs::symlink(&star, &link_star).unwrap();
    std::os::unix::fs::symlink(&question, &link_question).unwrap();
    std::os::unix::fs::symlink(&bracket, &link_bracket).unwrap();

    let engine = engine_allowing(std::slice::from_ref(&allowed));
    let session = engine.open_embedded_session();
    exec(&session, "CREATE DATABASE FilesDb").await;
    exec(&session, "USE FilesDb").await;

    for (path, id, note) in [
        (&link_star, 1, "star"),
        (&link_question, 3, "question"),
        (&link_bracket, 5, "bracket"),
    ] {
        let batch = rows(&session, &files_sql(path, "csv", "column_1, column_2", "")).await;
        assert_eq!(ints(&batch, 0), vec![id], "{}", path.display());
        assert_eq!(texts(&batch, 1), vec![note], "{}", path.display());
        assert_eq!(batch.num_rows(), 1, "{}", path.display());
    }

    let err = expect_err(
        session
            .execute_sql(&files_sql(&star, "csv", "column_1, column_2", ""))
            .await,
    );
    assert_eq!(err.message(), msg::GLOB);
}

#[tokio::test]
async fn files_rejects_paths_outside_the_whitelist() {
    let root = TempDir::new();
    let allowed = root.0.join("allowed");
    let evil = root.0.join("allowed-evil");
    let outside = root.0.join("outside.csv");
    let nested = allowed.join("nested");
    fs::create_dir_all(&nested).unwrap();
    write_csv(&outside);
    write_csv(&evil.join("secret.csv"));
    write_csv(&allowed.join("inside.csv"));
    std::os::unix::fs::symlink(&outside, allowed.join("link.csv")).unwrap();

    let engine = engine_allowing(std::slice::from_ref(&allowed));
    let session = engine.open_embedded_session();
    exec(&session, "CREATE DATABASE FilesDb").await;
    exec(&session, "USE FilesDb").await;
    exec(
        &session,
        "CREATE TABLE T (id INT NOT NULL, note VARCHAR(20))",
    )
    .await;
    let before = version(&engine, "T").await;

    let cases = [
        (
            nested.join("../../outside.csv"),
            msg::OUTSIDE,
            ErrorKind::InvalidArgument,
        ),
        (
            evil.join("secret.csv"),
            msg::OUTSIDE,
            ErrorKind::InvalidArgument,
        ),
        (
            allowed.join("link.csv"),
            msg::OUTSIDE,
            ErrorKind::InvalidArgument,
        ),
        (
            allowed.join("missing.csv"),
            msg::NOT_FOUND,
            ErrorKind::InvalidArgument,
        ),
    ];
    for (path, message, kind) in cases {
        let sql = format!(
            "INSERT INTO T {}",
            files_sql(&path, "csv", "column_1, column_2", "")
        );
        let err = expect_err(session.execute_sql(&sql).await);
        assert_eq!(err.kind(), &kind, "{sql}: {err}");
        assert_eq!(err.message(), message, "{sql}");
        assert_eq!(version(&engine, "T").await, before, "{sql}");
        assert_eq!(
            engine.insert_publish_count.load(Ordering::SeqCst),
            0,
            "{sql}"
        );
        assert_eq!(visible_inserts(&engine).await, 0, "{sql}");
    }

    let err = expect_err(
        session
            .execute_sql(&format!(
                "INSERT INTO T {}",
                files_sql(&allowed, "csv", "column_1, column_2", "")
            ))
            .await,
    );
    assert_eq!(err.message(), msg::NOT_A_FILE);
}

#[tokio::test]
async fn empty_whitelist_and_unique_key_do_not_append() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    exec(&session, "CREATE DATABASE FilesDb").await;
    exec(&session, "USE FilesDb").await;
    exec(
        &session,
        "CREATE TABLE T (id INT NOT NULL, note VARCHAR(20))",
    )
    .await;
    let err = expect_err(
        session
            .execute_sql(
                "INSERT INTO T SELECT * FROM FILES('path'='/tmp/ferrolap-files.csv', 'format'='csv')",
            )
            .await,
    );
    assert_eq!(err.kind(), &ErrorKind::Unsupported);
    assert_eq!(err.message(), msg::EMPTY_WHITELIST);
    assert_eq!(engine.insert_publish_count.load(Ordering::SeqCst), 0);

    exec(
        &session,
        "CREATE TABLE U (id INT NOT NULL) UNIQUE KEY (id) PROPERTIES ('orientation'='column')",
    )
    .await;
    exec(
        &session,
        "CREATE TABLE K (id INT NOT NULL) PRIMARY KEY (id) PROPERTIES ('orientation'='column')",
    )
    .await;
    for sql in [
        "INSERT INTO U SELECT * FROM FILES('path'='/tmp/a.csv', 'format'='csv')",
        "INSERT INTO K SELECT * FROM FILES('path'='/tmp/a.parquet', 'format'='parquet')",
    ] {
        let err = expect_err(session.execute_sql(sql).await);
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "{sql}");
        assert!(
            err.message()
                .contains("column orientation with primary key")
                || err.message().contains("unique key table writes"),
            "{sql}: {err}"
        );
        assert_eq!(engine.insert_publish_count.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn csv_default_is_tab_and_keeps_the_first_row() {
    let root = TempDir::new();
    let allowed = root.0.join("allowed");
    fs::create_dir_all(&allowed).unwrap();
    let tabs = allowed.join("tabs.csv");
    let commas = allowed.join("commas.csv");
    write_text(&tabs, "9\tfirst\n1\talpha\n");
    write_text(&commas, "8,comma\n");

    let engine = engine_allowing(std::slice::from_ref(&allowed));
    let session = engine.open_embedded_session();
    exec(&session, "CREATE DATABASE FilesDb").await;
    exec(&session, "USE FilesDb").await;

    let batch = rows(
        &session,
        &format!(
            "SELECT column_1, column_2 FROM FILES('path'='{}', 'format'='csv') ORDER BY column_1",
            tabs.display()
        ),
    )
    .await;
    assert_eq!(ints(&batch, 0), vec![1, 9]);
    assert_eq!(texts(&batch, 1), vec!["alpha", "first"]);

    for separator in [",", "\\x2c"] {
        let batch = rows(
            &session,
            &format!(
                "SELECT column_1, column_2 FROM FILES('path'='{}', 'format'='csv', 'column_separator'='{separator}')",
                commas.display()
            ),
        )
        .await;
        assert_eq!(ints(&batch, 0), vec![8], "{separator}");
        assert_eq!(texts(&batch, 1), vec!["comma"], "{separator}");
    }

    let err = expect_err(
        session
            .execute_sql(
                "SELECT * FROM FILES('path'='/tmp/a.csv', 'format'='csv', 'column_separator'='ab')",
            )
            .await,
    );
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
    assert_eq!(err.message(), msg::COLUMN_SEPARATOR_ONE_BYTE);

    // S1-L3 起 skip_header 是受支持的 CSV 参数。
    let headed = allowed.join("headed.csv");
    write_text(&headed, "id\tnote\n8\tcomma\n");
    let batch = rows(
        &session,
        &format!(
            "SELECT column_1, column_2 FROM FILES('path'='{}', 'format'='csv', 'skip_header'='1')",
            headed.display()
        ),
    )
    .await;
    assert_eq!(ints(&batch, 0), vec![8]);
    assert_eq!(texts(&batch, 1), vec!["comma"]);
}
