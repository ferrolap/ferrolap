//! S1-L3：`FILES()` CSV 方言选项 `skip_header` / `enclose` / `escape`。

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::{Array, RecordBatch, StringArray};
use ferrolap_common::{Config, Error, ErrorKind, files_messages as msg};
use ferrolap_protocol::QueryOutput;
use futures::StreamExt;

use super::Engine;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ferrolap-s1l3-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn write(&self, name: &str, body: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::write(&path, body).unwrap();
        path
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
    session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn expect_err(result: Result<QueryOutput, Error>) -> Error {
    match result {
        Err(error) => error,
        Ok(_) => panic!("expected an error"),
    }
}

/// 全部结果按 `列|列` 拼成字符串，NULL 写作 `NULL`。
async fn grid(session: &super::EmbeddedSession<'_>, sql: &str) -> (Vec<String>, Vec<String>) {
    let QueryOutput::Rows { mut stream, .. } = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
    else {
        panic!("expected rows for {sql}");
    };
    let mut names = Vec::new();
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch: RecordBatch = batch.unwrap();
        if names.is_empty() {
            names = batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
        }
        for r in 0..batch.num_rows() {
            let mut cells = Vec::new();
            for c in 0..batch.num_columns() {
                let col = batch.column(c);
                if col.is_null(r) {
                    cells.push("NULL".to_owned());
                } else if let Some(s) = col.as_any().downcast_ref::<StringArray>() {
                    cells.push(s.value(r).to_owned());
                } else {
                    cells.push(arrow::util::display::array_value_to_string(col, r).unwrap());
                }
            }
            out.push(cells.join("|"));
        }
    }
    (names, out)
}

fn files(path: &Path, options: &str) -> String {
    format!(
        "FILES('path'='{}', 'format'='csv'{options})",
        path.display()
    )
}

#[tokio::test]
async fn s1l3_skip_header_skips_leading_rows() {
    let dir = TempDir::new();
    let csv = dir.write("h.csv", "id\tnote\n1\talpha\n2\tbeta\n");
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();

    let (names, all) = grid(
        &session,
        &format!("SELECT * FROM {} ORDER BY column_1", files(&csv, "")),
    )
    .await;
    assert_eq!(names, vec!["column_1", "column_2"]);
    assert_eq!(all, vec!["1|alpha", "2|beta", "id|note"]);

    let (_, skipped) = grid(
        &session,
        &format!(
            "SELECT * FROM {} ORDER BY column_1",
            files(&csv, ", 'skip_header'='1'")
        ),
    )
    .await;
    assert_eq!(skipped, vec!["1|alpha", "2|beta"]);

    let (_, zero) = grid(
        &session,
        &format!(
            "SELECT * FROM {} ORDER BY column_1",
            files(&csv, ", 'skip_header'='0'")
        ),
    )
    .await;
    assert_eq!(zero, all);

    for skip in ["3", "10"] {
        let (_, rows) = grid(
            &session,
            &format!(
                "SELECT * FROM {}",
                files(&csv, &format!(", 'skip_header'='{skip}'"))
            ),
        )
        .await;
        assert!(rows.is_empty(), "{skip}: {rows:?}");
        let (_, count) = grid(
            &session,
            &format!(
                "SELECT count(*) FROM {}",
                files(&csv, &format!(", 'skip_header'='{skip}'"))
            ),
        )
        .await;
        assert_eq!(count, vec!["0"], "{skip}");
    }

    for bad in ["-1", "abc", ""] {
        let err = expect_err(
            session
                .execute_sql(&format!(
                    "SELECT * FROM {}",
                    files(&csv, &format!(", 'skip_header'='{bad}'"))
                ))
                .await,
        );
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{bad:?}: {err}");
    }
}

#[tokio::test]
async fn s1l3_enclose_and_escape_decode_quoted_fields() {
    let dir = TempDir::new();
    let csv = dir.write(
        "q.csv",
        "1,\"a,b\"\n2,\"line1\nline2\"\n3,\"say \\\"hi\\\"\"\n4,\"\"\n5,\\N\n",
    );
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();
    let (names, rows) = grid(
        &session,
        &format!(
            "SELECT * FROM {} ORDER BY column_1",
            files(
                &csv,
                ", 'column_separator'=',', 'enclose'='\"', 'escape'='\\\\'"
            )
        ),
    )
    .await;
    assert_eq!(names, vec!["column_1", "column_2"]);
    assert_eq!(
        rows,
        vec!["1|a,b", "2|line1\nline2", "3|say \"hi\"", "4|", "5|NULL"]
    );

    // 未指定 enclose 时，引号是普通字符（Stream Load 默认不启用引号）。
    let plain = dir.write("p.csv", "1,\"a,b\"\n");
    let (_, rows) = grid(
        &session,
        &format!(
            "SELECT * FROM {}",
            files(&plain, ", 'column_separator'=','")
        ),
    )
    .await;
    assert_eq!(rows, vec!["1|\"a|b\""]);

    // 没有 escape 时，双写的引号表示一个字面引号。
    let doubled = dir.write("d.csv", "1,\"x\"\"y\"\n");
    let (_, rows) = grid(
        &session,
        &format!(
            "SELECT * FROM {}",
            files(&doubled, ", 'column_separator'=',', 'enclose'='\"'")
        ),
    )
    .await;
    assert_eq!(rows, vec!["1|x\"y"]);
}

#[tokio::test]
async fn s1l3_csv_options_reject_bad_values_and_other_formats() {
    let dir = TempDir::new();
    let csv = dir.write("h.csv", "1\ta\n");
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();

    for option in [
        "'enclose'='ab'",
        "'escape'='ab'",
        "'enclose'=''",
        "'escape'='\\\\q'",
    ] {
        let err = expect_err(
            session
                .execute_sql(&format!(
                    "SELECT * FROM {}",
                    files(&csv, &format!(", {option}"))
                ))
                .await,
        );
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{option}: {err}");
    }

    // enclose 与 column_separator 相同：显式相同字节，或等于默认制表符。
    for options in [
        ", 'column_separator'=',', 'enclose'=','",
        ", 'enclose'='\\t'",
        ", 'column_separator'='\\x2c', 'enclose'='\\x2c'",
    ] {
        let err = expect_err(
            session
                .execute_sql(&format!("SELECT * FROM {}", files(&csv, options)))
                .await,
        );
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{options}: {err}");
        assert_eq!(
            err.message(),
            "FILES() enclose must differ from column_separator",
            "{options}"
        );
    }

    for format in ["parquet", "json", "ndjson"] {
        for (name, option) in [
            ("skip_header", "'skip_header'='1'"),
            ("enclose", "'enclose'='\"'"),
            ("escape", "'escape'='\\\\'"),
        ] {
            let sql = format!(
                "SELECT * FROM FILES('path'='{}', 'format'='{format}', {option})",
                csv.display()
            );
            let err = expect_err(session.execute_sql(&sql).await);
            assert_eq!(err.kind(), &ErrorKind::Unsupported, "{sql}: {err}");
            assert_eq!(err.message(), msg::unsupported_argument(name), "{sql}");
        }
    }

    let err = expect_err(
        session
            .execute_sql(&format!(
                "SELECT * FROM {}",
                files(&csv, ", 'skip_header'='1', 'skip_header'='2'")
            ))
            .await,
    );
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
    assert_eq!(err.message(), msg::duplicate_argument("skip_header"));

    // 白名单、URL scheme 与通配符仍按既有错误拒绝。
    for (path, kind, message) in [
        ("s3://bucket/a.csv", ErrorKind::Unsupported, msg::URL_SCHEME),
        ("/tmp/*.csv", ErrorKind::Unsupported, msg::GLOB),
    ] {
        let err = expect_err(
            session
                .execute_sql(&format!(
                    "SELECT * FROM FILES('path'='{path}', 'format'='csv', 'skip_header'='1')"
                ))
                .await,
        );
        assert_eq!(err.kind(), &kind, "{path}: {err}");
        assert_eq!(err.message(), message, "{path}");
    }
}

#[tokio::test]
async fn s1l3_insert_select_writes_quoted_csv_into_column_and_pk_tables() {
    let dir = TempDir::new();
    let csv = dir.write(
        "q.csv",
        "id,note\n1,\"a,b\"\n2,\"line1\nline2\"\n3,\"say \\\"hi\\\"\"\n",
    );
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();
    exec(&session, "CREATE DATABASE d").await;
    exec(&session, "USE d").await;
    exec(
        &session,
        "CREATE TABLE c (id INT NOT NULL, note VARCHAR(40)) DUPLICATE KEY(id)",
    )
    .await;
    exec(
        &session,
        "CREATE TABLE k (id INT NOT NULL, note VARCHAR(40)) PRIMARY KEY (id)",
    )
    .await;
    for table in ["c", "k"] {
        exec(
            &session,
            &format!(
                "INSERT INTO {table} SELECT column_1, column_2 FROM {}",
                files(
                    &csv,
                    ", 'column_separator'=',', 'skip_header'='1', 'enclose'='\"', 'escape'='\\\\'"
                )
            ),
        )
        .await;
        let (_, rows) = grid(
            &session,
            &format!("SELECT id, note FROM {table} ORDER BY id"),
        )
        .await;
        assert_eq!(
            rows,
            vec!["1|a,b", "2|line1\nline2", "3|say \"hi\""],
            "{table}"
        );
    }
}
