//! S1-L2：`FILES()` 支持 JSON / NDJSON。
//!
//! 设计：`docs/design/phase1-batch5-slices.md` §2。嵌入式 `Engine::open_with_config`
//! 配置 `storage.files_allowed_dirs` 后执行 `SELECT` 与 `INSERT ... SELECT`。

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
            "ferrolap-s1l2-{}-{}",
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
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn expect_err(result: Result<QueryOutput, Error>) -> Error {
    match result {
        Err(error) => error,
        Ok(_) => panic!("expected an error"),
    }
}

async fn rows(session: &super::EmbeddedSession<'_>, sql: &str) -> Vec<RecordBatch> {
    let QueryOutput::Rows { mut stream, .. } = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
    else {
        panic!("expected rows for {sql}");
    };
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        out.push(batch.unwrap());
    }
    out
}

/// 每行渲染为 `a|b|NULL`。
async fn grid(session: &super::EmbeddedSession<'_>, sql: &str) -> (Vec<String>, Vec<String>) {
    let batches = rows(session, sql).await;
    let mut names = Vec::new();
    let mut out = Vec::new();
    for batch in &batches {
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

fn files(path: &Path, format: &str, extra: &str) -> String {
    format!(
        "FILES('path'='{}', 'format'='{format}'{extra})",
        path.display()
    )
}

#[tokio::test]
async fn s1l2_select_json_and_ndjson_returns_all_records_in_first_seen_order() {
    let dir = TempDir::new();
    let nd = dir.write(
        "a.ndjson",
        "{\"b\": 1.10, \"A\": \"x\", \"n\": \"first\"}\n\n   \n{\"a\": true, \"big\": 12345678901234567890, \"n\": null, \"o\": { \"k\" : [1, 2] }}\r\n",
    );
    let arr = dir.write(
        "a.json",
        "[{\"b\": 1.10, \"A\": \"x\", \"n\": \"first\"}, {\"a\": true, \"big\": 12345678901234567890, \"n\": null, \"o\": { \"k\" : [1, 2] }}]",
    );
    let one = dir.write("one.json", "{\"z\": 1, \"y\": \"s\"}");
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();

    for (path, format) in [(&nd, "ndjson"), (&arr, "JSON"), (&nd, "NDJSON")] {
        let (names, data) = grid(
            &session,
            &format!("SELECT * FROM {}", files(path, format, "")),
        )
        .await;
        assert_eq!(names, vec!["b", "A", "n", "big", "o"], "{format}");
        assert_eq!(
            data,
            vec![
                "1.10|x|first|NULL|NULL",
                "NULL|true|NULL|12345678901234567890|{\"k\":[1,2]}",
            ],
            "{format}"
        );
    }
    let (names, data) = grid(
        &session,
        &format!("SELECT * FROM {}", files(&one, "json", "")),
    )
    .await;
    assert_eq!(names, vec!["z", "y"]);
    assert_eq!(data, vec!["1|s"]);
    // 键按大小写不敏感匹配列名。
    let (_, data) = grid(
        &session,
        &format!("SELECT a FROM {}", files(&nd, "ndjson", "")),
    )
    .await;
    assert_eq!(data, vec!["x", "true"]);
}

#[tokio::test]
async fn s1l2_insert_json_matches_csv_and_missing_keys_are_null() {
    let dir = TempDir::new();
    let nd = dir.write(
        "a.ndjson",
        "{\"id\": 1, \"note\": \"alpha\", \"doc\": {\"a\": 1}}\n{\"id\": 2, \"doc\": [1, 2]}\n",
    );
    let arr = dir.write(
        "a.json",
        "[{\"id\": 1, \"note\": \"alpha\", \"doc\": {\"a\": 1}}, {\"id\": 2, \"doc\": [1, 2]}]",
    );
    let csv = dir.write("a.csv", "1\talpha\t{\"a\":1}\n2\t\t[1,2]\n");
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();
    exec(&session, "CREATE DATABASE d").await;
    exec(&session, "USE d").await;
    for (table, path, format, cols) in [
        ("t_csv", &csv, "csv", "column_1, column_2, column_3"),
        ("t_nd", &nd, "ndjson", "id, note, doc"),
        ("t_js", &arr, "json", "id, note, doc"),
    ] {
        exec(
            &session,
            &format!("CREATE TABLE {table} (id INT NOT NULL, note VARCHAR(20), doc JSON) DUPLICATE KEY(id)"),
        )
        .await;
        exec(
            &session,
            &format!(
                "INSERT INTO {table} SELECT {cols} FROM {}",
                files(path, format, "")
            ),
        )
        .await;
    }
    let q = |t: &str| format!("SELECT id, note, doc FROM {t} ORDER BY id");
    let (_, base) = grid(&session, &q("t_csv")).await;
    // S1-L3：CSV 与 Stream Load 方言一致，空字段是空串而不是 NULL；
    // JSON 缺失的键仍是 NULL。
    assert_eq!(base, vec!["1|alpha|{\"a\":1}", "2||[1,2]"]);
    let (_, expected) = grid(&session, &q("t_nd")).await;
    assert_eq!(expected, vec!["1|alpha|{\"a\":1}", "2|NULL|[1,2]"]);
    let (_, got) = grid(&session, &q("t_js")).await;
    assert_eq!(got, expected, "t_js");
}

#[tokio::test]
async fn s1l2_insert_into_primary_key_row_table_matches_insert() {
    let dir = TempDir::new();
    let ok = dir.write(
        "ok.ndjson",
        "{\"id\": 1, \"v\": \"a\"}\n{\"id\": 2, \"v\": \"b\"}\n",
    );
    let dup_existing = dir.write("dup1.json", "[{\"id\": 2, \"v\": \"x\"}]");
    let dup_within = dir.write(
        "dup2.ndjson",
        "{\"id\": 5, \"v\": \"x\"}\n{\"id\": 5, \"v\": \"y\"}\n",
    );
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();
    exec(&session, "CREATE DATABASE d").await;
    exec(&session, "USE d").await;
    exec(
        &session,
        "CREATE TABLE pk (id BIGINT NOT NULL, v VARCHAR(8)) PRIMARY KEY (id)",
    )
    .await;
    exec(
        &session,
        &format!(
            "INSERT INTO pk SELECT id, v FROM {}",
            files(&ok, "ndjson", "")
        ),
    )
    .await;
    for path in [&dup_existing, &dup_within] {
        let format = if path.extension().unwrap() == "json" {
            "json"
        } else {
            "ndjson"
        };
        let err = expect_err(
            session
                .execute_sql(&format!(
                    "INSERT INTO pk SELECT id, v FROM {}",
                    files(path, format, "")
                ))
                .await,
        );
        assert!(
            matches!(err.kind(), ErrorKind::AlreadyExists(_)),
            "{}: {err}",
            path.display()
        );
    }
    let (_, data) = grid(&session, "SELECT id, v FROM pk ORDER BY id").await;
    assert_eq!(data, vec!["1|a", "2|b"]);
}

#[tokio::test]
async fn s1l2_invalid_records_fail_with_path_and_position() {
    let dir = TempDir::new();
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();
    let cases: &[(&str, &str, &str, &str)] = &[
        (
            "bad1.ndjson",
            "ndjson",
            "{\"a\":1}\n{bad}\n",
            "line 2: invalid json",
        ),
        (
            "bad2.ndjson",
            "ndjson",
            "{\"a\":1}\n\n[1, 2]\n",
            "line 3: json value is not an object",
        ),
        (
            "bad3.ndjson",
            "NDJSON",
            "{\"a\":1}\n{\"a\":1,\"A\":2}\n",
            "line 2: duplicate key",
        ),
        (
            "bad4.json",
            "json",
            "[{\"a\":1}, 3]",
            "element 2: json value is not an object",
        ),
        (
            "bad5.json",
            "json",
            "[{\"a\":1}, {\"b\":1,\"B\":2}]",
            "element 2: duplicate key",
        ),
        ("bad6.json", "json", "5", "neither an array nor an object"),
        (
            "bad7.json",
            "json",
            "\"text\"",
            "neither an array nor an object",
        ),
        ("bad8.json", "json", "[{\"a\":1}", "unclosed json array"),
        ("bad9.json", "json", "{\"a\":1} {\"b\":2}", "trailing data"),
        ("bad10.json", "json", "[{\"a\":1}] x", "trailing data"),
        ("bad11.json", "json", "", "empty json document"),
    ];
    for (name, format, body, needle) in cases {
        let path = dir.write(name, body);
        let err = expect_err(
            session
                .execute_sql(&format!("SELECT * FROM {}", files(&path, format, "")))
                .await,
        );
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{name}: {err}");
        assert!(err.message().contains(needle), "{name}: {err}");
        assert!(
            err.message().contains(&path.display().to_string()),
            "{name}: {err}"
        );
    }
}

#[tokio::test]
async fn s1l2_path_rules_and_column_separator() {
    let dir = TempDir::new();
    let outside = TempDir::new();
    let path = dir.write("a.ndjson", "{\"a\": 1}\n");
    let out = outside.write("o.json", "{\"a\": 1}");
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();

    let err = expect_err(
        session
            .execute_sql(&format!("SELECT * FROM {}", files(&out, "json", "")))
            .await,
    );
    assert_eq!(err.message(), msg::OUTSIDE);

    for scheme in ["s3://bucket/a.json", "http://example/a.ndjson"] {
        let err = expect_err(
            session
                .execute_sql(&format!(
                    "SELECT * FROM FILES('path'='{scheme}', 'format'='json')"
                ))
                .await,
        );
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "{scheme}");
        assert_eq!(err.message(), msg::URL_SCHEME, "{scheme}");
    }
    let err = expect_err(
        session
            .execute_sql(&format!(
                "SELECT * FROM FILES('path'='{}/*.json', 'format'='ndjson')",
                dir.0.display()
            ))
            .await,
    );
    assert_eq!(err.message(), msg::GLOB);

    for format in ["json", "ndjson"] {
        let err = expect_err(
            session
                .execute_sql(&format!(
                    "SELECT * FROM {}",
                    files(&path, format, ", 'column_separator'=','")
                ))
                .await,
        );
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "{format}");
        assert_eq!(err.message(), msg::unsupported_argument("column_separator"));
    }

    let err = expect_err(
        session
            .execute_sql(&format!("SELECT * FROM {}", files(&path, "jsonl", "")))
            .await,
    );
    assert_eq!(err.kind(), &ErrorKind::Unsupported);

    // CSV 行为不变。
    let csv = dir.write("a.csv", "1\tx\n");
    let (_, data) = grid(
        &session,
        &format!("SELECT * FROM {}", files(&csv, "csv", "")),
    )
    .await;
    assert_eq!(data, vec!["1|x"]);
}

#[tokio::test]
async fn s1l2_empty_object_records_keep_row_count_with_zero_columns() {
    let dir = TempDir::new();
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();
    let cases: &[(&str, &str, &str, usize)] = &[
        ("obj.json", "json", "{}", 1),
        ("arr.json", "json", "[{}, {}]", 2),
        ("lines.ndjson", "ndjson", "{}\n\n{}\n{}\n", 3),
        ("empty.json", "json", "[]", 0),
        ("empty.ndjson", "ndjson", "", 0),
        ("blank.ndjson", "ndjson", "\n  \n", 0),
    ];
    for (name, format, body, expected) in cases {
        let path = dir.write(name, body);
        let source = files(&path, format, "");
        let batches = rows(&session, &format!("SELECT * FROM {source}")).await;
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, *expected, "{name}");
        for batch in &batches {
            assert_eq!(batch.num_columns(), 0, "{name}");
        }
        let counted = rows(&session, &format!("SELECT count(*) FROM {source}")).await;
        let count = counted[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count as usize, *expected, "{name} count(*)");
    }
}
