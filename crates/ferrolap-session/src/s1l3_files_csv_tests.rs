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

    // 三个新参数都没传时走原 arrow-csv 默认路径，默认以双引号为引号字符。
    let plain = dir.write("p.csv", "1,\"a,b\"\n");
    let (_, rows) = grid(
        &session,
        &format!(
            "SELECT * FROM {}",
            files(&plain, ", 'column_separator'=','")
        ),
    )
    .await;
    assert_eq!(rows, vec!["1|a,b"]);

    // 传了 skip_header='0' 即进入 Stream Load 方言路径：未指定 enclose 时
    // 引号是普通字符（Stream Load 默认不启用引号）。
    let (_, rows) = grid(
        &session,
        &format!(
            "SELECT * FROM {}",
            files(&plain, ", 'column_separator'=',', 'skip_header'='0'")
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

    // 通配符仍按既有错误拒绝。s3:// 在 S1-L6 已支持；未给 credential
    // 且没有 AWS 环境凭据时返回 AccessDenied，而不是 URL scheme 错误。
    // skip_header 在进入 S3 读取前已被接受，因此这里不会报参数不支持。
    for (path, kind, message) in [
        (
            "s3://bucket/a.csv",
            ErrorKind::AccessDenied,
            "FILES() S3 requires 'credential' secret or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY",
        ),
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

/// 执行查询，成功时返回（每列类型的 Debug 文本，按 `列|列` 拼接的行，NULL 写作 `NULL`），
/// 失败时返回错误。
async fn outcome(
    session: &super::EmbeddedSession<'_>,
    sql: &str,
) -> std::result::Result<(Vec<String>, Vec<String>), Error> {
    let QueryOutput::Rows { mut stream, .. } = session.execute_sql(sql).await? else {
        panic!("expected rows for {sql}");
    };
    let mut types = Vec::new();
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch: RecordBatch = batch.map_err(|error| Error::internal(error.to_string()))?;
        if types.is_empty() {
            types = batch
                .schema()
                .fields()
                .iter()
                .map(|f| format!("{:?}", f.data_type()))
                .collect();
        }
        for r in 0..batch.num_rows() {
            let mut cells = Vec::new();
            for c in 0..batch.num_columns() {
                let col = batch.column(c);
                if col.is_null(r) {
                    cells.push("NULL".to_owned());
                } else {
                    cells.push(arrow::util::display::array_value_to_string(col, r).unwrap());
                }
            }
            out.push(cells.join("|"));
        }
    }
    Ok((types, out))
}

fn write_bytes(dir: &TempDir, name: &str, body: &[u8]) -> PathBuf {
    let path = dir.0.join(name);
    fs::write(&path, body).unwrap();
    path
}

fn ok(types: &[&str], rows: &[&str]) -> std::result::Result<(Vec<String>, Vec<String>), Error> {
    Ok((
        types.iter().map(|t| (*t).to_owned()).collect(),
        rows.iter().map(|r| (*r).to_owned()).collect(),
    ))
}

/// 评审阻塞项回归：三个新参数一个都没传时，默认 CSV 路径与父提交 `abff52c`
/// 的 arrow-csv 行为逐项一致。下列期望值来自在 `abff52c` 上运行同一组查询的实测结果。
#[tokio::test]
async fn s1l3_default_csv_path_matches_parent_commit() {
    let dir = TempDir::new();
    let engine = engine_allowing(std::slice::from_ref(&dir.0));
    let session = engine.open_embedded_session();

    // 列类型推断。
    let a = write_bytes(&dir, "a.csv", b"1\talpha\n2\tbeta\n");
    assert_eq!(
        outcome(&session, &format!("SELECT * FROM {}", files(&a, ""))).await,
        ok(&["Int64", "Utf8"], &["1|alpha", "2|beta"]),
        "types"
    );
    let s = write_bytes(&dir, "s.csv", b"10\n9\n");
    assert_eq!(
        outcome(
            &session,
            &format!("SELECT column_1 FROM {} ORDER BY column_1", files(&s, ""))
        )
        .await,
        ok(&["Int64"], &["9", "10"]),
        "order"
    );
    assert_eq!(
        outcome(
            &session,
            &format!("SELECT sum(column_1), max(column_1) FROM {}", files(&s, ""))
        )
        .await,
        ok(&["Int64", "Int64"], &["19|10"]),
        "sum"
    );

    // 默认双引号。
    let q = write_bytes(&dir, "q.csv", b"1,\"a,b\"\n");
    assert_eq!(
        outcome(
            &session,
            &format!("SELECT * FROM {}", files(&q, ", 'column_separator'=','"))
        )
        .await,
        ok(&["Int64", "Utf8"], &["1|a,b"]),
        "quote"
    );
    let q2 = write_bytes(&dir, "q2.csv", b"1,\"a,b\"\n2,\"c\nd\"\n");
    assert_eq!(
        outcome(
            &session,
            &format!("SELECT * FROM {}", files(&q2, ", 'column_separator'=','"))
        )
        .await,
        ok(&["Int64", "Utf8"], &["1|a,b", "2|c\nd"]),
        "quote2"
    );

    // 空字段为 NULL。
    let e = write_bytes(&dir, "e.csv", b"1\t\n");
    assert_eq!(
        outcome(
            &session,
            &format!("SELECT column_2 IS NULL FROM {}", files(&e, ""))
        )
        .await,
        ok(&["Boolean"], &["true"]),
        "empty_field"
    );

    // `\N` 保持字面量。
    let n = write_bytes(&dir, "n.csv", b"1\t\\N\n");
    assert_eq!(
        outcome(&session, &format!("SELECT * FROM {}", files(&n, ""))).await,
        ok(&["Int64", "Utf8"], &["1|\\N"]),
        "backslash_n"
    );

    // CRLF 去掉 \r；带引号的 CRLF 同样去掉 \r 与引号。
    let c = write_bytes(&dir, "c.csv", b"1\ta\r\n2\tb\r\n");
    assert_eq!(
        outcome(&session, &format!("SELECT * FROM {}", files(&c, ""))).await,
        ok(&["Int64", "Utf8"], &["1|a", "2|b"]),
        "crlf"
    );
    let cq = write_bytes(&dir, "cq.csv", b"1,\"a\"\r\n2,\"b\"\r\n");
    assert_eq!(
        outcome(
            &session,
            &format!("SELECT * FROM {}", files(&cq, ", 'column_separator'=','"))
        )
        .await,
        ok(&["Int64", "Utf8"], &["1|a", "2|b"]),
        "crlf_quoted"
    );

    // 空行跳过；仅含换行的文件与空文件一样报错。
    let b = write_bytes(&dir, "b.csv", b"1\ta\n\n2\tb\n");
    assert_eq!(
        outcome(&session, &format!("SELECT * FROM {}", files(&b, ""))).await,
        ok(&["Int64", "Utf8"], &["1|a", "2|b"]),
        "blank_line"
    );
    for (name, body) in [("b2.csv", &b"\n"[..]), ("b3.csv", &b""[..])] {
        let p = write_bytes(&dir, name, body);
        let err = outcome(&session, &format!("SELECT * FROM {}", files(&p, "")))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{name}");
        assert_eq!(err.message(), msg::CANNOT_READ, "{name}");
    }

    // BOM 去除。
    let bom = write_bytes(&dir, "bom.csv", b"\xef\xbb\xbf1\ta\n");
    assert_eq!(
        outcome(&session, &format!("SELECT * FROM {}", files(&bom, ""))).await,
        ok(&["Int64", "Utf8"], &["1|a"]),
        "bom"
    );

    // 超过 1 MiB 的行正常返回。
    let mut big = b"1\t".to_vec();
    big.extend(std::iter::repeat_n(b'x', 1024 * 1024 + 10));
    big.push(b'\n');
    let bigp = write_bytes(&dir, "big.csv", &big);
    assert_eq!(
        outcome(
            &session,
            &format!(
                "SELECT column_1, length(column_2) FROM {}",
                files(&bigp, "")
            )
        )
        .await,
        ok(&["Int64", "Int32"], &["1|1048586"]),
        "big_row"
    );

    // 字段内单独的 \r 报错；行尾单独的 \r 被当作行结束去掉。
    let cr = write_bytes(&dir, "cr.csv", b"1\ta\rb\n2\tc\n");
    let err = outcome(&session, &format!("SELECT * FROM {}", files(&cr, "")))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
    assert_eq!(err.message(), msg::CANNOT_READ);
    let cr2 = write_bytes(&dir, "cr2.csv", b"1\ta\r");
    assert_eq!(
        outcome(&session, &format!("SELECT * FROM {}", files(&cr2, ""))).await,
        ok(&["Int64", "Utf8"], &["1|a"]),
        "trailing_cr"
    );

    // 写入表后的结果。
    exec(&session, "CREATE DATABASE d").await;
    exec(&session, "USE d").await;
    exec(&session, "CREATE TABLE t (id INT, note VARCHAR(20))").await;
    exec(
        &session,
        &format!("INSERT INTO t SELECT * FROM {}", files(&e, "")),
    )
    .await;
    assert_eq!(
        outcome(&session, "SELECT id, note FROM t").await,
        ok(&["Int32", "Utf8"], &["1|NULL"]),
        "inserted_empty"
    );
    exec(
        &session,
        &format!(
            "INSERT INTO t SELECT * FROM {}",
            files(&q, ", 'column_separator'=','")
        ),
    )
    .await;
    assert_eq!(
        outcome(&session, "SELECT id, note FROM t ORDER BY id, note").await,
        ok(&["Int32", "Utf8"], &["1|a,b", "1|NULL"]),
        "inserted_quote"
    );
}
