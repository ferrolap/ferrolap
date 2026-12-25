//! Issue #268: REPLACE INTO / UPDATE / DELETE on row primary-key and
//! unique-key tables accept literals for every column type, with the same
//! literal conversion as INSERT.

use futures::StreamExt;

use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;

use super::{EmbeddedSession, Engine};

async fn session(db: &str) -> EmbeddedSession<'static> {
    let engine = Box::leak(Box::new(Engine::open()));
    let session = engine.open_embedded_session();
    ok(&session, &format!("CREATE DATABASE {db}")).await;
    ok(&session, &format!("USE {db}")).await;
    session
}

async fn ok(session: &EmbeddedSession<'_>, sql: &str) -> u64 {
    match session.execute_sql(sql).await {
        Ok(QueryOutput::Affected { rows, .. }) => rows,
        Ok(QueryOutput::Rows { .. }) => 0,
        Err(error) => panic!("{sql}: unexpected error {error}"),
    }
}

async fn rows(session: &EmbeddedSession<'_>, sql: &str) -> String {
    let QueryOutput::Rows { mut stream, .. } = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
    else {
        panic!("{sql}: expected rows");
    };
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches.push(batch.unwrap());
    }
    if batches.iter().all(|batch| batch.num_rows() == 0) {
        return String::new();
    }
    arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string()
}

async fn err(session: &EmbeddedSession<'_>, sql: &str) -> (ErrorKind, String) {
    match session.execute_sql(sql).await {
        Ok(_) => panic!("{sql}: expected an error"),
        Err(error) => (error.kind().clone(), error.message().to_owned()),
    }
}

/// One non-key column type: column definition, literal written by REPLACE,
/// literal written by UPDATE, and an invalid literal both INSERT and DML reject.
struct Case {
    name: &'static str,
    column: &'static str,
    replace: &'static str,
    update: &'static str,
    invalid: Option<&'static str>,
}

const CASES: &[Case] = &[
    Case {
        name: "boolean",
        column: "c BOOLEAN",
        replace: "false",
        update: "true",
        invalid: Some("'abc'"),
    },
    Case {
        name: "tinyint",
        column: "c TINYINT",
        replace: "-7",
        update: "127",
        invalid: Some("128"),
    },
    Case {
        name: "smallint",
        column: "c SMALLINT",
        replace: "-300",
        update: "32767",
        invalid: Some("32768"),
    },
    Case {
        name: "int",
        column: "c INT",
        replace: "-70000",
        update: "2147483647",
        invalid: Some("2147483648"),
    },
    Case {
        name: "bigint",
        column: "c BIGINT",
        replace: "-5000000000",
        update: "9223372036854775807",
        invalid: Some("9223372036854775808"),
    },
    Case {
        name: "float",
        column: "c FLOAT",
        replace: "1.5",
        update: "-2.25",
        invalid: Some("'abc'"),
    },
    Case {
        name: "double",
        column: "c DOUBLE",
        replace: "1.5",
        update: "-2.25e2",
        invalid: Some("'abc'"),
    },
    Case {
        name: "decimal",
        column: "c DECIMAL(10,2)",
        replace: "1.255",
        update: "-3.5",
        invalid: Some("123456789.1"),
    },
    Case {
        name: "date",
        column: "c DATE",
        replace: "'2026-01-03'",
        update: "'2026-02-04'",
        invalid: Some("'2026-02-30'"),
    },
    Case {
        name: "datetime",
        column: "c DATETIME",
        replace: "'2026-01-03 04:05:06'",
        update: "'2026-02-04 05:06:07.123456'",
        invalid: Some("'2026-01-01 25:00:00'"),
    },
    Case {
        name: "char",
        column: "c CHAR(5)",
        replace: "'c1'",
        update: "'c2'",
        invalid: None,
    },
    Case {
        name: "varchar",
        column: "c VARCHAR(20)",
        replace: "'v1'",
        update: "'v2'",
        invalid: None,
    },
    Case {
        name: "string",
        column: "c STRING",
        replace: "'s1'",
        update: "'s2'",
        invalid: None,
    },
    Case {
        name: "varbinary",
        column: "c VARBINARY",
        replace: "'b1'",
        update: "X'00FF'",
        invalid: None,
    },
    Case {
        name: "json",
        column: "c JSON",
        replace: "'{\"a\":1}'",
        update: "'{\"b\":2}'",
        invalid: None,
    },
];

/// REPLACE INTO, UPDATE and DELETE on a primary-key row table whose non-key
/// column has the given type produce exactly the rows INSERT produces.
#[tokio::test]
async fn issue268_every_type_as_non_key_column_matches_insert() {
    let s = session("i268_values").await;
    for case in CASES {
        let dml = format!("d_{}", case.name);
        let base = format!("b_{}", case.name);
        for table in [&dml, &base] {
            ok(
                &s,
                &format!(
                    "CREATE TABLE {table} (id INT NOT NULL, {}) PRIMARY KEY (id)",
                    case.column
                ),
            )
            .await;
        }
        // REPLACE INTO: replace id=1, insert id=3, and write NULL into id=4.
        ok(
            &s,
            &format!("INSERT INTO {dml} VALUES (1, NULL), (2, NULL)"),
        )
        .await;
        assert_eq!(
            ok(
                &s,
                &format!(
                    "REPLACE INTO {dml} VALUES (1, {}), (3, {}), (4, NULL)",
                    case.replace, case.replace
                )
            )
            .await,
            3,
            "{}",
            case.name
        );
        // UPDATE the replaced row and a NULL row.
        assert_eq!(
            ok(
                &s,
                &format!("UPDATE {dml} SET c = {} WHERE id = 3", case.update)
            )
            .await,
            1,
            "{}",
            case.name
        );
        ok(
            &s,
            &format!("UPDATE {dml} SET c = {} WHERE id = 2", case.update),
        )
        .await;
        // DELETE by equality and by IN.
        assert_eq!(
            ok(&s, &format!("DELETE FROM {dml} WHERE id = 4")).await,
            1,
            "{}",
            case.name
        );
        ok(&s, &format!("DELETE FROM {dml} WHERE id IN (2, 99)")).await;

        ok(
            &s,
            &format!(
                "INSERT INTO {base} VALUES (1, {}), (3, {})",
                case.replace, case.update
            ),
        )
        .await;
        let got = rows(&s, &format!("SELECT * FROM {dml} ORDER BY id")).await;
        let want = rows(&s, &format!("SELECT * FROM {base} ORDER BY id")).await;
        assert_eq!(got, want, "{}\n{got}\n{want}", case.name);
        assert!(got.contains('1'), "{}: {got}", case.name);

        if let Some(invalid) = case.invalid {
            let insert = err(&s, &format!("INSERT INTO {base} VALUES (50, {invalid})")).await;
            let replace = err(&s, &format!("REPLACE INTO {dml} VALUES (50, {invalid})")).await;
            let update = err(&s, &format!("UPDATE {dml} SET c = {invalid} WHERE id = 1")).await;
            assert_eq!(
                replace.0,
                ErrorKind::InvalidArgument,
                "{}: {replace:?} vs insert {insert:?}",
                case.name
            );
            assert_eq!(
                update.0,
                ErrorKind::InvalidArgument,
                "{}: {update:?}",
                case.name
            );
        }
        let after = rows(&s, &format!("SELECT * FROM {dml} ORDER BY id")).await;
        assert_eq!(
            after, want,
            "{}: failed statements must not change rows",
            case.name
        );
    }
}

/// Key column types the catalog allows, with a literal for each key.
struct KeyCase {
    name: &'static str,
    key: &'static str,
    keys: [&'static str; 2],
    unique: bool,
}

const KEYS: &[KeyCase] = &[
    KeyCase {
        name: "boolean",
        key: "k BOOLEAN NOT NULL",
        keys: ["false", "true"],
        unique: false,
    },
    KeyCase {
        name: "tinyint",
        key: "k TINYINT NOT NULL",
        keys: ["-1", "2"],
        unique: false,
    },
    KeyCase {
        name: "smallint",
        key: "k SMALLINT NOT NULL",
        keys: ["-300", "2"],
        unique: false,
    },
    KeyCase {
        name: "int",
        key: "k INT NOT NULL",
        keys: ["-70000", "2"],
        unique: false,
    },
    KeyCase {
        name: "bigint",
        key: "k BIGINT NOT NULL",
        keys: ["-5000000000", "2"],
        unique: false,
    },
    KeyCase {
        name: "decimal",
        key: "k DECIMAL(38,2) NOT NULL",
        keys: ["-1.25", "2.5"],
        unique: true,
    },
    KeyCase {
        name: "date",
        key: "k DATE NOT NULL",
        keys: ["'2026-01-01'", "'2026-01-02'"],
        unique: false,
    },
    KeyCase {
        name: "datetime",
        key: "k DATETIME NOT NULL",
        keys: ["'2026-01-01 01:02:03'", "'2026-01-02 00:00:00'"],
        unique: false,
    },
    KeyCase {
        name: "char",
        key: "k CHAR(5) NOT NULL",
        keys: ["'a'", "'b'"],
        unique: false,
    },
    KeyCase {
        name: "varchar",
        key: "k VARCHAR(10) NOT NULL",
        keys: ["'a'", "'b'"],
        unique: false,
    },
];

#[tokio::test]
async fn issue268_every_allowed_key_type_matches_insert() {
    let s = session("i268_keys").await;
    for case in KEYS {
        let dml = format!("d_{}", case.name);
        let base = format!("b_{}", case.name);
        let key_clause = if case.unique {
            "UNIQUE KEY (k)"
        } else {
            "PRIMARY KEY (k)"
        };
        for table in [&dml, &base] {
            ok(
                &s,
                &format!("CREATE TABLE {table} ({}, v INT) {key_clause}", case.key),
            )
            .await;
            ok(
                &s,
                &format!(
                    "INSERT INTO {table} VALUES ({}, 1), ({}, 2)",
                    case.keys[0], case.keys[1]
                ),
            )
            .await;
        }
        let [k0, k1] = case.keys;
        assert_eq!(
            ok(&s, &format!("REPLACE INTO {dml} VALUES ({k0}, 10)")).await,
            1,
            "{}",
            case.name
        );
        assert_eq!(
            ok(&s, &format!("UPDATE {dml} SET v = 20 WHERE k = {k1}")).await,
            1,
            "{}",
            case.name
        );
        // REPLACE INTO a missing key inserts it; DELETE removes it again.
        ok(&s, &format!("REPLACE INTO {dml} VALUES ({k1}, 21)")).await;
        assert_eq!(
            ok(&s, &format!("DELETE FROM {dml} WHERE k IN ({k1}, {k0})")).await,
            2,
            "{}",
            case.name
        );
        ok(&s, &format!("REPLACE INTO {dml} VALUES ({k0}, 10)")).await;
        // Baseline built only with INSERT.
        ok(&s, &format!("DELETE FROM {base} WHERE k IN ({k0}, {k1})")).await;
        ok(&s, &format!("INSERT INTO {base} VALUES ({k0}, 10)")).await;
        let got = rows(&s, &format!("SELECT * FROM {dml} ORDER BY k")).await;
        let want = rows(&s, &format!("SELECT * FROM {base} ORDER BY k")).await;
        assert_eq!(got, want, "{}\n{got}\n{want}", case.name);
    }
}

#[tokio::test]
async fn issue268_composite_primary_key_with_date() {
    let s = session("i268_composite").await;
    for table in ["d", "b"] {
        ok(
            &s,
            &format!(
                "CREATE TABLE {table} (a INT NOT NULL, d DATE NOT NULL, t DATETIME NOT NULL, v DECIMAL(8,2)) PRIMARY KEY (a, d, t)"
            ),
        )
        .await;
    }
    ok(
        &s,
        "INSERT INTO d VALUES (1, '2026-01-01', '2026-01-01 00:00:00', 1.25), (1, '2026-01-02', '2026-01-01 00:00:00', 2.5), (2, '2026-01-01', '2026-01-01 00:00:00', 3.5)",
    )
    .await;
    assert_eq!(
        ok(
            &s,
            "DELETE FROM d WHERE a = 1 AND d = '2026-01-01' AND t = '2026-01-01 00:00:00'"
        )
        .await,
        1
    );
    assert_eq!(
        ok(
            &s,
            "UPDATE d SET v = 9.125 WHERE d = '2026-01-02' AND t = '2026-01-01' AND a = 1"
        )
        .await,
        1
    );
    ok(
        &s,
        "REPLACE INTO d VALUES (2, '2026-01-01', '2026-01-01 00:00:00', 4.005), (3, '2026-01-05', '2026-01-05 06:07:08', 5.5)",
    )
    .await;
    // Same key written twice in one statement with different date spellings: last wins.
    ok(
        &s,
        "REPLACE INTO d VALUES (4, '2026-01-06', '2026-01-06 00:00:00', 1), (4, '2026-1-6', '2026-01-06', 2)",
    )
    .await;
    ok(
        &s,
        "INSERT INTO b VALUES (1, '2026-01-02', '2026-01-01 00:00:00', 9.125), (2, '2026-01-01', '2026-01-01 00:00:00', 4.005), (3, '2026-01-05', '2026-01-05 06:07:08', 5.5), (4, '2026-01-06', '2026-01-06 00:00:00', 2)",
    )
    .await;
    let got = rows(&s, "SELECT * FROM d ORDER BY a, d, t").await;
    let want = rows(&s, "SELECT * FROM b ORDER BY a, d, t").await;
    assert_eq!(got, want, "\n{got}\n{want}");
}

#[tokio::test]
async fn issue268_existing_error_rules_are_unchanged() {
    let s = session("i268_errors").await;
    ok(
        &s,
        "CREATE TABLE t (id INT NOT NULL, c DECIMAL(10,2), d DATE) PRIMARY KEY (id)",
    )
    .await;
    ok(
        &s,
        "INSERT INTO t VALUES (1, 1.25, '2026-01-01'), (3, 3.25, '2026-01-03')",
    )
    .await;

    let multi = err(
        &s,
        "UPDATE t SET c = 1.5, d = '2026-01-09' WHERE id IN (1, 3)",
    )
    .await;
    assert_eq!(multi.0, ErrorKind::Unsupported, "{multi:?}");
    assert_eq!(
        multi.1,
        "UPDATE by primary key currently supports a single equality key"
    );

    let set_expr = err(&s, "UPDATE t SET c = c + 1, d = '2026-01-09' WHERE id = 1").await;
    assert_eq!(set_expr.0, ErrorKind::Unsupported, "{set_expr:?}");
    assert_eq!(set_expr.1, "UPDATE SET currently supports literals only");

    let replace_expr = err(&s, "REPLACE INTO t VALUES (1, 1 + 1, '2026-01-09')").await;
    assert_eq!(
        replace_expr.0,
        ErrorKind::InvalidArgument,
        "{replace_expr:?}"
    );
    assert_eq!(replace_expr.1, "REPLACE INTO VALUES supports literals only");

    let range = err(&s, "DELETE FROM t WHERE id > 1").await;
    assert_eq!(range.0, ErrorKind::Unsupported, "{range:?}");

    let partial = err(&s, "UPDATE t SET c = 1.5 WHERE id = 1").await;
    assert_eq!(partial.0, ErrorKind::Unsupported, "{partial:?}");

    let pk_set = err(
        &s,
        "UPDATE t SET id = 2, c = 1.5, d = '2026-01-09' WHERE id = 1",
    )
    .await;
    assert_eq!(pk_set.0, ErrorKind::Unsupported, "{pk_set:?}");

    let int_range = err(
        &s,
        "UPDATE t SET c = 1.5, d = '2026-01-09' WHERE id = 3000000000",
    )
    .await;
    assert_eq!(int_range.0, ErrorKind::InvalidArgument, "{int_range:?}");
    assert_eq!(int_range.1, "integer literal 3000000000 does not fit INT");

    // NULL keys still match nothing.
    assert_eq!(ok(&s, "DELETE FROM t WHERE id = NULL").await, 0);
    assert_eq!(
        ok(&s, "UPDATE t SET c = 1.5, d = NULL WHERE id IN (NULL)").await,
        0
    );

    let got = rows(&s, "SELECT * FROM t ORDER BY id").await;
    assert!(got.contains("1.25") && got.contains("3.25"), "{got}");
}

#[tokio::test]
async fn issue268_unique_key_table_with_decimal_and_varbinary() {
    let s = session("i268_unique").await;
    for table in ["d", "b"] {
        ok(
            &s,
            &format!(
                "CREATE TABLE {table} (id BIGINT NOT NULL, c DECIMAL(12,3), bin VARBINARY, f FLOAT) UNIQUE KEY (id)"
            ),
        )
        .await;
    }
    ok(
        &s,
        "INSERT INTO d VALUES (1, 1.0005, 'x', 0.5), (2, 2.5, 'y', 1.5)",
    )
    .await;
    ok(
        &s,
        "REPLACE INTO d VALUES (1, 1.2345, X'01', 0.25), (3, NULL, NULL, NULL)",
    )
    .await;
    ok(
        &s,
        "UPDATE d SET c = 7.7775, bin = 'zz', f = -1.5 WHERE id = 2",
    )
    .await;
    ok(&s, "DELETE FROM d WHERE id IN (3, 4)").await;
    ok(
        &s,
        "INSERT INTO b VALUES (1, 1.2345, X'01', 0.25), (2, 7.7775, 'zz', -1.5)",
    )
    .await;
    let got = rows(&s, "SELECT * FROM d ORDER BY id").await;
    let want = rows(&s, "SELECT * FROM b ORDER BY id").await;
    assert_eq!(got, want, "\n{got}\n{want}");
}
