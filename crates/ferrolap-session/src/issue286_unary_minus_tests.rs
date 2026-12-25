//! Issue #286: the row DML path must not drop a unary `-` in front of a
//! non-numeric literal. REPLACE INTO, UPDATE SET and the UPDATE / DELETE
//! primary-key predicates reject such literals with `InvalidArgument` (1210),
//! like INSERT, while numeric negatives keep working.

use futures::StreamExt;

use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;

use super::{EmbeddedSession, Engine};

const UNARY_MINUS: &str =
    "Unary operator '-' only supports signed numeric, interval and timestamp types";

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

/// The statement fails with 1210 and the unary-minus message INSERT reports.
async fn assert_rejected_like_insert(s: &EmbeddedSession<'_>, sql: &str) {
    let got = err(s, sql).await;
    assert_eq!(got.0, ErrorKind::InvalidArgument, "{sql}: {got:?}");
    assert!(
        got.1.contains(UNARY_MINUS),
        "{sql}: message differs from INSERT: {got:?}"
    );
}

const BAD: &[&str] = &["-'1'", "- '1'", "-TRUE"];

#[tokio::test]
async fn issue286_replace_into_rejects_minus_before_non_numeric_literal() {
    let s = session("i286_replace").await;
    ok(
        &s,
        "CREATE TABLE t (id INT NOT NULL, v VARCHAR(10), b BOOLEAN, s STRING) PRIMARY KEY (id)",
    )
    .await;
    ok(
        &s,
        "INSERT INTO t VALUES (1, 'a', true, 'x'), (2, 'b', false, 'y')",
    )
    .await;
    let before = rows(&s, "SELECT * FROM t ORDER BY id").await;

    for (i, lit) in BAD.iter().enumerate() {
        let id = 10 + i;
        assert_rejected_like_insert(
            &s,
            &format!("REPLACE INTO t VALUES ({id}, {lit}, true, 'z')"),
        )
        .await;
        assert_rejected_like_insert(
            &s,
            &format!("REPLACE INTO t VALUES ({id}, 'v', {lit}, 'z')"),
        )
        .await;
        assert_rejected_like_insert(
            &s,
            &format!("REPLACE INTO t VALUES ({id}, 'v', true, {lit})"),
        )
        .await;
        // Replacing an existing row must not happen either.
        assert_rejected_like_insert(&s, &format!("REPLACE INTO t VALUES (1, {lit}, true, 'z')"))
            .await;
    }
    // Other non-numeric literals: non-numeric strings, FALSE, hex, dates.
    for lit in [
        "-'abc'",
        "-FALSE",
        "- '6'",
        "-X'05'",
        "-'2024-01-01'",
        "-'1.5'",
        "-\"1\"",
    ] {
        assert_rejected_like_insert(&s, &format!("REPLACE INTO t VALUES (20, {lit}, true, 'z')"))
            .await;
    }
    // The primary key itself.
    ok(
        &s,
        "CREATE TABLE tv (id VARCHAR(10) NOT NULL, v INT) PRIMARY KEY (id)",
    )
    .await;
    ok(&s, "INSERT INTO tv VALUES ('1', 1), ('3', 3)").await;
    let tv_before = rows(&s, "SELECT * FROM tv ORDER BY id").await;
    for lit in ["-'3'", "- '3'", "-'-1'", "-'abc'"] {
        assert_rejected_like_insert(&s, &format!("REPLACE INTO tv VALUES ({lit}, 9)")).await;
    }
    assert_eq!(rows(&s, "SELECT * FROM tv ORDER BY id").await, tv_before);

    // INSERT comparison on the same literals.
    for lit in BAD {
        let insert = err(&s, &format!("INSERT INTO t VALUES (30, {lit}, true, 'z')")).await;
        assert_eq!(insert.0, ErrorKind::InvalidArgument, "{insert:?}");
        assert!(insert.1.contains(UNARY_MINUS), "{insert:?}");
    }
    assert_eq!(rows(&s, "SELECT * FROM t ORDER BY id").await, before);
}

#[tokio::test]
async fn issue286_update_set_rejects_minus_before_non_numeric_literal() {
    let s = session("i286_set").await;
    ok(
        &s,
        "CREATE TABLE t (id INT NOT NULL, v VARCHAR(10), b BOOLEAN, s STRING) PRIMARY KEY (id)",
    )
    .await;
    ok(
        &s,
        "INSERT INTO t VALUES (1, 'a', true, 'x'), (2, 'b', false, 'y')",
    )
    .await;
    ok(
        &s,
        "CREATE TABLE n (id INT NOT NULL, i INT, d DOUBLE, c DECIMAL(10,2), dt DATE) PRIMARY KEY (id)",
    )
    .await;
    ok(&s, "INSERT INTO n VALUES (1, 1, 1.5, 1.25, '2024-01-01')").await;
    let before = rows(&s, "SELECT * FROM t ORDER BY id").await;
    let n_before = rows(&s, "SELECT * FROM n ORDER BY id").await;

    for lit in BAD {
        assert_rejected_like_insert(
            &s,
            &format!("UPDATE t SET v = {lit}, b = true, s = 'z' WHERE id = 1"),
        )
        .await;
        assert_rejected_like_insert(
            &s,
            &format!("UPDATE t SET v = 'q', b = {lit}, s = 'z' WHERE id = 1"),
        )
        .await;
        assert_rejected_like_insert(
            &s,
            &format!("UPDATE t SET v = 'q', b = true, s = {lit} WHERE id = 1"),
        )
        .await;
    }
    for (col, lit) in [
        ("i", "-'7'"),
        ("i", "-TRUE"),
        ("d", "-'2.5'"),
        ("c", "-'4.5'"),
        ("dt", "-'2024-02-01'"),
    ] {
        let sets = ["i = 5", "d = 5.5", "c = 5.25", "dt = '2024-03-01'"]
            .iter()
            .map(|set| {
                if set.starts_with(&format!("{col} =")) {
                    format!("{col} = {lit}")
                } else {
                    set.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        assert_rejected_like_insert(&s, &format!("UPDATE n SET {sets} WHERE id = 1")).await;
    }
    assert_eq!(rows(&s, "SELECT * FROM t ORDER BY id").await, before);
    assert_eq!(rows(&s, "SELECT * FROM n ORDER BY id").await, n_before);
}

#[tokio::test]
async fn issue286_key_predicates_reject_minus_before_non_numeric_literal() {
    let s = session("i286_pred").await;
    ok(
        &s,
        "CREATE TABLE t (id INT NOT NULL, v INT) PRIMARY KEY (id)",
    )
    .await;
    ok(&s, "INSERT INTO t VALUES (1, 10), (2, 20)").await;
    ok(
        &s,
        "CREATE TABLE tv (id VARCHAR(10) NOT NULL, v INT) PRIMARY KEY (id)",
    )
    .await;
    ok(&s, "INSERT INTO tv VALUES ('1', 1), ('2', 2), ('-1', 11)").await;
    ok(
        &s,
        "CREATE TABLE tb (id BOOLEAN NOT NULL, v INT) PRIMARY KEY (id)",
    )
    .await;
    ok(&s, "INSERT INTO tb VALUES (true, 1), (false, 2)").await;
    ok(
        &s,
        "CREATE TABLE kd (id DATE NOT NULL, v INT) PRIMARY KEY (id)",
    )
    .await;
    ok(
        &s,
        "INSERT INTO kd VALUES ('2024-01-01', 1), ('2024-01-02', 2)",
    )
    .await;
    ok(
        &s,
        "CREATE TABLE kt (id TINYINT NOT NULL, v INT) PRIMARY KEY (id)",
    )
    .await;
    ok(&s, "INSERT INTO kt VALUES (1, 1), (2, 2)").await;
    ok(
        &s,
        "CREATE TABLE kg (id BIGINT NOT NULL, v INT) PRIMARY KEY (id)",
    )
    .await;
    ok(&s, "INSERT INTO kg VALUES (1, 1), (2, 2)").await;

    let tables = ["t", "tv", "tb", "kd", "kt", "kg"];
    let mut before = Vec::new();
    for table in tables {
        before.push(rows(&s, &format!("SELECT * FROM {table} ORDER BY id")).await);
    }

    for lit in BAD {
        // UPDATE ... WHERE key =
        assert_rejected_like_insert(&s, &format!("UPDATE t SET v = 99 WHERE id = {lit}")).await;
        assert_rejected_like_insert(&s, &format!("UPDATE t SET v = 99 WHERE {lit} = id")).await;
        // DELETE ... WHERE key = and IN
        assert_rejected_like_insert(&s, &format!("DELETE FROM t WHERE id = {lit}")).await;
        assert_rejected_like_insert(&s, &format!("DELETE FROM t WHERE {lit} = id")).await;
        assert_rejected_like_insert(&s, &format!("DELETE FROM t WHERE id IN ({lit})")).await;
        assert_rejected_like_insert(&s, &format!("DELETE FROM t WHERE id IN (5, {lit})")).await;
    }
    for lit in ["-'abc'", "-FALSE", "- '2'", "-'-1'"] {
        assert_rejected_like_insert(&s, &format!("DELETE FROM tv WHERE id = {lit}")).await;
        assert_rejected_like_insert(&s, &format!("DELETE FROM tv WHERE id IN ({lit})")).await;
        assert_rejected_like_insert(&s, &format!("UPDATE tv SET v = 9 WHERE id = {lit}")).await;
    }
    assert_rejected_like_insert(&s, "DELETE FROM tv WHERE id = -'1'").await;
    assert_rejected_like_insert(&s, "DELETE FROM tb WHERE id = -TRUE").await;
    assert_rejected_like_insert(&s, "DELETE FROM tb WHERE id IN (-FALSE)").await;
    assert_rejected_like_insert(&s, "DELETE FROM kd WHERE id = -'2024-01-01'").await;
    assert_rejected_like_insert(&s, "UPDATE kd SET v = 9 WHERE id = -'2024-01-02'").await;
    assert_rejected_like_insert(&s, "DELETE FROM kt WHERE id = -'1'").await;
    assert_rejected_like_insert(&s, "DELETE FROM kg WHERE id = -'1'").await;
    assert_rejected_like_insert(&s, "DELETE FROM kg WHERE id IN (- '2')").await;

    for (table, want) in tables.iter().zip(before.iter()) {
        let got = rows(&s, &format!("SELECT * FROM {table} ORDER BY id")).await;
        assert_eq!(&got, want, "{table} changed");
    }

    // SELECT / INSERT comparison.
    let sel = err(&s, "SELECT * FROM t WHERE id IN (-'1')").await;
    assert_eq!(sel.0, ErrorKind::InvalidArgument, "{sel:?}");
    assert!(sel.1.contains(UNARY_MINUS), "{sel:?}");
}

#[tokio::test]
async fn issue286_numeric_negatives_still_negate() {
    let s = session("i286_num").await;
    for table in ["d", "b"] {
        ok(
            &s,
            &format!(
                "CREATE TABLE {table} (id BIGINT NOT NULL, i INT, d DOUBLE, f FLOAT, c DECIMAL(10,2), t TINYINT) PRIMARY KEY (id)"
            ),
        )
        .await;
    }
    ok(
        &s,
        "INSERT INTO d VALUES (1, 1, 1.5, 1.5, 1.25, 1), (2, 2, 2.5, 2.5, 2.25, 2), (3, 3, 3.5, 3.5, 3.25, 3), (-1, 4, 4.5, 4.5, 4.25, 4), (-2, 5, 5.5, 5.5, 5.25, 5)",
    )
    .await;
    // REPLACE with negative integers, decimals, exponent and the BIGINT / INT edges.
    ok(
        &s,
        "REPLACE INTO d VALUES (-1, -2147483648, -1.5, -2.25, -3.5, -128), (-9223372036854775808, 2147483647, -1.5e2, -1e-1, -0.25, -1), (9223372036854775807, -0, -0.0, 0.5, -1.005, 127)",
    )
    .await;
    ok(
        &s,
        "INSERT INTO b VALUES (1, 1, 1.5, 1.5, 1.25, 1), (2, 2, 2.5, 2.5, 2.25, 2), (3, 3, 3.5, 3.5, 3.25, 3), (-2, 5, 5.5, 5.5, 5.25, 5)",
    )
    .await;
    ok(
        &s,
        "INSERT INTO b VALUES (-1, -2147483648, -1.5, -2.25, -3.5, -128), (-9223372036854775808, 2147483647, -1.5e2, -1e-1, -0.25, -1), (9223372036854775807, -0, -0.0, 0.5, -1.005, 127)",
    )
    .await;
    let got = rows(&s, "SELECT * FROM d ORDER BY id").await;
    let want = rows(&s, "SELECT * FROM b ORDER BY id").await;
    assert_eq!(got, want, "\n{got}\n{want}");

    // UPDATE SET with negatives.
    ok(
        &s,
        "UPDATE d SET i = -7, d = -1.5, f = -0.75, c = -2.5, t = -3 WHERE id = 2",
    )
    .await;
    ok(
        &s,
        "UPDATE b SET i = -7, d = -1.5, f = -0.75, c = -2.5, t = -3 WHERE id = 2",
    )
    .await;
    // UPDATE WHERE negative key.
    ok(
        &s,
        "UPDATE d SET i = -8, d = -8.5, f = -8.5, c = -8.25, t = -8 WHERE id = -2",
    )
    .await;
    ok(
        &s,
        "UPDATE b SET i = -8, d = -8.5, f = -8.5, c = -8.25, t = -8 WHERE id = -2",
    )
    .await;
    // DELETE WHERE = negative and IN with negatives.
    assert_eq!(ok(&s, "DELETE FROM d WHERE id = -1").await, 1);
    assert_eq!(ok(&s, "DELETE FROM b WHERE id = -1").await, 1);
    assert_eq!(
        ok(
            &s,
            "DELETE FROM d WHERE id IN (-9223372036854775808, 3, -5)"
        )
        .await,
        2
    );
    assert_eq!(
        ok(
            &s,
            "DELETE FROM b WHERE id IN (-9223372036854775808, 3, -5)"
        )
        .await,
        2
    );
    let got = rows(&s, "SELECT * FROM d ORDER BY id").await;
    let want = rows(&s, "SELECT * FROM b ORDER BY id").await;
    assert_eq!(got, want, "\n{got}\n{want}");

    // Negative DECIMAL / DOUBLE values written through REPLACE and UPDATE SET.
    ok(
        &s,
        "CREATE TABLE kd2 (id INT NOT NULL, c DECIMAL(10,2), d DOUBLE) PRIMARY KEY (id)",
    )
    .await;
    ok(&s, "REPLACE INTO kd2 VALUES (-3, -1.50, -2.25)").await;
    ok(&s, "UPDATE kd2 SET c = -7.25, d = -0.125 WHERE id = -3").await;
    let got = rows(&s, "SELECT * FROM kd2 ORDER BY id").await;
    assert!(
        got.contains("-3") && got.contains("-7.25") && got.contains("-0.125"),
        "{got}"
    );
    assert_eq!(ok(&s, "DELETE FROM kd2 WHERE id = -3").await, 1);
    assert_eq!(ok(&s, "DELETE FROM kd2 WHERE id IN (-3, -4)").await, 0);

    // `- -1` is a unary minus of a unary minus: INSERT yields +1.
    ok(
        &s,
        "REPLACE INTO d VALUES (41, - -1, - -1.5, - - -2.5, - -2.25, - -3)",
    )
    .await;
    ok(
        &s,
        "INSERT INTO b VALUES (41, - -1, - -1.5, - - -2.5, - -2.25, - -3)",
    )
    .await;
    ok(
        &s,
        "UPDATE d SET i = - -4, d = - -4.5, f = - -4.5, c = - -4.25, t = - -4 WHERE id = - -2",
    )
    .await;
    ok(
        &s,
        "UPDATE b SET i = - -4, d = - -4.5, f = - -4.5, c = - -4.25, t = - -4 WHERE id = - -2",
    )
    .await;

    // -NULL keeps the INSERT behaviour (NULL).
    ok(
        &s,
        "REPLACE INTO d VALUES (40, -NULL, -NULL, -NULL, -NULL, -NULL)",
    )
    .await;
    ok(
        &s,
        "INSERT INTO b VALUES (40, -NULL, -NULL, -NULL, -NULL, -NULL)",
    )
    .await;
    assert_eq!(ok(&s, "DELETE FROM d WHERE id = -NULL").await, 0);
    let got = rows(&s, "SELECT * FROM d ORDER BY id").await;
    let want = rows(&s, "SELECT * FROM b ORDER BY id").await;
    assert_eq!(got, want, "\n{got}\n{want}");
}

#[tokio::test]
async fn issue286_existing_error_rules_are_unchanged() {
    let s = session("i286_errors").await;
    ok(
        &s,
        "CREATE TABLE t (id INT NOT NULL, c INT) PRIMARY KEY (id)",
    )
    .await;
    ok(&s, "INSERT INTO t VALUES (1, 1), (3, 3)").await;

    let multi = err(&s, "UPDATE t SET c = 2 WHERE id IN (1, 3)").await;
    assert_eq!(multi.0, ErrorKind::Unsupported, "{multi:?}");
    assert_eq!(
        multi.1,
        "UPDATE by primary key currently supports a single equality key"
    );
    // Multi-key UPDATE keeps 1235 even when SET has a bad unary minus, because
    // the key check runs first.
    let multi_bad = err(&s, "UPDATE t SET c = -'2' WHERE id IN (1, 3)").await;
    assert_eq!(multi_bad.0, ErrorKind::Unsupported, "{multi_bad:?}");

    let set_expr = err(&s, "UPDATE t SET c = c + 1 WHERE id = 1").await;
    assert_eq!(set_expr.0, ErrorKind::Unsupported, "{set_expr:?}");
    assert_eq!(set_expr.1, "UPDATE SET currently supports literals only");

    let replace_expr = err(&s, "REPLACE INTO t VALUES (1, 1 + 1)").await;
    assert_eq!(
        replace_expr.0,
        ErrorKind::InvalidArgument,
        "{replace_expr:?}"
    );
    assert_eq!(replace_expr.1, "REPLACE INTO VALUES supports literals only");

    // Double unary minus is not a literal; the previous errors stay.
    let dbl = err(&s, "REPLACE INTO t VALUES (7, -(-'1'))").await;
    assert_eq!(dbl.0, ErrorKind::InvalidArgument, "{dbl:?}");
    assert_eq!(dbl.1, "REPLACE INTO VALUES supports literals only");
    let dbl_set = err(&s, "UPDATE t SET c = -(-'8') WHERE id = 1").await;
    assert_eq!(dbl_set.0, ErrorKind::Unsupported, "{dbl_set:?}");
    let dbl_del = err(&s, "DELETE FROM t WHERE id = -(-'3')").await;
    assert_eq!(dbl_del.0, ErrorKind::Unsupported, "{dbl_del:?}");

    let range = err(&s, "DELETE FROM t WHERE id > 1").await;
    assert_eq!(range.0, ErrorKind::Unsupported, "{range:?}");

    let got = rows(&s, "SELECT * FROM t ORDER BY id").await;
    assert!(got.contains("1") && got.contains("3"), "{got}");
}
