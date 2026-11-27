//! Real query results from the session engine fed to the MySQL column encoder.
//!
//! Declared types (JSON / CHAR(n) / VARCHAR(n)) are kept only for plain column
//! references and aliases. CAST, functions and mixed UNION ALL branches get a
//! type derived from the output Arrow type, so the encoder never sees a stale
//! label.

use ferrolap_protocol::{
    ClientInfo, IdentifierPolicyKind, Principal, QueryBackend, QueryOutput, SessionHandle,
    SessionOptions, SqlDialectKind,
};
use ferrolap_protocol_mysql::resultset::{MysqlColumn, columns_for_schema, text_rows};
use ferrolap_session::Engine;
use ferrolap_types::{LogicalType, logical_type_matches};
use futures::TryStreamExt;

async fn setup() -> (Engine, SessionHandle) {
    let engine = Engine::open();
    engine.execute_sql("CREATE DATABASE Shop").await.unwrap();
    let session = engine
        .open_session(
            Principal {
                user: "root".to_owned(),
            },
            SessionOptions {
                dialect: SqlDialectKind::MySql,
                ident_policy: IdentifierPolicyKind::MySql,
                client: ClientInfo {
                    user: "root".to_owned(),
                    host: "127.0.0.1".to_owned(),
                },
                initial_db: Some("Shop".to_owned()),
            },
        )
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE t (k INT, j JSON, c CHAR(4), v VARCHAR(10)) \
         DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        "INSERT INTO t VALUES (1, '{\"a\":1}', 'ab', 'hello'), (2, '[2]', 'cd', 'world')",
    ] {
        engine.execute(&session, sql).await.unwrap();
    }
    (engine, session)
}

/// Run `sql`, consume every batch, and encode the schema and rows for MySQL.
async fn encode(
    engine: &Engine,
    session: &SessionHandle,
    sql: &str,
) -> (Vec<Option<LogicalType>>, Vec<MysqlColumn>, usize) {
    let QueryOutput::Rows { schema, stream } = engine.execute(session, sql).await.unwrap() else {
        panic!("expected rows for {sql}");
    };
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let mut rows = 0;
    for batch in &batches {
        assert_eq!(batch.schema(), schema, "{sql}");
        rows += text_rows(batch).unwrap().len();
    }
    let columns = columns_for_schema(&schema).unwrap_or_else(|error| panic!("{sql}: {error}"));
    let logical = schema
        .fields()
        .iter()
        .map(|field| {
            let logical = LogicalType::from_field(field);
            if let Some(logical) = &logical {
                assert!(logical_type_matches(logical, field.data_type()), "{sql}");
            }
            logical
        })
        .collect();
    (logical, columns, rows)
}

fn codes(columns: &[MysqlColumn]) -> Vec<(u8, u32)> {
    columns
        .iter()
        .map(|column| (column.column_type.type_code, column.column_type.length))
        .collect()
}

#[tokio::test]
async fn result_columns_follow_output_expressions() {
    let (engine, session) = setup().await;
    use LogicalType::{BigInt, Char, Int, Json, String, Varchar};
    let varchar = Varchar { chars: 10 };
    let cases = [
        (
            "SELECT * FROM t ORDER BY k",
            vec![Int, Json, Char { chars: 4 }, varchar.clone()],
            vec![(3, 11), (245, 65535), (253, 16), (253, 40)],
            2,
        ),
        // CAST and functions must not keep the source column's label.
        (
            "SELECT k AS kk, CAST(k AS BIGINT) AS kb, v AS vv, CAST(v AS VARCHAR) AS vs, \
             CAST(j AS VARCHAR) AS js, UPPER(c) AS uc FROM t",
            vec![Int, BigInt, varchar.clone(), String, String, String],
            vec![
                (3, 11),
                (8, 20),
                (253, 40),
                (253, 65535),
                (253, 65535),
                (253, 65535),
            ],
            2,
        ),
        (
            "SELECT x.v AS w, x.j FROM (SELECT k, v, j FROM t) AS x WHERE x.k > 0",
            vec![varchar.clone(), Json],
            vec![(253, 40), (245, 65535)],
            2,
        ),
        (
            "SELECT k, v FROM t UNION ALL SELECT k, v FROM t",
            vec![Int, varchar.clone()],
            vec![(3, 11), (253, 40)],
            4,
        ),
        // Branches with different labels: derive from the coerced output type.
        (
            "SELECT k AS x, v AS y FROM t UNION ALL SELECT CAST(k AS BIGINT), c FROM t",
            vec![BigInt, String],
            vec![(8, 20), (253, 65535)],
            4,
        ),
        (
            "SELECT v, COUNT(*) AS n FROM t GROUP BY v",
            vec![varchar.clone(), BigInt],
            vec![(253, 40), (8, 20)],
            2,
        ),
    ];
    for (sql, want_logical, want_codes, want_rows) in cases {
        let (logical, columns, rows) = encode(&engine, &session, sql).await;
        let want_logical: Vec<_> = want_logical.into_iter().map(Some).collect();
        assert_eq!(logical, want_logical, "{sql}");
        assert_eq!(codes(&columns), want_codes, "{sql}");
        assert_eq!(rows, want_rows, "{sql}");
    }
    engine.close_session(session).await;
}

#[tokio::test]
async fn view_columns_keep_only_labels_of_plain_column_references() {
    let (engine, session) = setup().await;
    for sql in [
        "CREATE VIEW plain AS SELECT k, j, c, v FROM t",
        // DataFusion forwards the source metadata through these CASTs; the
        // view's output must still be typed from the expressions.
        "CREATE VIEW exprs (kb, js, uv) AS \
         SELECT CAST(k AS BIGINT), CAST(j AS VARCHAR), UPPER(v) FROM t",
        "CREATE VIEW exprs2 AS SELECT CAST(j AS VARCHAR) AS js, CAST(k AS BIGINT) AS kb, \
         CAST(v AS VARCHAR(10)) AS cv FROM t",
        "CREATE VIEW mixed AS SELECT v AS y FROM t UNION ALL SELECT c FROM t",
        "CREATE VIEW nested AS SELECT j AS jj, v AS vv, k FROM plain WHERE k > 0",
    ] {
        engine.execute(&session, sql).await.unwrap();
    }
    use LogicalType::{BigInt, Char, Int, Json, String, Varchar};
    let varchar = Varchar { chars: 10 };
    let cases = [
        (
            "SELECT * FROM plain",
            vec![Int, Json, Char { chars: 4 }, varchar.clone()],
            vec![(3, 11), (245, 65535), (253, 16), (253, 40)],
            2,
        ),
        (
            "SELECT kb, js, uv FROM exprs",
            vec![BigInt, String, String],
            vec![(8, 20), (253, 65535), (253, 65535)],
            2,
        ),
        (
            "SELECT js, kb, cv FROM exprs2",
            vec![String, BigInt, String],
            vec![(253, 65535), (8, 20), (253, 65535)],
            2,
        ),
        ("SELECT y FROM mixed", vec![String], vec![(253, 65535)], 4),
        (
            "SELECT n.jj, n.vv AS w FROM nested AS n ORDER BY n.k",
            vec![Json, varchar.clone()],
            vec![(245, 65535), (253, 40)],
            2,
        ),
        // A view column wrapped in an expression in the outer query is re-typed too.
        (
            "SELECT CAST(jj AS VARCHAR) AS s FROM nested",
            vec![String],
            vec![(253, 65535)],
            2,
        ),
        (
            "SELECT jj FROM nested UNION ALL SELECT j FROM plain",
            vec![Json],
            vec![(245, 65535)],
            4,
        ),
        (
            "SELECT jj FROM nested UNION ALL SELECT j FROM t",
            vec![Json],
            vec![(245, 65535)],
            4,
        ),
    ];
    for (sql, want_logical, want_codes, want_rows) in cases {
        let (logical, columns, rows) = encode(&engine, &session, sql).await;
        let want_logical: Vec<_> = want_logical.into_iter().map(Some).collect();
        assert_eq!(logical, want_logical, "{sql}");
        assert_eq!(codes(&columns), want_codes, "{sql}");
        assert_eq!(rows, want_rows, "{sql}");
    }
    engine.close_session(session).await;
}

#[tokio::test]
async fn cross_database_view_uses_the_view_database_labels() {
    let (engine, session) = setup().await;
    for sql in [
        // Same column names and Arrow types as Shop.t, different declared types.
        "CREATE DATABASE Other",
        "CREATE TABLE Other.t (k INT, j VARCHAR(10), c CHAR(4), v JSON) \
         DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        "INSERT INTO Other.t VALUES (9, 'x', 'y', '{}')",
        "CREATE VIEW xv (a, b) AS SELECT j, v FROM t",
        "USE Other",
    ] {
        engine.execute(&session, sql).await.unwrap();
    }
    use LogicalType::{Json, Varchar};
    let varchar = Varchar { chars: 10 };
    // The view reads Shop.t (2 rows) even though Other is selected.
    let (logical, columns, rows) = encode(&engine, &session, "SELECT a, b FROM Shop.xv").await;
    assert_eq!(logical, vec![Some(Json), Some(varchar.clone())]);
    assert_eq!(codes(&columns), vec![(245, 65535), (253, 40)]);
    assert_eq!(rows, 2);
    let (logical, columns, rows) = encode(&engine, &session, "SELECT j, v FROM t").await;
    assert_eq!(logical, vec![Some(varchar), Some(Json)]);
    assert_eq!(codes(&columns), vec![(253, 40), (245, 65535)]);
    assert_eq!(rows, 1);
    engine.close_session(session).await;
}
