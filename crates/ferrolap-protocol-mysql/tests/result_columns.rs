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
