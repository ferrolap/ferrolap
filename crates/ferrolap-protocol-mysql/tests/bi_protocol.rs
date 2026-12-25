//! M7：BI 探测与预处理结果列经 MySQL 协议（`mysql_async`）的覆盖。
//!
//! 这些语句此前主要在内嵌会话里测过；这里经 `COM_QUERY` / `COM_STMT_PREPARE` /
//! `COM_STMT_EXECUTE` 再核对一遍。

use std::sync::Arc;

use ferrolap_protocol_mysql::{MysqlFrontend, MysqlServer};
use ferrolap_session::Engine;
use mysql_async::consts::ColumnType;
use mysql_async::prelude::Queryable;
use mysql_async::{Column, Row};

type Cells = Vec<Option<String>>;

async fn start(engine: &Arc<Engine>) -> MysqlServer {
    MysqlFrontend::new()
        .start("127.0.0.1:0".parse().unwrap(), engine.clone())
        .await
        .unwrap()
}

fn opts(server: &MysqlServer) -> mysql_async::OptsBuilder {
    mysql_async::OptsBuilder::default()
        .ip_or_hostname(server.local_addr().ip().to_string())
        .tcp_port(server.local_addr().port())
        .user(Some("root".to_owned()))
        .prefer_socket(false)
        .max_allowed_packet(Some(16 * 1024 * 1024))
        .wait_timeout(Some(28_800))
}

fn column_names(columns: &[Column]) -> Vec<String> {
    columns
        .iter()
        .map(|column| column.name_str().into_owned())
        .collect()
}

/// 执行文本查询，返回本次结果集的列名和所有单元格（统一按文本读取）。
async fn text_query(conn: &mut mysql_async::Conn, sql: &str) -> (Vec<String>, Vec<Cells>) {
    let mut result = conn
        .query_iter(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let names = column_names(result.columns_ref());
    let rows: Vec<Row> = result.collect().await.unwrap();
    result.drop_result().await.unwrap();
    let cells = rows
        .iter()
        .map(|row| {
            (0..names.len())
                .map(|index| row.get::<Option<String>, _>(index).unwrap())
                .collect()
        })
        .collect();
    (names, cells)
}

fn text(value: &str) -> Option<String> {
    Some(value.to_owned())
}

fn column<'a>(names: &[String], rows: &'a [Cells], name: &str) -> Vec<Option<&'a str>> {
    let index = names
        .iter()
        .position(|candidate| candidate == name)
        .unwrap_or_else(|| panic!("missing column {name} in {names:?}"));
    rows.iter().map(|row| row[index].as_deref()).collect()
}

async fn setup_shop(engine: &Engine) {
    for sql in [
        "CREATE DATABASE Shop",
        "CREATE TABLE Shop.Orders (Id INT NOT NULL COMMENT 'pk', Label VARCHAR(20)) \
         DUPLICATE KEY(Id) DISTRIBUTED BY HASH(Id) BUCKETS 1",
        "INSERT INTO Shop.Orders VALUES (1, 'a'), (2, 'b')",
    ] {
        engine.execute_sql(sql).await.unwrap();
    }
}

#[tokio::test]
async fn 协议_show_variables_like_返回变量名与值() {
    let engine = Arc::new(Engine::open());
    let server = start(&engine).await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();

    let (names, rows) = text_query(&mut conn, "SHOW VARIABLES LIKE 'autocommit'").await;
    assert_eq!(names, ["Variable_name", "Value"]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], text("autocommit"));
    assert!(rows[0][1].is_some());

    let (names, prefixed) =
        text_query(&mut conn, r"SHOW VARIABLES LIKE 'CHARACTER\_SET\_S%'").await;
    assert_eq!(names, ["Variable_name", "Value"]);
    assert!(!prefixed.is_empty());
    assert!(prefixed.iter().all(|row| {
        row[0]
            .as_deref()
            .is_some_and(|name| name.starts_with("character_set_s"))
    }));
    assert!(
        prefixed
            .iter()
            .any(|row| row[0] == text("character_set_server"))
    );

    let (_, rows) = text_query(&mut conn, "SHOW VARIABLES LIKE 'absent_probe_%'").await;
    assert!(rows.is_empty());

    let (_, all) = text_query(&mut conn, "SHOW VARIABLES").await;
    let (_, wildcard) = text_query(&mut conn, "SHOW VARIABLES LIKE '%'").await;
    assert!(!all.is_empty());
    assert_eq!(wildcard, all);

    conn.disconnect().await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 协议_show_full_columns_描述用户表() {
    let engine = Arc::new(Engine::open());
    setup_shop(&engine).await;
    let server = start(&engine).await;
    let mut conn = mysql_async::Conn::new(opts(&server).db_name(Some("Shop".to_owned())))
        .await
        .unwrap();

    let (names, rows) = text_query(&mut conn, "SHOW FULL COLUMNS FROM Orders").await;
    assert_eq!(
        names,
        [
            "Field",
            "Type",
            "Collation",
            "Null",
            "Key",
            "Default",
            "Extra",
            "Privileges",
            "Comment"
        ]
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], text("Id"));
    assert_eq!(rows[0][1], text("INT"));
    assert_eq!(rows[0][2], None);
    assert_eq!(rows[0][3], text("NO"));
    assert_eq!(rows[0][8], text("pk"));
    assert_eq!(rows[1][0], text("Label"));
    assert_eq!(rows[1][1], text("VARCHAR(20)"));
    assert_eq!(rows[1][3], text("YES"));

    let (qualified_names, qualified) =
        text_query(&mut conn, "SHOW FULL COLUMNS FROM Shop.Orders").await;
    assert_eq!(qualified_names, names);
    assert_eq!(qualified, rows);

    conn.disconnect().await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 协议_未知_set_的警告数与_show_warnings() {
    let engine = Arc::new(Engine::open());
    let server = start(&engine).await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();

    let (names, rows) = text_query(&mut conn, "SHOW WARNINGS").await;
    assert_eq!(names, ["Level", "Code", "Message"]);
    assert!(rows.is_empty());

    // 未知 MySQL 形态 SET：成功但 OK 包带 1 个警告。
    let result = conn.query_iter("SET unknown_setting = 7").await.unwrap();
    result.drop_result().await.unwrap();
    // mysql_async 的 Conn::get_warnings 读取最近一个 OK 包的 warnings 字段。
    assert_eq!(conn.get_warnings(), 1);

    let (names, rows) = text_query(&mut conn, "SHOW WARNINGS").await;
    assert_eq!(names, ["Level", "Code", "Message"]);
    assert_eq!(
        rows,
        vec![vec![
            text("Warning"),
            text("1193"),
            text("Unknown system variable 'unknown_setting'"),
        ]]
    );
    // SHOW WARNINGS 本身不清空诊断区。
    let (_, again) = text_query(&mut conn, "SHOW WARNINGS").await;
    assert_eq!(again, rows);

    // 随后没有警告的成功语句清空诊断区，OK 包警告数为 0。
    let result = conn.query_iter("SET autocommit = 1").await.unwrap();
    result.drop_result().await.unwrap();
    assert_eq!(conn.get_warnings(), 0);
    let (_, cleared) = text_query(&mut conn, "SHOW WARNINGS").await;
    assert!(cleared.is_empty());

    conn.disconnect().await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 协议_select_connection_id_返回当前连接编号() {
    let engine = Arc::new(Engine::open());
    let server = start(&engine).await;
    let mut first = mysql_async::Conn::new(opts(&server)).await.unwrap();
    let mut second = mysql_async::Conn::new(opts(&server)).await.unwrap();

    let (names, rows) = text_query(&mut first, "SELECT CONNECTION_ID()").await;
    assert_eq!(names.len(), 1);
    assert_eq!(rows.len(), 1);
    let first_id: u32 = rows[0][0].as_deref().unwrap().parse().unwrap();
    assert_eq!(first_id, first.id());

    let (_, rows) = text_query(&mut second, "SELECT CONNECTION_ID() AS cid").await;
    let second_id: u32 = rows[0][0].as_deref().unwrap().parse().unwrap();
    assert_eq!(second_id, second.id());
    assert_ne!(first_id, second_id);

    // 同一连接多次查询编号不变。
    let (_, rows) = text_query(&mut first, "SELECT CONNECTION_ID()").await;
    assert_eq!(
        rows[0][0].as_deref().unwrap().parse::<u32>().unwrap(),
        first_id
    );

    first.disconnect().await.unwrap();
    second.disconnect().await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 协议_information_schema_三张虚拟表可查询() {
    let engine = Arc::new(Engine::open());
    setup_shop(&engine).await;
    let server = start(&engine).await;
    let mut conn = mysql_async::Conn::new(opts(&server).db_name(Some("Shop".to_owned())))
        .await
        .unwrap();

    let (names, rows) = text_query(&mut conn, "SELECT * FROM information_schema.schemata").await;
    for name in [
        "CATALOG_NAME",
        "SCHEMA_NAME",
        "DEFAULT_CHARACTER_SET_NAME",
        "DEFAULT_COLLATION_NAME",
    ] {
        assert!(
            names.iter().any(|n| n == name),
            "missing {name} in {names:?}"
        );
    }
    let schemas = column(&names, &rows, "SCHEMA_NAME");
    assert!(schemas.contains(&Some("Shop")), "{schemas:?}");
    assert!(schemas.contains(&Some("information_schema")), "{schemas:?}");

    let (names, rows) = text_query(
        &mut conn,
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables \
         WHERE TABLE_SCHEMA = 'Shop'",
    )
    .await;
    assert_eq!(names, ["TABLE_SCHEMA", "TABLE_NAME", "TABLE_TYPE"]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], text("Shop"));
    assert_eq!(rows[0][1], text("Orders"));

    let (names, rows) = text_query(
        &mut conn,
        "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, ORDINAL_POSITION \
         FROM information_schema.columns \
         WHERE TABLE_SCHEMA = 'Shop' AND TABLE_NAME = 'Orders' ORDER BY ORDINAL_POSITION",
    )
    .await;
    assert_eq!(
        names,
        [
            "COLUMN_NAME",
            "COLUMN_TYPE",
            "IS_NULLABLE",
            "ORDINAL_POSITION"
        ]
    );
    assert_eq!(
        rows,
        vec![
            vec![text("Id"), text("INT"), text("NO"), text("1")],
            vec![text("Label"), text("VARCHAR(20)"), text("YES"), text("2")],
        ]
    );

    // USE information_schema 后未限定名也能查到虚拟表。
    conn.query_drop("USE information_schema").await.unwrap();
    let (_, unqualified) = text_query(&mut conn, "SELECT SCHEMA_NAME FROM schemata").await;
    assert!(
        unqualified
            .iter()
            .any(|row| row[0] == text("information_schema"))
    );

    conn.disconnect().await.unwrap();
    server.shutdown().await.unwrap();
}

/// `SHOW COLUMNS` 结果的 (Field, Type, Null)。
fn described(rows: &[Cells], null_index: usize) -> Vec<Cells> {
    rows.iter()
        .map(|row| vec![row[0].clone(), row[1].clone(), row[null_index].clone()])
        .collect()
}

#[tokio::test]
async fn 协议_show_columns_与_desc_描述_information_schema_虚拟表() {
    let engine = Arc::new(Engine::open());
    setup_shop(&engine).await;
    let server = start(&engine).await;
    let mut conn = mysql_async::Conn::new(opts(&server).db_name(Some("Shop".to_owned())))
        .await
        .unwrap();

    for view in ["schemata", "tables", "columns"] {
        let (info_names, info_rows) = text_query(
            &mut conn,
            &format!(
                "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.columns \
                 WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = '{view}' \
                 ORDER BY ORDINAL_POSITION"
            ),
        )
        .await;
        assert_eq!(info_names, ["COLUMN_NAME", "COLUMN_TYPE", "IS_NULLABLE"]);
        assert!(!info_rows.is_empty(), "{view}");

        let (names, rows) = text_query(
            &mut conn,
            &format!("SHOW COLUMNS FROM information_schema.{view}"),
        )
        .await;
        assert_eq!(names, ["Field", "Type", "Null", "Key", "Default", "Extra"]);
        assert_eq!(described(&rows, 2), info_rows, "{view}");
        for row in &rows {
            assert!(
                matches!(row[1].as_deref(), Some("VARCHAR(1024)" | "BIGINT")),
                "{view}: {row:?}"
            );
        }
    }

    // DESC / DESCRIBE 限定名。
    let (_, desc) = text_query(&mut conn, "DESC information_schema.tables").await;
    assert!(
        desc.iter()
            .any(|row| row[0] == text("TABLE_ROWS") && row[1] == text("BIGINT"))
    );
    let (_, describe) = text_query(&mut conn, "DESCRIBE information_schema.tables").await;
    assert_eq!(describe, desc);

    // SHOW FULL COLUMNS 限定名：9 列，Collation 为 NULL，Null 在第 4 列。
    let (names, full) = text_query(
        &mut conn,
        "SHOW FULL COLUMNS FROM information_schema.columns",
    )
    .await;
    assert_eq!(
        names,
        [
            "Field",
            "Type",
            "Collation",
            "Null",
            "Key",
            "Default",
            "Extra",
            "Privileges",
            "Comment"
        ]
    );
    assert!(full.iter().all(|row| row[2].is_none()));
    let (_, info_columns) = text_query(
        &mut conn,
        "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.columns \
         WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' \
         ORDER BY ORDINAL_POSITION",
    )
    .await;
    assert_eq!(described(&full, 3), info_columns);

    let qualified = described(
        &text_query(&mut conn, "SHOW COLUMNS FROM information_schema.schemata")
            .await
            .1,
        2,
    );
    assert_eq!(
        qualified
            .iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        [
            text("CATALOG_NAME"),
            text("SCHEMA_NAME"),
            text("DEFAULT_CHARACTER_SET_NAME"),
            text("DEFAULT_COLLATION_NAME"),
            text("SQL_PATH"),
        ]
    );

    // 当前库为 information_schema 时，未限定视图名与限定名结果相同。
    let mut qualified_all = Vec::new();
    for view in ["schemata", "tables", "columns"] {
        qualified_all.push(
            text_query(
                &mut conn,
                &format!("SHOW COLUMNS FROM information_schema.{view}"),
            )
            .await
            .1,
        );
    }
    conn.query_drop("USE information_schema").await.unwrap();
    for (view, expected) in ["schemata", "tables", "columns"].iter().zip(&qualified_all) {
        for sql in [
            format!("SHOW COLUMNS FROM {view}"),
            format!("DESC {view}"),
            format!("DESCRIBE {view}"),
        ] {
            let (_, rows) = text_query(&mut conn, &sql).await;
            assert_eq!(&rows, expected, "{sql}");
        }
    }

    // 不存在的虚拟视图仍按找不到表处理（1146）。
    let error = conn
        .query_drop("SHOW COLUMNS FROM information_schema.routines")
        .await
        .unwrap_err();
    match error {
        mysql_async::Error::Server(server_error) => assert_eq!(server_error.code, 1146),
        other => panic!("expected server error, got {other:?}"),
    }

    conn.disconnect().await.unwrap();
    server.shutdown().await.unwrap();
}

/// 预处理：PREPARE 返回的结果列与 EXECUTE 结果集实际带回的列定义逐列比较。
async fn assert_prepare_matches_execute<P>(
    conn: &mut mysql_async::Conn,
    sql: &str,
    params: P,
    expected: &[(&str, ColumnType)],
) where
    P: Into<mysql_async::Params> + Send + 'static,
{
    let stmt = conn
        .prep(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    // 先保存 PREPARE 响应里的结果列，EXECUTE 之后驱动可能用执行结果的列定义更新它。
    let prepared: Vec<(String, ColumnType, u16)> = stmt
        .columns()
        .iter()
        .map(|column| {
            (
                column.name_str().into_owned(),
                column.column_type(),
                column.flags().bits(),
            )
        })
        .collect();
    assert_eq!(
        prepared
            .iter()
            .map(|(name, kind, _)| (name.as_str(), *kind))
            .collect::<Vec<_>>(),
        expected.to_vec(),
        "{sql}"
    );

    let mut result = conn.exec_iter(&stmt, params).await.unwrap();
    // 直接读取 EXECUTE 结果集的列定义。
    let executed: Vec<(String, ColumnType, u16)> = result
        .columns_ref()
        .iter()
        .map(|column| {
            (
                column.name_str().into_owned(),
                column.column_type(),
                column.flags().bits(),
            )
        })
        .collect();
    assert!(!executed.is_empty(), "{sql}: EXECUTE 结果集没有列定义");
    let rows: Vec<Row> = result.collect().await.unwrap();
    assert!(!rows.is_empty(), "{sql}");
    result.drop_result().await.unwrap();

    assert_eq!(executed.len(), prepared.len(), "{sql}");
    assert_eq!(executed, prepared, "{sql}: PREPARE 与 EXECUTE 列定义不一致");
    let _ = conn.close(stmt).await;
}

#[tokio::test]
async fn 协议_预处理结果列定义与执行结果集列定义一致() {
    let engine = Arc::new(Engine::open());
    setup_shop(&engine).await;
    let server = start(&engine).await;
    let mut conn = mysql_async::Conn::new(opts(&server).db_name(Some("Shop".to_owned())))
        .await
        .unwrap();

    // 无参数。
    assert_prepare_matches_execute(
        &mut conn,
        "SELECT Id, Label FROM Orders ORDER BY Id",
        (),
        &[
            ("Id", ColumnType::MYSQL_TYPE_LONG),
            ("Label", ColumnType::MYSQL_TYPE_VAR_STRING),
        ],
    )
    .await;
    assert_prepare_matches_execute(
        &mut conn,
        "SELECT 1 AS one",
        (),
        &[("one", ColumnType::MYSQL_TYPE_LONGLONG)],
    )
    .await;

    // 有参数。
    assert_prepare_matches_execute(
        &mut conn,
        "SELECT Id, Label FROM Orders WHERE Id = ?",
        (2i64,),
        &[
            ("Id", ColumnType::MYSQL_TYPE_LONG),
            ("Label", ColumnType::MYSQL_TYPE_VAR_STRING),
        ],
    )
    .await;
    assert_prepare_matches_execute(
        &mut conn,
        "SELECT Label, Id FROM Orders WHERE Id > ? AND Label <> ? ORDER BY Id",
        (0i64, "zz"),
        &[
            ("Label", ColumnType::MYSQL_TYPE_VAR_STRING),
            ("Id", ColumnType::MYSQL_TYPE_LONG),
        ],
    )
    .await;

    conn.disconnect().await.unwrap();
    server.shutdown().await.unwrap();
}
