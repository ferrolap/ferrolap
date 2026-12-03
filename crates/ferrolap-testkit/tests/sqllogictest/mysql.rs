//! 仓库内 SLT 的 MySQL 文本协议驱动。

use std::error::Error as StdError;
use std::fmt::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::{future, io};

use arrow::array::{Float32Array, Float64Array};
use arrow::util::display::array_value_to_string;
use async_trait::async_trait;
use ferrolap_common::{AlreadyExistsTarget, Error, ErrorKind};
use ferrolap_protocol_mysql::{MysqlFrontend, map_error_kind};
use mysql_async::consts::{ColumnFlags, ColumnType};
use mysql_async::prelude::Queryable;
use mysql_async::{Column, Conn, OptsBuilder, Row, Value};
use sqllogictest::{AsyncDB, DBOutput, DefaultColumnType, Record, Runner};

use super::{escape_value, validate_records};

type TestError = Box<dyn StdError + Send + Sync>;

struct Mysql<'a>(&'a mut Conn);

#[async_trait]
impl AsyncDB for Mysql<'_> {
    type Error = io::Error;
    type ColumnType = DefaultColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>, Self::Error> {
        let mut result = self.0.query_iter(sql).await.map_err(server_error)?;
        let columns = result.columns().filter(|columns| !columns.is_empty());
        let Some(columns) = columns else {
            let affected = result.affected_rows();
            result.drop_result().await.map_err(server_error)?;
            return Ok(DBOutput::StatementComplete(affected));
        };

        // 即使首行不存在，也按结果集元数据返回列类型。
        let types = columns.iter().map(column_type).collect();
        let mut rows = Vec::new();
        while let Some(row) = result.next().await.map_err(server_error)? {
            rows.push(
                row.unwrap()
                    .into_iter()
                    .zip(columns.iter())
                    .map(|(value, column)| cell_text(value, column))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(io::Error::other)?,
            );
        }
        result.drop_result().await.map_err(server_error)?;
        Ok(DBOutput::Rows { types, rows })
    }

    // 连接由文件运行器持有，由它回收并检查关闭结果。
    async fn shutdown(&mut self) {}

    fn engine_name(&self) -> &str {
        "mysql_wire"
    }
}

fn is_boolean(column: &Column) -> bool {
    column.column_type() == ColumnType::MYSQL_TYPE_TINY && column.column_length() == 1
}

fn is_binary(column: &Column) -> bool {
    matches!(
        column.column_type(),
        ColumnType::MYSQL_TYPE_TINY_BLOB
            | ColumnType::MYSQL_TYPE_MEDIUM_BLOB
            | ColumnType::MYSQL_TYPE_LONG_BLOB
            | ColumnType::MYSQL_TYPE_BLOB
            | ColumnType::MYSQL_TYPE_STRING
            | ColumnType::MYSQL_TYPE_VAR_STRING
            | ColumnType::MYSQL_TYPE_VARCHAR
    ) && column.character_set() == 63
}

fn column_type(column: &Column) -> DefaultColumnType {
    use ColumnType::*;
    use DefaultColumnType::{Any, FloatingPoint, Integer, Text};

    if is_boolean(column) || is_binary(column) {
        return Any;
    }
    match column.column_type() {
        MYSQL_TYPE_TINY | MYSQL_TYPE_SHORT | MYSQL_TYPE_LONG | MYSQL_TYPE_LONGLONG
        | MYSQL_TYPE_INT24 => Integer,
        MYSQL_TYPE_FLOAT | MYSQL_TYPE_DOUBLE | MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL => {
            FloatingPoint
        }
        MYSQL_TYPE_STRING
        | MYSQL_TYPE_VAR_STRING
        | MYSQL_TYPE_VARCHAR
        | MYSQL_TYPE_JSON
        | MYSQL_TYPE_TINY_BLOB
        | MYSQL_TYPE_MEDIUM_BLOB
        | MYSQL_TYPE_LONG_BLOB
        | MYSQL_TYPE_BLOB => Text,
        _ => Any,
    }
}

fn cell_text(value: Value, column: &Column) -> Result<String, TestError> {
    let bytes = match value {
        Value::NULL => return Ok("NULL".to_owned()),
        Value::Bytes(bytes) => bytes,
        other => return Err(format!("文本协议返回了意外的字段值 {other:?}").into()),
    };
    if is_binary(column) {
        let mut hex = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            write!(hex, "{byte:02x}")?;
        }
        return Ok(escape_value(&hex));
    }

    let text = std::str::from_utf8(&bytes)?;
    let rendered = match column.column_type() {
        _ if is_boolean(column) => match text {
            "0" => "false".to_owned(),
            "1" => "true".to_owned(),
            _ => return Err(format!("无效的布尔协议值 {text:?}").into()),
        },
        ColumnType::MYSQL_TYPE_DATETIME | ColumnType::MYSQL_TYPE_TIMESTAMP => {
            // 将六位微秒的小数显示对齐到 Arrow 的三位毫秒或六位微秒。
            let text = text.replacen(' ', "T", 1);
            match text.split_once('.') {
                Some((seconds, "000000")) => seconds.to_owned(),
                Some((_, fraction)) if fraction.len() == 6 && fraction.ends_with("000") => {
                    text[..text.len() - 3].to_owned()
                }
                _ => text,
            }
        }
        ColumnType::MYSQL_TYPE_FLOAT => {
            array_value_to_string(&Float32Array::from(vec![text.parse::<f32>()?]), 0)?
        }
        ColumnType::MYSQL_TYPE_DOUBLE => {
            array_value_to_string(&Float64Array::from(vec![text.parse::<f64>()?]), 0)?
        }
        _ => return Ok(escape_value(text)),
    };
    Ok(escape_value(&rendered))
}

fn server_error(error: mysql_async::Error) -> io::Error {
    use ErrorKind::*;

    if let mysql_async::Error::Server(server) = &error {
        // 1105 同时用于多个错误类别。现有 SLT 对该错误码断言 internal。
        let kinds = [
            Parse,
            InvalidArgument,
            NoDatabaseSelected,
            DatabaseNotFound,
            TableNotFound,
            AmbiguousColumn,
            ColumnNotFound,
            AlreadyExists(AlreadyExistsTarget::Table),
            AlreadyExists(AlreadyExistsTarget::Database),
            AlreadyExists(AlreadyExistsTarget::UniqueKey),
            AccessDenied,
            Unsupported,
            Internal,
            Timeout,
            UnknownThread,
            Cancelled,
        ];
        if let Some(kind) = kinds
            .into_iter()
            .find(|kind| map_error_kind(kind).errno == server.code)
        {
            return io::Error::other(Error::new(kind, &server.message));
        }
    }
    io::Error::other(error)
}

async fn with_connection(
    run: impl AsyncFnOnce(&mut Conn) -> Result<(), TestError>,
) -> Result<(), TestError> {
    let server = MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse()?,
            Arc::new(ferrolap_testkit::open_engine()),
        )
        .await?;
    let opts = OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(server.local_addr().port())
        .user(Some("root"))
        .pass(Some(""))
        .prefer_socket(false)
        .max_allowed_packet(Some(16 * 1024 * 1024))
        .wait_timeout(Some(28_800));

    let result = match Conn::new(opts).await {
        Ok(mut conn) => {
            let result = run(&mut conn).await;
            let disconnect = conn.disconnect().await.map_err(TestError::from);
            result.and(disconnect)
        }
        Err(error) => Err(error.into()),
    };
    let shutdown = server.shutdown().await.map_err(TestError::from);
    result.and(shutdown)
}

pub(super) async fn run_records(records: Vec<Record<DefaultColumnType>>) -> Result<(), String> {
    with_connection(async |conn| {
        let mut conn = Some(conn);
        let mut runner = Runner::new(|| {
            future::ready(
                conn.take()
                    .map(Mysql)
                    .ok_or_else(|| io::Error::other("每个 SLT 文件只使用一个协议连接")),
            )
        });
        validate_records(&mut runner, records)
            .await
            .map_err(TestError::from)
    })
    .await
    .map_err(|error| error.to_string())
}

#[tokio::test]
async fn 协议进程列表返回八列并截断普通列表的语句() {
    with_connection(async |conn| {
        let id = conn.id();
        assert!(id > 0);
        let id_from_sql: Option<u64> = conn.query_first("SELECT connection_id()").await?;
        assert_eq!(id_from_sql, Some(u64::from(id)));

        let long_sql = format!("SHOW PROCESSLIST /* {} */", "会话".repeat(60));
        for sql in ["SHOW PROCESSLIST", long_sql.as_str()] {
            let result = conn.query_iter(sql).await?;
            let columns = result.columns().expect("进程列表应返回结果集");
            let names: Vec<_> = columns.iter().map(Column::name_str).collect();
            assert_eq!(
                names,
                [
                    "Id", "User", "Host", "db", "Command", "Time", "State", "Info"
                ]
            );
            assert!(columns[0].flags().contains(ColumnFlags::UNSIGNED_FLAG));

            let rows: Vec<Row> = result.collect_and_drop().await?;
            assert_eq!(rows.len(), 1);
            let row = &rows[0];
            assert_eq!(row.get::<u64, _>(0), Some(u64::from(id)));
            assert_eq!(row.get::<String, _>(1).as_deref(), Some("root"));
            let host: SocketAddr = row.get::<String, _>(2).expect("缺少 Host").parse()?;
            assert!(host.ip().is_loopback());
            assert_ne!(host.port(), 0);
            assert_eq!(row.as_ref(3), Some(&Value::NULL));
            assert_eq!(row.get::<String, _>(4).as_deref(), Some("Query"));
            assert!(row.get::<u64, _>(5).is_some());
            assert_eq!(row.get::<String, _>(6).as_deref(), Some(""));
            assert_eq!(
                row.get::<String, _>(7),
                Some(sql.chars().take(100).collect())
            );
        }
        Ok(())
    })
    .await
    .unwrap();
}

#[test]
fn 协议文本保留空值转义并区分布尔与整数() {
    use ColumnType::*;
    use DefaultColumnType::{Any, Integer, Text};

    let text = Column::new(MYSQL_TYPE_VAR_STRING).with_character_set(45);
    let boolean = Column::new(MYSQL_TYPE_TINY).with_column_length(1);
    let tinyint = Column::new(MYSQL_TYPE_TINY).with_column_length(4);
    assert_eq!(column_type(&text), Text);
    assert_eq!(column_type(&boolean), Any);
    assert_eq!(column_type(&tinyint), Integer);
    assert_eq!(cell_text(Value::NULL, &text).unwrap(), "NULL");

    for (column, input, expected) in [
        (&text, "", "(empty)"),
        (&text, "NULL", r"\NULL"),
        (&text, "(empty)", r"\(empty)"),
        (&text, "\\\n\r\t", r"\\\n\r\t"),
        (&boolean, "1", "true"),
        (&boolean, "0", "false"),
        (&tinyint, "1", "1"),
    ] {
        assert_eq!(
            cell_text(Value::Bytes(input.as_bytes().to_vec()), column).unwrap(),
            expected
        );
    }
}

#[test]
fn 协议服务端错误按错误码补前缀并保留原消息() {
    for (code, prefix) in [
        (1210, "invalid argument"),
        (1235, "unsupported"),
        (1146, "table not found"),
        (1105, "internal"),
    ] {
        let error = mysql_async::Error::Server(mysql_async::ServerError {
            code,
            state: "HY000".to_owned(),
            message: "原始消息".to_owned(),
        });
        assert_eq!(
            server_error(error).to_string(),
            format!("{prefix}: 原始消息")
        );
    }
}
