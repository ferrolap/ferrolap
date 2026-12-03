//! 通过进程内会话和 MySQL 协议执行 SQL 回归。
//!
//! 仓库内的 `.slt` 覆盖进程内 memory 路径（[`open_engine`]）、MySQL 协议路径，
//! 以及进程内列存生产路径（`ferrolap_server::run_with` 带 `data_dir`、
//! `backend = "local"` 的配置启动，与 `ferrolapd` 相同的组装：redb 元数据、
//! `DurableLocalFileSystem`、`ColumnarFormat`、`build_parquet_exec`）。

#[path = "sqllogictest/mysql.rs"]
mod mysql;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::datatypes::DataType;
use arrow::util::display::array_value_to_string;
use async_trait::async_trait;
use ferrolap_common::Error;
use ferrolap_protocol::QueryOutput;
use ferrolap_session::{EmbeddedSession, Engine};
use ferrolap_testkit::{open_engine, open_session};
use futures::StreamExt;
use sqllogictest::connection::MakeConnection;
use sqllogictest::{
    AsyncDB, DBOutput, DefaultColumnType, Record, RecordOutput, Runner, parse_file,
    strict_column_validator,
};
use tokio::runtime::Builder as RuntimeBuilder;

struct Ferrolap<'a>(EmbeddedSession<'a>);

#[async_trait]
impl AsyncDB for Ferrolap<'_> {
    type Error = Error;
    type ColumnType = DefaultColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>, Self::Error> {
        match self.0.execute_sql(sql).await? {
            QueryOutput::Affected { rows, .. } => Ok(DBOutput::StatementComplete(rows)),
            QueryOutput::Rows { schema, mut stream } => {
                let types = schema
                    .fields()
                    .iter()
                    .map(|field| column_type(field.data_type()))
                    .collect();
                let mut rows = Vec::new();
                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    for index in 0..batch.num_rows() {
                        let row = batch
                            .columns()
                            .iter()
                            .map(|column| {
                                if column.is_null(index) || column.data_type() == &DataType::Null {
                                    return Ok("NULL".to_owned());
                                }
                                let value = array_value_to_string(column, index)
                                    .map_err(|error| Error::internal(error.to_string()))?;
                                Ok(escape_value(&value))
                            })
                            .collect::<Result<Vec<_>, Error>>()?;
                        rows.push(row);
                    }
                }
                Ok(DBOutput::Rows { types, rows })
            }
        }
    }

    async fn shutdown(&mut self) {}
}

/// 区分 SQL NULL、空文本和与这些标记同名的文本。
fn escape_value(value: &str) -> String {
    match value {
        "" => "(empty)".to_owned(),
        "NULL" | "(empty)" => format!(r"\{value}"),
        _ => value
            .replace('\\', r"\\")
            .replace('\n', r"\n")
            .replace('\r', r"\r")
            .replace('\t', r"\t"),
    }
}

fn column_type(data_type: &DataType) -> DefaultColumnType {
    use DefaultColumnType::{Any, FloatingPoint, Integer, Text};
    if data_type.is_integer() {
        return Integer;
    }
    if data_type.is_floating() || data_type.is_decimal() {
        return FloatingPoint;
    }
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Text,
        _ => Any,
    }
}

fn slt_files(dir: &Path, files: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let path = entry.path();
        if kind.is_dir() {
            slt_files(&path, files)?;
        } else if kind.is_file() && path.extension().is_some_and(|ext| ext == "slt") {
            files.push(path);
        }
    }
    Ok(())
}

/// `.slt` 使用的入口和存储路径。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Backend {
    /// `Engine::open()`：MemEngine + 内存元数据。
    Memory,
    /// `ferrolapd` 的列存生产路径。
    Columnar,
    /// 通过 MySQL 协议连接内存引擎。
    Mysql,
}

/// 列存运行用的临时 `data_dir`，结束时删除。
struct DataDir(PathBuf);

impl DataDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-slt-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).expect("create sqllogictest data_dir");
        Self(path)
    }
}

impl Drop for DataDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// 持有引擎；列存时还持有 `Server`（数据目录锁、redb）与临时目录。
enum Harness {
    Memory(Box<Engine>),
    Columnar {
        server: std::sync::Arc<ferrolap_server::Server>,
        _dir: DataDir,
    },
}

impl Harness {
    fn open(backend: Backend) -> Self {
        match backend {
            Backend::Mysql => unreachable!("协议跑法独立启动监听"),
            Backend::Memory => Self::Memory(Box::new(open_engine())),
            Backend::Columnar => {
                let dir = DataDir::new();
                let config = dir.0.join("ferrolap.toml");
                fs::write(
                    &config,
                    format!(
                        "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\nbackend = \"local\"\ndata_dir = \"{}\"\n",
                        dir.0.join("data").display()
                    ),
                )
                .expect("write sqllogictest config");
                let server = ferrolap_server::run_with(Some(&config))
                    .expect("columnar production engine starts");
                assert!(server.reads_parquet_directly());
                Self::Columnar { server, _dir: dir }
            }
        }
    }

    fn engine(&self) -> &Engine {
        match self {
            Self::Memory(engine) => engine,
            Self::Columnar { server, .. } => server,
        }
    }
}

async fn run_records(records: Vec<Record<DefaultColumnType>>) -> Result<(), String> {
    run_records_on(records, Backend::Memory).await
}

async fn run_records_on(
    records: Vec<Record<DefaultColumnType>>,
    backend: Backend,
) -> Result<(), String> {
    if backend == Backend::Mysql {
        return mysql::run_records(records).await;
    }
    let harness = Harness::open(backend);
    let engine = harness.engine();
    let mut runner = Runner::new(|| async { Ok(Ferrolap(open_session(engine))) });
    validate_records(&mut runner, records).await
}

async fn validate_records<D, M>(
    runner: &mut Runner<D, M>,
    records: Vec<Record<DefaultColumnType>>,
) -> Result<(), String>
where
    D: AsyncDB<ColumnType = DefaultColumnType>,
    M: MakeConnection<Conn = D>,
{
    runner.with_column_validator(strict_column_validator);
    for record in records {
        let query_location = match &record {
            Record::Halt { .. } => break,
            Record::Query { loc, .. } => Some(loc.clone()),
            _ => None,
        };
        let output = runner
            .run_async(record)
            .await
            .map_err(|error| error.to_string())?;
        // sqllogictest 会把语句完成包视作符合空结果的预期，这里要求实际返回结果集。
        if let (Some(loc), RecordOutput::Statement { .. }) = (query_location, output) {
            return Err(format!(
                "{loc}: expected query rows, got statement completion"
            ));
        }
    }
    Ok(())
}

#[tokio::test]
async fn query_rejects_statement_completion_for_empty_results() {
    let records = sqllogictest::parse_with_name(
        "query I\nCREATE DATABASE RegressionDb\n----\n",
        "completion.slt",
    )
    .unwrap();
    let error = run_records(records).await.unwrap_err();
    assert_eq!(
        error,
        "completion.slt:1: expected query rows, got statement completion"
    );
}

#[test]
fn self_authored_sqllogictests() {
    run_all_sqllogictests(Backend::Memory);
}

/// M4 Q7：M2 起的全部仓库内 `.slt` 在列存生产路径上通过。
#[test]
fn self_authored_sqllogictests_on_columnar() {
    run_all_sqllogictests(Backend::Columnar);
}

#[test]
fn 经协议运行仓库内用例() {
    run_all_sqllogictests(Backend::Mysql);
}

fn run_all_sqllogictests(backend: Backend) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/sqllogictest");
    let mut files = Vec::new();
    slt_files(&root, &mut files).unwrap_or_else(|error| panic!("{}: {error}", root.display()));
    assert!(!files.is_empty(), "no .slt files under {}", root.display());
    files.sort();

    let runtime = RuntimeBuilder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let failures = runtime.block_on(async {
        let mut failures = Vec::new();
        for file in files {
            let result = match parse_file(&file) {
                Ok(records) => run_records_on(records, backend).await,
                Err(error) => Err(error.to_string()),
            };
            if let Err(error) = result {
                failures.push(format!("{backend:?} {}: {error}", file.display()));
            }
        }
        failures
    });
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}
