//! SQL regression tests through the process-local session facade.

use std::fs;
use std::path::{Path, PathBuf};

use arrow::datatypes::DataType;
use arrow::util::display::array_value_to_string;
use async_trait::async_trait;
use ferrolap_common::Error;
use ferrolap_protocol::QueryOutput;
use ferrolap_session::EmbeddedSession;
use ferrolap_testkit::{open_engine, open_session};
use futures::StreamExt;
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
                                // SQL NULL is uppercase NULL; empty text is (empty).
                                if column.is_null(index) {
                                    return Ok("NULL".to_owned());
                                }
                                let value = array_value_to_string(column, index)
                                    .map_err(|error| Error::internal(error.to_string()))?;
                                Ok(if value.is_empty() {
                                    "(empty)".to_owned()
                                } else if matches!(value.as_str(), "NULL" | "(empty)") {
                                    format!("\\{value}")
                                } else {
                                    value
                                        .replace('\\', "\\\\")
                                        .replace('\n', "\\n")
                                        .replace('\r', "\\r")
                                        .replace('\t', "\\t")
                                })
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

async fn run_records(records: Vec<Record<DefaultColumnType>>) -> Result<(), String> {
    let engine = open_engine();
    let mut runner = Runner::new(|| async { Ok(Ferrolap(open_session(&engine))) });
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
        // sqllogictest accepts statement completions for queries that expect zero rows.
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
                Ok(records) => run_records(records).await,
                Err(error) => Err(error.to_string()),
            };
            if let Err(error) = result {
                failures.push(format!("{}: {error}", file.display()));
            }
        }
        failures
    });
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}
