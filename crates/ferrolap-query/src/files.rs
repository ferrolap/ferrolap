//! `FILES()` for one local CSV, Parquet, JSON, or NDJSON file.
//!
//! Named arguments are resolved here, before DataFusion plans the statement.
//! DataFusion folds `'path' = '...'` to a boolean before a table function sees
//! it, and schema inference is asynchronous, so each `FILES()` call is rewritten
//! into a normal table. The scan still goes through the statement's existing
//! plan and, for `INSERT ... SELECT`, the existing insert sink.
//!
//! Decoding seam: [`open_listing`]. Both formats open the canonical path with
//! `File::open` and read that file only. CSV is decoded with arrow-csv. The
//! delimiter defaults to a tab; `column_separator` may override it with one
//! byte. The first row is data, not a header. The path is not passed to
//! `ListingTableUrl`, which treats `*`, `?`, and `[` as a glob and would list
//! the parent directory. Parquet uses the `parquet` crate's Arrow batch reader
//! (`ArrayReader` is `Send`). `ferrolap-query` does not enable DataFusion's
//! Parquet feature: `scripts/check-deps.sh` allows `datafusion-datasource-parquet`
//! only in `ferrolap-storage-columnar`. `ferrolap-load` does not decode CSV or
//! Parquet yet (`execute_stream_load` is still the phase-0 scaffold), so this
//! reader is not shared with Stream Load. When that crate grows a decoder,
//! `open_listing` should call it. JSON and NDJSON are decoded by
//! `ferrolap_load::decode_files_json`, which reuses the Stream Load JSON
//! decoder; every column is nullable Utf8 text. The binder rewrites `FILES()` into a registered table
//! before planning, because named `'path' = '...'` arguments are folded before
//! a table function would see them.

use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, Session, TableProvider};
use datafusion::common::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr as DfExpr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::prelude::SessionContext;
use ferrolap_common::files_messages::{
    ARGUMENTS_MUST_BE_NAME_EQ_STRING, CANNOT_READ, EMPTY_WHITELIST, GLOB, NOT_A_FILE, NOT_FOUND,
    ORDINALITY, OUTSIDE, PATH_EMPTY, PATH_NUL, REQUIRES_PATH_AND_FORMAT, SETTINGS, URL_SCHEME,
    duplicate_argument, has_glob, has_url_scheme, unsupported_argument, unsupported_format,
};
use ferrolap_common::{Error, Result};
use futures::stream;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArgOperator, Ident, ObjectName,
    ObjectNamePart, Query, TableFactor, TableFunctionArgs, Value, ValueWithSpan, VisitMut,
    VisitorMut,
};

use super::catalog::Schemas;
use super::query_error;

/// Format selected by the `format` argument. CSV and Parquet are this slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FilesFormat {
    /// Tab by default. `delimiter` is one byte from `column_separator`.
    Csv {
        delimiter: u8,
    },
    Parquet,
    /// JSON document or NDJSON. All columns are nullable Utf8.
    Json(ferrolap_load::FilesJsonFormat),
}

struct ResolvedFile {
    path: PathBuf,
    format: FilesFormat,
}

struct Job {
    name: String,
    file: ResolvedFile,
}

/// Resolve every `FILES()` in `query` and register a table for it.
pub(super) fn bind_files(
    query: &mut Query,
    session: &SessionContext,
    database: Option<&str>,
    allowed: &[PathBuf],
    schemas: &mut Schemas,
) -> Result<()> {
    let database = database.unwrap_or("");
    let mut found = Found {
        allowed,
        database,
        schemas,
        next: 0,
        jobs: Vec::new(),
    };
    flow(query.visit(&mut found))?;
    for job in found.jobs {
        let provider = open_listing(&job.file)?;
        let schema = provider.schema();
        register_provider(session, database, job.name.clone(), provider)?;
        schemas.insert((database.to_owned(), job.name), schema);
    }
    Ok(())
}

/// Validate every `FILES()` argument in query without rewriting it or
/// registering a provider. Used when the target writer rejects the table
/// before the source is bound, so a rejected `FILES()` source still reports
/// its own error.
pub(crate) fn check_files(query: &Query, allowed: &[PathBuf]) -> Result<()> {
    struct Check<'a> {
        allowed: &'a [PathBuf],
    }
    impl VisitorMut for Check<'_> {
        type Break = Error;

        fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Error> {
            let TableFactor::Table {
                name,
                args: Some(args),
                with_ordinality,
                ..
            } = &*factor
            else {
                return ControlFlow::Continue(());
            };
            if !is_files(name) {
                return ControlFlow::Continue(());
            }
            if *with_ordinality {
                return ControlFlow::Break(Error::unsupported(ORDINALITY));
            }
            match prepare(args, self.allowed) {
                Ok(_) => ControlFlow::Continue(()),
                Err(error) => ControlFlow::Break(error),
            }
        }
    }
    let mut copy = query.clone();
    flow(copy.visit(&mut Check { allowed }))
}

/// Open one canonical local file as a table provider.
///
/// The path is opened with `File::open`. CSV is not parsed as a listing URL.
fn open_listing(file: &ResolvedFile) -> Result<Arc<dyn TableProvider>> {
    match file.format {
        FilesFormat::Csv { delimiter } => open_csv(&file.path, delimiter),
        FilesFormat::Parquet => open_parquet(&file.path),
        FilesFormat::Json(_) => open_json(&file.path, file.format),
    }
}

/// CSV with no header row. `delimiter` defaults to tab when the statement
/// omits `column_separator`.
fn csv_format(delimiter: u8) -> datafusion::arrow::csv::reader::Format {
    datafusion::arrow::csv::reader::Format::default()
        .with_header(false)
        .with_delimiter(delimiter)
}

fn open_csv(path: &Path, delimiter: u8) -> Result<Arc<dyn TableProvider>> {
    let file = std::fs::File::open(path).map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    let (schema, _) = csv_format(delimiter)
        .infer_schema(file, Some(1024))
        .map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    let schema = Arc::new(schema);
    if schema.fields().is_empty() {
        return Err(Error::invalid_argument(CANNOT_READ));
    }
    Ok(Arc::new(LocalFile {
        path: path.to_owned(),
        schema,
        kind: FilesFormat::Csv { delimiter },
    }))
}

fn open_parquet(path: &Path) -> Result<Arc<dyn TableProvider>> {
    let file = std::fs::File::open(path).map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    let schema = Arc::clone(builder.schema());
    if schema.fields().is_empty() {
        return Err(Error::invalid_argument(CANNOT_READ));
    }
    Ok(Arc::new(LocalFile {
        path: path.to_owned(),
        schema,
        kind: FilesFormat::Parquet,
    }))
}

struct LocalFile {
    path: PathBuf,
    schema: SchemaRef,
    kind: FilesFormat,
}

#[async_trait]
impl TableProvider for LocalFile {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&DfExpr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[DfExpr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let partition = LocalPartition {
            schema: Arc::clone(&self.schema),
            path: self.path.clone(),
            kind: self.kind,
        };
        Ok(Arc::new(StreamingTableExec::try_new(
            Arc::clone(&self.schema),
            vec![Arc::new(partition)],
            projection,
            None,
            false,
            limit,
        )?))
    }
}

struct LocalPartition {
    schema: SchemaRef,
    path: PathBuf,
    kind: FilesFormat,
}

impl std::fmt::Debug for LocalFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalFile")
            .field("path", &self.path)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for LocalPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalPartition")
            .field("path", &self.path)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl PartitionStream for LocalPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let batches = match self.kind {
            FilesFormat::Csv { delimiter } => {
                read_csv(&self.path, Arc::clone(&self.schema), delimiter)
            }
            FilesFormat::Parquet => read_parquet(&self.path),
            FilesFormat::Json(_) => read_json(&self.path, Arc::clone(&self.schema), self.kind),
        };
        Box::pin(RecordBatchStreamAdapter::new(schema, stream::iter(batches)))
    }
}

fn read_failed() -> DataFusionError {
    DataFusionError::External(Box::new(Error::invalid_argument(CANNOT_READ)))
}

/// Open `path` itself. Do not list its parent: a canonical name may contain
/// `*`, `?`, or `[`.
fn read_csv(
    path: &Path,
    schema: SchemaRef,
    delimiter: u8,
) -> Vec<datafusion::common::Result<RecordBatch>> {
    let Ok(file) = std::fs::File::open(path) else {
        return vec![Err(read_failed())];
    };
    let Ok(reader) = datafusion::arrow::csv::ReaderBuilder::new(schema)
        .with_header(false)
        .with_delimiter(delimiter)
        .with_batch_size(8192)
        .build(file)
    else {
        return vec![Err(read_failed())];
    };
    reader
        .map(|batch| batch.map_err(|_| read_failed()))
        .collect()
}

fn read_parquet(path: &Path) -> Vec<datafusion::common::Result<RecordBatch>> {
    let Ok(file) = std::fs::File::open(path) else {
        return vec![Err(read_failed())];
    };
    let Ok(reader) = ParquetRecordBatchReaderBuilder::try_new(file)
        .and_then(|builder| builder.with_batch_size(8192).build())
    else {
        return vec![Err(read_failed())];
    };
    reader
        .map(|batch| batch.map_err(|_| read_failed()))
        .collect()
}

fn json_error(path: &Path, message: &str) -> Error {
    Error::invalid_argument(format!(
        "FILES() cannot read JSON file '{}': {message}",
        path.display()
    ))
}

fn decode_json_file(path: &Path, kind: FilesFormat) -> Result<ferrolap_load::FilesJsonTable> {
    let FilesFormat::Json(format) = kind else {
        return Err(Error::internal(
            "FILES() JSON reader called for another format",
        ));
    };
    let bytes = std::fs::read(path).map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    ferrolap_load::decode_files_json(&bytes, format)
        .map_err(|error| json_error(path, error.message()))
}

/// JSON / NDJSON schema: union of object keys in first-seen order, every
/// column nullable Utf8, like the CSV rule that source columns are text.
fn open_json(path: &Path, kind: FilesFormat) -> Result<Arc<dyn TableProvider>> {
    let table = decode_json_file(path, kind)?;
    let fields = table
        .columns
        .iter()
        .map(|name| {
            datafusion::arrow::datatypes::Field::new(
                name,
                datafusion::arrow::datatypes::DataType::Utf8,
                true,
            )
        })
        .collect::<Vec<_>>();
    let schema: SchemaRef = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));
    Ok(Arc::new(LocalFile {
        path: path.to_owned(),
        schema,
        kind,
    }))
}

fn read_json(
    path: &Path,
    schema: SchemaRef,
    kind: FilesFormat,
) -> Vec<datafusion::common::Result<RecordBatch>> {
    let table = match decode_json_file(path, kind) {
        Ok(table) => table,
        Err(error) => return vec![Err(DataFusionError::External(Box::new(error)))],
    };
    // The file may change between binding and scanning. The bound schema wins:
    // columns are matched by folded name, missing keys are NULL.
    let positions = table
        .columns
        .iter()
        .enumerate()
        .map(|(index, name)| (ferrolap_load::column_name_key(name), index))
        .collect::<std::collections::HashMap<_, _>>();
    let sources = schema
        .fields()
        .iter()
        .map(|field| {
            positions
                .get(&ferrolap_load::column_name_key(field.name()))
                .copied()
        })
        .collect::<Vec<_>>();
    let mut batches = Vec::new();
    for chunk in table.rows.chunks(8192) {
        let arrays = sources
            .iter()
            .map(|source| {
                let values = chunk.iter().map(|row| {
                    source
                        .and_then(|index| row.get(index))
                        .and_then(|value| value.as_deref())
                });
                Arc::new(datafusion::arrow::array::StringArray::from_iter(values))
                    as datafusion::arrow::array::ArrayRef
            })
            .collect::<Vec<_>>();
        // 显式给出行数：所有对象都没有键时 schema 为 0 列，
        // try_new 在没有列时无法推断行数。
        let options =
            datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(chunk.len()));
        match RecordBatch::try_new_with_options(Arc::clone(&schema), arrays, &options) {
            Ok(batch) => batches.push(Ok(batch)),
            Err(error) => batches.push(Err(DataFusionError::ArrowError(Box::new(error), None))),
        }
    }
    batches
}

fn register_provider(
    session: &SessionContext,
    database: &str,
    name: String,
    provider: Arc<dyn TableProvider>,
) -> Result<()> {
    let catalog = session
        .catalog("ferrolap")
        .ok_or_else(|| Error::internal("FILES() catalog is missing"))?;
    let Some(catalog) = catalog.downcast_ref::<MemoryCatalogProvider>() else {
        return Err(Error::internal("FILES() catalog is not a memory catalog"));
    };
    let schema = match catalog.schema(database) {
        Some(schema) => schema,
        None => {
            let created = Arc::new(MemorySchemaProvider::new());
            catalog
                .register_schema(database, created.clone())
                .map_err(query_error)?;
            created
        }
    };
    schema.register_table(name, provider).map_err(query_error)?;
    Ok(())
}

struct Found<'a> {
    allowed: &'a [PathBuf],
    database: &'a str,
    schemas: &'a Schemas,
    next: u32,
    jobs: Vec<Job>,
}

impl VisitorMut for Found<'_> {
    type Break = Error;

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Error> {
        let file = {
            let TableFactor::Table {
                name,
                args: Some(args),
                with_ordinality,
                ..
            } = &*factor
            else {
                return ControlFlow::Continue(());
            };
            if !is_files(name) {
                return ControlFlow::Continue(());
            }
            if *with_ordinality {
                return ControlFlow::Break(Error::unsupported(ORDINALITY));
            }
            match prepare(args, self.allowed) {
                Ok(file) => file,
                Err(error) => return ControlFlow::Break(error),
            }
        };
        let name = fresh_name(&mut self.next, self.database, self.schemas);
        self.jobs.push(Job {
            name: name.clone(),
            file,
        });
        if let TableFactor::Table {
            name: slot, args, ..
        } = factor
        {
            *slot = ObjectName::from(vec![Ident::new(name)]);
            *args = None;
        }
        ControlFlow::Continue(())
    }
}

fn is_files(name: &ObjectName) -> bool {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] => ident.value.eq_ignore_ascii_case("files"),
        _ => false,
    }
}

fn fresh_name(next: &mut u32, database: &str, schemas: &Schemas) -> String {
    loop {
        let name = format!("__ferrolap_files_{next}");
        *next += 1;
        if !schemas.contains_key(&(database.to_owned(), name.clone())) {
            return name;
        }
    }
}

fn prepare(args: &TableFunctionArgs, allowed: &[PathBuf]) -> Result<ResolvedFile> {
    let (path, format, separator) = path_and_format(args)?;
    let format = parse_format(&format, separator.as_deref())?;
    let path = resolve_local_file(&path, allowed)?;
    Ok(ResolvedFile { path, format })
}

fn path_and_format(args: &TableFunctionArgs) -> Result<(String, String, Option<String>)> {
    if args.settings.is_some() {
        return Err(Error::unsupported(SETTINGS));
    }
    let mut path = None;
    let mut format = None;
    let mut separator = None;
    for arg in &args.args {
        let (key, value) = named_argument(arg)?;
        let shown = key.trim();
        match shown.to_ascii_lowercase().as_str() {
            "path" => assign(&mut path, "path", value)?,
            "format" => assign(&mut format, "format", value)?,
            "column_separator" => assign(&mut separator, "column_separator", value)?,
            _ => return Err(Error::unsupported(unsupported_argument(shown))),
        }
    }
    let path = path.ok_or_else(|| Error::invalid_argument(REQUIRES_PATH_AND_FORMAT))?;
    let format = format.ok_or_else(|| Error::invalid_argument(REQUIRES_PATH_AND_FORMAT))?;
    Ok((path, format, separator))
}

fn assign(slot: &mut Option<String>, name: &str, value: String) -> Result<()> {
    if slot.is_some() {
        return Err(Error::invalid_argument(duplicate_argument(name)));
    }
    *slot = Some(value);
    Ok(())
}

fn named_argument(arg: &FunctionArg) -> Result<(String, String)> {
    match arg {
        FunctionArg::Named {
            name,
            arg,
            operator,
        } if *operator == FunctionArgOperator::Equals => Ok((name.value.clone(), arg_string(arg)?)),
        FunctionArg::ExprNamed {
            name,
            arg,
            operator,
        } if *operator == FunctionArgOperator::Equals => Ok((expr_key(name)?, arg_string(arg)?)),
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => eq_pair(expr),
        _ => Err(Error::invalid_argument(ARGUMENTS_MUST_BE_NAME_EQ_STRING)),
    }
}

fn arg_string(arg: &FunctionArgExpr) -> Result<String> {
    match arg {
        FunctionArgExpr::Expr(expr) => expr_string(expr),
        _ => Err(Error::invalid_argument(ARGUMENTS_MUST_BE_NAME_EQ_STRING)),
    }
}

fn eq_pair(expr: &Expr) -> Result<(String, String)> {
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = unwrap_nested(expr)
    else {
        return Err(Error::invalid_argument(ARGUMENTS_MUST_BE_NAME_EQ_STRING));
    };
    Ok((expr_key(left)?, expr_string(right)?))
}

fn unwrap_nested(expr: &Expr) -> &Expr {
    match expr {
        Expr::Nested(inner) => unwrap_nested(inner),
        other => other,
    }
}

fn expr_key(expr: &Expr) -> Result<String> {
    match unwrap_nested(expr) {
        Expr::Identifier(ident) => Ok(ident.value.clone()),
        other => expr_string(other),
    }
}

fn expr_string(expr: &Expr) -> Result<String> {
    match unwrap_nested(expr) {
        Expr::Value(ValueWithSpan {
            value:
                Value::SingleQuotedString(text)
                | Value::NationalStringLiteral(text)
                | Value::DoubleQuotedString(text)
                | Value::TripleSingleQuotedString(text)
                | Value::TripleDoubleQuotedString(text),
            ..
        }) => Ok(text.clone()),
        _ => Err(Error::invalid_argument(ARGUMENTS_MUST_BE_NAME_EQ_STRING)),
    }
}

fn parse_format(format: &str, separator: Option<&str>) -> Result<FilesFormat> {
    let shown = format.trim();
    match shown.to_ascii_lowercase().as_str() {
        "csv" => {
            let delimiter = match separator {
                None => b'\t',
                Some(raw) => ferrolap_load::parse_column_separator(raw)?,
            };
            Ok(FilesFormat::Csv { delimiter })
        }
        "parquet" if separator.is_some() => {
            Err(Error::unsupported(unsupported_argument("column_separator")))
        }
        "parquet" => Ok(FilesFormat::Parquet),
        "json" | "ndjson" if separator.is_some() => {
            Err(Error::unsupported(unsupported_argument("column_separator")))
        }
        "json" => Ok(FilesFormat::Json(ferrolap_load::FilesJsonFormat::Document)),
        "ndjson" => Ok(FilesFormat::Json(ferrolap_load::FilesJsonFormat::Lines)),
        _ => Err(Error::unsupported(unsupported_format(shown))),
    }
}

/// Canonicalize `path` and require it to sit inside a whitelist directory.
///
/// URL schemes and globs are rejected before any filesystem access. An empty
/// whitelist is rejected before canonicalize, because `FILES()` is off. Every
/// other local path is canonicalized first, which resolves `..` and symlinks,
/// and is then compared to the canonical whitelist entries with
/// [`Path::starts_with`] so `/allowed-evil` is not inside `/allowed`.
pub(crate) fn resolve_local_file(path: &str, allowed: &[PathBuf]) -> Result<PathBuf> {
    if path.is_empty() {
        return Err(Error::invalid_argument(PATH_EMPTY));
    }
    if path.contains('\0') {
        return Err(Error::invalid_argument(PATH_NUL));
    }
    if has_url_scheme(path) {
        return Err(Error::unsupported(URL_SCHEME));
    }
    if has_glob(path) {
        return Err(Error::unsupported(GLOB));
    }
    if allowed.is_empty() {
        return Err(Error::unsupported(EMPTY_WHITELIST));
    }
    let canonical = match std::fs::canonicalize(Path::new(path)) {
        Ok(path) => path,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(Error::invalid_argument(NOT_FOUND));
        }
        Err(_) => return Err(Error::invalid_argument(CANNOT_READ)),
    };
    if !canonical.is_file() {
        return Err(Error::invalid_argument(NOT_A_FILE));
    }
    let inside = allowed
        .iter()
        .any(|dir| std::fs::canonicalize(dir).is_ok_and(|dir| canonical.starts_with(dir)));
    if !inside {
        return Err(Error::invalid_argument(OUTSIDE));
    }
    Ok(canonical)
}

fn flow(flow: ControlFlow<Error>) -> Result<()> {
    match flow {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    use ferrolap_common::files_messages::{self, CONFIG_DIRS};
    use ferrolap_common::{ErrorKind, files_messages as msg};
    use ferrolap_sql::{ParsedStatement, parse_statements};
    use sqlparser::ast::{SetExpr, Statement};

    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "ferrolap-files-unit-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn touch(path: &Path) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, b"id\n1\n").unwrap();
    }

    #[test]
    fn named_equality_arguments_keep_path_and_format() {
        let sql = "SELECT * FROM FILES('path'='/tmp/a.csv', 'format'='CSV')";
        let statement = parse_statements(sql).unwrap().pop().unwrap();
        let ParsedStatement::Sql(statement) = statement else {
            panic!("expected SQL");
        };
        let Statement::Query(query) = *statement else {
            panic!("expected query");
        };
        let SetExpr::Select(select) = *query.body else {
            panic!("expected select");
        };
        let factor = &select.from[0].relation;
        let TableFactor::Table {
            args: Some(args), ..
        } = factor
        else {
            panic!("expected FILES() table arguments, got {factor:?}");
        };
        let (path, format, separator) = path_and_format(args).unwrap();
        assert_eq!(path, "/tmp/a.csv");
        assert_eq!(separator, None);
        assert_eq!(
            parse_format(&format, None).unwrap(),
            FilesFormat::Csv { delimiter: b'\t' }
        );
    }

    #[test]
    fn json_and_ndjson_formats_are_accepted_case_insensitively() {
        assert_eq!(
            parse_format("json", None).unwrap(),
            FilesFormat::Json(ferrolap_load::FilesJsonFormat::Document)
        );
        assert_eq!(
            parse_format("NDJSON", None).unwrap(),
            FilesFormat::Json(ferrolap_load::FilesJsonFormat::Lines)
        );
        let err = parse_format("jsonl", None).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert_eq!(err.message(), msg::unsupported_format("jsonl"));
        for format in ["json", "ndjson"] {
            let err = parse_format(format, Some(",")).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::Unsupported);
            assert_eq!(err.message(), msg::unsupported_argument("column_separator"));
        }
    }

    #[test]
    fn whitelist_boundary_follows_canonical_paths() {
        let root = TempDir::new();
        let allowed = root.0.join("allowed");
        let evil = root.0.join("allowed-evil");
        let outside = root.0.join("outside.csv");
        let inside = allowed.join("inside.csv");
        let nested = allowed.join("nested");
        touch(&inside);
        touch(&outside);
        touch(&evil.join("secret.csv"));
        fs::create_dir_all(&nested).unwrap();
        let dirs = [allowed.clone()];

        assert_eq!(
            resolve_local_file(inside.to_str().unwrap(), &dirs).unwrap(),
            fs::canonicalize(&inside).unwrap()
        );
        let via_dotdot = nested.join("../inside.csv");
        assert_eq!(
            resolve_local_file(via_dotdot.to_str().unwrap(), &dirs).unwrap(),
            fs::canonicalize(&inside).unwrap()
        );

        let escaped = nested.join("../../outside.csv");
        let err = resolve_local_file(escaped.to_str().unwrap(), &dirs).unwrap_err();
        assert_eq!(err.message(), OUTSIDE);

        let err = resolve_local_file(evil.join("secret.csv").to_str().unwrap(), &dirs).unwrap_err();
        assert_eq!(err.message(), OUTSIDE);

        let link = allowed.join("link.csv");
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        let err = resolve_local_file(link.to_str().unwrap(), &dirs).unwrap_err();
        assert_eq!(err.message(), OUTSIDE);

        let err =
            resolve_local_file(allowed.join("missing.csv").to_str().unwrap(), &dirs).unwrap_err();
        assert_eq!(err.message(), NOT_FOUND);

        let err = resolve_local_file(inside.to_str().unwrap(), &[]).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert_eq!(err.message(), EMPTY_WHITELIST);

        for path in [
            "s3://bucket/a.csv",
            "http://example/a.csv",
            "https://example/a",
        ] {
            let err = resolve_local_file(path, &dirs).unwrap_err();
            assert_eq!(err.message(), URL_SCHEME, "{path}");
        }
        let err = resolve_local_file(allowed.join("*.csv").to_str().unwrap(), &dirs).unwrap_err();
        assert_eq!(err.message(), GLOB);

        assert!(!files_messages::is_local_directory_entry("s3://bucket"));
        assert_eq!(
            files_messages::validate_entries(&["s3://bucket".to_owned()])
                .unwrap_err()
                .message(),
            CONFIG_DIRS
        );
    }
}
