//! `FILES()` for one local CSV, Parquet, JSON, or NDJSON file.
//!
//! Named arguments are resolved here, before DataFusion plans the statement.
//! DataFusion folds `'path' = '...'` to a boolean before a table function sees
//! it, and schema inference is asynchronous, so each `FILES()` call is rewritten
//! into a normal table. The scan still goes through the statement's existing
//! plan and, for `INSERT ... SELECT`, the existing insert sink.
//!
//! Decoding seam: [`open_listing`]. Both formats open the canonical path with
//! `File::open` and read that file only. CSV has two decoding paths, chosen
//! by the statement's arguments:
//!
//! - When none of `skip_header`, `enclose`, and `escape` is given, CSV is
//!   decoded with arrow-csv exactly as before these options existed: the
//!   default double quote, CRLF handling, inferred column types, empty fields
//!   as NULL, skipped blank lines, and BOM removal all stay unchanged.
//! - When any of `skip_header`, `enclose`, or `escape` is given, CSV is
//!   decoded with `ferrolap_load::decode_files_csv`, which reuses the Stream
//!   Load CSV decoder and dialect; every column is nullable Utf8 text.
//!
//! The delimiter defaults to a tab; `column_separator` may override it with
//! one byte on both paths. The first row is data unless `skip_header` skips
//! it. The path is not passed to
//! `ListingTableUrl`, which treats `*`, `?`, and `[` as a glob and would list
//! the parent directory. Parquet uses the `parquet` crate's Arrow batch reader
//! (`ArrayReader` is `Send`). `ferrolap-query` does not enable DataFusion's
//! Parquet feature: `scripts/check-deps.sh` allows `datafusion-datasource-parquet`
//! only in `ferrolap-storage-columnar`. Parquet is read with the `parquet`
//! crate directly. JSON and NDJSON are decoded by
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
    /// Tab by default. `dialect` is `None` when none of `skip_header`,
    /// `enclose`, and `escape` was given; then the arrow-csv default path is
    /// used. `Some` selects the Stream Load dialect decoder.
    Csv {
        delimiter: u8,
        dialect: Option<ferrolap_load::FilesCsvDialect>,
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
        FilesFormat::Csv { delimiter, dialect } => open_csv(&file.path, delimiter, dialect),
        FilesFormat::Parquet => open_parquet(&file.path),
        FilesFormat::Json(_) => open_json(&file.path, file.format),
    }
}

/// `FILES()` 中 `enclose` 与 `column_separator` 为同一字节。
const ENCLOSE_EQUALS_SEPARATOR: &str = "FILES() enclose must differ from column_separator";

fn csv_error(path: &Path, message: &str) -> Error {
    Error::invalid_argument(format!(
        "FILES() cannot read CSV file '{}': {message}",
        path.display()
    ))
}

fn decode_csv_file(
    path: &Path,
    dialect: ferrolap_load::FilesCsvDialect,
) -> Result<ferrolap_load::FilesCsvTable> {
    let bytes = std::fs::read(path).map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    ferrolap_load::decode_files_csv(&bytes, &dialect)
        .map_err(|error| csv_error(path, error.message()))
}

/// CSV with no header row. `delimiter` defaults to tab when the statement
/// omits `column_separator`. Used only by the default arrow-csv path.
fn csv_format(delimiter: u8) -> datafusion::arrow::csv::reader::Format {
    datafusion::arrow::csv::reader::Format::default()
        .with_header(false)
        .with_delimiter(delimiter)
}

/// CSV schema. Without any dialect option the schema is inferred by
/// arrow-csv, as before. With a dialect option the columns are named
/// `column_1`, `column_2`, ... by the field count of the first physical row,
/// and every column is nullable Utf8.
fn open_csv(
    path: &Path,
    delimiter: u8,
    dialect: Option<ferrolap_load::FilesCsvDialect>,
) -> Result<Arc<dyn TableProvider>> {
    let schema = match dialect {
        None => {
            let file =
                std::fs::File::open(path).map_err(|_| Error::invalid_argument(CANNOT_READ))?;
            let (schema, _) = csv_format(delimiter)
                .infer_schema(file, Some(1024))
                .map_err(|_| Error::invalid_argument(CANNOT_READ))?;
            Arc::new(schema)
        }
        Some(dialect) => {
            let table = decode_csv_file(path, dialect)?;
            if table.columns == 0 {
                return Err(Error::invalid_argument(CANNOT_READ));
            }
            let fields = (0..table.columns)
                .map(|index| {
                    datafusion::arrow::datatypes::Field::new(
                        format!("column_{}", index + 1),
                        datafusion::arrow::datatypes::DataType::Utf8,
                        true,
                    )
                })
                .collect::<Vec<_>>();
            Arc::new(datafusion::arrow::datatypes::Schema::new(fields))
        }
    };
    if schema.fields().is_empty() {
        return Err(Error::invalid_argument(CANNOT_READ));
    }
    Ok(Arc::new(LocalFile {
        path: path.to_owned(),
        schema,
        kind: FilesFormat::Csv { delimiter, dialect },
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
            FilesFormat::Csv { delimiter, dialect } => {
                read_csv(&self.path, Arc::clone(&self.schema), delimiter, dialect)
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
    dialect: Option<ferrolap_load::FilesCsvDialect>,
) -> Vec<datafusion::common::Result<RecordBatch>> {
    let Some(dialect) = dialect else {
        return read_csv_default(path, schema, delimiter);
    };
    let table = match decode_csv_file(path, dialect) {
        Ok(table) => table,
        Err(error) => return vec![Err(DataFusionError::External(Box::new(error)))],
    };
    let width = schema.fields().len();
    let mut batches = Vec::new();
    for chunk in table.rows.chunks(8192) {
        let arrays = (0..width)
            .map(|column| {
                let values = chunk
                    .iter()
                    .map(|row| row.get(column).and_then(|value| value.as_deref()));
                Arc::new(datafusion::arrow::array::StringArray::from_iter(values))
                    as datafusion::arrow::array::ArrayRef
            })
            .collect::<Vec<_>>();
        let options =
            datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(chunk.len()));
        match RecordBatch::try_new_with_options(Arc::clone(&schema), arrays, &options) {
            Ok(batch) => batches.push(Ok(batch)),
            Err(error) => batches.push(Err(DataFusionError::ArrowError(Box::new(error), None))),
        }
    }
    batches
}

/// Default CSV path (no `skip_header`, `enclose`, or `escape`): the original
/// arrow-csv reader with its original defaults.
fn read_csv_default(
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
    let raw = path_and_format(args)?;
    let format = parse_format(&raw)?;
    let path = resolve_local_file(&raw.path, allowed)?;
    Ok(ResolvedFile { path, format })
}

/// Raw named arguments of one `FILES()` call.
struct RawArgs {
    path: String,
    format: String,
    separator: Option<String>,
    skip_header: Option<String>,
    enclose: Option<String>,
    escape: Option<String>,
}

fn path_and_format(args: &TableFunctionArgs) -> Result<RawArgs> {
    if args.settings.is_some() {
        return Err(Error::unsupported(SETTINGS));
    }
    let mut path = None;
    let mut format = None;
    let mut separator = None;
    let mut skip_header = None;
    let mut enclose = None;
    let mut escape = None;
    for arg in &args.args {
        let (key, value) = named_argument(arg)?;
        let shown = key.trim();
        match shown.to_ascii_lowercase().as_str() {
            "path" => assign(&mut path, "path", value)?,
            "format" => assign(&mut format, "format", value)?,
            "column_separator" => assign(&mut separator, "column_separator", value)?,
            "skip_header" => assign(&mut skip_header, "skip_header", value)?,
            "enclose" => assign(&mut enclose, "enclose", value)?,
            "escape" => assign(&mut escape, "escape", value)?,
            _ => return Err(Error::unsupported(unsupported_argument(shown))),
        }
    }
    let path = path.ok_or_else(|| Error::invalid_argument(REQUIRES_PATH_AND_FORMAT))?;
    let format = format.ok_or_else(|| Error::invalid_argument(REQUIRES_PATH_AND_FORMAT))?;
    Ok(RawArgs {
        path,
        format,
        separator,
        skip_header,
        enclose,
        escape,
    })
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

fn parse_format(raw: &RawArgs) -> Result<FilesFormat> {
    let shown = raw.format.trim();
    let separator = raw.separator.as_deref();
    let csv_only = [
        ("column_separator", separator),
        ("skip_header", raw.skip_header.as_deref()),
        ("enclose", raw.enclose.as_deref()),
        ("escape", raw.escape.as_deref()),
    ];
    match shown.to_ascii_lowercase().as_str() {
        "csv" => {
            let delimiter = match separator {
                None => b'\t',
                Some(value) => ferrolap_load::parse_column_separator(value)?,
            };
            let skip_header = match raw.skip_header.as_deref() {
                None => 0,
                Some(value) => ferrolap_load::parse_files_skip_header(value)?,
            };
            let enclose = raw
                .enclose
                .as_deref()
                .map(|value| ferrolap_load::parse_files_csv_byte(value, "enclose"))
                .transpose()?;
            let escape = raw
                .escape
                .as_deref()
                .map(|value| ferrolap_load::parse_files_csv_byte(value, "escape"))
                .transpose()?;
            // enclose 与字段分隔符相同会使字段边界有歧义，FILES() 在此返回
            // InvalidArgument。Stream Load 在 S1-L4 之后对单字节 column_separator
            // 也做同样的校验，两边都会拒绝这种组合。
            if enclose == Some(delimiter) {
                return Err(Error::invalid_argument(ENCLOSE_EQUALS_SEPARATOR));
            }
            // 路径选择：三个新参数一个都没传时走原 arrow-csv 默认路径；
            // 传了任意一个（包括 skip_header='0'）才走 Stream Load 方言解码。
            let dialect =
                if raw.skip_header.is_none() && raw.enclose.is_none() && raw.escape.is_none() {
                    None
                } else {
                    Some(ferrolap_load::FilesCsvDialect {
                        separator: delimiter,
                        enclose,
                        escape,
                        skip_header,
                    })
                };
            Ok(FilesFormat::Csv { delimiter, dialect })
        }
        other @ ("parquet" | "json" | "ndjson") => {
            if let Some((name, _)) = csv_only.iter().find(|(_, value)| value.is_some()) {
                return Err(Error::unsupported(unsupported_argument(name)));
            }
            match other {
                "parquet" => Ok(FilesFormat::Parquet),
                "json" => Ok(FilesFormat::Json(ferrolap_load::FilesJsonFormat::Document)),
                _ => Ok(FilesFormat::Json(ferrolap_load::FilesJsonFormat::Lines)),
            }
        }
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
        let raw = path_and_format(args).unwrap();
        assert_eq!(raw.path, "/tmp/a.csv");
        assert_eq!(raw.separator, None);
        assert_eq!(
            parse_format(&raw).unwrap(),
            FilesFormat::Csv {
                delimiter: b'\t',
                dialect: None,
            }
        );
    }

    fn raw(format: &str) -> RawArgs {
        RawArgs {
            path: "/tmp/a".to_owned(),
            format: format.to_owned(),
            separator: None,
            skip_header: None,
            enclose: None,
            escape: None,
        }
    }

    #[test]
    fn json_and_ndjson_formats_are_accepted_case_insensitively() {
        assert_eq!(
            parse_format(&raw("json")).unwrap(),
            FilesFormat::Json(ferrolap_load::FilesJsonFormat::Document)
        );
        assert_eq!(
            parse_format(&raw("NDJSON")).unwrap(),
            FilesFormat::Json(ferrolap_load::FilesJsonFormat::Lines)
        );
        let err = parse_format(&raw("jsonl")).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert_eq!(err.message(), msg::unsupported_format("jsonl"));
        for format in ["json", "ndjson"] {
            let err = parse_format(&RawArgs {
                separator: Some(",".to_owned()),
                ..raw(format)
            })
            .unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::Unsupported);
            assert_eq!(err.message(), msg::unsupported_argument("column_separator"));
        }
    }

    #[test]
    fn csv_dialect_options_are_parsed_and_checked() {
        assert_eq!(
            parse_format(&RawArgs {
                separator: Some(",".to_owned()),
                skip_header: Some("1".to_owned()),
                enclose: Some("\"".to_owned()),
                escape: Some("\\\\".to_owned()),
                ..raw("csv")
            })
            .unwrap(),
            FilesFormat::Csv {
                delimiter: b',',
                dialect: Some(ferrolap_load::FilesCsvDialect {
                    separator: b',',
                    enclose: Some(b'"'),
                    escape: Some(b'\\'),
                    skip_header: 1,
                }),
            }
        );
        for bad in ["-1", "abc"] {
            let err = parse_format(&RawArgs {
                skip_header: Some(bad.to_owned()),
                ..raw("csv")
            })
            .unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{bad}");
        }
        for bad in ["ab", "", r"\q"] {
            for name in ["enclose", "escape"] {
                let mut args = raw("csv");
                if name == "enclose" {
                    args.enclose = Some(bad.to_owned());
                } else {
                    args.escape = Some(bad.to_owned());
                }
                let err = parse_format(&args).unwrap_err();
                assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{name} {bad:?}");
            }
        }
        // enclose 等于显式分隔符，或等于默认的制表符。
        for (separator, enclose) in [(Some(","), ","), (None, "\t"), (Some("\x2c"), "\x2c")] {
            let err = parse_format(&RawArgs {
                separator: separator.map(str::to_owned),
                enclose: Some(enclose.to_owned()),
                ..raw("csv")
            })
            .unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
            assert_eq!(err.message(), ENCLOSE_EQUALS_SEPARATOR);
        }
        for format in ["parquet", "json", "ndjson"] {
            for name in ["skip_header", "enclose", "escape"] {
                let mut args = raw(format);
                match name {
                    "skip_header" => args.skip_header = Some("1".to_owned()),
                    "enclose" => args.enclose = Some("\"".to_owned()),
                    _ => args.escape = Some("\\\\".to_owned()),
                }
                let err = parse_format(&args).unwrap_err();
                assert_eq!(err.kind(), &ErrorKind::Unsupported, "{format} {name}");
                assert_eq!(err.message(), msg::unsupported_argument(name));
            }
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
