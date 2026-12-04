//! `FILES()` for one local CSV or Parquet file.
//!
//! Named arguments are resolved here, before DataFusion plans the statement.
//! DataFusion folds `'path' = '...'` to a boolean before a table function sees
//! it, and schema inference is asynchronous, so each `FILES()` call is rewritten
//! into a normal table. The scan still goes through the statement's existing
//! plan and, for `INSERT ... SELECT`, the existing insert sink.
//!
//! Decoding seam: [`open_listing`]. CSV uses DataFusion's `CsvFormat` listing
//! table. Parquet uses the `parquet` crate's Arrow batch reader, which is the
//! decoder DataFusion's Parquet source is built on. `ferrolap-query` cannot
//! enable DataFusion's Parquet feature: `scripts/check-deps.sh` allows
//! `datafusion-datasource-parquet` only in `ferrolap-storage-columnar`.
//! `ferrolap-load` does not decode CSV or Parquet yet (`execute_stream_load`
//! is still the phase-0 scaffold), so this reader is not shared with Stream
//! Load. When that crate grows a decoder, `open_listing` should call it.
//! JSON and NDJSON are rejected as unsupported formats; the format argument
//! stays a string so those arms can be added without a new syntax.

use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, Session, TableProvider};
use datafusion::common::DataFusionError;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr as DfExpr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::prelude::SessionContext;
use ferrolap_common::files_messages::{
    ARGUMENTS_MUST_BE_NAME_EQ_STRING, CANNOT_READ, EMPTY_WHITELIST, GLOB, NOT_A_FILE, NOT_FOUND,
    ORDINALITY, OUTSIDE, PATH_EMPTY, PATH_NUL, PATH_UTF8, REQUIRES_PATH_AND_FORMAT, SETTINGS,
    URL_SCHEME, duplicate_argument, has_glob, has_url_scheme, unsupported_argument,
    unsupported_format,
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
    Csv,
    Parquet,
}

struct ResolvedFile {
    path: PathBuf,
    format: FilesFormat,
}

struct Job {
    name: String,
    file: ResolvedFile,
}

/// Resolve every `FILES()` in `query` and register a listing table for it.
pub(super) async fn bind_files(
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
    let state = session.state();
    for job in found.jobs {
        let provider = open_listing(&state, &job.file).await?;
        let schema = provider.schema();
        register_provider(session, database, job.name.clone(), provider)?;
        schemas.insert((database.to_owned(), job.name), schema);
    }
    Ok(())
}

/// Open one canonical local file as a table provider.
///
/// CSV goes through DataFusion's listing reader. Parquet goes through the
/// Arrow reader in the `parquet` crate. See the module docs for why those
/// two paths differ.
async fn open_listing(state: &dyn Session, file: &ResolvedFile) -> Result<Arc<dyn TableProvider>> {
    match file.format {
        FilesFormat::Csv => open_csv(state, &file.path).await,
        FilesFormat::Parquet => open_parquet(&file.path),
    }
}

async fn open_csv(state: &dyn Session, path: &Path) -> Result<Arc<dyn TableProvider>> {
    let path = path
        .to_str()
        .ok_or_else(|| Error::invalid_argument(PATH_UTF8))?;
    let url = ListingTableUrl::parse(path).map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    let format: Arc<dyn FileFormat> = Arc::new(CsvFormat::default().with_has_header(true));
    // Empty extension: `format` already selected the reader, and the path is
    // one canonical file, so a suffix filter must not hide it.
    let options = ListingOptions::new(format).with_file_extension("");
    let config = ListingTableConfig::new(url)
        .with_listing_options(options)
        .infer_schema(state)
        .await
        .map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    let table = ListingTable::try_new(config).map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    if table.schema().fields().is_empty() {
        return Err(Error::invalid_argument(CANNOT_READ));
    }
    Ok(Arc::new(table))
}

fn open_parquet(path: &Path) -> Result<Arc<dyn TableProvider>> {
    let file = std::fs::File::open(path).map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|_| Error::invalid_argument(CANNOT_READ))?;
    let schema = Arc::clone(builder.schema());
    if schema.fields().is_empty() {
        return Err(Error::invalid_argument(CANNOT_READ));
    }
    Ok(Arc::new(ParquetFile {
        path: path.to_owned(),
        schema,
    }))
}

struct ParquetFile {
    path: PathBuf,
    schema: SchemaRef,
}

#[async_trait]
impl TableProvider for ParquetFile {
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
        let partition = ParquetPartition {
            schema: Arc::clone(&self.schema),
            path: self.path.clone(),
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

struct ParquetPartition {
    schema: SchemaRef,
    path: PathBuf,
}

impl std::fmt::Debug for ParquetFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetFile")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ParquetPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetPartition")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl PartitionStream for ParquetPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let opened = std::fs::File::open(&self.path).ok().and_then(|file| {
            ParquetRecordBatchReaderBuilder::try_new(file)
                .ok()
                .and_then(|builder| builder.with_batch_size(8192).build().ok())
        });
        let failed = || DataFusionError::External(Box::new(Error::invalid_argument(CANNOT_READ)));
        // The Arrow reader is not `Send`, so it cannot be polled on the async
        // runtime. Read its batches here; CSV stays on DataFusion's streaming scan.
        let batches: Vec<datafusion::common::Result<_>> = match opened {
            Some(reader) => reader.map(|batch| batch.map_err(|_| failed())).collect(),
            None => vec![Err(failed())],
        };
        Box::pin(RecordBatchStreamAdapter::new(schema, stream::iter(batches)))
    }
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
    let (path, format) = path_and_format(args)?;
    let format = parse_format(&format)?;
    let path = resolve_local_file(&path, allowed)?;
    Ok(ResolvedFile { path, format })
}

fn path_and_format(args: &TableFunctionArgs) -> Result<(String, String)> {
    if args.settings.is_some() {
        return Err(Error::unsupported(SETTINGS));
    }
    let mut path = None;
    let mut format = None;
    for arg in &args.args {
        let (key, value) = named_argument(arg)?;
        let shown = key.trim();
        match shown.to_ascii_lowercase().as_str() {
            "path" => assign(&mut path, "path", value)?,
            "format" => assign(&mut format, "format", value)?,
            _ => return Err(Error::unsupported(unsupported_argument(shown))),
        }
    }
    let path = path.ok_or_else(|| Error::invalid_argument(REQUIRES_PATH_AND_FORMAT))?;
    let format = format.ok_or_else(|| Error::invalid_argument(REQUIRES_PATH_AND_FORMAT))?;
    Ok((path, format))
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

fn parse_format(format: &str) -> Result<FilesFormat> {
    let shown = format.trim();
    match shown.to_ascii_lowercase().as_str() {
        "csv" => Ok(FilesFormat::Csv),
        "parquet" => Ok(FilesFormat::Parquet),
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
        let (path, format) = path_and_format(args).unwrap();
        assert_eq!(path, "/tmp/a.csv");
        assert_eq!(parse_format(&format).unwrap(), FilesFormat::Csv);
    }

    #[test]
    fn json_format_is_unsupported_and_not_a_syntax_error() {
        let err = parse_format("json").unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert_eq!(err.message(), msg::unsupported_format("json"));
        let err = parse_format("ndjson").unwrap_err();
        assert_eq!(err.message(), msg::unsupported_format("ndjson"));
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
