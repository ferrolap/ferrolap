//! One Stream Load: begin, decode, write, and a single snapshot commit.
//!
//! `PreconditionFailed` is not retried through the table head. It is classified
//! with [`TxnManager::classify_conflict`]. `AlreadyVisible` is a successful
//! replay and skips both `abort` and `on_committed`. `LabelTaken` aborts and
//! is reported as `Label Already Exists` without `ExistingJobStatus`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use ferrolap_catalog::{
    AbortReason, BeginTxn, CommittedVersion, TxnConflict, TxnHandle, TxnKind, TxnManager, TxnState,
};
use ferrolap_common::{AlreadyExistsTarget, DbId, Error, ErrorKind, Result};
use ferrolap_storage_api::{
    CommitOutcome, Committer, TableHandle, TableWriter, WriteOptions, WriteSource,
};
use futures::Stream;
use futures::StreamExt;
use serde::Serialize;
use uuid::Uuid;

use object_store::ObjectStore;

use crate::MAX_RECORD_BYTES;
use crate::convert::{RowError, convert_chunk};
use crate::csv::{CsvField, CsvParser, CsvRow};
use crate::ensure_stream_load_allowed;
use crate::error_log::{ErrorLog, LogMeta, LogWrite, write_error_log};
use crate::ext::{LoadTxnExt, truncate_error_summary};
use crate::json::JsonParser;
use crate::options::{LoadFormat, LoadOptions, TimeoutLimits, parse_load_headers};

const BATCH_ROWS: usize = 8192;

#[cfg(test)]
thread_local! {
    static FLUSHED_BATCHES: std::cell::RefCell<Option<Vec<(usize, usize)>>> =
        const { std::cell::RefCell::new(None) };
}

/// Start recording `(rows, bytes)` for each decoded batch this thread flushes.
#[cfg(test)]
pub(crate) fn begin_batch_capture() {
    FLUSHED_BATCHES.with(|cell| *cell.borrow_mut() = Some(Vec::new()));
}

/// Stop recording and return the batches flushed since [`begin_batch_capture`].
#[cfg(test)]
pub(crate) fn end_batch_capture() -> Vec<(usize, usize)> {
    FLUSHED_BATCHES.with(|cell| cell.borrow_mut().take().unwrap_or_default())
}

#[cfg(test)]
fn note_flushed_batch(rows: usize, bytes: usize) {
    FLUSHED_BATCHES.with(|cell| {
        if let Some(sizes) = cell.borrow_mut().as_mut() {
            sizes.push((rows, bytes));
        }
    });
}

/// Invoked after the writer finishes and before `Committer::commit`.
///
/// Tests use it to steal the label so the commit observes
/// [`TxnConflict::LabelTaken`].
pub type BeforeCommitHook =
    Arc<dyn Fn(TxnHandle) -> futures::future::BoxFuture<'static, Result<()>> + Send + Sync>;

/// Values the caller already knows when turning headers into a [`StreamLoadJob`].
#[derive(Clone)]
pub struct LoadHeaderInput {
    /// Database that owns the label namespace.
    pub db: DbId,
    /// Resolved target table.
    pub table: ferrolap_catalog::TableMeta,
    /// Authenticated user stored in the transaction extension.
    pub user: String,
    /// Client address. Empty when the caller has none.
    pub client_addr: String,
    /// Request path stored in the transaction extension.
    pub http_path: String,
    /// Body ceiling in bytes. See [`crate::DEFAULT_STREAM_LOAD_MAX_BYTES`].
    pub max_bytes: u64,
    /// Timeout ceiling from the caller (`stream_load_max_timeout` and `txn_timeout`).
    pub timeout_limits: TimeoutLimits,
}

/// Parse load headers into a [`StreamLoadJob`].
///
/// `headers` are `(name, value)` pairs. Names are case-insensitive. This is the
/// entry an HTTP adapter should call before [`run_stream_load`]. Unsupported
/// headers, including `two_phase_commit: true`, return [`ErrorKind::Unsupported`].
/// [`StreamLoadJob::before_commit`] is `None`; the caller may set it afterward.
pub fn stream_load_job_from_headers(
    headers: &[(impl AsRef<str>, impl AsRef<str>)],
    input: LoadHeaderInput,
) -> Result<StreamLoadJob> {
    let options = parse_load_headers(headers, &input.table, input.timeout_limits)?;
    Ok(StreamLoadJob {
        db: input.db,
        table: input.table,
        user: input.user,
        client_addr: input.client_addr,
        http_path: input.http_path,
        options,
        max_bytes: input.max_bytes,
        before_commit: None,
        objects: None,
        #[cfg(test)]
        error_log_put_delay: Duration::ZERO,
        #[cfg(test)]
        error_log_put_error: None,
    })
}

/// Inputs for one Stream Load after the headers have been accepted.
pub struct StreamLoadJob {
    /// Database that owns the label namespace.
    pub db: DbId,
    /// Target table. Duplicate column tables and `PRIMARY KEY` / `UNIQUE KEY`
    /// row tables are accepted; other key model and orientation combinations
    /// are rejected before a transaction begins.
    pub table: ferrolap_catalog::TableMeta,
    /// Authenticated user stored in the transaction extension.
    pub user: String,
    /// Client address. Empty when the listener has no peer address.
    pub client_addr: String,
    /// Request path stored in the transaction extension.
    pub http_path: String,
    /// Parsed headers.
    pub options: LoadOptions,
    /// Maximum request body size in bytes. Callers supply this; the default
    /// ceiling is [`crate::DEFAULT_STREAM_LOAD_MAX_BYTES`].
    pub max_bytes: u64,
    /// Optional commit-time hook. Production passes `None`.
    pub before_commit: Option<BeforeCommitHook>,
    /// Table storage. `None` skips the error-log object and reports that it
    /// was not saved when there are filtered rows.
    pub objects: Option<Arc<dyn ObjectStore>>,
    /// Extra delay before the error-log put. Tests use it to trip the write
    /// budget without waiting out a long deadline.
    #[cfg(test)]
    pub error_log_put_delay: Duration,
    /// When set, the error-log put fails with this reason and does not write.
    #[cfg(test)]
    pub error_log_put_error: Option<String>,
}

/// `Status` values returned to the HTTP client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadStatus {
    /// The snapshot commit is visible, or a replay found it already visible.
    Success,
    /// The load did not publish.
    Fail,
    /// The label is owned by another transaction.
    LabelAlreadyExists,
}

impl LoadStatus {
    /// Wire text for [`LoadStatus`].
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "Success",
            Self::Fail => "Fail",
            Self::LabelAlreadyExists => "Label Already Exists",
        }
    }
}

/// JSON body of a Stream Load response. HTTP status stays 200.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadResponse {
    /// Transaction id, or the existing id when begin finds the label taken.
    pub txn_id: u64,
    /// Label, generated when the request omitted one.
    pub label: String,
    /// Outcome.
    pub status: LoadStatus,
    /// Human-readable result, including warnings and up to 10 error samples.
    pub message: String,
    /// Data rows seen, not counting skipped header rows.
    pub number_total_rows: u64,
    /// Rows written.
    pub number_loaded_rows: u64,
    /// Rows rejected.
    pub number_filtered_rows: u64,
    /// Rows rejected by `where`.
    pub number_unselected_rows: u64,
    /// Body bytes read.
    pub load_bytes: u64,
    /// Wall time of this attempt.
    pub load_time_ms: u64,
    /// Always `"false"`; two-phase commit is not implemented.
    pub two_phase_commit: String,
    /// Present only for a begin-time label conflict.
    pub existing_job_status: Option<String>,
    /// Non-fatal warnings.
    pub warnings: Vec<String>,
    /// Relative error-log path when the file was written and this response
    /// should publish it. Omitted for `Label Already Exists` at begin, when
    /// there are no filtered rows, and when the write did not succeed.
    pub error_url: Option<String>,
    /// Phase timings for `/metrics`. Internal only; never serialized.
    pub phases: LoadPhaseDurations,
}

/// Wall time of the three Stream Load phases, kept inside the process for
/// `OpsMetrics`. It is not part of the HTTP JSON body.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LoadPhaseDurations {
    /// Reading the request body and decoding rows.
    pub read: Duration,
    /// Writing segments and flushing them to object storage.
    pub write: Duration,
    /// Committing and publishing the transaction.
    pub commit: Duration,
    /// True once this attempt has begun a transaction. Attempts rejected
    /// before `begin` leave it false.
    pub transaction_started: bool,
}

#[derive(Default)]
struct PhaseClock {
    read: Duration,
    write: Duration,
    commit: Duration,
    transaction_started: bool,
}

impl PhaseClock {
    fn snapshot(&self) -> LoadPhaseDurations {
        LoadPhaseDurations {
            read: self.read,
            write: self.write,
            commit: self.commit,
            transaction_started: self.transaction_started,
        }
    }
}

impl LoadResponse {
    /// Failure before [`run_stream_load`] reserves a transaction.
    ///
    /// `TwoPhaseCommit` is `"false"`. HTTP status codes stay with the caller.
    pub fn not_started(label: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            txn_id: 0,
            label: label.into(),
            status: LoadStatus::Fail,
            message: message.into(),
            number_total_rows: 0,
            number_loaded_rows: 0,
            number_filtered_rows: 0,
            number_unselected_rows: 0,
            load_bytes: 0,
            load_time_ms: 0,
            two_phase_commit: "false".to_owned(),
            existing_job_status: None,
            warnings: Vec::new(),
            error_url: None,
            phases: LoadPhaseDurations::default(),
        }
    }

    /// Compact JSON using the Stream Load field names.
    pub fn to_json(&self) -> String {
        serde_json::to_string(&WireResponse {
            txn_id: self.txn_id,
            label: &self.label,
            status: self.status.as_str(),
            message: &self.message,
            number_total_rows: self.number_total_rows,
            number_loaded_rows: self.number_loaded_rows,
            number_filtered_rows: self.number_filtered_rows,
            number_unselected_rows: self.number_unselected_rows,
            load_bytes: self.load_bytes,
            load_time_ms: self.load_time_ms,
            two_phase_commit: &self.two_phase_commit,
            existing_job_status: self.existing_job_status.as_deref(),
            warnings: &self.warnings,
            error_url: self.error_url.as_deref(),
        })
        .unwrap_or_else(|_| {
            "{\"Status\":\"Fail\",\"Message\":\"could not encode the load response\",\"TwoPhaseCommit\":\"false\"}"
                .to_owned()
        })
    }
}

fn warnings_empty(warnings: &&[String]) -> bool {
    warnings.is_empty()
}

#[derive(Serialize)]
struct WireResponse<'a> {
    #[serde(rename = "TxnId")]
    txn_id: u64,
    #[serde(rename = "Label")]
    label: &'a str,
    #[serde(rename = "Status")]
    status: &'a str,
    #[serde(rename = "Message")]
    message: &'a str,
    #[serde(rename = "NumberTotalRows")]
    number_total_rows: u64,
    #[serde(rename = "NumberLoadedRows")]
    number_loaded_rows: u64,
    #[serde(rename = "NumberFilteredRows")]
    number_filtered_rows: u64,
    #[serde(rename = "NumberUnselectedRows")]
    number_unselected_rows: u64,
    #[serde(rename = "LoadBytes")]
    load_bytes: u64,
    #[serde(rename = "LoadTimeMs")]
    load_time_ms: u64,
    #[serde(rename = "TwoPhaseCommit")]
    two_phase_commit: &'a str,
    #[serde(rename = "ExistingJobStatus", skip_serializing_if = "Option::is_none")]
    existing_job_status: Option<&'a str>,
    #[serde(rename = "Warnings", skip_serializing_if = "warnings_empty")]
    warnings: &'a [String],
    #[serde(rename = "ErrorURL", skip_serializing_if = "Option::is_none")]
    error_url: Option<&'a str>,
}

/// Map a begin-time transaction state onto `ExistingJobStatus`.
pub fn existing_job_status(state: TxnState) -> &'static str {
    match state {
        TxnState::Prepare => "RUNNING",
        TxnState::Visible => "FINISHED",
        TxnState::Prepared => "PREPARED",
        TxnState::Aborted => "ABORTED",
    }
}

struct Stats {
    loaded: u64,
    filtered: u64,
    unselected: u64,
    bytes: u64,
    errors: Vec<RowError>,
}

impl Stats {
    fn total(&self) -> u64 {
        self.loaded
            .saturating_add(self.filtered)
            .saturating_add(self.unselected)
    }
}

/// Run one Stream Load to a single commit.
///
/// The body is not polled until authentication has already succeeded and this
/// function has reserved the label. Tables rejected by
/// [`crate::ensure_stream_load_allowed`] return [`LoadStatus::Fail`] without
/// beginning a transaction.
pub async fn run_stream_load<S, E>(
    transactions: &dyn TxnManager,
    table_handle: Arc<dyn TableHandle>,
    committer: &dyn Committer,
    job: StreamLoadJob,
    body: S,
) -> LoadResponse
where
    S: Stream<Item = Result<Bytes, E>> + Send,
    E: std::fmt::Display,
{
    let mut clock = PhaseClock::default();
    run_stream_load_timed(transactions, table_handle, committer, job, body, &mut clock).await
}

async fn run_stream_load_timed<S, E>(
    transactions: &dyn TxnManager,
    table_handle: Arc<dyn TableHandle>,
    committer: &dyn Committer,
    job: StreamLoadJob,
    body: S,
    clock: &mut PhaseClock,
) -> LoadResponse
where
    S: Stream<Item = Result<Bytes, E>> + Send,
    E: std::fmt::Display,
{
    let started = Instant::now();
    let label = job.options.label.clone().unwrap_or_else(generated_label);
    let mut warnings = job.options.warnings.clone();
    let objects = job.objects.clone();
    #[cfg(test)]
    let put_delay = job.error_log_put_delay;
    #[cfg(not(test))]
    let put_delay = Duration::ZERO;
    #[cfg(test)]
    let put_error = job.error_log_put_error.clone();
    #[cfg(not(test))]
    let put_error: Option<String> = None;
    let mut log = ErrorLog::new();
    let mut saved: Option<LogWrite> = None;
    if let Err(error) = ensure_stream_load_allowed(&job.table) {
        return finish(
            LoadStatus::Fail,
            0,
            &label,
            error.message().to_owned(),
            &Stats {
                loaded: 0,
                filtered: 0,
                unselected: 0,
                bytes: 0,
                errors: Vec::new(),
            },
            &warnings,
            None,
            started,
            None,
            clock,
        );
    }

    let mut ext = LoadTxnExt::begin(
        job.user.clone(),
        job.client_addr.clone(),
        job.http_path.clone(),
        warnings.clone(),
    );
    let begin = transactions
        .begin(BeginTxn {
            db: job.db,
            tables: vec![job.table.id],
            kind: TxnKind::StreamLoad,
            label: Some(label.clone()),
            timeout: job.options.timeout,
            ext: ext.encode(),
        })
        .await;
    let handle = match begin {
        Ok(handle) => handle,
        Err(error) => {
            if let Some((txn, state)) = label_owner(&error) {
                return finish(
                    LoadStatus::LabelAlreadyExists,
                    txn,
                    &label,
                    error.message().to_owned(),
                    &Stats {
                        loaded: 0,
                        filtered: 0,
                        unselected: 0,
                        bytes: 0,
                        errors: Vec::new(),
                    },
                    &warnings,
                    Some(existing_job_status(state).to_owned()),
                    started,
                    None,
                    clock,
                );
            }
            return finish(
                LoadStatus::Fail,
                0,
                &label,
                error.message().to_owned(),
                &Stats {
                    loaded: 0,
                    filtered: 0,
                    unselected: 0,
                    bytes: 0,
                    errors: Vec::new(),
                },
                &warnings,
                None,
                started,
                None,
                clock,
            );
        }
    };
    clock.transaction_started = true;

    let deadline = Instant::now()
        .checked_add(job.options.timeout)
        .unwrap_or_else(Instant::now);
    let meta = LogMeta {
        txn_id: handle.txn().0,
        db: job.db,
        table: job.table.id,
        label: label.clone(),
        format: format_name(&job.options.format),
    };
    log.set_meta(LogMeta {
        txn_id: meta.txn_id,
        db: meta.db,
        table: meta.table,
        label: meta.label.clone(),
        format: meta.format,
    });
    let mut logs = LogSession {
        objects: objects.as_deref(),
        deadline,
        meta: &meta,
        log: &mut log,
        saved: &mut saved,
        warnings: &mut warnings,
        put_delay,
        put_error: put_error.as_deref(),
    };
    let open_started = Instant::now();
    let opened = table_handle
        .writer(
            handle.txn(),
            WriteOptions {
                expected_schema_version: job.table.schema_version,
                source: WriteSource::StreamLoad,
                memory_quota: None,
                deadline: Some(deadline),
            },
        )
        .await;
    clock.write += open_started.elapsed();
    let mut writer = match opened {
        Ok(writer) => Some(writer),
        Err(error) => {
            return abort_response(
                transactions,
                handle,
                &mut ext,
                &label,
                LoadStatus::Fail,
                error.message(),
                &Stats {
                    loaded: 0,
                    filtered: 0,
                    unselected: 0,
                    bytes: 0,
                    errors: Vec::new(),
                },
                None,
                started,
                &mut logs,
                clock,
            )
            .await;
        }
    };

    let mut stats = Stats {
        loaded: 0,
        filtered: 0,
        unselected: 0,
        bytes: 0,
        errors: Vec::new(),
    };
    let decoded = decode_and_write(&job, &mut writer, &mut stats, logs.log, body, clock).await;
    if let Err(message) = decoded {
        let _ = abort_writer(&mut writer).await;
        return abort_response(
            transactions,
            handle,
            &mut ext,
            &label,
            LoadStatus::Fail,
            &message,
            &stats,
            None,
            started,
            &mut logs,
            clock,
        )
        .await;
    }

    let Some(writer) = writer.take() else {
        return abort_response(
            transactions,
            handle,
            &mut ext,
            &label,
            LoadStatus::Fail,
            "stream load writer is closed",
            &stats,
            None,
            started,
            &mut logs,
            clock,
        )
        .await;
    };
    let finish_started = Instant::now();
    let finished = writer.finish().await;
    clock.write += finish_started.elapsed();
    let pending = match finished {
        Ok(pending) => pending,
        Err(error) => {
            return abort_response(
                transactions,
                handle,
                &mut ext,
                &label,
                LoadStatus::Fail,
                error.message(),
                &stats,
                None,
                started,
                &mut logs,
                clock,
            )
            .await;
        }
    };

    let commit_started = Instant::now();
    if let Some(hook) = &job.before_commit
        && let Err(error) = hook(handle.clone()).await
    {
        clock.commit += commit_started.elapsed();
        return abort_response(
            transactions,
            handle,
            &mut ext,
            &label,
            LoadStatus::Fail,
            error.message(),
            &stats,
            None,
            started,
            &mut logs,
            clock,
        )
        .await;
    }

    let save_started = Instant::now();
    let outcome = logs.save().await;
    clock.write += save_started.elapsed();
    fill_ext(&mut ext, &stats, logs.warnings, &outcome.error_log_ref);
    // #141: a missing transaction put is non-retryable Internal. The load is
    // still PREPARE here, so abort it and return Fail.
    let commit_started = Instant::now();
    let extras = match transactions.commit_extras_with_ext(&handle, ext.encode()) {
        Ok(extras) => extras,
        Err(error) => {
            return abort_response(
                transactions,
                handle,
                &mut ext,
                &label,
                LoadStatus::Fail,
                error.message(),
                &stats,
                None,
                started,
                &mut logs,
                clock,
            )
            .await;
        }
    };
    let committed = committer.commit(job.table.id, pending, extras).await;
    clock.commit += commit_started.elapsed();
    match committed {
        Ok(CommitOutcome::Committed(result)) => {
            let txn_id = handle.txn().0;
            transactions.on_committed(handle, &CommittedVersion::from(&result));
            finish(
                LoadStatus::Success,
                txn_id,
                &label,
                success_message(logs.warnings),
                &stats,
                logs.warnings,
                None,
                started,
                outcome.url.clone(),
                clock,
            )
        }
        Ok(CommitOutcome::PreconditionFailed { key, actual }) => {
            let conflict = transactions.classify_conflict(&handle, &key, actual.as_ref());
            match conflict {
                // 重放：终态批次已经可见，不再 abort，也不再写明细。
                // 响应沿用这次尝试在提交前写入的结果。文件已在则带 ErrorURL。
                TxnConflict::AlreadyVisible => finish(
                    LoadStatus::Success,
                    handle.txn().0,
                    &label,
                    success_message(logs.warnings),
                    &stats,
                    logs.warnings,
                    None,
                    started,
                    outcome.url.clone(),
                    clock,
                ),
                TxnConflict::LabelTaken => {
                    abort_response(
                        transactions,
                        handle,
                        &mut ext,
                        &label,
                        LoadStatus::LabelAlreadyExists,
                        "label was taken before commit",
                        &stats,
                        None,
                        started,
                        &mut logs,
                        clock,
                    )
                    .await
                }
                TxnConflict::Aborted | TxnConflict::Unclassified => {
                    abort_response(
                        transactions,
                        handle,
                        &mut ext,
                        &label,
                        LoadStatus::Fail,
                        "transaction precondition failed",
                        &stats,
                        None,
                        started,
                        &mut logs,
                        clock,
                    )
                    .await
                }
            }
        }
        Err(error) => {
            abort_response(
                transactions,
                handle,
                &mut ext,
                &label,
                LoadStatus::Fail,
                error.message(),
                &stats,
                None,
                started,
                &mut logs,
                clock,
            )
            .await
        }
    }
}

async fn decode_and_write<S, E>(
    job: &StreamLoadJob,
    writer: &mut Option<Box<dyn TableWriter>>,
    stats: &mut Stats,
    log: &mut ErrorLog,
    body: S,
    clock: &mut PhaseClock,
) -> Result<(), String>
where
    S: Stream<Item = Result<Bytes, E>> + Send,
    E: std::fmt::Display,
{
    match &job.options.format {
        LoadFormat::Csv(dialect) => {
            let parse_started = Instant::now();
            let parser = CsvParser::new(dialect.clone());
            clock.read += parse_started.elapsed();
            let mut parser = parser.map_err(|error| error.to_string())?;
            let mut body = std::pin::pin!(body);
            let mut batch = Vec::new();
            let mut batch_bytes = 0usize;
            loop {
                let read_started = Instant::now();
                let chunk = body.next().await;
                clock.read += read_started.elapsed();
                let Some(chunk) = chunk else {
                    break;
                };
                let chunk = read_chunk(job, stats, chunk)?;
                let parse_started = Instant::now();
                let rows = parser.push(&chunk);
                clock.read += parse_started.elapsed();
                push_decoded_batch(
                    job,
                    writer,
                    stats,
                    log,
                    &mut batch,
                    &mut batch_bytes,
                    rows,
                    clock,
                )
                .await?;
            }
            let parse_started = Instant::now();
            let rows = parser.finish();
            clock.read += parse_started.elapsed();
            push_decoded_batch(
                job,
                writer,
                stats,
                log,
                &mut batch,
                &mut batch_bytes,
                rows,
                clock,
            )
            .await?;
            flush_decoded_batch(job, writer, stats, log, &mut batch, &mut batch_bytes, clock)
                .await?;
            Ok(())
        }
        LoadFormat::Json(mode) => {
            let parse_started = Instant::now();
            let mut parser = match &job.options.transform {
                Some(transform) => {
                    JsonParser::with_input_columns(*mode, transform.json_input_keys())
                }
                None => JsonParser::new(*mode, &job.table, &job.options.binding),
            };
            clock.read += parse_started.elapsed();
            let mut body = std::pin::pin!(body);
            let mut batch = Vec::new();
            let mut batch_bytes = 0usize;
            loop {
                let read_started = Instant::now();
                let chunk = body.next().await;
                clock.read += read_started.elapsed();
                let Some(chunk) = chunk else {
                    break;
                };
                let chunk = read_chunk(job, stats, chunk)?;
                let parse_started = Instant::now();
                let rows = parser.push(&chunk);
                clock.read += parse_started.elapsed();
                let rows = rows?;
                push_decoded_batch(
                    job,
                    writer,
                    stats,
                    log,
                    &mut batch,
                    &mut batch_bytes,
                    rows,
                    clock,
                )
                .await?;
            }
            let parse_started = Instant::now();
            let rows = parser.finish();
            clock.read += parse_started.elapsed();
            let rows = rows?;
            push_decoded_batch(
                job,
                writer,
                stats,
                log,
                &mut batch,
                &mut batch_bytes,
                rows,
                clock,
            )
            .await?;
            flush_decoded_batch(job, writer, stats, log, &mut batch, &mut batch_bytes, clock)
                .await?;
            Ok(())
        }
    }
}

fn read_chunk<E: std::fmt::Display>(
    job: &StreamLoadJob,
    stats: &mut Stats,
    chunk: Result<Bytes, E>,
) -> Result<Bytes, String> {
    let chunk = chunk.map_err(|error| format!("read request body: {error}"))?;
    stats.bytes = stats
        .bytes
        .checked_add(chunk.len() as u64)
        .ok_or_else(|| "request body length overflowed".to_owned())?;
    if stats.bytes > job.max_bytes {
        return Err(format!(
            "request body exceeds the stream load byte limit ({})",
            job.max_bytes
        ));
    }
    Ok(chunk)
}

#[allow(clippy::too_many_arguments)]
async fn push_decoded_batch(
    job: &StreamLoadJob,
    writer: &mut Option<Box<dyn TableWriter>>,
    stats: &mut Stats,
    log: &mut ErrorLog,
    batch: &mut Vec<CsvRow>,
    batch_bytes: &mut usize,
    rows: Vec<CsvRow>,
    clock: &mut PhaseClock,
) -> Result<(), String> {
    for row in rows {
        *batch_bytes = batch_bytes.saturating_add(row_payload(&row));
        batch.push(row);
        // §7.1 / §7.2.6: 8192 rows or a byte budget, whichever comes first.
        // The design does not name the byte count. It only says the split
        // keeps one batch from filling up with records that are each near the
        // 1 MiB record cap, so both formats use that cap. `row_payload`
        // counts `CsvRow::raw` and the parsed fields because an unclassified
        // row holds both. Splitting here does not change loaded or filtered
        // counts: `convert_chunk` applies the filter ratio in row order and
        // stops at the same row either way.
        if batch.len() >= BATCH_ROWS || *batch_bytes >= MAX_RECORD_BYTES {
            flush_decoded_batch(job, writer, stats, log, batch, batch_bytes, clock).await?;
        }
    }
    Ok(())
}

async fn flush_decoded_batch(
    job: &StreamLoadJob,
    writer: &mut Option<Box<dyn TableWriter>>,
    stats: &mut Stats,
    log: &mut ErrorLog,
    batch: &mut Vec<CsvRow>,
    batch_bytes: &mut usize,
    clock: &mut PhaseClock,
) -> Result<(), String> {
    if batch.is_empty() {
        return Ok(());
    }
    #[cfg(test)]
    note_flushed_batch(batch.len(), *batch_bytes);
    write_rows(job, writer, stats, log, batch, clock).await?;
    *batch_bytes = 0;
    Ok(())
}

/// Bytes this unclassified row contributes to the batch budget.
///
/// Parsed fields and [`CsvRow::raw`] are both still resident. The 200-byte
/// preview is capped and is not part of the budget.
fn row_payload(row: &CsvRow) -> usize {
    let fields = row
        .fields
        .iter()
        .map(|field| match field {
            CsvField::Null => 0,
            CsvField::Bytes(bytes) | CsvField::Structured(bytes) => bytes.len(),
        })
        .sum::<usize>();
    fields.saturating_add(row.raw.len())
}

async fn write_rows(
    job: &StreamLoadJob,
    writer: &mut Option<Box<dyn TableWriter>>,
    stats: &mut Stats,
    log: &mut ErrorLog,
    rows: &mut Vec<crate::csv::CsvRow>,
    clock: &mut PhaseClock,
) -> Result<(), String> {
    let mut chunk = std::mem::take(rows);
    let convert_started = Instant::now();
    let converted = match &job.options.transform {
        Some(transform) => transform.convert_chunk(
            &mut chunk,
            &job.table,
            job.options.strict_mode,
            job.options.max_filter_ratio_ppm,
            stats.filtered,
            stats.loaded,
            10usize.saturating_sub(stats.errors.len()),
        ),
        None => convert_chunk(
            &mut chunk,
            &job.table,
            &job.options.binding,
            job.options.strict_mode,
            job.options.max_filter_ratio_ppm,
            stats.filtered,
            stats.loaded,
            10usize.saturating_sub(stats.errors.len()),
        ),
    }
    .map_err(|error| error.to_string());
    clock.read += convert_started.elapsed();
    let outcome = converted?;
    stats.filtered = stats.filtered.saturating_add(outcome.filtered);
    stats.loaded = stats.loaded.saturating_add(outcome.loaded);
    stats.unselected = stats.unselected.saturating_add(outcome.unselected);
    let room = 10usize.saturating_sub(stats.errors.len());
    stats.errors.extend(outcome.errors.into_iter().take(room));
    for detail in outcome.details {
        log.record(detail);
    }
    if outcome.ratio_exceeded {
        return Err(format!(
            "max_filter_ratio exceeded: filtered {} of {}",
            stats.filtered,
            stats.total()
        ));
    }
    if let Some(batch) = outcome.batch {
        let Some(writer) = writer.as_mut() else {
            return Err("stream load writer is closed".to_owned());
        };
        let write_started = Instant::now();
        let written = writer.write(batch).await;
        clock.write += write_started.elapsed();
        written.map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn generated_label() -> String {
    format!("ferrolap_{}", Uuid::now_v7().simple())
}

fn label_owner(error: &Error) -> Option<(u64, TxnState)> {
    match error.kind() {
        ErrorKind::AlreadyExists(AlreadyExistsTarget::Label {
            existing_txn,
            existing_state,
            ..
        }) => Some((existing_txn.0, *existing_state)),
        _ => None,
    }
}

fn fill_ext(ext: &mut LoadTxnExt, stats: &Stats, warnings: &[String], error_log_ref: &str) {
    ext.number_total_rows = stats.total();
    ext.number_loaded_rows = stats.loaded;
    ext.number_filtered_rows = stats.filtered;
    ext.number_unselected_rows = stats.unselected;
    ext.load_bytes = stats.bytes;
    ext.error_summary = truncate_error_summary(
        &stats
            .errors
            .iter()
            .take(10)
            .map(|error| format!("row {}: {}", error.line, error.reason))
            .collect::<Vec<_>>()
            .join("; "),
    );
    ext.error_log_ref = error_log_ref.to_owned();
    ext.warnings = warnings.to_vec();
}

fn format_name(format: &LoadFormat) -> &'static str {
    match format {
        LoadFormat::Csv(_) => "csv",
        LoadFormat::Json(_) => "json",
    }
}

struct LogSession<'a> {
    objects: Option<&'a dyn ObjectStore>,
    deadline: Instant,
    meta: &'a LogMeta,
    log: &'a mut ErrorLog,
    saved: &'a mut Option<LogWrite>,
    warnings: &'a mut Vec<String>,
    put_delay: Duration,
    put_error: Option<&'a str>,
}

impl LogSession<'_> {
    async fn save(&mut self) -> LogWrite {
        if let Some(existing) = self.saved.clone() {
            return existing;
        }
        let outcome = write_error_log(
            self.objects,
            self.deadline,
            self.meta,
            self.log,
            self.put_delay,
            self.put_error,
        )
        .await;
        if let Some(warning) = outcome.warning.clone() {
            self.warnings.push(warning);
        }
        *self.saved = Some(outcome.clone());
        outcome
    }
}

fn success_message(warnings: &[String]) -> String {
    join_message("OK", warnings, &[])
}

fn join_message(lead: &str, warnings: &[String], errors: &[RowError]) -> String {
    let mut parts = vec![lead.to_owned()];
    for warning in warnings {
        parts.push(format!("warning: {warning}"));
    }
    for error in errors.iter().take(10) {
        parts.push(format!("row {}: {}", error.line, error.reason));
    }
    parts.join("; ")
}

#[expect(
    clippy::too_many_arguments,
    reason = "the response fields are filled together from the in-flight counters"
)]
fn finish(
    status: LoadStatus,
    txn_id: u64,
    label: &str,
    message: String,
    stats: &Stats,
    warnings: &[String],
    existing_job_status: Option<String>,
    started: Instant,
    error_url: Option<String>,
    clock: &PhaseClock,
) -> LoadResponse {
    LoadResponse {
        txn_id,
        label: label.to_owned(),
        status,
        message,
        number_total_rows: stats.total(),
        number_loaded_rows: stats.loaded,
        number_filtered_rows: stats.filtered,
        number_unselected_rows: stats.unselected,
        load_bytes: stats.bytes,
        load_time_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        two_phase_commit: "false".to_owned(),
        existing_job_status,
        warnings: warnings.to_vec(),
        error_url,
        phases: clock.snapshot(),
    }
}

async fn abort_writer(writer: &mut Option<Box<dyn TableWriter>>) {
    if let Some(writer) = writer.take() {
        let _ = writer.abort().await;
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "abort writes the same counters the response returns"
)]
async fn abort_response(
    transactions: &dyn TxnManager,
    handle: TxnHandle,
    ext: &mut LoadTxnExt,
    label: &str,
    status: LoadStatus,
    reason: &str,
    stats: &Stats,
    existing_job_status: Option<String>,
    started: Instant,
    logs: &mut LogSession<'_>,
    clock: &mut PhaseClock,
) -> LoadResponse {
    let save_started = Instant::now();
    let outcome = logs.save().await;
    clock.write += save_started.elapsed();
    let txn_id = handle.txn().0;
    fill_ext(ext, stats, logs.warnings, &outcome.error_log_ref);
    let mut message = join_message(reason, logs.warnings, &stats.errors);
    let abort_reason = AbortReason {
        message: reason.to_owned(),
    };
    // `encode` keeps `error_summary` within 4 KiB. A store with a tighter
    // value limit still rejects that batch and leaves PREPARE in place.
    // Fall back to `abort`, which keeps the smaller begin-time ext.
    match transactions
        .abort_with_ext(handle.clone(), abort_reason.clone(), ext.encode())
        .await
    {
        Ok(()) => {}
        Err(error) if error.kind() == &ErrorKind::InvalidArgument => {
            if let Err(error) = transactions.abort(handle, abort_reason).await {
                message.push_str("; abort: ");
                message.push_str(error.message());
            }
        }
        Err(error) => {
            message.push_str("; abort: ");
            message.push_str(error.message());
        }
    }
    finish(
        status,
        txn_id,
        label,
        message,
        stats,
        logs.warnings,
        existing_job_status,
        started,
        outcome.url,
        clock,
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use ferrolap_catalog::{MemMetaStore, MetaLimits, MetaTxnManager, TxnOwner};
    use ferrolap_common::{DbId, TableId, TxnState};

    use super::*;

    #[test]
    fn row_payload_counts_raw_and_parsed_fields() {
        let row = CsvRow {
            line: 1,
            fields: vec![CsvField::Bytes(b"ab".to_vec()), CsvField::Null],
            preview: String::new(),
            malformed: None,
            raw: b"ab\t\\N".to_vec(),
        };
        assert_eq!(row_payload(&row), 2 + b"ab\t\\N".len());
    }

    #[test]
    fn job_status_uses_the_begin_state_names() {
        assert_eq!(existing_job_status(TxnState::Prepare), "RUNNING");
        assert_eq!(existing_job_status(TxnState::Visible), "FINISHED");
        assert_eq!(existing_job_status(TxnState::Prepared), "PREPARED");
    }

    #[test]
    fn label_taken_response_omits_existing_job_status() {
        let response = LoadResponse {
            txn_id: 9,
            label: "lab".to_owned(),
            status: LoadStatus::LabelAlreadyExists,
            message: "label was taken before commit".to_owned(),
            number_total_rows: 1,
            number_loaded_rows: 1,
            number_filtered_rows: 0,
            number_unselected_rows: 0,
            load_bytes: 4,
            load_time_ms: 1,
            two_phase_commit: "false".to_owned(),
            existing_job_status: None,
            warnings: Vec::new(),
            error_url: None,
            phases: LoadPhaseDurations::default(),
        };
        let json: serde_json::Value = serde_json::from_str(&response.to_json()).unwrap();
        assert_eq!(json["Status"], "Label Already Exists");
        assert_eq!(json["TwoPhaseCommit"], "false");
        assert!(json.get("ExistingJobStatus").is_none(), "{json}");
        assert!(json.get("ErrorURL").is_none(), "{json}");
    }

    #[tokio::test]
    async fn oversized_error_summary_still_aborts() {
        let store = Arc::new(
            MemMetaStore::new()
                .with_limits(MetaLimits {
                    max_value_bytes: 1024,
                    ..MetaLimits::phase0()
                })
                .unwrap(),
        );
        let manager = MetaTxnManager::new(
            store,
            TxnOwner {
                node_id: 1,
                incarnation: 1,
            },
            Arc::new(|| 1_700_000_000_000),
            Duration::from_secs(60),
        );
        let handle = manager
            .begin(BeginTxn {
                db: DbId(1),
                tables: vec![TableId(1)],
                kind: TxnKind::StreamLoad,
                label: Some("big-summary".to_owned()),
                timeout: Duration::from_secs(30),
                ext: Bytes::from_static(b"{}"),
            })
            .await
            .unwrap();
        let txn = handle.txn();
        let mut ext = LoadTxnExt::begin("root", "", "/api/db/t/_stream_load", Vec::new());
        let stats = Stats {
            loaded: 0,
            filtered: 1,
            unselected: 0,
            bytes: 8,
            errors: vec![RowError {
                line: 1,
                reason: "x".repeat(64 * 1024),
            }],
        };
        let mut warnings = Vec::new();
        let mut log = ErrorLog::new();
        let mut saved = None;
        let meta = LogMeta {
            txn_id: txn.0,
            db: DbId(1),
            table: TableId(1),
            label: "big-summary".to_owned(),
            format: "csv",
        };
        let deadline = Instant::now();
        let mut logs = LogSession {
            objects: None,
            deadline,
            meta: &meta,
            log: &mut log,
            saved: &mut saved,
            warnings: &mut warnings,
            put_delay: Duration::ZERO,
            put_error: None,
        };
        let mut clock = PhaseClock::default();
        let response = abort_response(
            &manager,
            handle,
            &mut ext,
            "big-summary",
            LoadStatus::Fail,
            "load failed",
            &stats,
            None,
            Instant::now(),
            &mut logs,
            &mut clock,
        )
        .await;
        assert_eq!(response.status, LoadStatus::Fail);
        assert!(
            ext.encode().len() > 1024,
            "truncated summary still exceeds the test limit"
        );
        assert!(ext.error_summary.len() <= 4096);
        let info = manager.get(txn).await.unwrap().unwrap();
        assert_eq!(info.state, TxnState::Aborted);
        assert_eq!(info.ext, b"{}");
    }
}
