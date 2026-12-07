//! One Stream Load: begin, decode, write, and a single snapshot commit.
//!
//! `PreconditionFailed` is not retried through the table head. It is classified
//! with [`TxnManager::classify_conflict`]. `AlreadyVisible` is a successful
//! replay and skips both `abort` and `on_committed`. `LabelTaken` aborts and
//! is reported as `Label Already Exists` without `ExistingJobStatus`.

use std::sync::Arc;
use std::time::Instant;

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

use crate::MAX_RECORD_BYTES;
use crate::convert::{RowError, convert_chunk};
use crate::csv::{CsvField, CsvParser, CsvRow};
use crate::ensure_stream_load_allowed;
use crate::ext::{LoadTxnExt, truncate_error_summary};
use crate::json::JsonParser;
use crate::options::{LoadFormat, LoadOptions, TimeoutLimits, parse_load_headers};

const BATCH_ROWS: usize = 8192;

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
    })
}

/// Inputs for one Stream Load after the headers have been accepted.
pub struct StreamLoadJob {
    /// Database that owns the label namespace.
    pub db: DbId,
    /// Target table. Primary-key and unique-key tables are rejected.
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
    /// Rows rejected by `where`. Always 0 in this version.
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
    /// Not produced by this version. Always `None`.
    pub error_url: Option<String>,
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
    bytes: u64,
    errors: Vec<RowError>,
}

impl Stats {
    fn total(&self) -> u64 {
        self.loaded.saturating_add(self.filtered)
    }
}

/// Run one Stream Load to a single commit.
///
/// The body is not polled until authentication has already succeeded and this
/// function has reserved the label. Unique and primary-key tables return
/// [`LoadStatus::Fail`] without beginning a transaction.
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
    let started = Instant::now();
    let label = job.options.label.clone().unwrap_or_else(generated_label);
    let warnings = job.options.warnings.clone();
    if let Err(error) = ensure_stream_load_allowed(&job.table) {
        return finish(
            LoadStatus::Fail,
            0,
            &label,
            error.message().to_owned(),
            &Stats {
                loaded: 0,
                filtered: 0,
                bytes: 0,
                errors: Vec::new(),
            },
            &warnings,
            None,
            started,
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
                        bytes: 0,
                        errors: Vec::new(),
                    },
                    &warnings,
                    Some(existing_job_status(state).to_owned()),
                    started,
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
                    bytes: 0,
                    errors: Vec::new(),
                },
                &warnings,
                None,
                started,
            );
        }
    };

    let mut writer = match table_handle
        .writer(
            handle.txn(),
            WriteOptions {
                expected_schema_version: job.table.schema_version,
                source: WriteSource::StreamLoad,
                memory_quota: None,
                deadline: Instant::now().checked_add(job.options.timeout),
            },
        )
        .await
    {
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
                    bytes: 0,
                    errors: Vec::new(),
                },
                &warnings,
                None,
                started,
            )
            .await;
        }
    };

    let mut stats = Stats {
        loaded: 0,
        filtered: 0,
        bytes: 0,
        errors: Vec::new(),
    };
    let decoded = decode_and_write(&job, &mut writer, &mut stats, body).await;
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
            &warnings,
            None,
            started,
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
            &warnings,
            None,
            started,
        )
        .await;
    };
    let pending = match writer.finish().await {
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
                &warnings,
                None,
                started,
            )
            .await;
        }
    };

    if let Some(hook) = &job.before_commit
        && let Err(error) = hook(handle.clone()).await
    {
        return abort_response(
            transactions,
            handle,
            &mut ext,
            &label,
            LoadStatus::Fail,
            error.message(),
            &stats,
            &warnings,
            None,
            started,
        )
        .await;
    }

    fill_ext(&mut ext, &stats);
    // #141: a missing transaction put is non-retryable Internal. The load is
    // still PREPARE here, so abort it and return Fail.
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
                &warnings,
                None,
                started,
            )
            .await;
        }
    };
    match committer.commit(job.table.id, pending, extras).await {
        Ok(CommitOutcome::Committed(result)) => {
            let txn_id = handle.txn().0;
            transactions.on_committed(handle, &CommittedVersion::from(&result));
            finish(
                LoadStatus::Success,
                txn_id,
                &label,
                success_message(&warnings),
                &stats,
                &warnings,
                None,
                started,
            )
        }
        Ok(CommitOutcome::PreconditionFailed { key, actual }) => {
            let conflict = transactions.classify_conflict(&handle, &key, actual.as_ref());
            match conflict {
                TxnConflict::AlreadyVisible => finish(
                    LoadStatus::Success,
                    handle.txn().0,
                    &label,
                    success_message(&warnings),
                    &stats,
                    &warnings,
                    None,
                    started,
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
                        &warnings,
                        None,
                        started,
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
                        &warnings,
                        None,
                        started,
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
                &warnings,
                None,
                started,
            )
            .await
        }
    }
}

async fn decode_and_write<S, E>(
    job: &StreamLoadJob,
    writer: &mut Option<Box<dyn TableWriter>>,
    stats: &mut Stats,
    body: S,
) -> Result<(), String>
where
    S: Stream<Item = Result<Bytes, E>> + Send,
    E: std::fmt::Display,
{
    match &job.options.format {
        LoadFormat::Csv(dialect) => {
            let mut parser = CsvParser::new(dialect.clone()).map_err(|error| error.to_string())?;
            let mut body = std::pin::pin!(body);
            let mut batch = Vec::new();
            while let Some(chunk) = body.next().await {
                let chunk = read_chunk(job, stats, chunk)?;
                batch.extend(parser.push(&chunk));
                if batch.len() >= BATCH_ROWS {
                    write_rows(job, writer, stats, &mut batch).await?;
                }
            }
            batch.extend(parser.finish());
            if !batch.is_empty() {
                write_rows(job, writer, stats, &mut batch).await?;
            }
            Ok(())
        }
        LoadFormat::Json(mode) => {
            let mut parser = JsonParser::new(*mode, &job.table, &job.options.binding);
            let mut body = std::pin::pin!(body);
            let mut batch = Vec::new();
            let mut batch_bytes = 0usize;
            while let Some(chunk) = body.next().await {
                let chunk = read_chunk(job, stats, chunk)?;
                let rows = parser.push(&chunk)?;
                push_json_batch(job, writer, stats, &mut batch, &mut batch_bytes, rows).await?;
            }
            let rows = parser.finish()?;
            push_json_batch(job, writer, stats, &mut batch, &mut batch_bytes, rows).await?;
            if !batch.is_empty() {
                write_rows(job, writer, stats, &mut batch).await?;
            }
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

async fn push_json_batch(
    job: &StreamLoadJob,
    writer: &mut Option<Box<dyn TableWriter>>,
    stats: &mut Stats,
    batch: &mut Vec<CsvRow>,
    batch_bytes: &mut usize,
    rows: Vec<CsvRow>,
) -> Result<(), String> {
    for row in rows {
        *batch_bytes = batch_bytes.saturating_add(row_payload(&row));
        batch.push(row);
        // §7.1 / §7.2.6: 8192 rows or a byte budget, whichever comes first.
        // The byte budget is the 1 MiB record cap so one batch cannot hold
        // many maximum-size records. The design does not name another number.
        if batch.len() >= BATCH_ROWS || *batch_bytes >= MAX_RECORD_BYTES {
            write_rows(job, writer, stats, batch).await?;
            *batch_bytes = 0;
        }
    }
    Ok(())
}

fn row_payload(row: &CsvRow) -> usize {
    row.fields
        .iter()
        .map(|field| match field {
            CsvField::Null => 0,
            CsvField::Bytes(bytes) | CsvField::Structured(bytes) => bytes.len(),
        })
        .sum()
}

async fn write_rows(
    job: &StreamLoadJob,
    writer: &mut Option<Box<dyn TableWriter>>,
    stats: &mut Stats,
    rows: &mut Vec<crate::csv::CsvRow>,
) -> Result<(), String> {
    let chunk = std::mem::take(rows);
    let outcome = convert_chunk(
        &chunk,
        &job.table,
        &job.options.binding,
        job.options.strict_mode,
        job.options.max_filter_ratio_ppm,
        stats.filtered,
        stats.loaded,
        10usize.saturating_sub(stats.errors.len()),
    )
    .map_err(|error| error.to_string())?;
    stats.filtered = stats.filtered.saturating_add(outcome.filtered);
    stats.loaded = stats.loaded.saturating_add(outcome.loaded);
    let room = 10usize.saturating_sub(stats.errors.len());
    stats.errors.extend(outcome.errors.into_iter().take(room));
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
        writer
            .write(batch)
            .await
            .map_err(|error| error.to_string())?;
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

fn fill_ext(ext: &mut LoadTxnExt, stats: &Stats) {
    ext.number_total_rows = stats.total();
    ext.number_loaded_rows = stats.loaded;
    ext.number_filtered_rows = stats.filtered;
    ext.number_unselected_rows = 0;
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
) -> LoadResponse {
    LoadResponse {
        txn_id,
        label: label.to_owned(),
        status,
        message,
        number_total_rows: stats.total(),
        number_loaded_rows: stats.loaded,
        number_filtered_rows: stats.filtered,
        number_unselected_rows: 0,
        load_bytes: stats.bytes,
        load_time_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        two_phase_commit: "false".to_owned(),
        existing_job_status,
        warnings: warnings.to_vec(),
        error_url: None,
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
    warnings: &[String],
    existing_job_status: Option<String>,
    started: Instant,
) -> LoadResponse {
    let txn_id = handle.txn().0;
    fill_ext(ext, stats);
    let mut message = join_message(reason, warnings, &stats.errors);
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
        warnings,
        existing_job_status,
        started,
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
            bytes: 8,
            errors: vec![RowError {
                line: 1,
                reason: "x".repeat(64 * 1024),
            }],
        };
        let response = abort_response(
            &manager,
            handle,
            &mut ext,
            "big-summary",
            LoadStatus::Fail,
            "load failed",
            &stats,
            &[],
            None,
            Instant::now(),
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
