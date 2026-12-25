//! Routine Load metadata models, Decision-A JSON encoding, and MetaStore helpers.
//!
//! Values written to `l/rl/job/{job_id}` and `l/rl/prog/{job_id}/{partition}`
//! follow Decision A (`format_version` as the first field, compact JSON, fixed
//! field order, no `Option`/`null`, `deny_unknown_fields`).

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, IdSequence, KeyRange, MetaError, MetaOp, MetaStore, ReadOptions,
    routine_load_job_key, routine_load_job_name_key, routine_load_job_prefix,
    routine_load_progress_key, routine_load_progress_prefix,
};
use ferrolap_common::{DbId, Error, ErrorKind, Result, TableId};
use serde::{Deserialize, Serialize};

/// Current wire format version for Routine Load metadata values.
pub const ROUTINE_LOAD_FORMAT_VERSION: u32 = 1;

/// Default `max_batch_interval` in milliseconds (10s, per data-ingestion §11.3).
pub const DEFAULT_MAX_BATCH_INTERVAL_MS: u64 = 10_000;
/// Default `max_batch_rows` per Routine Load task.
pub const DEFAULT_MAX_BATCH_ROWS: u64 = 200_000;
/// Default `max_batch_bytes` per Routine Load task (100 MiB).
pub const DEFAULT_MAX_BATCH_BYTES: u64 = 100 * 1024 * 1024;
/// Default `max_filter_ratio` in ppm for Routine Load (1.0 = 1_000_000 ppm, per §11.4).
pub const DEFAULT_ROUTINE_LOAD_FILTER_RATIO_PPM: u64 = 1_000_000;
/// Default `max_error_number` for Routine Load (0, per §11.4).
pub const DEFAULT_MAX_ERROR_NUMBER: u64 = 0;

/// Lifecycle state of a Routine Load job.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RoutineLoadState {
    /// Actively scheduled and polling Kafka.
    Running,
    /// Paused manually or automatically due to out-of-range offset / data quality.
    Paused,
    /// Permanently stopped; cannot be resumed.
    Stopped,
}

impl RoutineLoadState {
    /// Display string used by `SHOW ROUTINE LOAD`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "RUNNING",
            Self::Paused => "PAUSED",
            Self::Stopped => "STOPPED",
        }
    }
}

/// Payload format of Kafka messages in Phase 1 Routine Load.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RoutineLoadFormat {
    /// One CSV record per Kafka message.
    Csv,
    /// One JSON object per Kafka message.
    Json,
}

impl RoutineLoadFormat {
    /// Display string used by `SHOW ROUTINE LOAD`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Json => "json",
        }
    }
}

/// Persistent metadata stored at `l/rl/job/{job_id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutineLoadJob {
    /// Wire format version (must be [`ROUTINE_LOAD_FORMAT_VERSION`]).
    pub format_version: u32,
    /// Unique job identifier allocated from `IdSequence::RlJob`.
    pub job_id: u64,
    /// Owning database id.
    pub db_id: u64,
    /// Job name within `db_id`.
    pub name: String,
    /// Target table id.
    pub table_id: u64,
    /// Current lifecycle state.
    pub state: RoutineLoadState,
    /// Monotonically increasing fencing epoch incremented on state transitions.
    pub epoch: u64,
    /// Kafka topic name.
    pub topic: String,
    /// Comma-separated Kafka broker addresses (`host:port`).
    pub brokers: String,
    /// Explicit partition filter (empty means all topic partitions).
    pub partitions: Vec<i32>,
    /// Payload format (CSV or JSON).
    pub format: RoutineLoadFormat,
    /// Raw CSV column separator string (e.g. `,`, `\t`).
    pub column_separator: String,
    /// Ordered column mapping list (empty means table column order).
    pub columns: Vec<String>,
    /// Whether strict conversion mode is enabled.
    pub strict_mode: bool,
    /// Maximum filtered row ratio in parts per million (0..=1_000_000).
    pub max_filter_ratio_ppm: u64,
    /// Maximum error rows allowed before pausing the job.
    pub max_error_number: u64,
    /// Batch polling time budget in milliseconds.
    pub max_batch_interval_ms: u64,
    /// Maximum rows per task batch.
    pub max_batch_rows: u64,
    /// Maximum payload bytes per task batch.
    pub max_batch_bytes: u64,
    /// Referenced Secret name (empty when none; never stores plaintext credentials).
    pub secret_name: String,
    /// Job creation timestamp in Unix milliseconds.
    pub created_at_ms: u64,
    /// Pause timestamp in Unix milliseconds (0 when not paused).
    pub paused_at_ms: u64,
    /// Human-readable reason for the latest pause/stop (empty when none).
    pub reason: String,
}

impl RoutineLoadJob {
    /// Encode as compact JSON bytes per Decision A.
    pub fn encode(&self) -> Result<Bytes> {
        if self.format_version != ROUTINE_LOAD_FORMAT_VERSION {
            return Err(Error::internal(format!(
                "unsupported routine load job format_version {}",
                self.format_version
            )));
        }
        let raw = serde_json::to_vec(self)
            .map_err(|e| Error::internal(format!("encode RoutineLoadJob failed: {e}")))?;
        Ok(Bytes::from(raw))
    }

    /// Decode and validate Decision-A JSON bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let job: Self = serde_json::from_slice(bytes)
            .map_err(|e| Error::internal(format!("decode RoutineLoadJob failed: {e}")))?;
        if job.format_version != ROUTINE_LOAD_FORMAT_VERSION {
            return Err(Error::internal(format!(
                "unknown RoutineLoadJob format_version {}",
                job.format_version
            )));
        }
        Ok(job)
    }

    /// Return the optional Secret reference name.
    pub fn secret_ref(&self) -> Option<&str> {
        if self.secret_name.is_empty() {
            None
        } else {
            Some(self.secret_name.as_str())
        }
    }

    /// Owning database id wrapper.
    pub fn db(&self) -> DbId {
        DbId(self.db_id)
    }

    /// Target table id wrapper.
    pub fn table(&self) -> TableId {
        TableId(self.table_id)
    }
}

/// Persistent per-partition offset progress stored at `l/rl/prog/{job_id}/{partition}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutineLoadProgress {
    /// Wire format version (must be [`ROUTINE_LOAD_FORMAT_VERSION`]).
    pub format_version: u32,
    /// Next Kafka offset to read (`last_end_offset + 1`).
    pub next_offset: i64,
    /// Inclusive end offset of the last committed batch (`-1` if none committed yet).
    pub last_end_offset: i64,
    /// Update timestamp in Unix milliseconds.
    pub updated_at_ms: u64,
}

impl RoutineLoadProgress {
    /// Build a progress record for a committed batch ending at `end_offset`.
    pub fn committed(end_offset: i64, updated_at_ms: u64) -> Self {
        Self {
            format_version: ROUTINE_LOAD_FORMAT_VERSION,
            next_offset: end_offset.saturating_add(1),
            last_end_offset: end_offset,
            updated_at_ms,
        }
    }

    /// Encode as compact JSON bytes per Decision A.
    pub fn encode(&self) -> Result<Bytes> {
        if self.format_version != ROUTINE_LOAD_FORMAT_VERSION {
            return Err(Error::internal(format!(
                "unsupported routine load progress format_version {}",
                self.format_version
            )));
        }
        let raw = serde_json::to_vec(self)
            .map_err(|e| Error::internal(format!("encode RoutineLoadProgress failed: {e}")))?;
        Ok(Bytes::from(raw))
    }

    /// Decode and validate Decision-A JSON bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let prog: Self = serde_json::from_slice(bytes)
            .map_err(|e| Error::internal(format!("decode RoutineLoadProgress failed: {e}")))?;
        if prog.format_version != ROUTINE_LOAD_FORMAT_VERSION {
            return Err(Error::internal(format!(
                "unknown RoutineLoadProgress format_version {}",
                prog.format_version
            )));
        }
        Ok(prog)
    }
}

/// Name-index payload stored at `l/rl/jobn/{db_id}/{name}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RoutineLoadJobNameRecord {
    format_version: u32,
    job_id: u64,
}

impl RoutineLoadJobNameRecord {
    fn encode(&self) -> Result<Bytes> {
        let raw = serde_json::to_vec(self)
            .map_err(|e| Error::internal(format!("encode RoutineLoadJobNameRecord failed: {e}")))?;
        Ok(Bytes::from(raw))
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let rec: Self = serde_json::from_slice(bytes)
            .map_err(|e| Error::internal(format!("decode RoutineLoadJobNameRecord failed: {e}")))?;
        if rec.format_version != ROUTINE_LOAD_FORMAT_VERSION {
            return Err(Error::internal(format!(
                "unknown RoutineLoadJobNameRecord format_version {}",
                rec.format_version
            )));
        }
        Ok(rec)
    }
}

/// Current wall-clock timestamp in Unix milliseconds.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Convert a [`MetaError`] into a [`ferrolap_common::Error`].
pub(crate) fn map_meta_error(error: MetaError) -> Error {
    match error {
        MetaError::Timeout => Error::new(ErrorKind::Timeout, "metadata store timed out"),
        MetaError::Unavailable => Error::internal("metadata store unavailable"),
        MetaError::TooLarge { limit, actual } => Error::invalid_argument(format!(
            "metadata limit exceeded ({limit:?}): actual {actual}"
        )),
        MetaError::LeaseNotFound(id) => Error::internal(format!("lease {id:?} not found")),
        MetaError::OutcomeUnknown => Error::internal("metadata write outcome is unknown"),
        MetaError::Unsupported(msg) => Error::unsupported(msg),
        MetaError::Internal(msg) => Error::internal(msg),
    }
}

/// Persist a new Routine Load job atomically, allocating its `job_id` from
/// `IdSequence::RlJob` and claiming `l/rl/jobn/{db_id}/{name}`.
pub async fn create_routine_load_job(
    meta: &dyn MetaStore,
    mut job: RoutineLoadJob,
) -> Result<RoutineLoadJob> {
    let ids = meta
        .next_id(IdSequence::RlJob, 1)
        .await
        .map_err(map_meta_error)?;
    job.job_id = ids.start;
    job.format_version = ROUTINE_LOAD_FORMAT_VERSION;
    if job.created_at_ms == 0 {
        job.created_at_ms = now_ms();
    }

    let name_key = routine_load_job_name_key(job.db(), &job.name);
    let job_key = routine_load_job_key(job.job_id);
    let job_bytes = job.encode()?;
    let name_bytes = RoutineLoadJobNameRecord {
        format_version: ROUTINE_LOAD_FORMAT_VERSION,
        job_id: job.job_id,
    }
    .encode()?;

    let outcome = meta
        .write_batch(vec![
            MetaOp::Expect {
                key: name_key.clone(),
                expected: None,
            },
            MetaOp::Expect {
                key: job_key.clone(),
                expected: None,
            },
            MetaOp::Put {
                key: name_key,
                value: name_bytes,
            },
            MetaOp::Put {
                key: job_key,
                value: job_bytes,
            },
        ])
        .await
        .map_err(map_meta_error)?;

    match outcome {
        BatchOutcome::Applied { .. } => Ok(job),
        BatchOutcome::Conflict { .. } => Err(Error::new(
            ErrorKind::Conflict,
            format!("routine load job '{}' already exists", job.name),
        )),
    }
}

/// Load a Routine Load job along with its raw MetaStore bytes for CAS `Expect`.
pub async fn load_routine_load_job_raw(
    meta: &dyn MetaStore,
    job_id: u64,
) -> Result<Option<(RoutineLoadJob, Bytes)>> {
    let key = routine_load_job_key(job_id);
    let Some(raw) = meta
        .get(key.as_slice(), ReadOptions::default())
        .await
        .map_err(map_meta_error)?
    else {
        return Ok(None);
    };
    let job = RoutineLoadJob::decode(&raw)?;
    Ok(Some((job, raw)))
}

/// Look up a Routine Load job by `(db_id, name)`.
pub async fn find_routine_load_job_by_name(
    meta: &dyn MetaStore,
    db: DbId,
    name: &str,
) -> Result<Option<(RoutineLoadJob, Bytes)>> {
    let name_key = routine_load_job_name_key(db, name);
    let Some(raw_idx) = meta
        .get(name_key.as_slice(), ReadOptions::default())
        .await
        .map_err(map_meta_error)?
    else {
        return Ok(None);
    };
    let idx = RoutineLoadJobNameRecord::decode(&raw_idx)?;
    load_routine_load_job_raw(meta, idx.job_id).await
}

/// List all Routine Load jobs, optionally filtered by database id.
pub async fn list_routine_load_jobs(
    meta: &dyn MetaStore,
    db_filter: Option<DbId>,
) -> Result<Vec<RoutineLoadJob>> {
    let range = KeyRange::prefix(routine_load_job_prefix());
    let mut cursor = None;
    let mut jobs = Vec::new();
    loop {
        let page = meta
            .list(range.clone(), 256, cursor, ReadOptions::default())
            .await
            .map_err(map_meta_error)?;
        for (_, value) in page.pairs {
            let job = RoutineLoadJob::decode(&value)?;
            if db_filter.is_none_or(|db| job.db() == db) {
                jobs.push(job);
            }
        }
        if page.next.is_none() {
            break;
        }
        cursor = page.next;
    }
    jobs.sort_by_key(|j| j.job_id);
    Ok(jobs)
}

/// Read all persisted partition progress records for `job_id`.
pub async fn list_routine_load_progress(
    meta: &dyn MetaStore,
    job_id: u64,
) -> Result<BTreeMap<i32, RoutineLoadProgress>> {
    let prefix = routine_load_progress_prefix(job_id);
    let range = KeyRange::prefix(&prefix);
    let mut cursor = None;
    let mut out = BTreeMap::new();
    loop {
        let page = meta
            .list(range.clone(), 256, cursor, ReadOptions::default())
            .await
            .map_err(map_meta_error)?;
        for (key, value) in page.pairs {
            let suffix = key
                .as_slice()
                .strip_prefix(prefix.as_slice())
                .ok_or_else(|| Error::internal("routine load progress key did not match prefix"))?;
            let part_bytes: [u8; 4] = suffix.try_into().map_err(|_| {
                Error::internal("routine load progress key has invalid partition suffix length")
            })?;
            let partition = i32::from_be_bytes(part_bytes);
            out.insert(partition, RoutineLoadProgress::decode(&value)?);
        }
        if page.next.is_none() {
            break;
        }
        cursor = page.next;
    }
    Ok(out)
}

/// Read a single partition's progress and raw MetaStore bytes for CAS `Expect`.
pub async fn load_partition_progress_raw(
    meta: &dyn MetaStore,
    job_id: u64,
    partition: i32,
) -> Result<Option<(RoutineLoadProgress, Bytes)>> {
    let key = routine_load_progress_key(job_id, partition);
    let Some(raw) = meta
        .get(key.as_slice(), ReadOptions::default())
        .await
        .map_err(map_meta_error)?
    else {
        return Ok(None);
    };
    let prog = RoutineLoadProgress::decode(&raw)?;
    Ok(Some((prog, raw)))
}

/// Atomically transition a job's state using CAS on its raw bytes and incrementing `epoch`.
pub async fn transition_routine_load_job(
    meta: &dyn MetaStore,
    job_id: u64,
    target: RoutineLoadState,
    reason: String,
) -> Result<RoutineLoadJob> {
    let Some((mut job, raw)) = load_routine_load_job_raw(meta, job_id).await? else {
        return Err(Error::invalid_argument(format!(
            "routine load job {job_id} not found"
        )));
    };
    validate_transition(job.state, target)?;
    job.state = target;
    job.epoch = job.epoch.saturating_add(1);
    match target {
        RoutineLoadState::Paused => {
            job.paused_at_ms = now_ms();
            job.reason = reason;
        }
        RoutineLoadState::Running => {
            job.paused_at_ms = 0;
            job.reason = reason;
        }
        RoutineLoadState::Stopped => {
            job.reason = reason;
        }
    }
    let key = routine_load_job_key(job.job_id);
    let updated = job.encode()?;
    let outcome = meta
        .write_batch(vec![
            MetaOp::Expect {
                key: key.clone(),
                expected: Some(raw),
            },
            MetaOp::Put {
                key,
                value: updated,
            },
        ])
        .await
        .map_err(map_meta_error)?;
    match outcome {
        BatchOutcome::Applied { .. } => Ok(job),
        BatchOutcome::Conflict { .. } => Err(Error::new(
            ErrorKind::Conflict,
            format!("routine load job '{}' changed concurrently", job.name),
        )),
    }
}

fn validate_transition(from: RoutineLoadState, to: RoutineLoadState) -> Result<()> {
    match (from, to) {
        (RoutineLoadState::Stopped, RoutineLoadState::Running | RoutineLoadState::Paused) => Err(
            Error::invalid_argument("cannot pause or resume a STOPPED routine load job"),
        ),
        _ => Ok(()),
    }
}
