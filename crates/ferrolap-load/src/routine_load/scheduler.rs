//! Routine Load task scheduler, concurrency admission, and Exactly-Once commit pipeline.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use ferrolap_catalog::{
    AbortReason, BeginTxn, CommittedVersion, MetaExpect, MetaStore, MetaWrite, TableMeta, TxnKind,
    TxnManager, routine_load_job_key, routine_load_progress_key,
};
use ferrolap_common::{Error, ErrorKind, LoadJob, LoadPhase, LoadStatus, OpsMetrics, Result};
use ferrolap_storage_api::{CommitOutcome, Committer, TableHandle, WriteOptions, WriteSource};
use futures::future::BoxFuture;
use tokio::sync::Semaphore;

use crate::column_name_matches;
use crate::convert::{convert_chunk, ratio_exceeded};
use crate::csv::{CsvDialect, CsvParser, CsvRow};
use crate::ensure_stream_load_allowed;
use crate::ext::LoadTxnExt;
use crate::json::JsonParser;
use crate::options::{ColumnBinding, JsonMode, unescape};
use crate::routine_load::consumer::{KafkaConsumerSource, KafkaRecord};
use crate::routine_load::model::{
    RoutineLoadFormat, RoutineLoadJob, RoutineLoadProgress, RoutineLoadState,
    load_partition_progress_raw, load_routine_load_job_raw, now_ms, transition_routine_load_job,
};

/// Test / fault-injection hook invoked at a task lifecycle boundary.
pub type TaskHook = Arc<dyn Fn() -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// Optional fault-injection hooks used by Exactly-Once and zombie-task tests.
#[derive(Clone, Default)]
pub struct TaskHooks {
    /// Invoked after writing batches to `TableWriter` and before `writer.finish()`.
    pub after_write: Option<TaskHook>,
    /// Invoked after `writer.finish()` and before `Committer::commit`.
    pub before_commit: Option<TaskHook>,
}

/// Outcome of a single Routine Load task execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskOutcome {
    /// Job was not in `RUNNING` state (or deleted); nothing executed.
    SkippedNotRunning,
    /// No new committed Kafka records were available in this poll window.
    Idle,
    /// Batch committed atomically together with updated `l/rl/prog/` offsets.
    Committed {
        /// Transaction id committed.
        txn_id: u64,
        /// Rows written to the target table.
        loaded_rows: u64,
        /// Rows filtered due to decode/conversion errors (within threshold).
        filtered_rows: u64,
        /// Raw payload bytes consumed.
        bytes: u64,
        /// New `next_offset` (`end_offset + 1`) per committed partition.
        committed_next_offsets: BTreeMap<i32, i64>,
    },
    /// Commit failed `Expect` (zombie task or concurrent state/epoch change) and aborted.
    ConflictAborted,
    /// Job automatically transitioned to `PAUSED` (offset out of range or data quality).
    Paused {
        /// Human-readable pause reason recorded on the job.
        reason: String,
    },
}

/// Dependencies required to execute one Routine Load task.
pub struct RoutineLoadTaskEnv<'a> {
    /// Metadata store holding `l/rl/job/` and `l/rl/prog/`.
    pub meta: &'a dyn MetaStore,
    /// Transaction manager.
    pub transactions: &'a dyn TxnManager,
    /// Target table metadata.
    pub table: &'a TableMeta,
    /// Target table handle for opening a `TableWriter`.
    pub table_handle: Arc<dyn TableHandle>,
    /// Atomic committer.
    pub committer: &'a dyn Committer,
    /// Kafka consumer source (`MockKafkaConsumer` or `RdkafkaConsumerSource`).
    pub consumer: &'a dyn KafkaConsumerSource,
    /// Optional operational metrics sink (`job_kind="routine"`).
    pub ops: Option<&'a OpsMetrics>,
    /// Transaction timeout.
    pub txn_timeout: Duration,
    /// Optional fault-injection hooks (tests).
    pub hooks: TaskHooks,
}

/// Concurrency-bounded scheduler for Routine Load background tasks.
///
/// Uses a dedicated semaphore (`[server] max_concurrent_background_loads`),
/// independent of synchronous `max_concurrent_loads`.
pub struct RoutineLoadScheduler {
    slots: Arc<Semaphore>,
    max_concurrent: usize,
    task_seq: AtomicU64,
}

impl RoutineLoadScheduler {
    /// Create a scheduler with `max_concurrent_background_loads` slots.
    pub fn new(max_concurrent_background_loads: usize) -> Self {
        let cap = max_concurrent_background_loads.max(1);
        Self {
            slots: Arc::new(Semaphore::new(cap)),
            max_concurrent: cap,
            task_seq: AtomicU64::new(1),
        }
    }

    /// Create a scheduler sharing an existing background-load semaphore.
    pub fn with_semaphore(slots: Arc<Semaphore>, max_concurrent: usize) -> Self {
        Self {
            slots,
            max_concurrent,
            task_seq: AtomicU64::new(1),
        }
    }

    /// Configured background concurrency ceiling.
    pub fn max_concurrent(&self) -> usize {
        self.max_concurrent
    }

    /// Available background load slots right now.
    pub fn available_slots(&self) -> usize {
        self.slots.available_permits()
    }

    /// Execute one Routine Load task for `job_id`.
    ///
    /// Acquires a background load slot without blocking; returns
    /// `ErrorKind::ResourceExhausted` when all background slots are busy.
    pub async fn run_task_once(
        &self,
        job_id: u64,
        env: &RoutineLoadTaskEnv<'_>,
    ) -> Result<TaskOutcome> {
        let Ok(_permit) = Arc::clone(&self.slots).try_acquire_owned() else {
            if let Some(ops) = env.ops {
                ops.record_load_request(LoadJob::Routine, LoadStatus::ResourceExhausted);
            }
            return Err(Error::new(
                ErrorKind::ResourceExhausted,
                "server.max_concurrent_background_loads is full",
            ));
        };

        let seq = self.task_seq.fetch_add(1, Ordering::Relaxed);
        if let Some(ops) = env.ops {
            ops.load_started(LoadJob::Routine);
        }
        let result = run_task_inner(job_id, seq, env).await;
        if let Some(ops) = env.ops {
            ops.load_finished(LoadJob::Routine);
        }
        result
    }
}

async fn run_task_inner(
    job_id: u64,
    seq: u64,
    env: &RoutineLoadTaskEnv<'_>,
) -> Result<TaskOutcome> {
    ensure_stream_load_allowed(env.table)?;

    let Some((job, job_raw)) = load_routine_load_job_raw(env.meta, job_id).await? else {
        return Ok(TaskOutcome::SkippedNotRunning);
    };
    if job.state != RoutineLoadState::Running {
        return Ok(TaskOutcome::SkippedNotRunning);
    }

    let read_started = Instant::now();
    let watermarks = match env.consumer.fetch_metadata(&job.topic).await {
        Ok(w) => w,
        Err(err) => {
            if let Some(ops) = env.ops {
                ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
            }
            return Err(err);
        }
    };

    // Respect MetaStore::limits() batch op cap: each partition adds 1 Expect + 1 Put,
    // plus fixed overhead for table head, txn record, label, and job epoch Expect.
    let max_batch_ops = env.meta.limits().max_batch_ops;
    let max_partitions = max_batch_ops.saturating_sub(32) / 2;

    let mut selected = Vec::new();
    for wm in watermarks {
        if !job.partitions.is_empty() && !job.partitions.contains(&wm.partition) {
            continue;
        }
        selected.push(wm);
        if selected.len() >= max_partitions {
            break;
        }
    }
    if selected.is_empty() {
        return Ok(TaskOutcome::Idle);
    }

    // Read persisted progress per partition and validate against Kafka low_offset.
    let mut assignments = Vec::with_capacity(selected.len());
    let mut expected_progress: BTreeMap<i32, Option<Bytes>> = BTreeMap::new();
    for wm in &selected {
        let existing = load_partition_progress_raw(env.meta, job.job_id, wm.partition).await?;
        let (start_offset, expected_raw) = match existing {
            Some((prog, raw)) => (prog.next_offset, Some(raw)),
            None => (wm.low_offset, None),
        };
        if start_offset < wm.low_offset {
            let reason = format!(
                "partition {} offset {} is out of range (Kafka low_offset is {})",
                wm.partition, start_offset, wm.low_offset
            );
            let _ = transition_routine_load_job(
                env.meta,
                job.job_id,
                RoutineLoadState::Paused,
                reason.clone(),
            )
            .await;
            if let Some(ops) = env.ops {
                ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
            }
            return Ok(TaskOutcome::Paused { reason });
        }
        assignments.push((wm.partition, start_offset));
        expected_progress.insert(wm.partition, expected_raw);
    }

    let max_rows = usize::try_from(job.max_batch_rows).unwrap_or(usize::MAX);
    let max_bytes = usize::try_from(job.max_batch_bytes).unwrap_or(usize::MAX);
    let max_wait = Duration::from_millis(job.max_batch_interval_ms);
    let records = match env
        .consumer
        .assign_and_poll(&assignments, max_rows, max_bytes, max_wait)
        .await
    {
        Ok(r) => r,
        Err(err) => {
            if let Some(ops) = env.ops {
                ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
            }
            return Err(err);
        }
    };
    let read_elapsed = read_started.elapsed();
    if let Some(ops) = env.ops {
        ops.record_load_phase(LoadJob::Routine, LoadPhase::Read, read_elapsed);
    }

    if records.is_empty() {
        return Ok(TaskOutcome::Idle);
    }

    let binding = build_column_binding(&job.columns, env.table)?;
    let mut end_offsets: BTreeMap<i32, i64> = BTreeMap::new();
    let mut raw_bytes: u64 = 0;
    for rec in &records {
        raw_bytes = raw_bytes.saturating_add(rec.payload.len() as u64);
        end_offsets
            .entry(rec.partition)
            .and_modify(|e| {
                if rec.offset > *e {
                    *e = rec.offset;
                }
            })
            .or_insert(rec.offset);
    }

    let label = format!("rl_{}_{}_{}", job.job_id, job.epoch, seq);
    let mut ext = LoadTxnExt::begin("routine_load", "", "", Vec::new());
    ext.job_id = job.job_id;
    ext.job_epoch = job.epoch;

    let handle = env
        .transactions
        .begin(BeginTxn {
            db: job.db(),
            tables: vec![env.table.id],
            kind: TxnKind::RoutineLoad,
            label: Some(label),
            timeout: env.txn_timeout,
            ext: ext.encode(),
        })
        .await?;

    let write_started = Instant::now();
    let (decoded_rows, parse_errors) = decode_kafka_records(&job, env.table, &binding, &records)?;
    let mut rows = decoded_rows;
    let chunk = convert_chunk(
        &mut rows,
        env.table,
        &binding,
        job.strict_mode,
        job.max_filter_ratio_ppm,
        parse_errors,
        0,
        16,
    )?;
    let loaded_rows = chunk.loaded;
    let filtered_rows = parse_errors.saturating_add(chunk.filtered);
    let total_rows = loaded_rows.saturating_add(filtered_rows);

    let quality_exceeded = filtered_rows > job.max_error_number
        || chunk.ratio_exceeded
        || ratio_exceeded(filtered_rows, loaded_rows, job.max_filter_ratio_ppm);

    if quality_exceeded {
        let _ = env
            .transactions
            .abort(
                handle,
                AbortReason {
                    message: "filter ratio".to_owned(),
                },
            )
            .await;
        let reason = format!(
            "data quality threshold exceeded: error_rows={filtered_rows} (max_error_number={}), loaded_rows={loaded_rows} (max_filter_ratio_ppm={})",
            job.max_error_number, job.max_filter_ratio_ppm
        );
        let _ = transition_routine_load_job(
            env.meta,
            job.job_id,
            RoutineLoadState::Paused,
            reason.clone(),
        )
        .await;
        if let Some(ops) = env.ops {
            ops.record_load_phase(LoadJob::Routine, LoadPhase::Write, write_started.elapsed());
            ops.add_load_volume(LoadJob::Routine, total_rows, filtered_rows, 0, raw_bytes);
            ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
        }
        return Ok(TaskOutcome::Paused { reason });
    }

    let mut writer = match env
        .table_handle
        .writer(
            handle.txn(),
            WriteOptions {
                expected_schema_version: env.table.schema_version,
                source: WriteSource::RoutineLoad,
                memory_quota: None,
                deadline: Some(Instant::now() + env.txn_timeout),
            },
        )
        .await
    {
        Ok(w) => w,
        Err(err) => {
            let _ = env
                .transactions
                .abort(
                    handle,
                    AbortReason {
                        message: "internal".to_owned(),
                    },
                )
                .await;
            if let Some(ops) = env.ops {
                ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
            }
            return Err(err);
        }
    };

    if let Some(batch) = chunk.batch
        && let Err(err) = writer.write(batch).await
    {
        let _ = env
            .transactions
            .abort(
                handle,
                AbortReason {
                    message: "internal".to_owned(),
                },
            )
            .await;
        if let Some(ops) = env.ops {
            ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
        }
        return Err(err);
    }

    if let Some(hook) = &env.hooks.after_write
        && let Err(err) = hook().await
    {
        let _ = env
            .transactions
            .abort(
                handle,
                AbortReason {
                    message: "internal".to_owned(),
                },
            )
            .await;
        if let Some(ops) = env.ops {
            ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
        }
        return Err(err);
    }

    let pending = match writer.finish().await {
        Ok(p) => p,
        Err(err) => {
            let _ = env
                .transactions
                .abort(
                    handle,
                    AbortReason {
                        message: "internal".to_owned(),
                    },
                )
                .await;
            if let Some(ops) = env.ops {
                ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
            }
            return Err(err);
        }
    };
    let write_elapsed = write_started.elapsed();
    if let Some(ops) = env.ops {
        ops.record_load_phase(LoadJob::Routine, LoadPhase::Write, write_elapsed);
    }

    if let Some(hook) = &env.hooks.before_commit
        && let Err(err) = hook().await
    {
        let _ = env
            .transactions
            .abort(
                handle,
                AbortReason {
                    message: "internal".to_owned(),
                },
            )
            .await;
        if let Some(ops) = env.ops {
            ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
        }
        return Err(err);
    }

    ext.number_total_rows = total_rows;
    ext.number_loaded_rows = loaded_rows;
    ext.number_filtered_rows = filtered_rows;
    ext.load_bytes = raw_bytes;

    let commit_started = Instant::now();
    let mut extras = match env
        .transactions
        .commit_extras_with_ext(&handle, ext.encode())
    {
        Ok(e) => e,
        Err(err) => {
            let _ = env
                .transactions
                .abort(
                    handle,
                    AbortReason {
                        message: "internal".to_owned(),
                    },
                )
                .await;
            if let Some(ops) = env.ops {
                ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
            }
            return Err(err);
        }
    };

    // Fencing precondition: job must still have the exact epoch & state we read.
    extras.expects.push(MetaExpect {
        key: routine_load_job_key(job.job_id),
        expected: Some(job_raw),
    });

    let ts = now_ms();
    let mut committed_next_offsets = BTreeMap::new();
    for (&partition, &end_offset) in &end_offsets {
        let prog_key = routine_load_progress_key(job.job_id, partition);
        let expected_raw = expected_progress.get(&partition).cloned().flatten();
        extras.expects.push(MetaExpect {
            key: prog_key.clone(),
            expected: expected_raw,
        });
        let next_prog = RoutineLoadProgress::committed(end_offset, ts);
        committed_next_offsets.insert(partition, next_prog.next_offset);
        extras.writes.push(MetaWrite::Put {
            key: prog_key,
            value: next_prog.encode()?,
        });
    }

    let outcome = env.committer.commit(env.table.id, pending, extras).await;
    let commit_elapsed = commit_started.elapsed();
    if let Some(ops) = env.ops {
        ops.record_load_phase(LoadJob::Routine, LoadPhase::Commit, commit_elapsed);
    }

    match outcome {
        Ok(CommitOutcome::Committed(result)) => {
            let txn_id = handle.txn().0;
            env.transactions
                .on_committed(handle, &CommittedVersion::from(&result));
            if let Some(ops) = env.ops {
                ops.add_load_volume(LoadJob::Routine, total_rows, filtered_rows, 0, raw_bytes);
                ops.record_load_request(LoadJob::Routine, LoadStatus::Success);
            }
            Ok(TaskOutcome::Committed {
                txn_id,
                loaded_rows,
                filtered_rows,
                bytes: raw_bytes,
                committed_next_offsets,
            })
        }
        Ok(CommitOutcome::PreconditionFailed { .. }) => {
            let _ = env
                .transactions
                .abort(
                    handle,
                    AbortReason {
                        message: "conflict".to_owned(),
                    },
                )
                .await;
            if let Some(ops) = env.ops {
                ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
            }
            Ok(TaskOutcome::ConflictAborted)
        }
        Err(err) => {
            let _ = env
                .transactions
                .abort(
                    handle,
                    AbortReason {
                        message: "internal".to_owned(),
                    },
                )
                .await;
            if let Some(ops) = env.ops {
                ops.record_load_request(LoadJob::Routine, LoadStatus::Fail);
            }
            Err(err)
        }
    }
}

/// Build a [`ColumnBinding`] for a Routine Load job's ordered `columns` list.
pub fn build_column_binding(columns: &[String], table: &TableMeta) -> Result<ColumnBinding> {
    if columns.is_empty() {
        return Ok(ColumnBinding {
            sources: (0..table.columns.len()).map(Some).collect(),
            expected_fields: table.columns.len(),
        });
    }
    let mut sources = vec![None; table.columns.len()];
    for (idx, col_name) in columns.iter().enumerate() {
        let Some(table_idx) = table
            .columns
            .iter()
            .position(|c| column_name_matches(col_name, &c.name))
        else {
            return Err(Error::invalid_argument(format!(
                "routine load column '{col_name}' does not exist in table '{}'",
                table.name
            )));
        };
        if sources[table_idx].is_some() {
            return Err(Error::invalid_argument(format!(
                "routine load column '{}' is listed more than once",
                table.columns[table_idx].name
            )));
        }
        sources[table_idx] = Some(idx);
    }
    Ok(ColumnBinding {
        sources,
        expected_fields: columns.len(),
    })
}

fn decode_kafka_records(
    job: &RoutineLoadJob,
    table: &TableMeta,
    binding: &ColumnBinding,
    records: &[KafkaRecord],
) -> Result<(Vec<CsvRow>, u64)> {
    let mut out = Vec::with_capacity(records.len());
    let mut parse_errors: u64 = 0;
    match job.format {
        RoutineLoadFormat::Csv => {
            let sep = unescape(&job.column_separator)?;
            let dialect = CsvDialect {
                separator: sep,
                delimiter: b"\n".to_vec(),
                enclose: None,
                escape: None,
                skip_rows: 0,
            };
            for rec in records {
                let mut parser = CsvParser::new(dialect.clone())?;
                let mut buf = rec.payload.clone();
                while buf.last() == Some(&b'\n') || buf.last() == Some(&b'\r') {
                    buf.pop();
                }
                buf.push(b'\n');
                out.append(&mut parser.push(&buf));
                out.append(&mut parser.finish());
            }
        }
        RoutineLoadFormat::Json => {
            for rec in records {
                let mut parser = JsonParser::new(JsonMode::Lines, table, binding);
                let mut buf = rec.payload.clone();
                buf.push(b'\n');
                match parser.push(&buf) {
                    Ok(mut rows) => {
                        out.append(&mut rows);
                        match parser.finish() {
                            Ok(mut tail) => out.append(&mut tail),
                            Err(_) => parse_errors = parse_errors.saturating_add(1),
                        }
                    }
                    Err(_) => parse_errors = parse_errors.saturating_add(1),
                }
            }
        }
    }
    Ok((out, parse_errors))
}
