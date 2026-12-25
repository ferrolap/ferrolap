use std::any::Any;
use std::sync::{Arc, Mutex, PoisonError};

use ferrolap_catalog::{
    AbortReason, BeginTxn, CatalogStore, MemMetaStore, MetaStore, MetaTxnManager, TxnHandle,
    TxnKind, TxnManager,
};
use ferrolap_common::{Error, ErrorKind, Result};
use ferrolap_protocol::QueryOutput;
use ferrolap_query::{QueryCatalog, QueryContext};
use ferrolap_storage_api::{
    CheckedCommitter, CommitOutcome, PendingCommit, TableWriter, WriteOptions, WriteSource,
    ensure_table_write,
};
use futures::FutureExt;
use sqlparser::ast::{Insert, TableObject};
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::background::Background;
use super::cleanup::CleanupSender;
use super::compaction::PostCommitWake;
use super::{EmbeddedSession, run_cancellable};

impl EmbeddedSession<'_> {
    pub(super) async fn insert(
        &self,
        insert: Insert,
        label: Option<String>,
        mut ctx: QueryContext,
    ) -> Result<QueryOutput> {
        if let Some(label) = label.as_deref() {
            ferrolap_sql::validate_insert_label(label)?;
        }
        let engine = self.engine;
        let current = self.state.database.lock().unwrap().clone();
        let variables = self.state.variables.lock().unwrap().clone();
        let TableObject::TableName(name) = &insert.table else {
            return Err(Error::unsupported(
                "INSERT requires a named target table in M2",
            ));
        };
        let (db, name) = match name.0.as_slice() {
            [name] => (current.as_deref(), name),
            [db, name] => (
                Some(db.as_ident().ok_or_else(invalid_target)?.value.as_str()),
                name,
            ),
            [catalog, _ns, _table] => {
                let catalog = catalog
                    .as_ident()
                    .map(|ident| ident.value.as_str())
                    .unwrap_or("");
                if engine
                    .catalog
                    .get_external_catalog(catalog)
                    .await?
                    .is_some()
                {
                    return Err(Error::unsupported(
                        "INSERT INTO an external catalog table is unsupported in M9",
                    ));
                }
                return Err(invalid_target());
            }
            _ => return Err(invalid_target()),
        };
        if let Some(db_name) = db
            && (db_name.contains(":::")
                || engine
                    .catalog
                    .get_external_catalog(db_name)
                    .await?
                    .is_some())
        {
            return Err(Error::unsupported(
                "INSERT INTO an external catalog table is unsupported in M9",
            ));
        }
        let db =
            db.ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?;
        let name = &name.as_ident().ok_or_else(invalid_target)?.value;
        let deadline = Instant::from_std(ctx.deadline.expect("statement deadline"));
        let cancel = ctx.cancel.clone();
        let in_memory = (engine.metadata.as_ref() as &dyn Any).is::<MemMetaStore>();

        let (table, mut transaction, deadline) = run_cancellable(cancel.clone(), deadline, async {
            let database = engine.database(db).await?;
            let table = engine
                .catalog
                .table_by_name(database.id, name)
                .await?
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::TableNotFound,
                        format!("table '{db}.{name}' not found"),
                    )
                })?;
            ensure_table_write(&table)?;
            let now = Instant::now();
            let timeout = deadline
                .saturating_duration_since(now)
                .min(engine.txn_timeout);
            let request = BeginTxn {
                db: database.id,
                tables: vec![table.id],
                kind: TxnKind::Insert,
                label,
                timeout,
                ext: Default::default(),
            };
            let transaction = if in_memory {
                InsertTransaction {
                    manager: engine.transactions.clone(),
                    handle: Some(engine.transactions.begin(request).await?),
                    writer: None,
                    cleanup: None,
                }
            } else {
                begin_detached(
                    &engine.background,
                    engine.transactions.clone(),
                    engine.cleanup.sender(),
                    request,
                )
                .await?
            };
            Ok((table, transaction, now + timeout))
        })
        .await?;

        ctx.deadline = Some(deadline.into_std());
        #[cfg(test)]
        let query_id = ctx.query_id;
        let result = run_cancellable(cancel.clone(), deadline, async {
            let handle = engine.format.open(&table, engine.objects.clone())?;
            let writer = handle
                .writer(
                    transaction.handle().txn(),
                    WriteOptions {
                        expected_schema_version: table.schema_version,
                        source: WriteSource::Insert,
                        memory_quota: None,
                        deadline: ctx.deadline,
                    },
                )
                .await;
            transaction.writer = Some(match writer {
                Ok(writer) => writer,
                Err(error) => {
                    // A storage engine that still rejects primary-key writes
                    // fails here, before the source is bound. A FILES()
                    // source that is itself rejected keeps its own error, as
                    // it does when the writer opens.
                    if let Some(source) = insert.source.as_deref()
                        && source_uses_files(source)
                        && let Err(files_error) = engine.executor.check_insert_files(&insert)
                    {
                        return Err(files_error);
                    }
                    return Err(error);
                }
            });
            Box::pin(engine.executor.stage_insert_with_variables(
                insert,
                ctx,
                current.as_deref(),
                QueryCatalog {
                    catalog: &engine.catalog,
                    metadata: engine.metadata.as_ref(),
                    format: engine.format.as_ref(),
                    objects: engine.objects.clone(),
                    parquet_scan: engine.parquet_scan,
                    snapshot_pins: Some(std::sync::Arc::clone(&engine.snapshot_pins)),
                },
                &table,
                &mut transaction.writer,
                variables,
            ))
            .await
        })
        .await;

        let result = match result {
            Ok(pending) if !in_memory => {
                // Persistent metadata may yield while publishing, so the publish
                // runs detached from this request and owns the transaction.
                let gate = Arc::new(PublishGate::default());
                engine.spawn_manifest_merge_loop();
                engine.spawn_compaction_loop();
                let task = engine.background.spawn(publish_detached(DetachedPublish {
                    committer: engine.committer.clone(),
                    table: table.id,
                    pending,
                    transaction,
                    gate: gate.clone(),
                    cancel: cancel.clone(),
                    deadline,
                    wake: engine.post_commit_wake(),
                }));
                return await_publish(cancel, deadline, &gate, task).await;
            }
            Ok(pending) => {
                let affected = pending.stats.rows;
                run_cancellable(cancel.clone(), deadline, async {
                    match engine
                        .committer
                        .commit_with_check(
                            table.id,
                            pending,
                            engine.transactions.commit_extras(transaction.handle()),
                            &|| {
                                #[cfg(test)]
                                {
                                    engine
                                        .insert_publish_count
                                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                    if let Some(hook) = &engine.before_insert_publish {
                                        hook(engine, query_id);
                                    }
                                }
                                if Instant::now() >= deadline {
                                    return Err(Error::new(
                                        ErrorKind::Timeout,
                                        "query execution timed out",
                                    ));
                                }
                                if cancel.is_cancelled() {
                                    return Err(Error::new(
                                        ErrorKind::Cancelled,
                                        "query cancelled",
                                    ));
                                }
                                Ok(())
                            },
                        )
                        .await?
                    {
                        CommitOutcome::Committed(committed) => {
                            let handle =
                                transaction.handle.take().expect("open INSERT transaction");
                            engine
                                .transactions
                                .on_committed(handle, &(&committed).into());
                            engine.schedule_manifest_merge(table.id);
                            engine.schedule_data_compaction(table.id);
                            Ok(QueryOutput::Affected {
                                rows: affected,
                                last_insert_id: None,
                                warnings: 0,
                            })
                        }
                        CommitOutcome::PreconditionFailed { .. } => {
                            Err(Error::conflict("INSERT precondition failed"))
                        }
                    }
                })
                .await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = &result {
            transaction.abort(error.message()).await?;
        }
        result
    }
}

/// Begin a persistent INSERT transaction outside the request future.
///
/// The begin batch may still apply after the request is cancelled or dropped.
/// The task then hands the transaction back through the channel, and whichever
/// side drops it last aborts it in `InsertTransaction::drop`.
async fn begin_detached(
    background: &Background,
    manager: Arc<MetaTxnManager<dyn MetaStore>>,
    cleanup: CleanupSender,
    request: BeginTxn,
) -> Result<InsertTransaction> {
    let (sender, receiver) = oneshot::channel();
    // The task ends early only when the engine shuts down; the receiver then
    // reports the begin task as stopped.
    drop(background.spawn(async move {
        let result = manager
            .begin(request)
            .await
            .map(|handle| InsertTransaction {
                manager: manager.clone(),
                handle: Some(handle),
                writer: None,
                cleanup: Some(cleanup),
            });
        let _ = sender.send(result);
        Ok(())
    }));
    receiver
        .await
        .map_err(|_| Error::internal("INSERT begin task stopped"))?
}

/// 让 KILL QUERY 与语句截止时间和持久化发布排好先后。
///
/// 与内存元数据路径相同，每次提交尝试都执行检查。检查通过即把闸门标为发布中；
/// 此后被取消或超时的请求不再提前返回，而是等待任务结果。某次尝试的元数据
/// 批次在表头 CAS 失败时什么也不发布，同一数据纪元的重试会再次检查，所以在
/// 那里看到的取消或截止时间会以 `Cancelled` 或 `Timeout` 结束 INSERT（与内存
/// 元数据路径经 `CheckedCommitter::commit_with_check` 的行为一致）。请求若在
/// 任何检查通过之前就停止等待，会关闭闸门，检查随之失败，什么也不发布。
#[derive(Default)]
struct PublishGate(Mutex<GateState>);

#[derive(Default)]
struct GateState {
    publishing: bool,
    closed: bool,
}

impl PublishGate {
    fn enter(&self, cancel: &CancellationToken, deadline: Instant) -> Result<()> {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if Instant::now() >= deadline {
            return Err(Error::new(ErrorKind::Timeout, "query execution timed out"));
        }
        if state.closed || cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
        }
        state.publishing = true;
        Ok(())
    }

    /// Return true when the gate closed before publishing started.
    fn close(&self) -> bool {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if state.publishing {
            return false;
        }
        state.closed = true;
        true
    }
}

struct DetachedPublish {
    committer: Arc<dyn CheckedCommitter>,
    table: ferrolap_common::TableId,
    pending: PendingCommit,
    transaction: InsertTransaction,
    gate: Arc<PublishGate>,
    cancel: CancellationToken,
    deadline: Instant,
    wake: PostCommitWake,
}

async fn publish_detached(job: DetachedPublish) -> Result<QueryOutput> {
    let DetachedPublish {
        committer,
        table,
        pending,
        mut transaction,
        gate,
        cancel,
        deadline,
        wake,
    } = job;
    let affected = pending.stats.rows;
    let manager = transaction.manager.clone();
    let result = match committer
        .commit_with_check(
            table,
            pending,
            manager.commit_extras(transaction.handle()),
            &|| gate.enter(&cancel, deadline),
        )
        .await
    {
        Ok(CommitOutcome::Committed(committed)) => {
            let handle = transaction.handle.take().expect("open INSERT transaction");
            manager.on_committed(handle, &(&committed).into());
            wake.schedule(table);
            Ok(QueryOutput::Affected {
                rows: affected,
                last_insert_id: None,
                warnings: 0,
            })
        }
        Ok(CommitOutcome::PreconditionFailed { .. }) => {
            Err(Error::conflict("INSERT precondition failed"))
        }
        Err(error) => Err(error),
    };
    if let Err(error) = &result {
        transaction.abort(error.message()).await?;
    }
    result
}

async fn await_publish(
    cancel: CancellationToken,
    deadline: Instant,
    gate: &PublishGate,
    mut task: JoinHandle<Result<QueryOutput>>,
) -> Result<QueryOutput> {
    fn joined(result: std::result::Result<Result<QueryOutput>, JoinError>) -> Result<QueryOutput> {
        result.unwrap_or_else(|err| Err(Error::internal(format!("INSERT publish task: {err}"))))
    }
    match run_cancellable(cancel, deadline, async { Ok(joined((&mut task).await)) }).await {
        Ok(result) => result,
        // Publishing already started: report the batch outcome.
        Err(_) if !gate.close() => joined(task.await),
        Err(error) => Err(error),
    }
}

fn invalid_target() -> Error {
    Error::invalid_argument("expected an INSERT table name or database.table")
}

struct InsertTransaction {
    manager: Arc<MetaTxnManager<dyn MetaStore>>,
    handle: Option<TxnHandle>,
    writer: Option<Box<dyn TableWriter>>,
    /// Queue for persistent cleanup; `None` on the in-memory metadata path.
    cleanup: Option<CleanupSender>,
}

impl InsertTransaction {
    fn handle(&self) -> &TxnHandle {
        self.handle.as_ref().expect("open INSERT transaction")
    }

    async fn abort(&mut self, message: &str) -> Result<()> {
        abort_insert(&self.manager, &mut self.handle, self.writer.take(), message).await
    }
}

async fn abort_insert(
    manager: &MetaTxnManager<dyn MetaStore>,
    handle: &mut Option<TxnHandle>,
    writer: Option<Box<dyn TableWriter>>,
    message: &str,
) -> Result<()> {
    let writer_result = match writer {
        Some(writer) => writer.abort().await,
        None => Ok(()),
    };
    manager
        .abort(
            handle.as_ref().expect("open INSERT transaction").clone(),
            AbortReason {
                message: message.to_owned(),
            },
        )
        .await?;
    *handle = None;
    writer_result
}

impl Drop for InsertTransaction {
    fn drop(&mut self) {
        let Some(handle) = self.handle.take() else {
            return;
        };
        let manager = self.manager.clone();
        let writer = self.writer.take();
        let abort = async move {
            abort_insert(&manager, &mut Some(handle), writer, "request dropped").await
        };
        match &self.cleanup {
            // In-memory cleanup can finish even if the runtime is shutting down.
            None => {
                let _ = abort
                    .now_or_never()
                    .expect("in-memory INSERT abort must complete without yielding");
            }
            // Persistent metadata may yield; hand the abort off without blocking.
            Some(cleanup) => cleanup.submit(async move {
                let _ = abort.await;
            }),
        }
    }
}

#[cfg(test)]
#[path = "insert_tests.rs"]
mod tests;

/// Whether the INSERT source reads from FILES() anywhere.
fn source_uses_files(query: &sqlparser::ast::Query) -> bool {
    use std::ops::ControlFlow;

    use sqlparser::ast::{TableFactor, Visit, Visitor};

    struct Find;
    impl Visitor for Find {
        type Break = ();

        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            if let TableFactor::Table {
                name,
                args: Some(_),
                ..
            } = factor
                && name
                    .0
                    .last()
                    .and_then(|part| part.as_ident())
                    .is_some_and(|ident| ident.value.eq_ignore_ascii_case("files"))
            {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    matches!(query.visit(&mut Find), ControlFlow::Break(()))
}
