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
    CommitOutcome, MemCommitter, PendingCommit, TableFormat, TableWriter, WriteOptions,
    WriteSource, ensure_phase0_write,
};
use futures::FutureExt;
use sqlparser::ast::{Insert, TableObject};
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{EmbeddedSession, run_cancellable};

impl EmbeddedSession<'_> {
    pub(super) async fn insert(
        &self,
        insert: Insert,
        mut ctx: QueryContext,
    ) -> Result<QueryOutput> {
        let engine = self.engine;
        let current = self.database.lock().unwrap().clone();
        let variables = self.variables.lock().unwrap().clone();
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
            _ => return Err(invalid_target()),
        };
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
            ensure_phase0_write(&table)?;
            let now = Instant::now();
            let timeout = deadline
                .saturating_duration_since(now)
                .min(engine.txn_timeout);
            let request = BeginTxn {
                db: database.id,
                tables: vec![table.id],
                kind: TxnKind::Insert,
                label: None,
                timeout,
                ext: Default::default(),
            };
            let transaction = if in_memory {
                InsertTransaction {
                    manager: engine.transactions.clone(),
                    handle: Some(engine.transactions.begin(request).await?),
                    writer: None,
                    in_memory,
                }
            } else {
                begin_detached(engine.transactions.clone(), request).await?
            };
            Ok((table, transaction, now + timeout))
        })
        .await?;

        ctx.deadline = Some(deadline.into_std());
        #[cfg(test)]
        let query_id = ctx.query_id;
        let result = run_cancellable(cancel.clone(), deadline, async {
            let handle = engine.format.open(&table, engine.objects.clone())?;
            transaction.writer = Some(
                handle
                    .writer(
                        transaction.handle().txn(),
                        WriteOptions {
                            expected_schema_version: table.schema_version,
                            source: WriteSource::Insert,
                            memory_quota: None,
                            deadline: ctx.deadline,
                        },
                    )
                    .await?,
            );
            Box::pin(engine.executor.stage_insert_with_variables(
                insert,
                ctx,
                current.as_deref(),
                QueryCatalog {
                    catalog: &engine.catalog,
                    metadata: engine.metadata.as_ref(),
                    format: &engine.format,
                    objects: engine.objects.clone(),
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
                let task = tokio::spawn(publish_detached(
                    engine.committer.clone(),
                    table.id,
                    pending,
                    transaction,
                    gate.clone(),
                    cancel.clone(),
                    deadline,
                ));
                return await_publish(cancel, deadline, &gate, task).await;
            }
            Ok(pending) => {
                let affected = pending.stats.rows;
                run_cancellable(cancel.clone(), deadline, async {
                    match engine
                        .committer
                        .commit_checked(
                            table.id,
                            pending,
                            engine.transactions.commit_extras(transaction.handle()),
                            || {
                                #[cfg(test)]
                                if let Some(hook) = &engine.before_insert_publish {
                                    hook(engine, query_id);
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
    manager: Arc<MetaTxnManager<dyn MetaStore>>,
    request: BeginTxn,
) -> Result<InsertTransaction> {
    let (sender, receiver) = oneshot::channel();
    tokio::spawn(async move {
        let result = manager
            .begin(request)
            .await
            .map(|handle| InsertTransaction {
                manager: manager.clone(),
                handle: Some(handle),
                writer: None,
                in_memory: false,
            });
        let _ = sender.send(result);
    });
    receiver
        .await
        .map_err(|_| Error::internal("INSERT begin task stopped"))?
}

/// Orders KILL QUERY and the statement deadline against a persistent publish.
///
/// The publish check passes at most once per attempt and marks the gate as
/// publishing; from then on the request waits for the batch outcome. A request
/// that stops waiting first closes the gate, so the check fails and nothing is
/// published.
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

async fn publish_detached(
    committer: MemCommitter,
    table: ferrolap_common::TableId,
    pending: PendingCommit,
    mut transaction: InsertTransaction,
    gate: Arc<PublishGate>,
    cancel: CancellationToken,
    deadline: Instant,
) -> Result<QueryOutput> {
    let affected = pending.stats.rows;
    let manager = transaction.manager.clone();
    let result = match committer
        .commit_checked(
            table,
            pending,
            manager.commit_extras(transaction.handle()),
            || gate.enter(&cancel, deadline),
        )
        .await
    {
        Ok(CommitOutcome::Committed(committed)) => {
            let handle = transaction.handle.take().expect("open INSERT transaction");
            manager.on_committed(handle, &(&committed).into());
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
    in_memory: bool,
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
        if self.in_memory {
            // In-memory cleanup can finish even if the runtime is shutting down.
            let _ = abort
                .now_or_never()
                .expect("in-memory INSERT abort must complete without yielding");
        } else {
            // Persistent metadata may yield. Finish on a helper thread with its own
            // runtime so cleanup also completes without a current runtime or while
            // the caller's runtime shuts down.
            let _ = std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map(|runtime| runtime.block_on(abort))
            })
            .join();
        }
    }
}

#[cfg(test)]
#[path = "insert_tests.rs"]
mod tests;
