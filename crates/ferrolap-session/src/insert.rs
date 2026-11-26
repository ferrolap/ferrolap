use std::sync::Arc;

use ferrolap_catalog::{
    AbortReason, BeginTxn, CatalogStore, MemMetaStore, MetaTxnManager, TxnHandle, TxnKind,
    TxnManager,
};
use ferrolap_common::{Error, ErrorKind, Result};
use ferrolap_protocol::QueryOutput;
use ferrolap_query::{QueryCatalog, QueryContext};
use ferrolap_storage_api::{
    CommitOutcome, TableFormat, TableWriter, WriteOptions, WriteSource, ensure_phase0_write,
};
use futures::FutureExt;
use sqlparser::ast::{Insert, TableObject};
use tokio::time::Instant;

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
            let handle = engine
                .transactions
                .begin(BeginTxn {
                    db: database.id,
                    tables: vec![table.id],
                    kind: TxnKind::Insert,
                    label: None,
                    timeout,
                    ext: Default::default(),
                })
                .await?;
            Ok((
                table,
                InsertTransaction {
                    manager: engine.transactions.clone(),
                    handle: Some(handle),
                    writer: None,
                },
                now + timeout,
            ))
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

fn invalid_target() -> Error {
    Error::invalid_argument("expected an INSERT table name or database.table")
}

struct InsertTransaction {
    manager: Arc<MetaTxnManager<MemMetaStore>>,
    handle: Option<TxnHandle>,
    writer: Option<Box<dyn TableWriter>>,
}

impl InsertTransaction {
    fn handle(&self) -> &TxnHandle {
        self.handle.as_ref().expect("open INSERT transaction")
    }

    async fn abort(&mut self, message: &str) -> Result<()> {
        let writer_result = match self.writer.take() {
            Some(writer) => writer.abort().await,
            None => Ok(()),
        };
        self.manager
            .abort(
                self.handle().clone(),
                AbortReason {
                    message: message.to_owned(),
                },
            )
            .await?;
        self.handle = None;
        writer_result
    }
}

impl Drop for InsertTransaction {
    fn drop(&mut self) {
        if self.handle.is_some() {
            // The in-memory writer and transaction manager can abort in one
            // poll, even if the caller shuts down its runtime immediately.
            let _ = self
                .abort("request dropped")
                .now_or_never()
                .expect("in-memory INSERT abort must complete without yielding");
        }
    }
}
