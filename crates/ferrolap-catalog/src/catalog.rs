use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;

use ferrolap_common::{AlreadyExistsTarget, DbId, Error, ErrorKind, Result, TableId};

use crate::{
    BatchOutcome, CommitExtras, DatabaseMeta, DatabaseState, IdSequence, MetaError, MetaKey,
    MetaOp, MetaStore, MetaWrite, ReadOptions, TableDropMarker, TableMeta, database_key,
    database_name_key, decode_database_meta, decode_table_meta, drop_table_key,
    encode_database_meta, encode_table_meta, orphan_table_key, table_head_key, table_key,
    table_name_key,
};

use crate::catalog_record::{
    decode_database_name, decode_table_name, encode_database_name, encode_table_drop,
    encode_table_name, storage_prefix_table_id,
};

/// Database and table DDL and lookup through the metadata store.
#[async_trait]
pub trait CatalogStore: Send + Sync {
    /// Creates a Normal database and atomically reserves its name.
    async fn create_database(&self, name: &str) -> Result<DbId>;

    /// Looks up a database by its case-sensitive name.
    async fn database_by_name(&self, name: &str) -> Result<Option<DatabaseMeta>>;

    /// Reads database metadata by ID, including databases in the Dropping state.
    async fn get_database(&self, db: DbId) -> Result<Option<DatabaseMeta>>;

    /// Allocates a new table ID without reserving a name. Unused IDs are discarded.
    async fn allocate_table_id(&self) -> Result<TableId>;

    /// Atomically adds the table record, name index and opaque initial table head.
    ///
    /// The batch checks the Normal database's raw bytes, orphan marker and name
    /// in that order, followed by the head's expectations. The head must contain
    /// exactly one Put, and every head operation must address this table's head.
    /// A tombstoned ID produces a retryable conflict and must be discarded.
    async fn create_table(&self, db: DbId, meta: TableMeta, head: CommitExtras) -> Result<()>;

    /// Atomically releases the table name, removes metadata and the opaque head,
    /// and records the drop for GC. The caller supplies the actual object prefix
    /// from the current head's snapshot path. Its table ID must match `table`.
    /// Its database ID identifies the original object location.
    /// An invalid prefix or a missing or unreadable head for an existing table
    /// returns `Internal`.
    /// A missing table or a table in another database returns `TableNotFound`.
    async fn drop_table(&self, db: DbId, table: TableId, storage_prefix: &str) -> Result<()>;

    /// Reads table metadata by ID.
    async fn get_table(&self, table: TableId) -> Result<Option<TableMeta>>;

    /// Looks up a table by its normalized name within a database.
    async fn table_by_name(&self, db: DbId, name: &str) -> Result<Option<TableMeta>>;
}

/// Catalog implementation backed by a shared metadata store.
pub struct MetaCatalogStore<S: MetaStore> {
    store: Arc<S>,
}

impl<S: MetaStore> MetaCatalogStore<S> {
    /// Uses the given metadata store for catalog reads and atomic batches.
    pub fn new(store: Arc<S>) -> Self {
        Self { store }
    }

    async fn read(&self, key: &MetaKey) -> Result<Option<Bytes>> {
        self.store
            .get(key.as_slice(), ReadOptions::default())
            .await
            .map_err(map_meta_error)
    }

    async fn normal_database_bytes(&self, db: DbId, key: &MetaKey) -> Result<Bytes> {
        if let Some(raw) = self.read(key).await?
            && decode_database_meta(&raw)?.state == DatabaseState::Normal
        {
            return Ok(raw);
        }
        Err(Error::new(
            ErrorKind::DatabaseNotFound,
            format!("database {} is unavailable for table creation", db.0),
        ))
    }

    async fn allocate_id(&self, sequence: IdSequence) -> Result<u64> {
        let ids = self
            .store
            .next_id(sequence, 1)
            .await
            .map_err(map_meta_error)?;
        Ok(ids.start)
    }
}

#[async_trait]
impl<S: MetaStore> CatalogStore for MetaCatalogStore<S> {
    async fn create_database(&self, name: &str) -> Result<DbId> {
        let id = DbId(self.allocate_id(IdSequence::Db).await?);
        let name_key = database_name_key(name);
        let value = Bytes::from(encode_database_meta(&DatabaseMeta::new(id, name))?);
        let ops = vec![
            MetaOp::Expect {
                key: name_key.clone(),
                expected: None,
            },
            MetaOp::Put {
                key: database_key(id),
                value,
            },
            MetaOp::Put {
                key: name_key.clone(),
                value: Bytes::from(encode_database_name(id)?),
            },
        ];
        match self.store.write_batch(ops).await.map_err(map_meta_error)? {
            BatchOutcome::Applied { .. } => Ok(id),
            BatchOutcome::Conflict { key, .. } if key == name_key => Err(Error::already_exists(
                AlreadyExistsTarget::Database,
                format!("database '{name}' already exists"),
            )),
            BatchOutcome::Conflict { .. } => {
                Err(Error::internal("unexpected database precondition"))
            }
        }
    }

    async fn database_by_name(&self, name: &str) -> Result<Option<DatabaseMeta>> {
        match self.read(&database_name_key(name)).await? {
            Some(raw) => self.get_database(decode_database_name(&raw)?).await,
            None => Ok(None),
        }
    }

    async fn get_database(&self, db: DbId) -> Result<Option<DatabaseMeta>> {
        self.read(&database_key(db))
            .await?
            .map(|raw| decode_database_meta(&raw))
            .transpose()
    }

    async fn allocate_table_id(&self) -> Result<TableId> {
        self.allocate_id(IdSequence::Table).await.map(TableId)
    }

    async fn create_table(&self, db: DbId, meta: TableMeta, head: CommitExtras) -> Result<()> {
        if meta.db_id != db {
            return Err(Error::internal("table metadata database ID does not match"));
        }
        let head_key = table_head_key(meta.id);
        let [MetaWrite::Put { key, value }] = head.writes.as_slice() else {
            return Err(Error::internal("initial head must contain exactly one Put"));
        };
        if key != &head_key || head.expects.iter().any(|expect| expect.key != head_key) {
            return Err(Error::internal(
                "initial head operations address the wrong key",
            ));
        }

        let db_key = database_key(db);
        let db_raw = self.normal_database_bytes(db, &db_key).await?;
        let orphan_key = orphan_table_key(meta.id);
        let name_key = table_name_key(db, normalize_table_name(&meta.name));
        let mut ops = vec![
            MetaOp::Expect {
                key: db_key.clone(),
                expected: Some(db_raw),
            },
            MetaOp::Expect {
                key: orphan_key.clone(),
                expected: None,
            },
            MetaOp::Expect {
                key: name_key.clone(),
                expected: None,
            },
        ];
        ops.extend(head.expects.into_iter().map(|expect| MetaOp::Expect {
            key: expect.key,
            expected: expect.expected,
        }));
        ops.extend([
            MetaOp::Put {
                key: table_key(meta.id),
                value: Bytes::from(encode_table_meta(&meta)?),
            },
            MetaOp::Put {
                key: name_key.clone(),
                value: Bytes::from(encode_table_name(meta.id)?),
            },
            MetaOp::Put {
                key: key.clone(),
                value: value.clone(),
            },
        ]);

        let mut retried = false;
        loop {
            match self
                .store
                .write_batch(ops.clone())
                .await
                .map_err(map_meta_error)?
            {
                BatchOutcome::Applied { .. } => return Ok(()),
                BatchOutcome::Conflict { key, .. } if key == db_key => {
                    let db_raw = self.normal_database_bytes(db, &db_key).await?;
                    if retried {
                        return Err(Error::conflict(format!(
                            "database {} changed again during table creation",
                            db.0
                        )));
                    }
                    retried = true;
                    ops[0] = MetaOp::Expect {
                        key: db_key.clone(),
                        expected: Some(db_raw),
                    };
                }
                BatchOutcome::Conflict { key, .. } if key == orphan_key => {
                    return Err(Error::conflict(format!(
                        "OrphanTombstoned: table ID {}",
                        meta.id.0
                    ))
                    .with_retryable(true));
                }
                BatchOutcome::Conflict { key, .. } if key == name_key => {
                    return Err(Error::already_exists(
                        AlreadyExistsTarget::Table,
                        format!("table '{}' already exists", meta.name),
                    ));
                }
                BatchOutcome::Conflict { key, .. } if key == head_key => {
                    return Err(Error::internal("initial table head precondition failed"));
                }
                BatchOutcome::Conflict { .. } => {
                    return Err(Error::internal("unexpected table precondition"));
                }
            }
        }
    }

    async fn drop_table(&self, db: DbId, table: TableId, storage_prefix: &str) -> Result<()> {
        if storage_prefix_table_id(storage_prefix)? != table {
            return Err(Error::internal(
                "table storage prefix ID does not match the table",
            ));
        }
        let table_key = table_key(table);
        let not_found = || {
            Error::new(
                ErrorKind::TableNotFound,
                format!("table {} not found in database {}", table.0, db.0),
            )
        };
        let table_raw = self.read(&table_key).await?.ok_or_else(not_found)?;
        let meta = decode_table_meta(&table_raw)?;
        if meta.db_id != db {
            return Err(not_found());
        }
        if meta.id != table {
            return Err(Error::internal("table metadata ID does not match its key"));
        }

        let conflict = || Error::conflict(format!("table {} changed during drop", table.0));
        let name_key = table_name_key(db, normalize_table_name(&meta.name));
        let name_raw = self.read(&name_key).await?.ok_or_else(conflict)?;
        if decode_table_name(&name_raw)? != table {
            return Err(conflict());
        }

        let head_key = table_head_key(table);
        let head_raw = self
            .store
            .get(head_key.as_slice(), ReadOptions::default())
            .await
            .map_err(|err| Error::internal(format!("could not read table head for DROP: {err}")))?
            .ok_or_else(|| Error::internal("missing table head for DROP"))?;
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|err| Error::internal(format!("invalid drop time: {err}")))?;
        let dropped_ms = u64::try_from(elapsed.as_millis())
            .map_err(|_| Error::internal("drop time exceeds u64 milliseconds"))?;
        let ops = vec![
            MetaOp::Expect {
                key: name_key.clone(),
                expected: Some(name_raw),
            },
            MetaOp::Expect {
                key: table_key.clone(),
                expected: Some(table_raw),
            },
            MetaOp::Expect {
                key: head_key.clone(),
                expected: Some(head_raw),
            },
            MetaOp::Delete { key: name_key },
            MetaOp::Delete { key: table_key },
            MetaOp::Delete { key: head_key },
            MetaOp::Put {
                key: drop_table_key(table),
                value: Bytes::from(encode_table_drop(&TableDropMarker::new(
                    db,
                    dropped_ms,
                    storage_prefix,
                ))?),
            },
        ];
        match self.store.write_batch(ops).await.map_err(map_meta_error)? {
            BatchOutcome::Applied { .. } => Ok(()),
            BatchOutcome::Conflict { .. } => Err(conflict()),
        }
    }

    async fn get_table(&self, table: TableId) -> Result<Option<TableMeta>> {
        self.read(&table_key(table))
            .await?
            .map(|raw| decode_table_meta(&raw))
            .transpose()
    }

    async fn table_by_name(&self, db: DbId, name: &str) -> Result<Option<TableMeta>> {
        match self
            .read(&table_name_key(db, normalize_table_name(name)))
            .await?
        {
            Some(raw) => self.get_table(decode_table_name(&raw)?).await,
            None => Ok(None),
        }
    }
}

/// Preserves the spelling of a MySQL table name, as required by MVP v5 §6.8
/// (`lower_case_table_names=0`).
pub fn normalize_table_name(name: &str) -> &str {
    name
}

fn map_meta_error(error: MetaError) -> Error {
    let message = error.to_string();
    match error {
        MetaError::Timeout => Error::new(ErrorKind::Timeout, message).with_retryable(true),
        MetaError::Unavailable => Error::backend_transient(message),
        MetaError::TooLarge { .. } => Error::new(ErrorKind::ResourceExhausted, message),
        MetaError::LeaseNotFound(_) | MetaError::Internal(_) => Error::internal(message),
        // The caller must reread metadata to determine the outcome before replaying.
        MetaError::OutcomeUnknown => Error::internal(message),
        MetaError::Unsupported(_) => Error::unsupported(message),
    }
}

#[cfg(test)]
mod tests {
    use super::map_meta_error;
    use crate::{LeaseId, LimitKind, MetaError};
    use ferrolap_common::ErrorKind;

    #[test]
    fn map_meta_error_preserves_kind_retryability_and_message() {
        let cases = [
            (MetaError::Timeout, ErrorKind::Timeout, true),
            (MetaError::Unavailable, ErrorKind::Internal, true),
            (MetaError::OutcomeUnknown, ErrorKind::Internal, false),
            (
                MetaError::TooLarge {
                    limit: LimitKind::BatchOps,
                    actual: 2,
                },
                ErrorKind::ResourceExhausted,
                false,
            ),
            (
                MetaError::LeaseNotFound(LeaseId(1)),
                ErrorKind::Internal,
                false,
            ),
            (
                MetaError::Unsupported("watch".into()),
                ErrorKind::Unsupported,
                false,
            ),
            (
                MetaError::Internal("invalid metadata".into()),
                ErrorKind::Internal,
                false,
            ),
        ];
        for (error, kind, retryable) in cases {
            let message = error.to_string();
            let mapped = map_meta_error(error);
            assert_eq!(mapped.kind(), &kind, "{message}");
            assert_eq!(mapped.retryable(), retryable, "{message}");
            assert_eq!(mapped.message(), message);
        }
    }
}
