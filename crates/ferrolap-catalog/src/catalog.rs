use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;

use ferrolap_common::{AlreadyExistsTarget, DbId, Error, ErrorKind, Result, TableId};

use crate::{
    BatchOutcome, CommitExtras, DatabaseMeta, DatabaseState, IdSequence, MetaError, MetaKey,
    MetaOp, MetaStore, MetaWrite, ReadOptions, TableMeta, database_key, database_name_key,
    decode_database_meta, decode_table_meta, encode_database_meta, encode_table_meta,
    orphan_table_key, table_head_key, table_key, table_name_key,
};

/// Database and table creation and lookup through the metadata store.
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
                value: encode_id(id.0),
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
            Some(raw) => self.get_database(DbId(decode_id(&raw)?)).await,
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
                value: encode_id(meta.id.0),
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
            Some(raw) => self.get_table(TableId(decode_id(&raw)?)).await,
            None => Ok(None),
        }
    }
}

/// Preserves the spelling of a MySQL table name, as required by MVP v5 §6.8
/// (`lower_case_table_names=0`).
pub fn normalize_table_name(name: &str) -> &str {
    name
}

fn encode_id(id: u64) -> Bytes {
    Bytes::copy_from_slice(&id.to_be_bytes())
}

fn decode_id(bytes: &[u8]) -> Result<u64> {
    bytes
        .try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| Error::internal("catalog name index ID must be 8 bytes"))
}

fn map_meta_error(error: MetaError) -> Error {
    let kind = match error {
        MetaError::TooLarge { .. } => ErrorKind::ResourceExhausted,
        MetaError::Timeout => ErrorKind::Timeout,
        MetaError::Unsupported(_) => ErrorKind::Unsupported,
        _ => ErrorKind::Internal,
    };
    Error::new(kind, error.to_string())
}
