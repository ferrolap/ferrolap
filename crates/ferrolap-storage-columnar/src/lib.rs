//! Columnar table format. Segment files are Parquet v0.
//!
//! Design: `docs/design/storage-layer.md` (r3.12) and
//! `docs/design/phase1-standalone-mvp.md` §5.
//!
//! `point_lookup` is false. Primary-key, unique-key, row, and hybrid writes
//! return `Unsupported` and are not stored as Duplicate rows.

#![deny(missing_docs)]

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use ferrolap_catalog::{KeysType, TableMeta};
use ferrolap_common::{Error, Result, TxnId};
use ferrolap_storage_api::{
    EngineKind, FormatCaps, PendingCommit, PredicateOps, ResolvedSnapshot, ScanPlan, ScanRequest,
    SendableBatchStream, TableFormat, TableHandle, TableHead, TableReader, TableWriter,
    WriteOptions, ensure_phase0_write,
};
use object_store::ObjectStore;
use parquet::file::properties::WriterProperties;

const COLUMNAR_KEYS: &[KeysType] = &[KeysType::DupKeys];

/// Return the writer properties for the Parquet V0 segment format.
pub fn parquet_v0_writer_properties() -> WriterProperties {
    WriterProperties::builder().build()
}

/// Columnar table format scaffold.
pub struct ColumnarFormat;

#[async_trait]
impl TableFormat for ColumnarFormat {
    fn kind(&self) -> EngineKind {
        EngineKind::Column
    }

    fn capabilities(&self) -> FormatCaps {
        FormatCaps {
            key_models: COLUMNAR_KEYS,
            predicate_ops: PredicateOps::mvp(),
            point_lookup: false,
            deletion_vector: false,
        }
    }

    fn open(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<Arc<dyn TableHandle>> {
        drop(store);
        Ok(Arc::new(ColumnarHandle {
            table: table.clone(),
        }))
    }

    async fn create(&self, _table: &TableMeta, _store: Arc<dyn ObjectStore>) -> Result<TableHead> {
        Err(Error::unsupported(
            "columnar table creation is not implemented in the phase-0 scaffold",
        ))
    }
}

struct ColumnarHandle {
    table: TableMeta,
}

#[async_trait]
impl TableHandle for ColumnarHandle {
    async fn load_snapshot(&self, _head: &TableHead) -> Result<Arc<ResolvedSnapshot>> {
        Err(Error::unsupported(
            "columnar snapshot loading is not implemented in the phase-0 scaffold",
        ))
    }

    fn reader(&self, _snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>> {
        Ok(Box::new(ColumnarReader))
    }

    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>> {
        ensure_phase0_write(&self.table)?;
        Ok(Box::new(ColumnarWriter { txn, opts }))
    }
}

struct ColumnarReader;

impl TableReader for ColumnarReader {
    fn plan(&self, req: &ScanRequest) -> Result<ScanPlan> {
        Ok(ScanPlan {
            file_groups: Vec::new(),
            pushdown: vec![ferrolap_storage_api::PushdownKind::Unsupported; req.predicates.len()],
            pruning: ferrolap_storage_api::PruningMetrics::default(),
            statistics: ferrolap_storage_api::TableScanStats::default(),
            output_order: None,
            agg_result: None,
        })
    }

    fn scan(&self, _req: ScanRequest) -> Result<SendableBatchStream> {
        Err(Error::unsupported(
            "columnar scan is not implemented in the phase-0 scaffold",
        ))
    }
}

struct ColumnarWriter {
    txn: TxnId,
    opts: WriteOptions,
}

#[async_trait]
impl TableWriter for ColumnarWriter {
    async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        let _ = (self.txn, &self.opts, batch);
        Err(Error::unsupported(
            "columnar persistence is not implemented in the phase-0 scaffold",
        ))
    }

    async fn finish(self: Box<Self>) -> Result<PendingCommit> {
        Err(Error::unsupported(
            "columnar persistence is not implemented in the phase-0 scaffold",
        ))
    }

    async fn abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_catalog::{ColumnMeta, Orientation};
    use ferrolap_common::{ColumnId, DbId, ErrorKind, TableId};
    use ferrolap_types::LogicalType;

    fn table(keys: KeysType, orientation: Orientation) -> TableMeta {
        let mut table = TableMeta::duplicate_column(
            TableId(1),
            DbId(8),
            "t",
            vec![ColumnMeta {
                id: ColumnId(1),
                name: "id".to_owned(),
                logical_type: LogicalType::BigInt,
                nullable: true,
                comment: None,
            }],
        );
        table.keys_type = keys;
        table.orientation = orientation;
        table
    }

    #[test]
    fn columnar_point_lookup_capability_is_false() {
        let format = ColumnarFormat;
        assert_eq!(format.kind(), EngineKind::Column);
        assert!(!format.capabilities().point_lookup);
        let _ = parquet_v0_writer_properties();
    }

    #[tokio::test]
    async fn columnar_create_is_unsupported() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let table = table(KeysType::DupKeys, Orientation::Column);
        let error = ColumnarFormat.create(&table, store).await.unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::Unsupported);
    }

    #[tokio::test]
    async fn pk_and_hybrid_writes_fail_before_duplicate_persistence() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let format = ColumnarFormat;
        let pk = format
            .open(
                &table(KeysType::PrimaryKeys, Orientation::Column),
                Arc::clone(&store),
            )
            .unwrap();
        let err = match pk
            .writer(
                TxnId(1),
                WriteOptions {
                    expected_schema_version: 0,
                    source: ferrolap_storage_api::WriteSource::Insert,
                    memory_quota: None,
                    deadline: None,
                },
            )
            .await
        {
            Err(err) => err,
            Ok(_) => panic!("primary-key writer returned success"),
        };
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("phase 0"));
        assert!(!matches!(err.kind(), ErrorKind::AlreadyExists(_)));

        let hybrid = format
            .open(&table(KeysType::DupKeys, Orientation::Hybrid), store)
            .unwrap();
        let err = match hybrid
            .writer(
                TxnId(1),
                WriteOptions {
                    expected_schema_version: 0,
                    source: ferrolap_storage_api::WriteSource::StreamLoad,
                    memory_quota: None,
                    deadline: None,
                },
            )
            .await
        {
            Err(err) => err,
            Ok(_) => panic!("hybrid writer returned success"),
        };
        assert!(err.message().contains("hybrid"));
    }
}
