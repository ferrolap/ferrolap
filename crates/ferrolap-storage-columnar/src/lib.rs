//! Columnar table format. Segment files are Parquet v0.
//!
//! Design: `docs/design/storage-layer.md` (r3.15) §3.4, §5.5–§5.6, §6.1–§6.3,
//! §7, and §8.6.
//!
//! Write path (M4 Q5): each `(writer, bucket)` has a MemTable. Rows are routed
//! by HASH distribution columns through `ferrolap_types::bucket_hash`, or
//! rotated across buckets for RANDOM. A MemTable is flushed when it reaches
//! `write_buffer_size` or when the transaction's write buffer exceeds
//! `WriteOptions.memory_quota` (early flush, no spill). Each flush sorts by
//! the DUPLICATE KEY (`clustering_key`) and writes one Parquet v0 segment
//! whose fields carry `PARQUET_FIELD_ID_META_KEY` = `ColumnId`, with file
//! statistics and HLL NDV sketches in the Manifest entry.
//!
//! `point_lookup` is false. Primary-key, unique-key, row, and hybrid writes
//! return `Unsupported` and are not stored as Duplicate rows. Create writes a
//! Version 0 empty Snapshot with `PutMode::Create` and does not touch MetaStore.
//! `Engine::open()` is unchanged; callers still publish the head through the catalog.

#![deny(missing_docs)]

mod bucket;
mod budget;
mod commit;
mod faults;
mod handle;
mod objects;
mod parquet_exec;
mod prune;
mod segment;
mod stats;
mod writer;

use std::sync::Arc;

use async_trait::async_trait;
use ferrolap_catalog::{KeysType, MetaStore, TableMeta};
use ferrolap_common::Result;
use ferrolap_storage_api::{
    EngineKind, FormatCaps, PredicateOps, TableFormat, TableHandle, TableHead,
};
use object_store::ObjectStore;
use parquet::file::properties::WriterProperties;

pub use commit::ColumnarCommitter;
pub use faults::{FaultInjector, FaultPoint};
pub use ferrolap_storage_api::STORAGE_OBJECT_STORE_URL;
pub use ferrolap_storage_api::{SnapshotCache, SnapshotCacheMetrics};
pub use parquet_exec::{build_parquet_exec, storage_object_store_url};
pub use segment::{
    SCHEMA_VERSION_KEY, SEGMENT_FORMAT_KEY, SEGMENT_FORMAT_PARQUET_V0, TABLE_ID_KEY,
};

use crate::handle::{FormatState, write_initial_snapshot};

const COLUMNAR_KEYS: &[KeysType] = &[KeysType::DupKeys];

/// Return the table-independent writer properties for the Parquet V0 segment
/// format, using [`ColumnarWriteOptions::default`] (storage design §6.2).
///
/// Segments add per-table settings on top: dictionary encoding for string
/// columns, a Bloom filter on the first sort-key column, `sorting_columns`,
/// and the `ferrolap.*` footer keys（含实际使用的写入参数）。
pub fn parquet_v0_writer_properties() -> WriterProperties {
    segment::base_properties(&ColumnarWriteOptions::default()).build()
}

/// 列存写入参数（存储设计 §6.2–§6.3）。本阶段不开放用户配置，也不新增
/// `[storage]` 配置项；[`Default`] 给出生产默认值，测试通过 builder 注入。
///
/// 实际使用的值写入段 footer（`ferrolap.write.*`）。读取端只看文件里记录的
/// 值，不回退到进程内这份默认值来解释已有段：扫描路径使用 Parquet 自身的
/// 元数据，如需核对写入参数请用 [`ColumnarWriteOptions::from_segment_footer`]。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColumnarWriteOptions {
    /// 单个 `(writer, bucket)` MemTable 达到该字节数时 flush。默认 256 MiB。
    pub write_buffer_size: u64,
    /// 当前 Snapshot 引用的数据文件数上限。默认 10,000。
    pub max_files_per_table: u32,
    /// 行组行数上限。默认 1,048,576。
    pub max_row_group_rows: usize,
    /// 数据页行数上限。默认 8,192。
    pub data_page_rows: usize,
    /// 列索引截断字节数。默认 64。
    pub column_index_truncate: usize,
    /// ZSTD 压缩级别。默认 3。
    pub zstd_level: i32,
}

impl Default for ColumnarWriteOptions {
    fn default() -> Self {
        Self {
            write_buffer_size: 256 * 1024 * 1024,
            max_files_per_table: 10_000,
            max_row_group_rows: 1024 * 1024,
            data_page_rows: 8192,
            column_index_truncate: 64,
            zstd_level: 3,
        }
    }
}

impl ColumnarWriteOptions {
    /// 从默认值开始的 builder，供测试注入。
    pub fn builder() -> Self {
        Self::default()
    }

    /// 设置 MemTable flush 阈值（字节）。
    pub fn write_buffer_size(mut self, value: u64) -> Self {
        self.write_buffer_size = value;
        self
    }

    /// 设置单表数据文件数上限。
    pub fn max_files_per_table(mut self, value: u32) -> Self {
        self.max_files_per_table = value;
        self
    }

    /// 设置行组行数上限。
    pub fn max_row_group_rows(mut self, value: usize) -> Self {
        self.max_row_group_rows = value;
        self
    }

    /// 设置数据页行数上限。
    pub fn data_page_rows(mut self, value: usize) -> Self {
        self.data_page_rows = value;
        self
    }

    /// 设置列索引截断长度。
    pub fn column_index_truncate(mut self, value: usize) -> Self {
        self.column_index_truncate = value;
        self
    }

    /// 设置 ZSTD 压缩级别。
    pub fn zstd_level(mut self, value: i32) -> Self {
        self.zstd_level = value;
        self
    }

    /// 从段 footer 的键值对恢复写入时实际使用的参数。
    ///
    /// 缺少本阶段写入的 `ferrolap.write.*` 键时返回 `None`，不填默认值。
    pub fn from_segment_footer(entries: &[parquet::file::metadata::KeyValue]) -> Option<Self> {
        segment::options_from_footer(entries)
    }
}

/// Columnar table format (Parquet segments, Manifest / Snapshot commit, cache).
#[derive(Clone)]
pub struct ColumnarFormat {
    state: Arc<FormatState>,
}

impl Default for ColumnarFormat {
    fn default() -> Self {
        Self::new()
    }
}

impl ColumnarFormat {
    /// Create a format with an empty snapshot cache of 1024 entries and no MetaStore.
    ///
    /// Writers and the committer require [`Self::with_meta`].
    pub fn new() -> Self {
        Self::with_cache_entries(1024)
    }

    /// Create a format with a snapshot cache of the given entry count.
    pub fn with_cache_entries(cache_entries: usize) -> Self {
        Self {
            state: FormatState::new(None, cache_entries),
        }
    }

    /// Attach the MetaStore used to read table heads when opening writers and committing.
    pub fn with_meta(self, meta: Arc<dyn MetaStore>) -> Self {
        self.state.set_meta(meta);
        self
    }

    /// Set write-path limits. Call before [`Self::committer`]: the committer
    /// copies `max_files_per_table` for its commit-time check.
    pub fn with_write_options(self, options: ColumnarWriteOptions) -> Self {
        self.state.set_write_options(options);
        self
    }

    /// Shared fault injector for write/commit steps 1–6.
    pub fn faults(&self) -> FaultInjector {
        self.state.faults.clone()
    }

    /// Build a committer that shares this format's MetaStore, cache, locks, and faults.
    pub fn committer(&self, store: Arc<dyn ObjectStore>) -> Result<ColumnarCommitter> {
        let meta = self.state.meta().ok_or_else(|| {
            ferrolap_common::Error::internal("ColumnarFormat committer requires a MetaStore")
        })?;
        Ok(ColumnarCommitter::new(meta, store, Arc::clone(&self.state)))
    }

    /// Install additional commit hooks. Intended for tests that inject a
    /// competing table-head write during a CAS attempt.
    pub fn set_commit_overlay(&self, hooks: Arc<dyn ferrolap_storage_api::CommitHooks>) {
        self.state.set_overlay(hooks);
    }

    /// Number of resolved Snapshots currently in the cache. Intended for tests.
    pub fn cache_len(&self) -> usize {
        self.state.cache.len()
    }

    /// Create a format sized by `[storage.cache]` (storage design §7):
    /// `snapshot_cache_entries` bounds the snapshot cache.
    pub fn with_cache_config(config: &ferrolap_common::StorageCacheConfig) -> Self {
        Self::with_cache_entries(config.snapshot_cache_entries)
    }

    /// Use an already-sized process snapshot cache (storage design §7).
    ///
    /// The running `Engine` owns a cache created from
    /// `storage.cache.snapshot_cache_entries`. The columnar path receives
    /// that instance through this constructor so hit / miss counters and
    /// capacity stay on the engine that `/metrics` reads.
    pub fn with_snapshot_cache(cache: std::sync::Arc<SnapshotCache>) -> Self {
        Self {
            state: crate::handle::FormatState::with_cache(None, cache),
        }
    }

    /// Snapshot cache hit / miss counters (storage design §7 metrics).
    pub fn snapshot_cache_metrics(&self) -> SnapshotCacheMetrics {
        self.state.cache.metrics()
    }
}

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
        Ok(Arc::new(handle::ColumnarHandle::new(
            table.clone(),
            store,
            Arc::clone(&self.state),
        )))
    }

    async fn create(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<TableHead> {
        write_initial_snapshot(table, store.as_ref()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_catalog::{ColumnMeta, Orientation};
    use ferrolap_common::{ColumnId, DbId, ErrorKind, TableId, TxnId};
    use ferrolap_storage_api::{TableHandle, WriteOptions, WriteSource};
    use ferrolap_types::LogicalType;
    use object_store::ObjectStoreExt;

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
        let format = ColumnarFormat::new();
        assert_eq!(format.kind(), EngineKind::Column);
        assert!(!format.capabilities().point_lookup);
        let _ = parquet_v0_writer_properties();
    }

    #[tokio::test]
    async fn columnar_create_writes_version_zero_snapshot() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let table = table(KeysType::DupKeys, Orientation::Column);
        let head = ColumnarFormat::new()
            .create(&table, store.clone())
            .await
            .unwrap();
        assert_eq!(head.version, ferrolap_storage_api::Version(0));
        assert_eq!(head.data_epoch, 0);
        assert!(
            head.snapshot_path
                .starts_with("db_8/tbl_1/snapshot/00000000000000000000_")
        );
        let bytes = store
            .get(&object_store::path::Path::from(head.snapshot_path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let snapshot = ferrolap_storage_api::decode_snapshot(&head.snapshot_path, &bytes).unwrap();
        assert_eq!(snapshot.version, ferrolap_storage_api::Version(0));
        assert!(snapshot.manifests.is_empty());
        assert_eq!(snapshot.operation, ferrolap_storage_api::SnapshotOp::Create);
    }

    #[tokio::test]
    async fn pk_and_hybrid_writes_fail_before_duplicate_persistence() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let format = ColumnarFormat::new();
        let pk = format
            .open(
                &table(KeysType::PrimaryKeys, Orientation::Column),
                Arc::clone(&store),
            )
            .unwrap();
        let pk: &dyn TableHandle = pk.as_ref();
        let err = match pk
            .writer(
                TxnId(1),
                WriteOptions {
                    expected_schema_version: 0,
                    source: WriteSource::Insert,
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
                    source: WriteSource::StreamLoad,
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
