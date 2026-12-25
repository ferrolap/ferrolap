//! 主键表 / 唯一键表行存引擎第一刀（阶段 1 S1-A）。
//!
//! 设计依据：
//! - docs/design/phase1-batch1-slices.md 第 2 节（S1-A）
//! - docs/design/storage-layer.md 第 6.7 节
//!
//! 本 crate 实现 TableFormat（EngineKind::Row）、不可变 RowSegmentV0 /
//! PkIndexV0、UPSERT 与 INSERT 冲突检测（AlreadyExists(UniqueKey)，协议层映射
//! 1062 / 23000）、按主键墓碑 DELETE、PointLookup 与全表快照扫描。
//! 与列存共用 t/head 提交点（MemCommitter）。
//!
//! 行存写入与 Compaction 按 `BUCKET_SCHEME_V1` 分桶见 bucket 模块（S1-F2）：只有 RowSegment
//! 按 bucket 切分，PkIndex 保持全局。存量约定：S1-F2 之前写入的行表文件均为 `bucket_id = 0`，
//! Compaction 前继续按 bucket 0 参与扫描分配；Compaction 后 HASH 分布按分布列重新分桶，
//! RANDOM 分布沿用来源段的 bucket（存量 RANDOM 文件仍为 bucket 0）。
//! 行存 Compaction / 墓碑回收见 compaction 模块（S1-D1）；不做列存 DelVector、Hybrid、多表 2PC（Issue 110）。
//! 不改：ferrolap-storage-columnar、根 Cargo 依赖门禁。

#![deny(missing_docs)]

mod bucket;
mod cache;
mod commit;
mod compaction;
mod crc32;
mod handle;
mod keys;
mod objects;
mod pk_index;
mod prune;
mod schema;
mod segment;
mod snapshot;
mod writer;

use std::sync::Arc;

use async_trait::async_trait;
use ferrolap_catalog::{KeysType, MetaStore, TableMeta};
use ferrolap_common::{Error, Result, Version};
use ferrolap_storage_api::{
    CommitExtras, CommitOutcome, Committer, EngineKind, FormatCaps, MemCommitter, PendingCommit,
    PredicateOps, SNAPSHOT_FORMAT_VERSION, Snapshot, SnapshotCache, SnapshotOp, TableFormat,
    TableHandle, TableHead, TableSummary, WriteSource, encode_snapshot, new_file_id, snapshot_path,
};
use object_store::ObjectStore;

use crate::handle::RowHandle;
use crate::objects::put_create;
use crate::writer::InsertUniqueHooks;

pub use cache::{
    ROW_PAGE_CACHE_ENTRIES, ROW_PK_INDEX_CACHE_ENTRIES, RowCacheMetrics, RowServingCache,
};
pub use commit::RowInsertUniqueCommitter;
pub use compaction::{ROW_COMPACTION_MIN_PK_INDEXES, ROW_COMPACTION_MIN_SEGMENTS};
pub use ferrolap_storage_api::SnapshotCacheMetrics;
pub use handle::scan_visible_row_segments;
pub use keys::FIELD_ID_META_KEY;
pub use pk_index::{
    FLAG_LIVE, FLAG_TOMBSTONE, PkIndex, PkIndexEntry, decode_pk_index, encode_pk_index,
};
pub use segment::{
    DEFAULT_PAGE_ROWS, PageEntry, RowSegment, decode_row_segment, encode_row_segment,
};
pub use writer::{InsertUniqueHooks as RowInsertUniqueHooks, is_unique_key_conflict};

const ROW_KEYS: &[KeysType] = &[KeysType::PrimaryKeys, KeysType::UniqueKeys];

/// 行存表格式。
///
/// 需要配对的 MetaStore 以绑定表头并提交；对象存储可为 Memory / Local / S3。
///
/// 持有 serving 缓存（S1-F1）：快照缓存、PkIndex 解码缓存与 RowSegment
/// 页缓存。同一 `RowFormat` 打开的所有表句柄共享该缓存。
#[derive(Clone)]
pub struct RowFormat {
    meta: Arc<dyn MetaStore>,
    cache: Arc<RowServingCache>,
}

impl RowFormat {
    /// 使用给定元数据存储构造行存格式。
    ///
    /// 自建容量为 `snapshot_cache_entries` 默认值的快照缓存；进程内与列存
    /// 共用快照缓存时改用 [Self::with_snapshot_cache]。
    pub fn new(meta: Arc<dyn MetaStore>) -> Self {
        Self::with_snapshot_cache(
            meta,
            Arc::new(SnapshotCache::new(cache::DEFAULT_SNAPSHOT_CACHE_ENTRIES)),
        )
    }

    /// 使用进程快照缓存构造行存格式（存储设计 §7）。
    ///
    /// 运行中的 `Engine` 按 `[storage.cache] snapshot_cache_entries` 建立进程
    /// 快照缓存；行存通过本构造函数接入同一实例，与列存共用容量和命中 /
    /// 未命中计数。不新增配置键。
    pub fn with_snapshot_cache(meta: Arc<dyn MetaStore>, cache: Arc<SnapshotCache>) -> Self {
        Self::with_serving_cache(meta, Arc::new(RowServingCache::new(cache)))
    }

    /// 使用给定 serving 缓存构造行存格式（可指定索引 / 页缓存容量）。
    pub fn with_serving_cache(meta: Arc<dyn MetaStore>, cache: Arc<RowServingCache>) -> Self {
        Self { meta, cache }
    }

    /// 行存 serving 缓存。
    pub fn serving_cache(&self) -> Arc<RowServingCache> {
        Arc::clone(&self.cache)
    }

    /// 快照缓存命中 / 未命中计数、条目数与容量。
    pub fn snapshot_cache_metrics(&self) -> SnapshotCacheMetrics {
        self.cache.snapshots.metrics()
    }

    /// 返回共享 MemCommitter。INSERT 路径请优先用 commit_insert。
    pub fn committer(&self, store: Arc<dyn ObjectStore>) -> MemCommitter {
        MemCommitter::new(Arc::clone(&self.meta), store)
    }

    /// 提交写入；若 source 为 INSERT 族，则在表头 CAS 重试时复检唯一键。
    pub async fn commit(
        &self,
        store: Arc<dyn ObjectStore>,
        table: &TableMeta,
        pending: PendingCommit,
        source: WriteSource,
        extras: CommitExtras,
    ) -> Result<CommitOutcome> {
        match source {
            WriteSource::Insert
            | WriteSource::StreamLoad
            | WriteSource::Files
            | WriteSource::Copy
            | WriteSource::RoutineLoad => self.commit_insert(store, table, pending, extras).await,
            _ => {
                self.committer(store)
                    .commit(table.id, pending, extras)
                    .await
            }
        }
    }

    /// INSERT 提交：挂上唯一键复检钩子。
    pub async fn commit_insert(
        &self,
        store: Arc<dyn ObjectStore>,
        table: &TableMeta,
        pending: PendingCommit,
        extras: CommitExtras,
    ) -> Result<CommitOutcome> {
        let hooks = InsertUniqueHooks::from_pending_cached(
            Arc::clone(&store),
            table.clone(),
            &pending,
            Some(Arc::clone(&self.cache)),
        )
        .await?;
        let mut committer = MemCommitter::new(Arc::clone(&self.meta), Arc::clone(&store));
        if let Some(hooks) = hooks {
            committer = committer.with_hooks(hooks);
        }
        committer.commit(table.id, pending, extras).await
    }
}

#[async_trait]
impl TableFormat for RowFormat {
    fn kind(&self) -> EngineKind {
        EngineKind::Row
    }

    fn capabilities(&self) -> FormatCaps {
        FormatCaps {
            key_models: ROW_KEYS,
            predicate_ops: PredicateOps::mvp(),
            point_lookup: true,
            deletion_vector: false,
        }
    }

    fn open(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<Arc<dyn TableHandle>> {
        match table.keys_type {
            KeysType::PrimaryKeys | KeysType::UniqueKeys => {}
            KeysType::DupKeys | KeysType::AggregateKeys => {
                return Err(Error::unsupported(
                    "ferrolap-storage-row 仅支持 PRIMARY KEY / UNIQUE KEY 表",
                ));
            }
        }
        Ok(Arc::new(RowHandle::new(
            table.clone(),
            store,
            Arc::clone(&self.meta),
            Arc::clone(&self.cache),
        )))
    }

    async fn create(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<TableHead> {
        match table.keys_type {
            KeysType::PrimaryKeys | KeysType::UniqueKeys => {}
            KeysType::DupKeys | KeysType::AggregateKeys => {
                return Err(Error::unsupported(
                    "ferrolap-storage-row 仅支持 PRIMARY KEY / UNIQUE KEY 表",
                ));
            }
        }
        write_initial_snapshot(table, store.as_ref()).await
    }
}

async fn write_initial_snapshot(table: &TableMeta, store: &dyn ObjectStore) -> Result<TableHead> {
    let version = Version(0);
    let snapshot_id = new_file_id();
    let path = snapshot_path(table.db_id, table.id, version, snapshot_id);
    let bytes = snapshot_id.as_bytes();
    let timestamp_ms = ((u64::from(bytes[0]) << 40)
        | (u64::from(bytes[1]) << 32)
        | (u64::from(bytes[2]) << 24)
        | (u64::from(bytes[3]) << 16)
        | (u64::from(bytes[4]) << 8)
        | u64::from(bytes[5])) as i64;
    let snapshot = Snapshot {
        format_version: SNAPSHOT_FORMAT_VERSION,
        snapshot_id,
        table_id: table.id,
        version,
        parent_version: None,
        parent_path: None,
        schema_version: table.schema_version,
        timestamp_ms,
        operation: SnapshotOp::Create,
        manifests: Vec::new(),
        summary: TableSummary {
            num_rows: 0,
            bytes: 0,
            num_files: 0,
            num_manifests: 0,
            columns: Vec::new(),
        },
        properties: Default::default(),
    };
    put_create(store, &path, encode_snapshot(&snapshot)?).await?;
    Ok(TableHead::new(version, path, 0))
}
