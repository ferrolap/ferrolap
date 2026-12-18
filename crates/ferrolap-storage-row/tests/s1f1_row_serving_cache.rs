//! S1-F1 行存 serving 缓存与快照缓存接入验收。
//!
//! 设计依据：docs/design/phase1-batch4-slices.md §2.4。
//! 用计数型对象存储包装断言 PkIndex 文件与 RowSegment 页的读取次数。

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use ferrolap_catalog::{
    BatchOutcome, ColumnMeta, CommitExtras, MemMetaStore, MetaOp, MetaStore, MetaWrite,
    ReadOptions, TableMeta, table_head_key,
};
use ferrolap_common::{AlreadyExistsTarget, ColumnId, DbId, ErrorKind, TableId, TxnId};
use ferrolap_storage_api::{
    CommitOp, CommitOutcome, Committer, PendingCommit, PointLookup, ResolvedSnapshot, ScanRequest,
    SnapshotCache, TableFormat, TableHandle, TableHead, WriteOptions, WriteSource,
    decode_table_head, initial_head_extras,
};
use ferrolap_storage_row::{FIELD_ID_META_KEY, RowFormat, RowServingCache, is_unique_key_conflict};
use ferrolap_types::LogicalType;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as ObjResult,
};

/// 计数型对象存储包装：按路径后缀统计 GET 次数。
#[derive(Debug)]
struct CountingStore {
    inner: Arc<InMemory>,
    pk_gets: AtomicUsize,
    row_gets: AtomicUsize,
    snapshot_gets: AtomicUsize,
    manifest_gets: AtomicUsize,
}

impl CountingStore {
    fn new() -> Self {
        Self {
            inner: Arc::new(InMemory::new()),
            pk_gets: AtomicUsize::new(0),
            row_gets: AtomicUsize::new(0),
            snapshot_gets: AtomicUsize::new(0),
            manifest_gets: AtomicUsize::new(0),
        }
    }

    fn count(&self, location: &StorePath) {
        let path = location.as_ref();
        if path.ends_with(".pkidx") {
            self.pk_gets.fetch_add(1, Ordering::SeqCst);
        } else if path.ends_with(".row") {
            self.row_gets.fetch_add(1, Ordering::SeqCst);
        } else if path.contains("/snapshot/") {
            self.snapshot_gets.fetch_add(1, Ordering::SeqCst);
        } else if path.contains("/manifest/") {
            self.manifest_gets.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn pk(&self) -> usize {
        self.pk_gets.load(Ordering::SeqCst)
    }

    fn row(&self) -> usize {
        self.row_gets.load(Ordering::SeqCst)
    }

    fn snapshots(&self) -> usize {
        self.snapshot_gets.load(Ordering::SeqCst)
    }

    fn manifests(&self) -> usize {
        self.manifest_gets.load(Ordering::SeqCst)
    }
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CountingStore")
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> ObjResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> ObjResult<GetResult> {
        self.count(location);
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjResult<StorePath>>,
    ) -> BoxStream<'static, ObjResult<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> ObjResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> ObjResult<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: RenameOptions,
    ) -> ObjResult<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

fn col(id: u64, name: &str, logical_type: LogicalType, nullable: bool) -> ColumnMeta {
    ColumnMeta {
        id: ColumnId(id),
        name: name.to_owned(),
        logical_type,
        nullable,
        comment: None,
    }
}

fn pk_table(id: u64) -> TableMeta {
    TableMeta::primary_key_row(
        TableId(id),
        DbId(9),
        "t",
        vec![ColumnId(1)],
        vec![
            col(1, "id", LogicalType::BigInt, false),
            col(2, "v", LogicalType::BigInt, true),
        ],
    )
}

fn schema_of(table: &TableMeta) -> Arc<Schema> {
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|c| {
                Field::new(c.name.clone(), c.arrow_type(), c.nullable).with_metadata(HashMap::from(
                    [(FIELD_ID_META_KEY.to_owned(), c.id.0.to_string())],
                ))
            })
            .collect::<Vec<_>>(),
    ))
}

fn batch(table: &TableMeta, ids: &[i64], values: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        schema_of(table),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int64Array::from(values.to_vec())),
        ],
    )
    .unwrap()
}

fn key_batch(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(ids.to_vec()))],
    )
    .unwrap()
}

fn opts(source: WriteSource) -> WriteOptions {
    WriteOptions {
        expected_schema_version: 0,
        source,
        memory_quota: None,
        deadline: None,
    }
}

async fn publish_head(meta: &dyn MetaStore, table: TableId, head: &TableHead) {
    let extras = initial_head_extras(table, head).unwrap();
    let mut ops = Vec::new();
    for expect in extras.expects {
        ops.push(MetaOp::Expect {
            key: expect.key,
            expected: expect.expected,
        });
    }
    for write in extras.writes {
        ops.push(match write {
            MetaWrite::Put { key, value } => MetaOp::Put { key, value },
            MetaWrite::Delete { key } => MetaOp::Delete { key },
        });
    }
    assert!(matches!(
        meta.write_batch(ops).await.unwrap(),
        BatchOutcome::Applied { .. }
    ));
}

struct Harness {
    meta: Arc<dyn MetaStore>,
    format: RowFormat,
    counting: Arc<CountingStore>,
    store: Arc<dyn ObjectStore>,
    table: TableMeta,
}

impl Harness {
    async fn new(format_of: impl FnOnce(Arc<dyn MetaStore>) -> RowFormat) -> Self {
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let format = format_of(Arc::clone(&meta));
        let counting = Arc::new(CountingStore::new());
        let store: Arc<dyn ObjectStore> = Arc::clone(&counting) as Arc<dyn ObjectStore>;
        let table = pk_table(42);
        let head = format.create(&table, Arc::clone(&store)).await.unwrap();
        publish_head(meta.as_ref(), table.id, &head).await;
        Self {
            meta,
            format,
            counting,
            store,
            table,
        }
    }

    async fn default() -> Self {
        Self::new(RowFormat::new).await
    }

    fn handle(&self) -> Arc<dyn TableHandle> {
        self.format
            .open(&self.table, Arc::clone(&self.store))
            .unwrap()
    }

    async fn head(&self) -> TableHead {
        let value = self
            .meta
            .get(
                table_head_key(self.table.id).as_slice(),
                ReadOptions::default(),
            )
            .await
            .unwrap()
            .unwrap();
        decode_table_head(value.as_ref()).unwrap()
    }

    async fn bind(&self) -> (Arc<dyn TableHandle>, Arc<ResolvedSnapshot>) {
        let handle = self.handle();
        let head = self.head().await;
        let snap = handle.load_snapshot(&head).await.unwrap();
        (handle, snap)
    }

    async fn commit_write(
        &self,
        txn: u64,
        source: WriteSource,
        data: RecordBatch,
    ) -> Result<(), ferrolap_common::Error> {
        let handle = self.handle();
        let mut writer = handle.writer(TxnId(txn), opts(source)).await?;
        writer.write(data).await?;
        let pending = writer.finish().await?;
        let outcome = self
            .format
            .commit(
                Arc::clone(&self.store),
                &self.table,
                pending,
                source,
                CommitExtras::default(),
            )
            .await?;
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
        Ok(())
    }

    async fn write_commit(&self, txn: u64, source: WriteSource, data: RecordBatch) {
        self.commit_write(txn, source, data).await.unwrap();
    }

    /// 点查，返回每个键对应的 (是否命中, v)。
    async fn lookup(&self, ids: &[i64]) -> Vec<(bool, Option<i64>)> {
        let (handle, snap) = self.bind().await;
        lookup_on(handle.as_ref(), snap.as_ref(), ids).await
    }

    async fn scan(&self) -> Vec<(i64, Option<i64>)> {
        let (handle, snap) = self.bind().await;
        let reader = handle.reader(snap).unwrap();
        let mut stream = reader
            .scan(ScanRequest {
                projection: None,
                predicates: Vec::new(),
                buckets: None,
                target_partitions: 1,
                limit: None,
            })
            .unwrap();
        let mut out = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            out.extend(rows_of(&batch));
        }
        out
    }

    async fn truncate(&self, txn: u64) {
        let head = self.head().await;
        let pending = PendingCommit {
            txn: TxnId(txn),
            base_version: head.version,
            expected_schema_version: self.table.schema_version,
            expected_data_epoch: head.data_epoch,
            op: CommitOp::Truncate,
            stats: Default::default(),
        };
        let outcome = self
            .format
            .committer(Arc::clone(&self.store))
            .commit(self.table.id, pending, CommitExtras::default())
            .await
            .unwrap();
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
    }

    async fn compact(&self, txn: u64) {
        use ferrolap_storage_api::select_row_compaction_files;
        let (handle, resolved) = self.bind().await;
        let head = self.head().await;
        let selected =
            select_row_compaction_files(&resolved).expect("应可选择行存 Compaction 输入");
        let pending = handle
            .compact_files(TxnId(txn), &head, &selected, 64 * 1024 * 1024)
            .await
            .unwrap();
        let outcome = self
            .format
            .commit(
                Arc::clone(&self.store),
                &self.table,
                pending,
                WriteSource::RowCompaction,
                CommitExtras::default(),
            )
            .await
            .unwrap();
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
    }
}

async fn lookup_on(
    handle: &dyn TableHandle,
    snap: &ResolvedSnapshot,
    ids: &[i64],
) -> Vec<(bool, Option<i64>)> {
    let lookup: &dyn PointLookup = handle.point_lookup().unwrap();
    let (rows, found) = lookup.lookup(&key_batch(ids), snap, &[1]).await.unwrap();
    let vals = rows
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    (0..ids.len())
        .map(|i| {
            (
                found.value(i),
                if found.value(i) && !vals.is_null(i) {
                    Some(vals.value(i))
                } else {
                    None
                },
            )
        })
        .collect()
}

fn rows_of(batch: &RecordBatch) -> Vec<(i64, Option<i64>)> {
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let vals = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    (0..batch.num_rows())
        .map(|i| {
            (
                ids.value(i),
                if vals.is_null(i) {
                    None
                } else {
                    Some(vals.value(i))
                },
            )
        })
        .collect()
}

#[tokio::test]
async fn repeated_point_lookup_hits_pk_index_and_page_cache() {
    let h = Harness::default().await;
    h.write_commit(
        1,
        WriteSource::Insert,
        batch(&h.table, &[1, 2, 3], &[10, 20, 30]),
    )
    .await;
    h.write_commit(2, WriteSource::Insert, batch(&h.table, &[4, 5], &[40, 50]))
        .await;

    let (handle, snap) = h.bind().await;
    let first = lookup_on(handle.as_ref(), snap.as_ref(), &[1, 4, 9]).await;
    assert_eq!(
        first,
        vec![(true, Some(10)), (true, Some(40)), (false, None)]
    );
    let pk_after_first = h.counting.pk();
    let row_after_first = h.counting.row();
    assert!(pk_after_first >= 2, "首次点查应读取全部 PkIndex 文件");
    assert!(row_after_first >= 2, "首次点查应读取 RowSegment");

    for _ in 0..3 {
        let again = lookup_on(handle.as_ref(), snap.as_ref(), &[1, 4, 9]).await;
        assert_eq!(again, first);
    }
    assert_eq!(
        h.counting.pk(),
        pk_after_first,
        "重复点查不应再读取 PkIndex"
    );
    assert_eq!(
        h.counting.row(),
        row_after_first,
        "重复点查不应再读取 RowSegment 页"
    );

    // 扫描同样复用缓存。
    let scanned = h.scan().await;
    assert_eq!(scanned.len(), 5);
    assert_eq!(h.counting.pk(), pk_after_first);
    assert_eq!(h.counting.row(), row_after_first);
}

#[tokio::test]
async fn repeated_load_snapshot_hits_snapshot_cache() {
    let h = Harness::default().await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1], &[10]))
        .await;
    let handle = h.handle();
    let head = h.head().await;
    let first = handle.load_snapshot(&head).await.unwrap();
    let snaps = h.counting.snapshots();
    let manifests = h.counting.manifests();
    assert!(snaps >= 1);
    // 另一个句柄（同一 RowFormat）也能命中。
    let other = h.handle();
    let second = other.load_snapshot(&head).await.unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(h.counting.snapshots(), snaps);
    assert_eq!(h.counting.manifests(), manifests);
    let metrics = h.format.snapshot_cache_metrics();
    assert!(metrics.hits >= 1, "{metrics:?}");
    assert_eq!(metrics.capacity, 1024);
}

#[tokio::test]
async fn new_commit_is_visible_and_old_cache_entries_do_not_leak() {
    let h = Harness::default().await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1, 2], &[10, 20]))
        .await;
    let (old_handle, old_snap) = h.bind().await;
    assert_eq!(
        lookup_on(old_handle.as_ref(), old_snap.as_ref(), &[1, 2, 3]).await,
        vec![(true, Some(10)), (true, Some(20)), (false, None)]
    );

    // 新提交：覆盖、删除、插入。
    h.write_commit(2, WriteSource::Upsert, batch(&h.table, &[1], &[11]))
        .await;
    h.write_commit(3, WriteSource::Delete, key_batch(&[2]))
        .await;
    h.write_commit(4, WriteSource::Insert, batch(&h.table, &[3], &[30]))
        .await;

    let expected = vec![(true, Some(11)), (false, None), (true, Some(30))];
    assert_eq!(h.lookup(&[1, 2, 3]).await, expected);
    assert_eq!(h.lookup(&[1, 2, 3]).await, expected);
    assert_eq!(h.scan().await, vec![(1, Some(11)), (3, Some(30))]);

    // 旧 Snapshot 仍按其自身内容读取（快照隔离），不会被新缓存条目污染。
    assert_eq!(
        lookup_on(old_handle.as_ref(), old_snap.as_ref(), &[1, 2, 3]).await,
        vec![(true, Some(10)), (true, Some(20)), (false, None)]
    );
    assert_eq!(h.lookup(&[1, 2, 3]).await, expected);
}

#[tokio::test]
async fn compaction_output_is_read_correctly_after_cached_reads() {
    let h = Harness::default().await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1], &[10]))
        .await;
    h.write_commit(2, WriteSource::Insert, batch(&h.table, &[2], &[20]))
        .await;
    h.write_commit(3, WriteSource::Insert, batch(&h.table, &[3], &[30]))
        .await;
    h.write_commit(4, WriteSource::Upsert, batch(&h.table, &[2], &[200]))
        .await;
    h.write_commit(5, WriteSource::Delete, key_batch(&[3]))
        .await;
    let before = vec![(true, Some(10)), (true, Some(200)), (false, None)];
    assert_eq!(h.lookup(&[1, 2, 3]).await, before);
    assert_eq!(h.lookup(&[1, 2, 3]).await, before);

    h.compact(100).await;
    let after = vec![(true, Some(10)), (true, Some(200)), (false, None)];
    assert_eq!(h.lookup(&[1, 2, 3]).await, after);
    assert_eq!(h.scan().await, vec![(1, Some(10)), (2, Some(200))]);

    // Compaction 后继续写入并读取。
    h.write_commit(6, WriteSource::Insert, batch(&h.table, &[3], &[33]))
        .await;
    assert_eq!(
        h.lookup(&[1, 2, 3]).await,
        vec![(true, Some(10)), (true, Some(200)), (true, Some(33))]
    );
}

#[tokio::test]
async fn truncate_does_not_return_old_data() {
    let h = Harness::default().await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1, 2], &[10, 20]))
        .await;
    assert_eq!(
        h.lookup(&[1, 2]).await,
        vec![(true, Some(10)), (true, Some(20))]
    );
    let epoch_before = h.head().await.data_epoch;

    h.truncate(50).await;
    let head = h.head().await;
    assert_eq!(head.data_epoch, epoch_before + 1);
    assert_eq!(h.lookup(&[1, 2]).await, vec![(false, None), (false, None)]);
    assert!(h.scan().await.is_empty());

    // TRUNCATE 后重新插入同键，读到新值。
    h.write_commit(2, WriteSource::Insert, batch(&h.table, &[1], &[99]))
        .await;
    assert_eq!(
        h.lookup(&[1, 2]).await,
        vec![(true, Some(99)), (false, None)]
    );
    assert_eq!(h.scan().await, vec![(1, Some(99))]);
}

#[tokio::test]
async fn small_cache_capacity_evicts_but_results_stay_correct() {
    let snapshots = Arc::new(SnapshotCache::new(1));
    let serving = Arc::new(RowServingCache::with_capacities(
        Arc::clone(&snapshots),
        1,
        1,
    ));
    let serving_for_format = Arc::clone(&serving);
    let h = Harness::new(move |meta| RowFormat::with_serving_cache(meta, serving_for_format)).await;
    for i in 1..=6i64 {
        h.write_commit(
            i as u64,
            WriteSource::Insert,
            batch(&h.table, &[i], &[i * 10]),
        )
        .await;
    }
    let expected: Vec<(bool, Option<i64>)> = (1..=6).map(|i| (true, Some(i * 10))).collect();
    for _ in 0..3 {
        assert_eq!(h.lookup(&[1, 2, 3, 4, 5, 6, 7]).await, {
            let mut e = expected.clone();
            e.push((false, None));
            e
        });
    }
    // 容量为 1：缓存条目数不超过容量。
    assert!(serving.pk_index_len_for_test() <= 1);
    assert!(serving.page_len_for_test() <= 1);
    // 容量为 1 时重复读取会发生淘汰与重新加载，但结果正确。
    let pk_before = h.counting.pk();
    assert_eq!(
        h.lookup(&[6, 1]).await,
        vec![(true, Some(60)), (true, Some(10))]
    );
    assert!(
        h.counting.pk() > pk_before,
        "容量为 1 时应发生淘汰后重新读取"
    );
    assert_eq!(
        h.scan().await,
        (1..=6).map(|i| (i, Some(i * 10))).collect::<Vec<_>>()
    );
    assert_eq!(snapshots.metrics().capacity, 1);
}

#[tokio::test]
async fn concurrent_insert_same_key_still_conflicts_with_cache() {
    let h = Harness::default().await;
    // 先写入并点查，填充缓存。
    h.write_commit(9, WriteSource::Insert, batch(&h.table, &[1], &[1]))
        .await;
    let _ = h.lookup(&[1, 9]).await;

    let handle = h.handle();
    let mut w1 = handle
        .writer(TxnId(1), opts(WriteSource::Insert))
        .await
        .unwrap();
    w1.write(batch(&h.table, &[9], &[90])).await.unwrap();
    let p1 = w1.finish().await.unwrap();

    let mut w2 = handle
        .writer(TxnId(2), opts(WriteSource::Insert))
        .await
        .unwrap();
    w2.write(batch(&h.table, &[9], &[91])).await.unwrap();
    let p2 = w2.finish().await.unwrap();

    let o1 = h
        .format
        .commit_insert(Arc::clone(&h.store), &h.table, p1, CommitExtras::default())
        .await
        .unwrap();
    assert!(matches!(o1, CommitOutcome::Committed(_)));

    let err = h
        .format
        .commit_insert(Arc::clone(&h.store), &h.table, p2, CommitExtras::default())
        .await
        .unwrap_err();
    assert!(is_unique_key_conflict(&err));
    assert_eq!(
        err.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey)
    );
    assert_eq!(h.lookup(&[9]).await, vec![(true, Some(90))]);

    // 已缓存的旧索引不应让复检漏掉之后提交的键：再插入键 1 也应冲突。
    let err = h
        .commit_write(3, WriteSource::Insert, batch(&h.table, &[1], &[5]))
        .await
        .unwrap_err();
    assert!(is_unique_key_conflict(&err));
}

#[tokio::test]
async fn restart_rebuilds_empty_cache_from_object_store() {
    let h = Harness::default().await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[5], &[50]))
        .await;
    h.write_commit(2, WriteSource::Insert, batch(&h.table, &[6], &[60]))
        .await;
    assert_eq!(
        h.lookup(&[5, 6]).await,
        vec![(true, Some(50)), (true, Some(60))]
    );
    let _ = h.lookup(&[5, 6]).await;

    // 模拟重启：新的 RowFormat（缓存为空），同一 meta + store。
    let format = RowFormat::new(Arc::clone(&h.meta));
    assert!(format.serving_cache().snapshot_cache().is_empty());
    let handle = format.open(&h.table, Arc::clone(&h.store)).unwrap();
    let pk_before = h.counting.pk();
    let row_before = h.counting.row();
    let head = h.head().await;
    let snap = handle.load_snapshot(&head).await.unwrap();
    assert_eq!(
        lookup_on(handle.as_ref(), snap.as_ref(), &[5, 6]).await,
        vec![(true, Some(50)), (true, Some(60))]
    );
    assert!(
        h.counting.pk() > pk_before,
        "重启后应从对象存储重建 PkIndex"
    );
    assert!(h.counting.row() > row_before, "重启后应从对象存储重建页");
    let pk_rebuilt = h.counting.pk();
    assert_eq!(
        lookup_on(handle.as_ref(), snap.as_ref(), &[5, 6]).await,
        vec![(true, Some(50)), (true, Some(60))]
    );
    assert_eq!(h.counting.pk(), pk_rebuilt);
}

#[tokio::test]
async fn shared_snapshot_cache_instance_is_used_by_row_format() {
    let shared = Arc::new(SnapshotCache::new(7));
    let shared_for_format = Arc::clone(&shared);
    let h = Harness::new(move |meta| RowFormat::with_snapshot_cache(meta, shared_for_format)).await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1], &[10]))
        .await;
    assert_eq!(shared.len(), 0);
    let handle = h.handle();
    let head = h.head().await;
    handle.load_snapshot(&head).await.unwrap();
    assert_eq!(shared.len(), 1, "行存应写入传入的进程快照缓存");
    handle.load_snapshot(&head).await.unwrap();
    let metrics = shared.metrics();
    assert_eq!(metrics.capacity, 7);
    assert_eq!(metrics.hits, 1);
    assert_eq!(h.format.snapshot_cache_metrics(), metrics);
    assert!(Arc::ptr_eq(
        &h.format.serving_cache().snapshot_cache(),
        &shared
    ));
}
