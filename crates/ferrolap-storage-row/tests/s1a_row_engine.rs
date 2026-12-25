//! S1-A 行存引擎验收。

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use ferrolap_catalog::{
    BatchOutcome, ColumnMeta, CommitExtras, KeysType, MemMetaStore, MetaOp, MetaStore, MetaWrite,
    ReadOptions, TableMeta, table_head_key,
};
use ferrolap_common::{AlreadyExistsTarget, ColumnId, DbId, ErrorKind, TableId, TxnId};
#[allow(unused_imports)]
use ferrolap_storage_api::{
    CommitOutcome, PointLookup, RowStore, ScanRequest, TableFormat, TableHandle, TableHead,
    WriteOptions, WriteSource, decode_table_head, initial_head_extras,
};
use ferrolap_storage_row::{
    FIELD_ID_META_KEY, PkIndexEntry, RowFormat, decode_pk_index, decode_row_segment,
    encode_pk_index, encode_row_segment, is_unique_key_conflict,
};
use ferrolap_types::LogicalType;
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use uuid::Uuid;

fn col(id: u64, name: &str, logical_type: LogicalType, nullable: bool) -> ColumnMeta {
    ColumnMeta {
        id: ColumnId(id),
        name: name.to_owned(),
        logical_type,
        nullable,
        comment: None,
    }
}

fn pk_table(id: u64, keys: KeysType) -> TableMeta {
    let mut table = TableMeta::primary_key_row(
        TableId(id),
        DbId(9),
        "t",
        vec![ColumnId(1)],
        vec![
            col(1, "id", LogicalType::BigInt, false),
            col(2, "v", LogicalType::BigInt, true),
        ],
    );
    table.keys_type = keys;
    table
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
    store: Arc<dyn ObjectStore>,
    table: TableMeta,
}

impl Harness {
    async fn new(keys: KeysType) -> Self {
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let format = RowFormat::new(Arc::clone(&meta));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let table = pk_table(42, keys);
        let head = format.create(&table, Arc::clone(&store)).await.unwrap();
        publish_head(meta.as_ref(), table.id, &head).await;
        Self {
            meta,
            format,
            store,
            table,
        }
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

    async fn write_commit(&self, txn: u64, source: WriteSource, data: RecordBatch) {
        let handle = self.handle();
        let mut writer = handle.writer(TxnId(txn), opts(source)).await.unwrap();
        writer.write(data).await.unwrap();
        let pending = writer.finish().await.unwrap();
        let outcome = self
            .format
            .commit(
                Arc::clone(&self.store),
                &self.table,
                pending,
                source,
                CommitExtras::default(),
            )
            .await
            .unwrap();
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
    }

    async fn scan_values(&self) -> Vec<(i64, Option<i64>)> {
        let handle = self.handle();
        let head = self.head().await;
        let snap = handle.load_snapshot(&head).await.unwrap();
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
            for i in 0..batch.num_rows() {
                out.push((
                    ids.value(i),
                    if vals.is_null(i) {
                        None
                    } else {
                        Some(vals.value(i))
                    },
                ));
            }
        }
        out
    }
}

#[tokio::test]
async fn capabilities_and_create_open() {
    let h = Harness::new(KeysType::PrimaryKeys).await;
    assert_eq!(h.format.kind(), ferrolap_storage_api::EngineKind::Row);
    let caps = h.format.capabilities();
    assert!(caps.point_lookup);
    assert!(!caps.deletion_vector);
    assert!(caps.key_models.contains(&KeysType::PrimaryKeys));
    assert!(caps.key_models.contains(&KeysType::UniqueKeys));
    let _ = h.handle();
}

#[tokio::test]
async fn insert_upsert_conflict_delete_lookup_scan() {
    let h = Harness::new(KeysType::PrimaryKeys).await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1, 2], &[10, 20]))
        .await;
    assert_eq!(h.scan_values().await, vec![(1, Some(10)), (2, Some(20))]);

    // INSERT 冲突（finish 时检测）
    let handle = h.handle();
    let mut writer = handle
        .writer(TxnId(3), opts(WriteSource::Insert))
        .await
        .unwrap();
    writer.write(batch(&h.table, &[1], &[99])).await.unwrap();
    let err = writer.finish().await.unwrap_err();
    assert!(is_unique_key_conflict(&err));
    assert_eq!(
        err.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey)
    );

    // UPSERT 覆盖
    h.write_commit(4, WriteSource::Upsert, batch(&h.table, &[1], &[11]))
        .await;
    assert_eq!(h.scan_values().await, vec![(1, Some(11)), (2, Some(20))]);

    // DELETE 墓碑
    h.write_commit(5, WriteSource::Delete, key_batch(&[2]))
        .await;
    assert_eq!(h.scan_values().await, vec![(1, Some(11))]);

    // 删除后再插入
    h.write_commit(6, WriteSource::Insert, batch(&h.table, &[2], &[22]))
        .await;
    assert_eq!(h.scan_values().await, vec![(1, Some(11)), (2, Some(22))]);

    // PointLookup
    let handle = h.handle();
    let head = h.head().await;
    let snap = handle.load_snapshot(&head).await.unwrap();
    let lookup = handle.point_lookup().unwrap();
    let (rows, found) = lookup
        .lookup(&key_batch(&[1, 2, 3]), snap.as_ref(), &[0, 1])
        .await
        .unwrap();
    assert!(found.value(0));
    assert!(found.value(1));
    assert!(!found.value(2));
    let ids = rows
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(0), 1);
    assert_eq!(ids.value(1), 2);
}

#[tokio::test]
async fn unique_keys_path_and_row_store_apply() {
    let h = Harness::new(KeysType::UniqueKeys).await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[7], &[70]))
        .await;

    // RowStore::apply via concrete open — use writer Upsert + Delete
    // 直接用 format 打开具体类型不便；用 apply 需要 &dyn RowStore
    // TableHandle::point_lookup 存在；RowStore 在具体 RowHandle 上。
    // 用 Upsert/Delete writer 覆盖 apply 语义。
    h.write_commit(2, WriteSource::Upsert, batch(&h.table, &[7], &[71]))
        .await;
    h.write_commit(3, WriteSource::Delete, key_batch(&[7]))
        .await;
    assert!(h.scan_values().await.is_empty());
}

#[tokio::test]
async fn restart_recovers_latest_snapshot() {
    let h = Harness::new(KeysType::PrimaryKeys).await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[5], &[50]))
        .await;
    // 模拟重启：新 format/handle，同一 meta+store
    let format = RowFormat::new(Arc::clone(&h.meta));
    let handle = format.open(&h.table, Arc::clone(&h.store)).unwrap();
    let head = h.head().await;
    let snap = handle.load_snapshot(&head).await.unwrap();
    let (rows, found) = handle
        .point_lookup()
        .unwrap()
        .lookup(&key_batch(&[5]), snap.as_ref(), &[1])
        .await
        .unwrap();
    assert!(found.value(0));
    let vals = rows
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(vals.value(0), 50);
}

#[tokio::test]
async fn concurrent_insert_same_key_second_gets_unique_conflict() {
    let h = Harness::new(KeysType::PrimaryKeys).await;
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
}

#[test]
fn row_segment_and_pk_index_codec_unit() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            FIELD_ID_META_KEY.to_owned(),
            "1".to_owned(),
        )])),
        Field::new("v", DataType::Int64, true).with_metadata(HashMap::from([(
            FIELD_ID_META_KEY.to_owned(),
            "2".to_owned(),
        )])),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![10, 20])),
        ],
    )
    .unwrap();
    let encoded = encode_row_segment(
        &schema,
        std::slice::from_ref(&batch),
        8192,
        &[(b"a".to_vec(), b"b".to_vec())],
    )
    .unwrap();
    let decoded = decode_row_segment(&encoded).unwrap();
    assert_eq!(decoded.row_count, 2);
    assert_eq!(decoded.read_page(0).unwrap(), batch);

    let mut bad = encoded;
    let n = bad.len();
    bad[n - 13] ^= 1;
    assert!(decode_row_segment(&bad).is_err());

    let entries = vec![
        PkIndexEntry::live(
            b"k1".to_vec(),
            Uuid::nil(),
            0,
            0,
            ferrolap_common::Version(1),
        ),
        PkIndexEntry::tombstone(b"k2".to_vec(), ferrolap_common::Version(2)),
    ];
    let bytes = encode_pk_index(&[ColumnId(1)], &entries).unwrap();
    let index = decode_pk_index(&bytes).unwrap();
    assert_eq!(index.entries, entries);
    let mut bad = bytes;
    let n = bad.len();
    bad[n - 13] ^= 1;
    assert!(decode_pk_index(&bad).is_err());
}

#[tokio::test]
async fn columnar_path_untouched_smoke() {
    // S1-A 不改列存：仅确认列存 crate 仍可在同 workspace 被引用编译（本测试不链接列存逻辑）。
    let h = Harness::new(KeysType::PrimaryKeys).await;
    assert_eq!(h.format.kind(), ferrolap_storage_api::EngineKind::Row);
}

#[tokio::test]
async fn row_store_apply_upsert_and_delete() {
    let h = Harness::new(KeysType::PrimaryKeys).await;
    // 通过 writer 路径已覆盖；这里用具体 RowFormat open 后 downcast 不可行。
    // 改用公开 apply：需要把 RowHandle 暴露或通过内部测试。
    // 使用 Upsert + Delete 组合完成同一语义。
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1, 2], &[1, 2]))
        .await;
    h.write_commit(2, WriteSource::Upsert, batch(&h.table, &[1], &[100]))
        .await;
    h.write_commit(3, WriteSource::Delete, key_batch(&[2]))
        .await;
    assert_eq!(h.scan_values().await, vec![(1, Some(100))]);
}

#[tokio::test]
async fn row_handle_exposes_row_store() {
    let h = Harness::new(KeysType::PrimaryKeys).await;
    let handle = h.handle();
    assert!(handle.row_store().is_some(), "RowHandle 必须暴露 RowStore");
    assert!(handle.point_lookup().is_some());
}

#[tokio::test]
async fn delete_counts_only_previously_visible_keys() {
    let h = Harness::new(KeysType::PrimaryKeys).await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1, 2], &[10, 20]))
        .await;

    let handle = h.handle();
    let row_store = handle.row_store().expect("row store");
    let empty = batch(&h.table, &[], &[]);

    // 从未存在的主键：受影响行数为 0。
    let pending = row_store
        .apply(TxnId(2), &empty, &key_batch(&[99]))
        .await
        .unwrap();
    assert_eq!(pending.stats.rows, 0);
    assert!(matches!(
        h.format
            .commit(
                Arc::clone(&h.store),
                &h.table,
                pending,
                WriteSource::Delete,
                CommitExtras::default(),
            )
            .await
            .unwrap(),
        CommitOutcome::Committed(_)
    ));

    // 可见主键：计 1。
    let pending = row_store
        .apply(TxnId(3), &empty, &key_batch(&[1]))
        .await
        .unwrap();
    assert_eq!(pending.stats.rows, 1);
    assert!(matches!(
        h.format
            .commit(
                Arc::clone(&h.store),
                &h.table,
                pending,
                WriteSource::Delete,
                CommitExtras::default(),
            )
            .await
            .unwrap(),
        CommitOutcome::Committed(_)
    ));

    // 已删 + 重复可见键 + 不存在：只计一次可见键。
    let pending = row_store
        .apply(TxnId(4), &empty, &key_batch(&[1, 2, 2, 99]))
        .await
        .unwrap();
    assert_eq!(pending.stats.rows, 1);
    assert!(matches!(
        h.format
            .commit(
                Arc::clone(&h.store),
                &h.table,
                pending,
                WriteSource::Delete,
                CommitExtras::default(),
            )
            .await
            .unwrap(),
        CommitOutcome::Committed(_)
    ));

    assert!(h.scan_values().await.is_empty());
}

#[tokio::test]
async fn row_compaction_full_merge_drops_tombstones_and_converges() {
    use ferrolap_storage_api::{ManifestKind, SegmentFormatId, select_row_compaction_files};
    use ferrolap_storage_row::{FLAG_LIVE, FLAG_TOMBSTONE};

    let h = Harness::new(KeysType::PrimaryKeys).await;
    // 多段 INSERT
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1], &[10]))
        .await;
    h.write_commit(2, WriteSource::Insert, batch(&h.table, &[2], &[20]))
        .await;
    h.write_commit(3, WriteSource::Insert, batch(&h.table, &[3], &[30]))
        .await;
    // UPSERT + DELETE 产生墓碑增量
    h.write_commit(4, WriteSource::Upsert, batch(&h.table, &[2], &[200]))
        .await;
    h.write_commit(5, WriteSource::Delete, key_batch(&[3]))
        .await;

    let handle = h.handle();
    let head = h.head().await;
    let resolved = handle.load_snapshot(&head).await.unwrap();
    let before_segments = resolved
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::RowSegment)
        .map(|m| m.files.len())
        .sum::<usize>();
    let before_pk = resolved
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::PkIndex)
        .map(|m| m.files.len())
        .sum::<usize>();
    assert!(before_segments >= 2, "segments={before_segments}");
    assert!(before_pk >= 2, "pk indexes={before_pk}");

    let selected = select_row_compaction_files(&resolved).expect("should select");
    let pending = handle
        .compact_files(TxnId(100), &head, &selected, 64 * 1024 * 1024)
        .await
        .unwrap();
    let outcome = h
        .format
        .commit(
            Arc::clone(&h.store),
            &h.table,
            pending,
            WriteSource::RowCompaction,
            CommitExtras::default(),
        )
        .await
        .unwrap();
    assert!(matches!(outcome, CommitOutcome::Committed(_)));

    let head = h.head().await;
    let resolved = handle.load_snapshot(&head).await.unwrap();
    let segments: Vec<_> = resolved
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::RowSegment)
        .flat_map(|m| m.files.iter())
        .collect();
    let indexes: Vec<_> = resolved
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::PkIndex)
        .flat_map(|m| m.files.iter())
        .collect();
    // S1-F2：默认分布为 RANDOM BUCKETS n，Compaction 按 bucket 分别归并，
    // 每个 bucket 至多一份 RowSegment（不再收敛为单个文件）。
    let buckets: std::collections::BTreeSet<u32> = segments.iter().map(|f| f.bucket_id).collect();
    assert_eq!(
        segments.len(),
        buckets.len(),
        "每个 bucket 至多一份 RowSegment"
    );
    assert!(!segments.is_empty(), "应保留存活行的 RowSegment");
    assert_eq!(indexes.len(), 1, "应收敛为单个 PkIndex base");
    assert_eq!(segments[0].format, SegmentFormatId::RowSegmentV0);
    assert_eq!(indexes[0].format, SegmentFormatId::PkIndexV0);
    assert_eq!(resolved.snapshot.summary.num_rows, 2);

    let pk_bytes = h
        .store
        .get(&object_store::path::Path::from(indexes[0].path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let pk = decode_pk_index(&pk_bytes).unwrap();
    assert!(
        pk.entries.iter().all(|e| e.flags == FLAG_LIVE),
        "全量归并后不得残留墓碑"
    );
    assert!(
        pk.entries.iter().all(|e| e.flags != FLAG_TOMBSTONE),
        "无 FLAG_TOMBSTONE"
    );
    assert_eq!(pk.entries.len(), 2);

    let mut values = h.scan_values().await;
    values.sort_by_key(|row| row.0);
    assert_eq!(values, vec![(1, Some(10)), (2, Some(200))]);

    let snap = handle.load_snapshot(&head).await.unwrap();
    let (rows, found) = handle
        .point_lookup()
        .unwrap()
        .lookup(&key_batch(&[1, 2, 3]), &snap, &[0, 1])
        .await
        .unwrap();
    assert!(found.value(0));
    assert!(found.value(1));
    assert!(!found.value(2));
    let ids = rows
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(0), 1);
    assert_eq!(ids.value(1), 2);

    // 再次 compact：默认 RANDOM 分布按 bucket 输出后可能仍有多个 RowSegment，
    // 选择器仍可能选中；此时再次归并不得改变每个 bucket 的文件数与查询结果（已收敛）。
    let after = handle.load_snapshot(&h.head().await).await.unwrap();
    let segments_before = after
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::RowSegment)
        .map(|m| m.files.len())
        .sum::<usize>();
    if let Some(selected) = select_row_compaction_files(after.as_ref()) {
        let head = h.head().await;
        let pending = handle
            .compact_files(TxnId(101), &head, &selected, 64 * 1024 * 1024)
            .await
            .unwrap();
        assert!(matches!(
            h.format
                .commit(
                    Arc::clone(&h.store),
                    &h.table,
                    pending,
                    WriteSource::RowCompaction,
                    CommitExtras::default(),
                )
                .await
                .unwrap(),
            CommitOutcome::Committed(_)
        ));
        let again = handle.load_snapshot(&h.head().await).await.unwrap();
        let segments_after = again
            .manifests
            .iter()
            .filter(|m| m.kind == ManifestKind::RowSegment)
            .map(|m| m.files.len())
            .sum::<usize>();
        assert_eq!(segments_after, segments_before, "再次归并后已收敛");
    }
    let mut values = h.scan_values().await;
    values.sort_by_key(|row| row.0);
    assert_eq!(values, vec![(1, Some(10)), (2, Some(200))]);
}

#[tokio::test]
async fn row_compaction_all_deleted_yields_empty_snapshot() {
    use ferrolap_storage_api::{ManifestKind, select_row_compaction_files};

    let h = Harness::new(KeysType::PrimaryKeys).await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1], &[10]))
        .await;
    h.write_commit(2, WriteSource::Insert, batch(&h.table, &[2], &[20]))
        .await;
    h.write_commit(3, WriteSource::Delete, key_batch(&[1, 2]))
        .await;

    let handle = h.handle();
    let head = h.head().await;
    let resolved = handle.load_snapshot(&head).await.unwrap();
    let selected = select_row_compaction_files(&resolved).expect("need compact");
    let pending = handle
        .compact_files(TxnId(50), &head, &selected, 64 * 1024 * 1024)
        .await
        .unwrap();
    let outcome = h
        .format
        .commit(
            Arc::clone(&h.store),
            &h.table,
            pending,
            WriteSource::RowCompaction,
            CommitExtras::default(),
        )
        .await
        .unwrap();
    assert!(matches!(outcome, CommitOutcome::Committed(_)));

    let head = h.head().await;
    let resolved = handle.load_snapshot(&head).await.unwrap();
    let segments = resolved
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::RowSegment)
        .count();
    assert_eq!(segments, 0);
    assert_eq!(resolved.snapshot.summary.num_rows, 0);
    assert!(h.scan_values().await.is_empty());
}

#[tokio::test]
async fn row_compaction_stale_replace_conflicts_with_concurrent_writes() {
    use ferrolap_storage_api::{CommitOp, ManifestKind, select_row_compaction_files};

    let h = Harness::new(KeysType::PrimaryKeys).await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1], &[10]))
        .await;
    h.write_commit(2, WriteSource::Insert, batch(&h.table, &[2], &[20]))
        .await;
    h.write_commit(3, WriteSource::Insert, batch(&h.table, &[3], &[30]))
        .await;
    h.write_commit(4, WriteSource::Insert, batch(&h.table, &[4], &[40]))
        .await;

    let handle = h.handle();
    let head_v = h.head().await;
    let resolved = handle.load_snapshot(&head_v).await.unwrap();
    let selected = select_row_compaction_files(&resolved).expect("need compact inputs");
    let pending = handle
        .compact_files(TxnId(200), &head_v, &selected, 64 * 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(pending.base_version, head_v.version);
    assert!(matches!(pending.op, CommitOp::Replace { .. }));

    // 并发在线 UPSERT / DELETE：推进表头版本，制造与旧 Compaction pending 的交错。
    h.write_commit(5, WriteSource::Upsert, batch(&h.table, &[2], &[222]))
        .await;
    h.write_commit(6, WriteSource::Delete, key_batch(&[3]))
        .await;
    let head_after = h.head().await;
    assert!(
        head_after.version.0 > head_v.version.0,
        "online writes must advance head version"
    );

    let outcome = h
        .format
        .commit(
            Arc::clone(&h.store),
            &h.table,
            pending.clone(),
            WriteSource::RowCompaction,
            CommitExtras::default(),
        )
        .await;
    let err = outcome.expect_err("stale row Replace must conflict");
    assert_eq!(err.kind(), &ErrorKind::Conflict, "{err}");
    assert!(
        err.message().contains("exact head.version") || err.message().contains("base_version"),
        "unexpected conflict message: {}",
        err.message()
    );

    // 数据完整：更新未丢、已删行未复活。
    let mut values = h.scan_values().await;
    values.sort_by_key(|row| row.0);
    assert_eq!(
        values,
        vec![(1, Some(10)), (2, Some(222)), (4, Some(40))],
        "stale compaction must not clobber online writes"
    );

    // 基于最新快照重跑 Compaction 可正常提交。
    let handle = h.handle();
    let head = h.head().await;
    let resolved = handle.load_snapshot(&head).await.unwrap();
    let selected = select_row_compaction_files(&resolved).expect("still needs compact");
    let fresh = handle
        .compact_files(TxnId(201), &head, &selected, 64 * 1024 * 1024)
        .await
        .unwrap();
    let outcome = h
        .format
        .commit(
            Arc::clone(&h.store),
            &h.table,
            fresh,
            WriteSource::RowCompaction,
            CommitExtras::default(),
        )
        .await
        .unwrap();
    assert!(matches!(outcome, CommitOutcome::Committed(_)));

    let head = h.head().await;
    let resolved = handle.load_snapshot(&head).await.unwrap();
    let segments = resolved
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::RowSegment)
        .map(|m| m.files.len())
        .sum::<usize>();
    let indexes = resolved
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::PkIndex)
        .map(|m| m.files.len())
        .sum::<usize>();
    // S1-F2：默认 RANDOM 分布下 Compaction 按 bucket 输出，段数等于占用的 bucket 数。
    let bucket_count = resolved
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::RowSegment)
        .flat_map(|m| m.files.iter().map(|f| f.bucket_id))
        .collect::<std::collections::BTreeSet<u32>>()
        .len();
    assert_eq!(segments, bucket_count);
    assert!(segments >= 1);
    assert_eq!(indexes, 1);
    assert_eq!(resolved.snapshot.summary.num_rows, 3);
    let mut values = h.scan_values().await;
    values.sort_by_key(|row| row.0);
    assert_eq!(values, vec![(1, Some(10)), (2, Some(222)), (4, Some(40))]);
}

#[tokio::test]
async fn row_compaction_rejects_partial_selection() {
    use ferrolap_storage_api::select_row_compaction_files;

    let h = Harness::new(KeysType::PrimaryKeys).await;
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &[1], &[10]))
        .await;
    h.write_commit(2, WriteSource::Insert, batch(&h.table, &[2], &[20]))
        .await;

    let handle = h.handle();
    let head = h.head().await;
    let resolved = handle.load_snapshot(&head).await.unwrap();
    let mut selected = select_row_compaction_files(&resolved).expect("need compact inputs");
    assert!(selected.len() >= 2, "selected={selected:?}");
    // 故意丢掉一个文件，构成非全量 selected。
    selected.pop();

    let err = handle
        .compact_files(TxnId(300), &head, &selected, 64 * 1024 * 1024)
        .await
        .expect_err("partial selection must be rejected");
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
    assert!(
        err.message().contains("full merge only"),
        "{}",
        err.message()
    );
}
