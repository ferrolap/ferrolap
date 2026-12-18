//! S1-E2 端到端：真实 Snapshot/Manifest + MetaStore CAS + 分布式过滤/聚合/JOIN。
//!
//! - 计算节点写入 Parquet / RowSegment 与 Manifest/Snapshot 到共享 ObjectStore
//! - 元数据侧对 `t/head/{table_id}` 做 CAS（无 2PC）
//! - 其他计算节点从 CAS 后的表头解析文件清单，绑定 BoundScanPlan 扫描
//! - 过滤在 leaf 侧执行；GROUP BY / JOIN 经 HashPartition 分区汇聚

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use arrow::array::{Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, BuildInfo, MemMetaStore, MetaOp, MetaStore, NodeAddrs, NodeInfo, NodeResources,
    NodeState, ReadOptions, RoleSet, table_head_key,
};
use ferrolap_common::{NodeId, QueryId, Result, TableId, TxnId, Version};
use ferrolap_session::distributed::{
    AssignPolicy, CancellationToken, ComputeExecRequest, ComputeExecutor,
    ConsistentHashScanAssigner, FragmentDispatcher, FragmentId, InProcessDispatcher,
    InstanceAssignment, InstanceId, LocalChannelExchange, ObjectStoreSegmentReader, ScanFileRef,
    ScanPushDown, SegmentBatchReader, SharedObjectStore, TableSnapshotRef, batch_row_fingerprints,
    bind_scan_plan, concat_batches, filter_i64_eq, hash_join_i64, merge_group_sums_i64,
    partial_group_sum_i64, split_scan_gather_dag, split_scan_hash_gather_dag,
};
use ferrolap_storage_api::{
    DataFileEntry, FileColumnStats, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind,
    ManifestOrigin, ManifestRef, PlannedFile, PruningMetrics, SNAPSHOT_FORMAT_VERSION, ScanPlan,
    SegmentFormatId, Snapshot, SnapshotOp, TableHead, TableSummary, decode_manifest,
    decode_snapshot, decode_table_head, encode_manifest, encode_snapshot, encode_table_head,
    new_file_id,
};
use ferrolap_storage_row::{decode_row_segment, encode_row_segment};
use ferrolap_types::BUCKET_SCHEME_V1;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("grp", DataType::Int64, true),
        Field::new("val", DataType::Int64, true),
    ]))
}

fn batch(ids: &[i64], grps: &[i64], vals: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int64Array::from(grps.to_vec())),
            Arc::new(Int64Array::from(vals.to_vec())),
        ],
    )
    .unwrap()
}

fn parquet_bytes(batch: &RecordBatch) -> Bytes {
    let mut buf = Vec::new();
    {
        let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(batch).unwrap();
        w.close().unwrap();
    }
    Bytes::from(buf)
}

fn row_segment_bytes(batch: &RecordBatch) -> Bytes {
    let keys = vec![(b"min".to_vec(), b"max".to_vec())];
    Bytes::from(encode_row_segment(&schema(), std::slice::from_ref(batch), 8192, &keys).unwrap())
}

struct ParquetAndRowSegmentReader {
    inner: ObjectStoreSegmentReader,
    store: SharedObjectStore,
}

#[async_trait]
impl SegmentBatchReader for ParquetAndRowSegmentReader {
    async fn read_file(&self, file: &ScanFileRef) -> Result<Vec<RecordBatch>> {
        match file.format {
            SegmentFormatId::ParquetV0 => self.inner.read_file(file).await,
            SegmentFormatId::RowSegmentV0 => {
                let data = self
                    .store
                    .get(&Path::from(file.path.as_str()))
                    .await
                    .map_err(|err| ferrolap_common::Error::internal(format!("get: {err}")))?
                    .bytes()
                    .await
                    .map_err(|err| ferrolap_common::Error::internal(format!("bytes: {err}")))?;
                decode_row_segment(data.as_ref())?.read_all_pages()
            }
            other => Err(ferrolap_common::Error::unsupported(format!(
                "unsupported {other:?}"
            ))),
        }
    }
}

fn node(id: u64) -> NodeInfo {
    NodeInfo {
        format_version: 1,
        node_id: NodeId(id),
        roles: RoleSet::compute_only(),
        compute_group: "default".into(),
        addrs: NodeAddrs::default(),
        resources: NodeResources::default(),
        zone: String::new(),
        build: BuildInfo::default(),
        state: NodeState::Active,
        started_ms: id,
    }
}

fn empty_plan(files: Vec<PlannedFile>) -> ScanPlan {
    ScanPlan {
        file_groups: if files.is_empty() {
            Vec::new()
        } else {
            vec![files]
        },
        statistics: Default::default(),
        pruning: PruningMetrics {
            manifests_before: 0,
            manifests_after: 0,
            files_before: 0,
            files_after: 0,
            bytes_before: 0,
            bytes_after: 0,
        },
        pushdown: Vec::new(),
        agg_result: None,
        output_order: None,
    }
}

fn sorted_fps(batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    if batches.is_empty() {
        return Vec::new();
    }
    let merged = concat_batches(batches[0].schema(), batches).unwrap();
    let mut fps = batch_row_fingerprints(&merged).unwrap();
    fps.sort();
    fps
}

async fn cas_head(meta: &MemMetaStore, table: TableId, expected: Option<Bytes>, head: &TableHead) {
    let key = table_head_key(table);
    let value = Bytes::from(encode_table_head(head).unwrap());
    match meta
        .write_batch(vec![
            MetaOp::Expect {
                key: key.clone(),
                expected,
            },
            MetaOp::Put { key, value },
        ])
        .await
        .unwrap()
    {
        BatchOutcome::Applied { .. } => {}
        BatchOutcome::Conflict { .. } => panic!("head CAS conflict"),
    }
}

/// Compute node writes segments + manifest + snapshot; returns snapshot object path.
async fn compute_commit_snapshot(
    store: &SharedObjectStore,
    table: TableId,
    version: Version,
    parent: Option<(Version, String)>,
    files: Vec<(String, SegmentFormatId, u32, Bytes, u64)>,
) -> String {
    let mut entries = Vec::new();
    let mut buckets = Vec::new();
    let mut num_rows = 0u64;
    let mut bytes = 0u64;
    for (path, format, bucket, payload, rows) in &files {
        store
            .put(
                &Path::from(path.as_str()),
                PutPayload::from(payload.clone()),
            )
            .await
            .unwrap();
        entries.push(DataFileEntry {
            path: path.clone(),
            format: *format,
            bucket_id: *bucket,
            bucket_scheme_version: BUCKET_SCHEME_V1,
            partition_id: None,
            num_rows: *rows,
            file_size: payload.len() as u64,
            footer_size: 0,
            created_ms: 1,
            columns: vec![],
            sort_key: vec![],
            deletion_vector: None,
        });
        buckets.push(*bucket);
        num_rows += rows;
        bytes += payload.len() as u64;
    }
    let kind = if entries
        .iter()
        .any(|e| e.format == SegmentFormatId::RowSegmentV0)
    {
        ManifestKind::RowSegment
    } else {
        ManifestKind::ColumnSegment
    };
    let manifest = Manifest {
        format_version: MANIFEST_FORMAT_VERSION,
        manifest_id: new_file_id(),
        table_id: table,
        schema_version: 1,
        kind,
        created_by: ManifestOrigin::Commit { txn: TxnId(1) },
        files: entries,
    };
    let manifest_path = format!("db_1/tbl_{}/manifest/{}.json", table.0, version.0);
    let manifest_bytes = encode_manifest(&manifest).unwrap();
    store
        .put(
            &Path::from(manifest_path.as_str()),
            PutPayload::from(Bytes::from(manifest_bytes)),
        )
        .await
        .unwrap();

    let snapshot_id = new_file_id();
    let snapshot_path = format!(
        "db_1/tbl_{}/snapshot/{:020}_{snapshot_id}.json",
        table.0, version.0
    );
    let snapshot = Snapshot {
        format_version: SNAPSHOT_FORMAT_VERSION,
        snapshot_id,
        table_id: table,
        version,
        parent_version: parent.as_ref().map(|(v, _)| *v),
        parent_path: parent.map(|(_, p)| p),
        schema_version: 1,
        timestamp_ms: version.0 as i64,
        operation: if version.0 == 1 {
            SnapshotOp::Create
        } else {
            SnapshotOp::Append {
                txn: TxnId(version.0),
            }
        },
        manifests: vec![ManifestRef {
            path: manifest_path,
            kind,
            added_in_version: version,
            num_files: files.len() as u32,
            num_rows,
            bytes,
            buckets,
            column_ranges: vec![],
            columns: vec![],
        }],
        summary: TableSummary {
            num_rows,
            bytes,
            num_files: files.len() as u32,
            num_manifests: 1,
            columns: vec![],
        },
        properties: BTreeMap::new(),
    };
    let snap_bytes = encode_snapshot(&snapshot).unwrap();
    store
        .put(
            &Path::from(snapshot_path.as_str()),
            PutPayload::from(Bytes::from(snap_bytes)),
        )
        .await
        .unwrap();
    snapshot_path
}

/// Metadata / planning side: read head -> snapshot -> manifests -> PlannedFile list.
async fn planned_files_from_head(
    meta: &MemMetaStore,
    store: &SharedObjectStore,
    table: TableId,
) -> (TableHead, Vec<PlannedFile>, Vec<ScanFileRef>) {
    let raw = meta
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .expect("table head");
    let head = decode_table_head(&raw).unwrap();
    let snap_bytes = store
        .get(&Path::from(head.snapshot_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot = decode_snapshot(&head.snapshot_path, &snap_bytes).unwrap();
    let mut planned = Vec::new();
    let mut refs = Vec::new();
    for mref in &snapshot.manifests {
        let bytes = store
            .get(&Path::from(mref.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = decode_manifest(&mref.path, &bytes).unwrap();
        for file in manifest.files {
            planned.push(PlannedFile {
                path: Path::from(file.path.as_str()),
                size: file.file_size,
                last_modified: UNIX_EPOCH,
                footer_size_hint: file.footer_size as usize,
                bucket_id: file.bucket_id,
                stats: FileColumnStats::default(),
                row_groups: None,
            });
            refs.push(ScanFileRef {
                path: file.path,
                size: file.file_size,
                bucket_id: file.bucket_id,
                format: file.format,
            });
        }
    }
    (head, planned, refs)
}

fn make_executors(
    store: SharedObjectStore,
    reader: Arc<dyn SegmentBatchReader>,
    nodes: &[NodeInfo],
) -> HashMap<NodeId, Arc<ComputeExecutor>> {
    let mut executors = HashMap::new();
    for n in nodes {
        executors.insert(
            n.node_id,
            Arc::new(ComputeExecutor::with_reader(
                format!("n{}", n.node_id.0),
                Arc::clone(&store),
                Arc::clone(&reader),
            )),
        );
    }
    executors
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e_snapshot_cas_and_distributed_ops() {
    let meta = Arc::new(MemMetaStore::new());
    let store: SharedObjectStore = Arc::new(InMemory::new());
    let reader: Arc<dyn SegmentBatchReader> = Arc::new(ParquetAndRowSegmentReader {
        inner: ObjectStoreSegmentReader::new(Arc::clone(&store)),
        store: Arc::clone(&store),
    });
    let table = TableId(42);
    let nodes = vec![node(1), node(2), node(3)];

    // ---- v1: compute writes parquet + row segment, metadata CAS ----
    let col = batch(&[1, 2], &[10, 10], &[100, 200]);
    let row = batch(&[3], &[20], &[300]);
    let col_bytes = parquet_bytes(&col);
    let row_bytes = row_segment_bytes(&row);
    let snap_v1 = compute_commit_snapshot(
        &store,
        table,
        Version(1),
        None,
        vec![
            (
                "db_1/tbl_42/data/v1-col.parquet".into(),
                SegmentFormatId::ParquetV0,
                0,
                col_bytes.clone(),
                2,
            ),
            (
                "db_1/tbl_42/data/v1-row.seg".into(),
                SegmentFormatId::RowSegmentV0,
                1,
                row_bytes.clone(),
                1,
            ),
        ],
    )
    .await;
    cas_head(
        &meta,
        table,
        None,
        &TableHead::new(Version(1), snap_v1.clone(), 0),
    )
    .await;

    let (head1, planned_v1, refs_v1) = planned_files_from_head(&meta, &store, table).await;
    assert_eq!(head1.version, Version(1));
    assert_eq!(planned_v1.len(), 2);

    let bound_v1 = bind_scan_plan(
        TableSnapshotRef {
            table_id: table,
            version: head1.version,
            snapshot_path: head1.snapshot_path.clone(),
            schema_version: 1,
        },
        empty_plan(planned_v1.clone()),
    );
    // Preserve formats from manifest-derived refs when assigning.
    let mut assignments = bound_v1
        .assign_to_nodes(
            QueryId(1),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    for a in &mut assignments {
        for f in &mut a.files {
            if let Some(src) = refs_v1.iter().find(|r| r.path == f.path) {
                f.format = src.format;
            }
        }
    }

    let executors = make_executors(Arc::clone(&store), Arc::clone(&reader), &nodes);
    let dispatcher = InProcessDispatcher::new(executors, Arc::new(LocalChannelExchange::new(16)));
    let instances: Vec<_> = assignments
        .iter()
        .enumerate()
        .map(|(i, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(1),
                fragment: FragmentId(i as u32),
                index: 0,
            },
            node: a.node_id,
            files: a.files.clone(),
            row_visibility: None,
        })
        .collect();

    // Leaf-side filter: only grp == 10.
    let pushdown = ScanPushDown {
        projection: None,
        filter_i64_eq: Some((1, 10)),
    };
    let dag_filter = split_scan_gather_dag(QueryId(1), &bound_v1, &assignments, pushdown.clone());
    let filtered = dispatcher
        .exec(QueryId(1), &dag_filter, &instances)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    // Assert filter happened on leaves (distributed), not only post-gather.
    for leaf in &filtered.leaf_results {
        for batch in &leaf.batches {
            let grps = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                assert!(!grps.is_null(i));
                assert_eq!(grps.value(i), 10);
            }
        }
    }
    let single = ComputeExecutor::with_reader("single", Arc::clone(&store), Arc::clone(&reader));
    let base_all = single
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(99),
            fragment_id: FragmentId(0),
            snapshot: TableSnapshotRef {
                table_id: table,
                version: Version(1),
                snapshot_path: head1.snapshot_path.clone(),
                schema_version: 1,
            },
            files: refs_v1.clone(),
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            row_visibility: None,
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();
    let mut expected_filtered = Vec::new();
    for b in &base_all.batches {
        expected_filtered.push(filter_i64_eq(b, 1, 10).unwrap());
    }
    assert_eq!(
        sorted_fps(&filtered.gathered),
        sorted_fps(&expected_filtered)
    );

    // Distributed GROUP BY grp SUM(val) via HashPartition.
    let dag_agg = split_scan_hash_gather_dag(
        QueryId(2),
        &bound_v1,
        &assignments,
        4,
        vec![1],
        ScanPushDown::default(),
    );
    let instances2: Vec<_> = assignments
        .iter()
        .enumerate()
        .map(|(i, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(2),
                fragment: FragmentId(i as u32),
                index: 0,
            },
            node: a.node_id,
            files: a.files.clone(),
            row_visibility: None,
        })
        .collect();
    let agg = dispatcher
        .exec_group_sum(QueryId(2), &dag_agg, &instances2, 1, 2)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    for leaf in &agg.leaf_results {
        for batch in &leaf.batches {
            assert_eq!(batch.num_columns(), 3);
        }
    }
    let mut parts = Vec::new();
    for b in &base_all.batches {
        parts.push(partial_group_sum_i64(b, 1, 2).unwrap());
    }
    let expected_agg = merge_group_sums_i64(&parts).unwrap();
    let got_agg = merge_group_sums_i64(&agg.gathered).unwrap();
    assert_eq!(sorted_fps(&[got_agg]), sorted_fps(&[expected_agg]));

    // Distributed hash join against a second relation (also from object store).
    let right = batch(&[2, 3, 9], &[0, 0, 0], &[7, 8, 9]);
    let right_bytes = parquet_bytes(&right);
    store
        .put(
            &Path::from("db_1/tbl_42/data/right.parquet"),
            PutPayload::from(right_bytes.clone()),
        )
        .await
        .unwrap();
    let right_planned = vec![PlannedFile {
        path: Path::from("db_1/tbl_42/data/right.parquet"),
        size: right_bytes.len() as u64,
        last_modified: UNIX_EPOCH,
        footer_size_hint: 0,
        bucket_id: 0,
        stats: FileColumnStats::default(),
        row_groups: None,
    }];
    let right_bound = bind_scan_plan(
        TableSnapshotRef {
            table_id: TableId(99),
            version: Version(1),
            snapshot_path: "right-snap".into(),
            schema_version: 1,
        },
        empty_plan(right_planned),
    );
    let right_assign = right_bound
        .assign_to_nodes(
            QueryId(3),
            &ConsistentHashScanAssigner,
            &nodes[..1],
            AssignPolicy::default(),
        )
        .unwrap();
    let left_dag =
        split_scan_gather_dag(QueryId(3), &bound_v1, &assignments, ScanPushDown::default());
    let right_dag = split_scan_gather_dag(
        QueryId(3),
        &right_bound,
        &right_assign,
        ScanPushDown::default(),
    );
    // Use hash-join entry that opens per-partition channels itself.
    let left_inst: Vec<_> = assignments
        .iter()
        .enumerate()
        .map(|(i, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(3),
                fragment: FragmentId(i as u32),
                index: 0,
            },
            node: a.node_id,
            files: a.files.clone(),
            row_visibility: None,
        })
        .collect();
    let right_inst: Vec<_> = right_assign
        .iter()
        .enumerate()
        .map(|(i, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(3),
                fragment: FragmentId(i as u32),
                index: 0,
            },
            node: a.node_id,
            files: a
                .files
                .iter()
                .cloned()
                .map(|mut f| {
                    f.format = SegmentFormatId::ParquetV0;
                    f
                })
                .collect(),
            row_visibility: None,
        })
        .collect();
    let joined = dispatcher
        .exec_hash_join(
            QueryId(3),
            &left_dag,
            &left_inst,
            &right_dag,
            &right_inst,
            0,
            0,
            4,
            BUCKET_SCHEME_V1,
        )
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    let right_scan = single
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(98),
            fragment_id: FragmentId(0),
            snapshot: TableSnapshotRef {
                table_id: TableId(99),
                version: Version(1),
                snapshot_path: "right-snap".into(),
                schema_version: 1,
            },
            files: vec![ScanFileRef {
                path: "db_1/tbl_42/data/right.parquet".into(),
                size: right_bytes.len() as u64,
                bucket_id: 0,
                format: SegmentFormatId::ParquetV0,
            }],
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            row_visibility: None,
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();
    let left_merged = concat_batches(schema(), &base_all.batches).unwrap();
    let right_merged = concat_batches(schema(), &right_scan.batches).unwrap();
    let expected_join = hash_join_i64(&left_merged, &right_merged, 0, 0).unwrap();
    assert_eq!(sorted_fps(&joined.gathered), sorted_fps(&[expected_join]));

    // ---- v2: new segment via compute write + CAS; old bound still sees v1 only ----
    let col2 = batch(&[4], &[30], &[400]);
    let col2_bytes = parquet_bytes(&col2);
    let snap_v2 = compute_commit_snapshot(
        &store,
        table,
        Version(2),
        Some((Version(1), snap_v1.clone())),
        vec![
            (
                "db_1/tbl_42/data/v1-col.parquet".into(),
                SegmentFormatId::ParquetV0,
                0,
                col_bytes.clone(),
                2,
            ),
            (
                "db_1/tbl_42/data/v1-row.seg".into(),
                SegmentFormatId::RowSegmentV0,
                1,
                row_bytes.clone(),
                1,
            ),
            (
                "db_1/tbl_42/data/v2-col.parquet".into(),
                SegmentFormatId::ParquetV0,
                2,
                col2_bytes.clone(),
                1,
            ),
        ],
    )
    .await;
    let raw_v1 = meta
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    cas_head(
        &meta,
        table,
        Some(raw_v1),
        &TableHead::new(Version(2), snap_v2.clone(), 0),
    )
    .await;

    // Old plan (bound at v1) still has 2 files / 3 rows when scanned with v1 refs.
    let old_scan = single
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(97),
            fragment_id: FragmentId(0),
            snapshot: TableSnapshotRef {
                table_id: table,
                version: Version(1),
                snapshot_path: snap_v1,
                schema_version: 1,
            },
            files: refs_v1,
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            row_visibility: None,
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();
    assert_eq!(
        old_scan.batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        3
    );

    // New head -> parse manifests -> other compute nodes see 4 rows.
    let (head2, planned_v2, refs_v2) = planned_files_from_head(&meta, &store, table).await;
    assert_eq!(head2.version, Version(2));
    assert_eq!(planned_v2.len(), 3);
    let bound_v2 = bind_scan_plan(
        TableSnapshotRef {
            table_id: table,
            version: head2.version,
            snapshot_path: head2.snapshot_path.clone(),
            schema_version: 1,
        },
        empty_plan(planned_v2),
    );
    let mut assign_v2 = bound_v2
        .assign_to_nodes(
            QueryId(4),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    for a in &mut assign_v2 {
        for f in &mut a.files {
            if let Some(src) = refs_v2.iter().find(|r| r.path == f.path) {
                f.format = src.format;
            }
        }
    }
    let dag_v2 = split_scan_gather_dag(QueryId(4), &bound_v2, &assign_v2, ScanPushDown::default());
    let inst_v2: Vec<_> = assign_v2
        .iter()
        .enumerate()
        .map(|(i, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(4),
                fragment: FragmentId(i as u32),
                index: 0,
            },
            node: a.node_id,
            files: a.files.clone(),
            row_visibility: None,
        })
        .collect();
    let new_scan = dispatcher
        .exec(QueryId(4), &dag_v2, &inst_v2)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    assert_eq!(
        new_scan
            .gathered
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        4
    );
    assert!(
        new_scan
            .leaf_results
            .iter()
            .any(|leaf| leaf.snapshot_path.contains("00000000000000000002_"))
    );
}
