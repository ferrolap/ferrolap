//! S1-E2：进程内多计算节点 + 真实 Snapshot/Manifest + MetaStore CAS + 分布式算子。
//!
//! - 计算侧写出 Segment / Manifest / Snapshot 到共享 ObjectStore
//! - 元数据侧对 `t/head/{table_id}` 做 CAS（无 2PC）
//! - 规划侧从 CAS 后的表头解析 snapshot/manifest 得到文件清单并绑定 BoundScanPlan
//! - 过滤在 leaf 侧执行；GROUP BY / JOIN 经 HashPartition 分区汇聚
//! - `ComputeExecutor` 执行期零 MetaStore 依赖

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use arrow::array::{Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, BuildInfo, MemMetaStore, MetaOp, MetaStore, NodeAddrs, NodeInfo, NodeResources,
    NodeState, ReadOptions, RoleSet, table_head_key,
};
use ferrolap_common::{NodeId, QueryId, TableId, TxnId, Version};
use ferrolap_query::distributed::{
    AssignPolicy, CancelReason, CancellationToken, ComputeExecRequest, ComputeExecutor,
    ConsistentHashScanAssigner, FragmentDispatcher, FragmentId, InProcessDispatcher,
    InstanceAssignment, InstanceId, LocalChannelExchange, ScanFileRef, ScanPushDown,
    TableSnapshotRef, batch_row_fingerprints, bind_scan_plan, concat_batches, filter_i64_eq,
    hash_join_i64, merge_group_sums_i64, partial_group_sum_i64, split_scan_gather_dag,
    split_scan_hash_gather_dag,
};
use ferrolap_storage_api::{
    DataFileEntry, FileColumnStats, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind,
    ManifestOrigin, ManifestRef, PlannedFile, PruningMetrics, SNAPSHOT_FORMAT_VERSION, ScanPlan,
    SegmentFormatId, Snapshot, SnapshotOp, TableHead, TableSummary, decode_manifest,
    decode_snapshot, decode_table_head, encode_manifest, encode_snapshot, encode_table_head,
    new_file_id,
};
use ferrolap_types::BUCKET_SCHEME_V1;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;

fn schema() -> Arc<Schema> {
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
        started_ms: 1_000 + id,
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

/// Compute-side write: segments + manifest + snapshot onto the shared store.
async fn compute_commit_snapshot(
    store: &dyn object_store::ObjectStore,
    table: TableId,
    version: Version,
    parent: Option<(Version, String)>,
    files: Vec<(String, u32, Bytes, u64)>,
) -> String {
    let mut entries = Vec::new();
    let mut buckets = Vec::new();
    let mut num_rows = 0u64;
    let mut bytes_total = 0u64;
    for (path, bucket, payload, rows) in &files {
        store
            .put(
                &Path::from(path.as_str()),
                PutPayload::from(payload.clone()),
            )
            .await
            .unwrap();
        entries.push(DataFileEntry {
            path: path.clone(),
            format: SegmentFormatId::ParquetV0,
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
        bytes_total += payload.len() as u64;
    }
    let kind = ManifestKind::ColumnSegment;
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
    store
        .put(
            &Path::from(manifest_path.as_str()),
            PutPayload::from(Bytes::from(encode_manifest(&manifest).unwrap())),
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
            bytes: bytes_total,
            buckets,
            column_ranges: vec![],
            columns: vec![],
        }],
        summary: TableSummary {
            num_rows,
            bytes: bytes_total,
            num_files: files.len() as u32,
            num_manifests: 1,
            columns: vec![],
        },
        properties: BTreeMap::new(),
    };
    store
        .put(
            &Path::from(snapshot_path.as_str()),
            PutPayload::from(Bytes::from(encode_snapshot(&snapshot).unwrap())),
        )
        .await
        .unwrap();
    snapshot_path
}

/// Planning side: MetaStore head -> snapshot -> manifests -> PlannedFile / ScanFileRef.
async fn planned_files_from_head(
    meta: &MemMetaStore,
    store: &dyn object_store::ObjectStore,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e_metastore_cas_visibility_and_distributed_ops() {
    let meta = Arc::new(MemMetaStore::new());
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let table = TableId(7);
    let nodes = vec![node(1), node(2), node(3)];

    // ---- v1: compute writes parquet segments + snapshot; metadata CAS ----
    let b1 = batch(&[1, 2], &[10, 10], &[100, 200]);
    let b2 = batch(&[3], &[20], &[300]);
    let p1 = parquet_bytes(&b1);
    let p2 = parquet_bytes(&b2);
    let snap_v1 = compute_commit_snapshot(
        store.as_ref(),
        table,
        Version(1),
        None,
        vec![
            ("db_1/tbl_7/data/v1-a.parquet".into(), 0, p1.clone(), 2),
            ("db_1/tbl_7/data/v1-b.parquet".into(), 1, p2.clone(), 1),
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

    let (head1, planned_v1, refs_v1) = planned_files_from_head(&meta, store.as_ref(), table).await;
    assert_eq!(head1.version, Version(1));
    assert_eq!(planned_v1.len(), 2);

    let mut executors = HashMap::new();
    for n in &nodes {
        executors.insert(
            n.node_id,
            Arc::new(ComputeExecutor::new(
                format!("c{}", n.node_id.0),
                Arc::clone(&store),
            )),
        );
    }
    let dispatcher = InProcessDispatcher::new(executors, Arc::new(LocalChannelExchange::new(16)));
    let assigner = ConsistentHashScanAssigner;

    let bound_v1 = bind_scan_plan(
        TableSnapshotRef {
            table_id: table,
            version: head1.version,
            snapshot_path: head1.snapshot_path.clone(),
            schema_version: 1,
        },
        empty_plan(planned_v1.clone()),
    );
    let assignments = bound_v1
        .assign_to_nodes(QueryId(1), &assigner, &nodes, AssignPolicy::default())
        .unwrap();
    let instances: Vec<_> = assignments
        .iter()
        .enumerate()
        .map(|(idx, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(1),
                fragment: FragmentId(idx as u32),
                index: 0,
            },
            node: a.node_id,
            files: a.files.clone(),
            row_visibility: None,
        })
        .collect();

    // Leaf-side filter (distributed), compared to single-node with same pushdown.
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
    let single = ComputeExecutor::new("single", Arc::clone(&store));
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

    // Distributed GROUP BY via HashPartition + FinalGroupSum.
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
        .map(|(idx, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(2),
                fragment: FragmentId(idx as u32),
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
    let mut parts = Vec::new();
    for b in &base_all.batches {
        parts.push(partial_group_sum_i64(b, 1, 2).unwrap());
    }
    let expected_agg = merge_group_sums_i64(&parts).unwrap();
    let got_agg = merge_group_sums_i64(&agg.gathered).unwrap();
    assert_eq!(sorted_fps(&[got_agg]), sorted_fps(&[expected_agg]));

    // Distributed hash join (HashPartition shuffle of left + right).
    let right = batch(&[2, 3, 9], &[0, 0, 0], &[7, 8, 9]);
    let right_bytes = parquet_bytes(&right);
    store
        .put(
            &Path::from("db_1/tbl_7/data/right.parquet"),
            PutPayload::from(right_bytes.clone()),
        )
        .await
        .unwrap();
    let right_planned = vec![PlannedFile {
        path: Path::from("db_1/tbl_7/data/right.parquet"),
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
        .assign_to_nodes(QueryId(3), &assigner, &nodes, AssignPolicy::default())
        .unwrap();
    let left_dag =
        split_scan_gather_dag(QueryId(3), &bound_v1, &assignments, ScanPushDown::default());
    let right_dag = split_scan_gather_dag(
        QueryId(3),
        &right_bound,
        &right_assign,
        ScanPushDown::default(),
    );
    let left_inst: Vec<_> = assignments
        .iter()
        .enumerate()
        .map(|(idx, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(3),
                fragment: FragmentId(idx as u32),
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
        .map(|(idx, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(3),
                fragment: FragmentId(idx as u32),
                index: 0,
            },
            node: a.node_id,
            files: a.files.clone(),
            row_visibility: None,
        })
        .collect();
    let join = dispatcher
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
                path: "db_1/tbl_7/data/right.parquet".into(),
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
    assert_eq!(sorted_fps(&join.gathered), sorted_fps(&[expected_join]));

    // ---- v2 CAS: old bound still sees v1; new head parse sees new file ----
    let b3 = batch(&[4], &[30], &[400]);
    let p3 = parquet_bytes(&b3);
    let snap_v2 = compute_commit_snapshot(
        store.as_ref(),
        table,
        Version(2),
        Some((Version(1), snap_v1.clone())),
        vec![
            ("db_1/tbl_7/data/v1-a.parquet".into(), 0, p1.clone(), 2),
            ("db_1/tbl_7/data/v1-b.parquet".into(), 1, p2.clone(), 1),
            ("db_1/tbl_7/data/v2-c.parquet".into(), 2, p3.clone(), 1),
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

    // Old bound (v1) still only has 3 rows.
    let dag_old =
        split_scan_gather_dag(QueryId(4), &bound_v1, &assignments, ScanPushDown::default());
    let old_scan = dispatcher
        .exec(QueryId(4), &dag_old, &instances)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    let old_rows: usize = old_scan.gathered.iter().map(|b| b.num_rows()).sum();
    assert_eq!(old_rows, 3);

    let (head2, planned_v2, _) = planned_files_from_head(&meta, store.as_ref(), table).await;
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
    let assignments2 = bound_v2
        .assign_to_nodes(QueryId(5), &assigner, &nodes, AssignPolicy::default())
        .unwrap();
    let dag2 = split_scan_gather_dag(
        QueryId(5),
        &bound_v2,
        &assignments2,
        ScanPushDown::default(),
    );
    let instance2: Vec<_> = assignments2
        .iter()
        .enumerate()
        .map(|(idx, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(5),
                fragment: FragmentId(idx as u32),
                index: 0,
            },
            node: a.node_id,
            files: a.files.clone(),
            row_visibility: None,
        })
        .collect();
    let dist2 = dispatcher
        .exec(QueryId(5), &dag2, &instance2)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    let rows: usize = dist2.gathered.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 4);
    assert!(
        dist2
            .leaf_results
            .iter()
            .any(|leaf| leaf.snapshot_path == head2.snapshot_path)
    );

    dispatcher
        .cancel(QueryId(6), CancelReason::Test)
        .await
        .unwrap();
}
