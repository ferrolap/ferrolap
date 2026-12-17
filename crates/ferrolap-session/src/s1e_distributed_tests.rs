//! S1-E2：进程内多计算节点 + 真实 MemMetaStore `t/head/{table_id}` CAS 可见性。
//!
//! `ComputeExecutor` 本身仍零 MetaStore 依赖；本模块只在规划 / 提交侧使用
//! [`MemMetaStore`]，验证 CAS 提交后的新快照文件列表可被各计算节点扫描到，
//! 且过滤 / 聚合 / GROUP BY / JOIN 结果与单机逐行一致。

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
use ferrolap_common::{NodeId, QueryId, TableId, Version};
use ferrolap_query::distributed::{
    AssignPolicy, CancelReason, ComputeExecRequest, ComputeExecutor, ConsistentHashScanAssigner,
    FragmentDispatcher, FragmentId, InProcessDispatcher, InstanceAssignment, InstanceId,
    LocalChannelExchange, ScanFileRef, ScanPushDown, TableSnapshotRef, batch_row_fingerprints,
    bind_scan_plan, concat_batches, filter_i64_eq, split_scan_gather_dag,
};
use ferrolap_storage_api::{
    FileColumnStats, PlannedFile, PruningMetrics, ScanPlan, SegmentFormatId, TableHead,
    encode_table_head,
};
use ferrolap_types::BUCKET_SCHEME_V1;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;
use tokio_util::sync::CancellationToken;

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

fn group_sum(batches: &[RecordBatch]) -> BTreeMap<i64, i64> {
    let mut out = BTreeMap::new();
    for batch in batches {
        let grp = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let val = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            if grp.is_null(i) || val.is_null(i) {
                continue;
            }
            *out.entry(grp.value(i)).or_insert(0) += val.value(i);
        }
    }
    out
}

fn equi_join_ids(left: &[RecordBatch], right: &[RecordBatch]) -> Vec<(i64, i64, i64)> {
    let mut right_index: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for batch in right {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vals = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            if ids.is_null(i) || vals.is_null(i) {
                continue;
            }
            right_index
                .entry(ids.value(i))
                .or_default()
                .push(vals.value(i));
        }
    }
    let mut rows = Vec::new();
    for batch in left {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vals = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            if ids.is_null(i) || vals.is_null(i) {
                continue;
            }
            if let Some(matches) = right_index.get(&ids.value(i)) {
                for &rv in matches {
                    rows.push((ids.value(i), vals.value(i), rv));
                }
            }
        }
    }
    rows.sort();
    rows
}

async fn cas_put_head(
    meta: &MemMetaStore,
    table: TableId,
    expected: Option<Bytes>,
    head: &TableHead,
) {
    let key = table_head_key(table);
    let value = Bytes::from(encode_table_head(head).unwrap());
    let mut ops = Vec::new();
    ops.push(MetaOp::Expect {
        key: key.clone(),
        expected,
    });
    ops.push(MetaOp::Put { key, value });
    match meta.write_batch(ops).await.unwrap() {
        BatchOutcome::Applied { .. } => {}
        BatchOutcome::Conflict { .. } => panic!("unexpected head CAS conflict"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e_metastore_cas_visibility_and_query_parity() {
    let meta = Arc::new(MemMetaStore::new());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let table = TableId(7);

    // v1 snapshot files
    let b1 = batch(&[1, 2], &[10, 10], &[100, 200]);
    let b2 = batch(&[3], &[20], &[300]);
    let p1 = parquet_bytes(&b1);
    let p2 = parquet_bytes(&b2);
    store
        .put(&Path::from("t/v1-a.parquet"), PutPayload::from(p1.clone()))
        .await
        .unwrap();
    store
        .put(&Path::from("t/v1-b.parquet"), PutPayload::from(p2.clone()))
        .await
        .unwrap();

    let head_v1 = TableHead::new(
        Version(1),
        "db_1/tbl_7/snapshot/00000000000000000001_v1.json",
        0,
    );
    cas_put_head(&meta, table, None, &head_v1).await;

    // 1 meta + 3 compute nodes share the object store; compute has no MetaStore.
    let nodes = vec![node(1), node(2), node(3)];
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

    let files_v1 = vec![
        PlannedFile {
            path: Path::from("t/v1-a.parquet"),
            size: p1.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 0,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
        PlannedFile {
            path: Path::from("t/v1-b.parquet"),
            size: p2.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 1,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
    ];
    let snap_v1 = TableSnapshotRef {
        table_id: table,
        version: Version(1),
        snapshot_path: head_v1.snapshot_path.clone(),
        schema_version: 1,
    };
    let bound = bind_scan_plan(snap_v1.clone(), empty_plan(files_v1.clone()));
    let assigner = ConsistentHashScanAssigner;
    let assignments = bound
        .assign_to_nodes(QueryId(1), &assigner, &nodes, AssignPolicy::default())
        .unwrap();
    let dag = split_scan_gather_dag(QueryId(1), &bound, &assignments, ScanPushDown::default());
    let instance_assignments: Vec<_> = assignments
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
        })
        .collect();

    let dist = dispatcher
        .exec(QueryId(1), &dag, &instance_assignments)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();

    // Single-node baseline over the same files.
    let single = ComputeExecutor::new("single", Arc::clone(&store));
    let baseline = single
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(99),
            fragment_id: FragmentId(0),
            snapshot: snap_v1.clone(),
            files: files_v1
                .iter()
                .map(|f| ScanFileRef {
                    path: f.path.to_string(),
                    size: f.size,
                    bucket_id: f.bucket_id,
                    format: SegmentFormatId::ParquetV0,
                })
                .collect(),
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();
    assert_eq!(sorted_fps(&dist.gathered), sorted_fps(&baseline.batches));

    // Filter parity
    let mut filtered_dist = Vec::new();
    for b in &dist.gathered {
        filtered_dist.push(filter_i64_eq(b, 1, 10).unwrap());
    }
    let mut filtered_base = Vec::new();
    for b in &baseline.batches {
        filtered_base.push(filter_i64_eq(b, 1, 10).unwrap());
    }
    assert_eq!(sorted_fps(&filtered_dist), sorted_fps(&filtered_base));

    // Aggregation / GROUP BY parity
    assert_eq!(group_sum(&dist.gathered), group_sum(&baseline.batches));

    // JOIN parity against a second relation scanned the same way
    let right = batch(&[2, 3, 9], &[0, 0, 0], &[7, 8, 9]);
    let right_bytes = parquet_bytes(&right);
    store
        .put(
            &Path::from("t/right.parquet"),
            PutPayload::from(right_bytes.clone()),
        )
        .await
        .unwrap();
    let right_files = vec![ScanFileRef {
        path: "t/right.parquet".into(),
        size: right_bytes.len() as u64,
        bucket_id: 0,
        format: SegmentFormatId::ParquetV0,
    }];
    let right_scan = single
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(98),
            fragment_id: FragmentId(0),
            snapshot: snap_v1.clone(),
            files: right_files,
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();
    assert_eq!(
        equi_join_ids(&dist.gathered, &right_scan.batches),
        equi_join_ids(&baseline.batches, &right_scan.batches)
    );

    // CAS to v2 with a new file; compute nodes must see it only via the new BoundScanPlan.
    let b3 = batch(&[4], &[30], &[400]);
    let p3 = parquet_bytes(&b3);
    store
        .put(&Path::from("t/v2-c.parquet"), PutPayload::from(p3.clone()))
        .await
        .unwrap();
    let raw_v1 = meta
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let head_v2 = TableHead::new(
        Version(2),
        "db_1/tbl_7/snapshot/00000000000000000002_v2.json",
        0,
    );
    cas_put_head(&meta, table, Some(raw_v1), &head_v2).await;

    let files_v2 = vec![
        PlannedFile {
            path: Path::from("t/v1-a.parquet"),
            size: p1.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 0,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
        PlannedFile {
            path: Path::from("t/v1-b.parquet"),
            size: p2.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 1,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
        PlannedFile {
            path: Path::from("t/v2-c.parquet"),
            size: p3.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 2,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
    ];
    let snap_v2 = TableSnapshotRef {
        table_id: table,
        version: Version(2),
        snapshot_path: head_v2.snapshot_path.clone(),
        schema_version: 1,
    };
    let bound2 = bind_scan_plan(snap_v2.clone(), empty_plan(files_v2));
    let assignments2 = bound2
        .assign_to_nodes(QueryId(2), &assigner, &nodes, AssignPolicy::default())
        .unwrap();
    let dag2 = split_scan_gather_dag(QueryId(2), &bound2, &assignments2, ScanPushDown::default());
    let instance2: Vec<_> = assignments2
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
        })
        .collect();
    let dist2 = dispatcher
        .exec(QueryId(2), &dag2, &instance2)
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
            .any(|leaf| leaf.snapshot_path.contains("v2"))
    );

    // ComputeExecutor never received a MetaStore handle; cancelling an idle query is fine.
    dispatcher
        .cancel(QueryId(3), CancelReason::Test)
        .await
        .unwrap();
}
