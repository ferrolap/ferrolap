//! S1-E1 / S1-E2 unit and in-process integration tests.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use datafusion::arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use ferrolap_catalog::{BuildInfo, NodeAddrs, NodeInfo, NodeResources, NodeState, RoleSet};
use ferrolap_common::{NodeId, QueryId, TableId, Version};
use ferrolap_storage_api::{
    FileColumnStats, PlannedFile, Precision, PruningMetrics, ScanPlan, SegmentFormatId,
};
use ferrolap_types::{BUCKET_SCHEME_V1, HashInput, bucket_hash};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;
use tokio_util::sync::CancellationToken;

use crate::distributed::assigner::{
    AssignPolicy, BucketKey, ConsistentHashScanAssigner, ScanAssigner, ScanUnit, rendezvous_weight,
};
use crate::distributed::compute::{ComputeExecRequest, ComputeExecutor, ScanPushDown};
use crate::distributed::dispatcher::{
    CancelReason, FragmentDispatcher, InProcessDispatcher, InstanceAssignment,
};
use crate::distributed::exchange::{ExchangeTransport, LocalChannelExchange};
use crate::distributed::fragment::{
    FragmentId, FragmentKind, FragmentSpec, FragmentSpecDag, InstanceId, OutputPartitioning,
    split_scan_gather_dag, split_scan_hash_gather_dag,
};
use crate::distributed::ops::{merge_group_sums_i64, partial_group_sum_i64};
use crate::distributed::plan::{
    ScanFileRef, TableSnapshotRef, bind_scan_plan, group_planned_files_by_bucket,
};
use crate::distributed::shuffle::{batch_row_fingerprints, concat_batches, hash_partition_batch};

fn planned(bucket_id: u32, size: u64, name: &str) -> PlannedFile {
    PlannedFile {
        path: Path::from(format!("t/{name}")),
        size,
        last_modified: UNIX_EPOCH,
        footer_size_hint: 0,
        bucket_id,
        stats: FileColumnStats::default(),
        row_groups: None,
    }
}

fn node_info(id: u64, state: NodeState, compute: bool) -> NodeInfo {
    NodeInfo {
        format_version: 1,
        node_id: NodeId(id),
        roles: if compute {
            RoleSet::compute_only()
        } else {
            RoleSet::metadata_only()
        },
        compute_group: "default".into(),
        addrs: NodeAddrs::default(),
        resources: NodeResources::default(),
        zone: String::new(),
        build: BuildInfo::default(),
        state,
        started_ms: 1_000 + id,
    }
}

fn empty_scan_plan(files: Vec<PlannedFile>) -> ScanPlan {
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

fn snapshot_ref(table: u64, version: u64) -> TableSnapshotRef {
    TableSnapshotRef {
        table_id: TableId(table),
        version: Version(version),
        snapshot_path: format!("db/1/table/{table}/snapshot/{version}.json"),
        schema_version: 1,
    }
}

fn test_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("grp", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn batch_from_rows(
    ids: &[Option<i64>],
    grps: &[Option<i64>],
    names: &[Option<&str>],
) -> RecordBatch {
    RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int64Array::from(grps.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ],
    )
    .unwrap()
}

fn write_parquet_bytes(batch: &RecordBatch) -> Bytes {
    let mut buffer = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buffer, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
    }
    Bytes::from(buffer)
}

fn write_mem_ipc_bytes(batch: &RecordBatch) -> Bytes {
    let mut buffer = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut buffer, &batch.schema()).unwrap();
        writer.write(batch).unwrap();
        writer.finish().unwrap();
    }
    Bytes::from(buffer)
}

async fn put_bytes(store: &dyn ObjectStore, path: &str, bytes: Bytes) {
    store
        .put(&Path::from(path), PutPayload::from(bytes))
        .await
        .unwrap();
}

fn sorted_fingerprints(batches: &[RecordBatch]) -> Vec<Vec<u8>> {
    let schema = batches
        .first()
        .map(|b| b.schema())
        .unwrap_or_else(test_schema);
    let merged = if batches.is_empty() {
        RecordBatch::new_empty(schema)
    } else {
        concat_batches(schema, batches).unwrap()
    };
    let mut fps = batch_row_fingerprints(&merged).unwrap();
    fps.sort();
    fps
}

#[test]
fn assign_is_deterministic_for_same_nodes_and_keys() {
    let assigner = ConsistentHashScanAssigner;
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
        node_info(3, NodeState::Active, true),
    ];
    let units: Vec<_> = (0..16u32)
        .map(|bucket| {
            ScanUnit::from_files(
                TableId(7),
                bucket,
                vec![planned(bucket, 10, &format!("b{bucket}"))],
            )
        })
        .collect();
    let a = assigner
        .assign(units.clone(), &nodes, AssignPolicy::default())
        .unwrap();
    let b = assigner
        .assign(units, &nodes, AssignPolicy::default())
        .unwrap();
    assert_eq!(a, b);
    for unit in &a.units {
        assert!(!unit.steal_candidates.contains(&unit.primary));
        assert!(unit.steal_candidates.len() <= 2);
    }
}

#[test]
fn single_node_owns_every_bucket_without_steal_candidates() {
    let assigner = ConsistentHashScanAssigner;
    let nodes = vec![node_info(9, NodeState::Active, true)];
    let units = vec![
        ScanUnit::from_files(TableId(1), 0, vec![planned(0, 1, "a")]),
        ScanUnit::from_files(TableId(1), 1, vec![planned(1, 1, "b")]),
    ];
    let assignment = assigner
        .assign(units, &nodes, AssignPolicy::default())
        .unwrap();
    assert!(
        assignment
            .units
            .iter()
            .all(|u| u.primary == NodeId(9) && u.steal_candidates.is_empty())
    );
}

#[test]
fn empty_bucket_units_are_assigned() {
    let assigner = ConsistentHashScanAssigner;
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
    ];
    let units = vec![ScanUnit::from_files(TableId(1), 0, Vec::new())];
    let assignment = assigner
        .assign(units, &nodes, AssignPolicy::default())
        .unwrap();
    assert_eq!(assignment.units.len(), 1);
    assert!(assignment.units[0].unit.files.is_empty());
    assert_eq!(assignment.units[0].unit.est_bytes, 0);
}

#[test]
fn steal_candidates_follow_descending_weight() {
    let assigner = ConsistentHashScanAssigner;
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
        node_info(3, NodeState::Active, true),
        node_info(4, NodeState::Active, true),
    ];
    let unit = ScanUnit::from_files(TableId(5), 3, vec![planned(3, 1, "x")]);
    let assignment = assigner
        .assign(
            vec![unit.clone()],
            &nodes,
            AssignPolicy {
                steal_candidates: 3,
            },
        )
        .unwrap();
    let got = &assignment.units[0];
    let mut ranked: Vec<_> = nodes
        .iter()
        .map(|n| (rendezvous_weight(&unit.key, n.node_id), n.node_id))
        .collect();
    ranked.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    assert_eq!(got.primary, ranked[0].1);
    let expected: Vec<_> = ranked.iter().skip(1).take(3).map(|(_, id)| *id).collect();
    assert_eq!(got.steal_candidates, expected);
}

#[test]
fn draining_and_metadata_nodes_are_ignored() {
    let assigner = ConsistentHashScanAssigner;
    let nodes = vec![
        node_info(1, NodeState::Draining, true),
        node_info(2, NodeState::Active, false),
        node_info(3, NodeState::Active, true),
    ];
    let units = vec![ScanUnit::from_files(
        TableId(1),
        0,
        vec![planned(0, 1, "a")],
    )];
    let assignment = assigner
        .assign(units, &nodes, AssignPolicy::default())
        .unwrap();
    assert_eq!(assignment.units[0].primary, NodeId(3));
}

#[test]
fn duplicate_node_ids_are_deduped_for_steal_list() {
    let assigner = ConsistentHashScanAssigner;
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
    ];
    let units = vec![ScanUnit::from_files(
        TableId(1),
        0,
        vec![planned(0, 1, "a")],
    )];
    let assignment = assigner
        .assign(units, &nodes, AssignPolicy::default())
        .unwrap();
    let steal = &assignment.units[0].steal_candidates;
    let unique: BTreeSet<_> = steal.iter().copied().collect();
    assert_eq!(steal.len(), unique.len());
}

#[test]
fn zero_active_compute_nodes_returns_resource_exhausted() {
    let assigner = ConsistentHashScanAssigner;
    let nodes = vec![node_info(1, NodeState::Active, false)];
    let err = assigner
        .assign(
            vec![ScanUnit::from_files(
                TableId(1),
                0,
                vec![planned(0, 1, "a")],
            )],
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap_err();
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::ResourceExhausted);
}

#[test]
fn membership_change_moves_only_a_minority_of_buckets() {
    let assigner = ConsistentHashScanAssigner;
    let nodes3 = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
        node_info(3, NodeState::Active, true),
    ];
    let mut nodes4 = nodes3.clone();
    nodes4.push(node_info(4, NodeState::Active, true));
    let units: Vec<_> = (0..128u32)
        .map(|bucket| {
            ScanUnit::from_files(
                TableId(3),
                bucket,
                vec![planned(bucket, 1, &format!("b{bucket}"))],
            )
        })
        .collect();
    let before = assigner
        .assign(units.clone(), &nodes3, AssignPolicy::default())
        .unwrap();
    let after = assigner
        .assign(units, &nodes4, AssignPolicy::default())
        .unwrap();
    let moved = before
        .units
        .iter()
        .zip(after.units.iter())
        .filter(|(a, b)| a.primary != b.primary)
        .count();
    assert!(moved > 0 && moved < 64);
}

#[test]
fn rendezvous_distinguishes_none_partition_from_max() {
    let key_none = BucketKey {
        table_id: TableId(1),
        partition_id: None,
        bucket_id: 7,
    };
    let key_max = BucketKey {
        table_id: TableId(1),
        partition_id: Some(u64::MAX),
        bucket_id: 7,
    };
    assert_ne!(
        rendezvous_weight(&key_none, NodeId(1)),
        rendezvous_weight(&key_max, NodeId(1))
    );
}

#[test]
fn scan_unit_est_bytes_saturates() {
    let huge = PlannedFile {
        path: Path::from("t/huge"),
        size: u64::MAX - 1,
        last_modified: UNIX_EPOCH,
        footer_size_hint: 0,
        bucket_id: 0,
        stats: FileColumnStats::default(),
        row_groups: None,
    };
    let unit = ScanUnit::from_files(TableId(1), 0, vec![huge.clone(), huge]);
    assert_eq!(unit.est_bytes, u64::MAX);
}

#[test]
fn bind_scan_plan_groups_by_bucket() {
    let files = vec![planned(1, 10, "a"), planned(2, 20, "b"), planned(1, 5, "c")];
    let bound = bind_scan_plan(snapshot_ref(9, 3), empty_scan_plan(files));
    assert_eq!(bound.files_by_bucket.get(&1).unwrap().len(), 2);
    assert_eq!(
        group_planned_files_by_bucket(&bound.scan_plan),
        bound.files_by_bucket
    );
}

#[test]
fn group_planned_files_handles_empty_plan() {
    let grouped = group_planned_files_by_bucket(&empty_scan_plan(Vec::new()));
    assert!(grouped.is_empty());
}

#[test]
fn assigned_files_cover_bound_plan_exactly_once() {
    let bound = bind_scan_plan(
        snapshot_ref(3, 1),
        empty_scan_plan(vec![
            planned(0, 1, "a"),
            planned(1, 1, "b"),
            planned(2, 1, "c"),
            planned(3, 1, "d"),
            planned(4, 1, "e"),
        ]),
    );
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
        node_info(3, NodeState::Active, true),
    ];
    let assignments = bound
        .assign_to_nodes(
            QueryId(1),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    let mut paths = BTreeSet::new();
    for assignment in assignments {
        for file in assignment.files {
            assert!(paths.insert(file.path), "duplicate assignment");
        }
    }
    assert_eq!(paths.len(), 5);
}

#[test]
fn split_scan_gather_dag_builds_leaves_and_root() {
    let bound = bind_scan_plan(
        snapshot_ref(1, 1),
        empty_scan_plan(vec![planned(0, 1, "a"), planned(1, 1, "b")]),
    );
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
    ];
    let assignments = bound
        .assign_to_nodes(
            QueryId(9),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    let dag = split_scan_gather_dag(QueryId(9), &bound, &assignments, ScanPushDown::default());
    assert_eq!(dag.scan_leaves().len(), assignments.len());
    assert!(dag.gather_root().is_some());
    assert_eq!(dag.edges.len(), assignments.len());
}

#[test]
fn split_scan_hash_gather_dag_inserts_shuffle() {
    let bound = bind_scan_plan(
        snapshot_ref(1, 1),
        empty_scan_plan(vec![planned(0, 1, "a")]),
    );
    let nodes = vec![node_info(1, NodeState::Active, true)];
    let assignments = bound
        .assign_to_nodes(
            QueryId(3),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    let dag = split_scan_hash_gather_dag(
        QueryId(3),
        &bound,
        &assignments,
        4,
        vec![0],
        ScanPushDown::default(),
    );
    assert!(
        dag.fragments
            .iter()
            .any(|f| matches!(f.kind, FragmentKind::HashShuffle { .. }))
    );
    assert!(
        dag.edges
            .iter()
            .any(|e| matches!(e.partitioning, OutputPartitioning::HashPartition { .. }))
    );
    assert!(dag.gather_root().is_some());
}

#[test]
fn hash_partition_handles_null_multicol_empty_and_errors() {
    let batch = batch_from_rows(
        &[Some(1), None, Some(3), Some(1)],
        &[Some(10), Some(20), None, Some(10)],
        &[Some("a"), Some("b"), Some("c"), None],
    );
    let parts = hash_partition_batch(&batch, &[0, 1], 4, BUCKET_SCHEME_V1).unwrap();
    assert_eq!(parts.len(), 4);
    assert_eq!(parts.iter().map(|b| b.num_rows()).sum::<usize>(), 4);
    let empty = RecordBatch::new_empty(test_schema());
    assert_eq!(
        hash_partition_batch(&empty, &[0], 3, BUCKET_SCHEME_V1)
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        hash_partition_batch(&batch, &[0], 0, BUCKET_SCHEME_V1)
            .unwrap_err()
            .kind(),
        &ferrolap_common::ErrorKind::InvalidArgument
    );
    assert_eq!(
        hash_partition_batch(&batch, &[9], 2, BUCKET_SCHEME_V1)
            .unwrap_err()
            .kind(),
        &ferrolap_common::ErrorKind::InvalidArgument
    );
}

#[test]
fn precision_unused_marker_keeps_scan_plan_stats_type_linked() {
    let _ = Precision::<u64>::Exact(0);
}

#[tokio::test]
async fn exchange_isolates_concurrent_queries_and_cancel_is_scoped() {
    let exchange = LocalChannelExchange::new(2);
    let q1 = QueryId(101);
    let q2 = QueryId(202);
    let h1 = exchange
        .open_channel(
            q1,
            InstanceId {
                query: q1,
                fragment: FragmentId(0),
                index: 0,
            },
            InstanceId {
                query: q1,
                fragment: FragmentId(1),
                index: 0,
            },
            0,
            2,
        )
        .await
        .unwrap();
    let h2 = exchange
        .open_channel(
            q2,
            InstanceId {
                query: q2,
                fragment: FragmentId(0),
                index: 0,
            },
            InstanceId {
                query: q2,
                fragment: FragmentId(1),
                index: 0,
            },
            0,
            2,
        )
        .await
        .unwrap();
    let batch = batch_from_rows(&[Some(1)], &[Some(1)], &[Some("x")]);
    h1.send_batch(batch.clone()).await.unwrap();
    h2.send_batch(batch.clone()).await.unwrap();
    exchange.cancel_query(q1).await.unwrap();
    assert_eq!(
        h1.send_batch(batch.clone()).await.unwrap_err().kind(),
        &ferrolap_common::ErrorKind::Cancelled
    );
    let mut rx2 = h2.take_receiver().await.unwrap();
    let _ = h2.recv_message(&mut rx2).await.unwrap();
    h2.send_batch(batch).await.unwrap();
    h2.send_eos().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exchange_send_unblocks_on_cancel_under_backpressure() {
    let exchange = Arc::new(LocalChannelExchange::new(1));
    let q = QueryId(7);
    let handle = exchange
        .open_channel(
            q,
            InstanceId {
                query: q,
                fragment: FragmentId(0),
                index: 0,
            },
            InstanceId {
                query: q,
                fragment: FragmentId(1),
                index: 0,
            },
            0,
            1,
        )
        .await
        .unwrap();
    let batch = batch_from_rows(&[Some(1)], &[Some(1)], &[Some("x")]);
    handle.send_batch(batch.clone()).await.unwrap();
    let handle2 = handle.clone();
    let exchange2 = Arc::clone(&exchange);
    let send_task = tokio::spawn(async move { handle2.send_batch(batch).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    exchange2.cancel_query(q).await.unwrap();
    let err = tokio::time::timeout(Duration::from_secs(2), send_task)
        .await
        .expect("send must not hang after cancel")
        .unwrap()
        .unwrap_err();
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Cancelled);
}

#[tokio::test]
async fn compute_executor_uses_bound_snapshot_without_metastore() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = batch_from_rows(&[Some(1)], &[Some(1)], &[Some("a")]);
    let bytes = write_parquet_bytes(&batch);
    put_bytes(store.as_ref(), "t/only.parquet", bytes.clone()).await;
    let exec = ComputeExecutor::new("solo", Arc::clone(&store));
    let result = exec
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(1),
            fragment_id: FragmentId(3),
            snapshot: snapshot_ref(4, 2),
            files: vec![ScanFileRef {
                path: "t/only.parquet".into(),
                size: bytes.len() as u64,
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
    assert_eq!(result.snapshot_path, "db/1/table/4/snapshot/2.json");
    assert_eq!(result.present_paths, vec!["t/only.parquet".to_string()]);
    assert_eq!(
        result.batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        1
    );
    assert!(exec.object_store_ops() >= 1);
}

#[tokio::test]
async fn parquet_and_mem_ipc_scan_on_shared_store() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let b0 = batch_from_rows(
        &[Some(1), Some(2)],
        &[Some(10), Some(10)],
        &[Some("a"), Some("b")],
    );
    let b1 = batch_from_rows(&[Some(3)], &[Some(20)], &[Some("c")]);
    let p0 = write_parquet_bytes(&b0);
    let p1 = write_mem_ipc_bytes(&b1);
    put_bytes(store.as_ref(), "data/part-0.parquet", p0.clone()).await;
    put_bytes(store.as_ref(), "data/part-1.ipc", p1.clone()).await;
    let exec = ComputeExecutor::new("c1", Arc::clone(&store));
    let result = exec
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(1),
            fragment_id: FragmentId(0),
            snapshot: snapshot_ref(1, 1),
            files: vec![
                ScanFileRef {
                    path: "data/part-0.parquet".into(),
                    size: p0.len() as u64,
                    bucket_id: 0,
                    format: SegmentFormatId::ParquetV0,
                },
                ScanFileRef {
                    path: "data/part-1.ipc".into(),
                    size: p1.len() as u64,
                    bucket_id: 1,
                    format: SegmentFormatId::MemIpc,
                },
            ],
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            row_visibility: None,
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();
    assert_eq!(result.files_seen, 2);
    assert_eq!(
        result.batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        3
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_compute_gather_matches_single_node_rows() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let files_data = [
        (
            0u32,
            "data/b0.parquet",
            batch_from_rows(
                &[Some(1), Some(2)],
                &[Some(1), Some(1)],
                &[Some("a"), Some("b")],
            ),
        ),
        (
            1,
            "data/b1.parquet",
            batch_from_rows(&[Some(3)], &[Some(2)], &[Some("c")]),
        ),
        (
            2,
            "data/b2.parquet",
            batch_from_rows(
                &[Some(4), Some(5)],
                &[Some(2), Some(3)],
                &[Some("d"), Some("e")],
            ),
        ),
    ];
    let mut planned_files = Vec::new();
    let mut scan_files = Vec::new();
    for (bucket, path, batch) in &files_data {
        let bytes = write_parquet_bytes(batch);
        put_bytes(store.as_ref(), path, bytes.clone()).await;
        planned_files.push(PlannedFile {
            path: Path::from(*path),
            size: bytes.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: *bucket,
            stats: FileColumnStats::default(),
            row_groups: None,
        });
        scan_files.push(ScanFileRef {
            path: (*path).into(),
            size: bytes.len() as u64,
            bucket_id: *bucket,
            format: SegmentFormatId::ParquetV0,
        });
    }
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
        node_info(3, NodeState::Active, true),
    ];
    let bound = bind_scan_plan(snapshot_ref(42, 1), empty_scan_plan(planned_files));
    let assignments = bound
        .assign_to_nodes(
            QueryId(9),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    let dag = split_scan_gather_dag(QueryId(9), &bound, &assignments, ScanPushDown::default());
    let mut executors = HashMap::new();
    for n in &nodes {
        executors.insert(
            n.node_id,
            Arc::new(ComputeExecutor::new(
                format!("n{}", n.node_id.0),
                Arc::clone(&store),
            )),
        );
    }
    let dispatcher = InProcessDispatcher::new(executors, Arc::new(LocalChannelExchange::new(8)));
    let instance_assignments: Vec<_> = assignments
        .iter()
        .enumerate()
        .map(|(idx, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(9),
                fragment: FragmentId(idx as u32),
                index: 0,
            },
            node: a.node_id,
            files: a.files.clone(),
            row_visibility: None,
        })
        .collect();
    let dist = dispatcher
        .exec(QueryId(9), &dag, &instance_assignments)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    let single = ComputeExecutor::new("single", Arc::clone(&store));
    let baseline = single
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(1),
            fragment_id: FragmentId(0),
            snapshot: snapshot_ref(42, 1),
            files: scan_files,
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            row_visibility: None,
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();
    assert_eq!(
        sorted_fingerprints(&dist.gathered),
        sorted_fingerprints(&baseline.batches)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_partition_routes_same_key_to_same_partition() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Two files / two nodes so shuffle is non-trivial.
    let b0 = batch_from_rows(
        &[Some(1), Some(2), None, Some(1)],
        &[Some(10), Some(20), Some(30), Some(10)],
        &[Some("a"), Some("b"), Some("c"), Some("d")],
    );
    let b1 = batch_from_rows(
        &[Some(2), Some(3)],
        &[Some(20), Some(40)],
        &[Some("e"), Some("f")],
    );
    let p0 = write_parquet_bytes(&b0);
    let p1 = write_parquet_bytes(&b1);
    put_bytes(store.as_ref(), "data/h0.parquet", p0.clone()).await;
    put_bytes(store.as_ref(), "data/h1.parquet", p1.clone()).await;
    let planned_files = vec![
        PlannedFile {
            path: Path::from("data/h0.parquet"),
            size: p0.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 0,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
        PlannedFile {
            path: Path::from("data/h1.parquet"),
            size: p1.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 1,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
    ];
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
    ];
    let bound = bind_scan_plan(snapshot_ref(1, 1), empty_scan_plan(planned_files));
    let assignments = bound
        .assign_to_nodes(
            QueryId(3),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    let partitions = 4u32;
    let key_columns = vec![0usize];
    let dag = split_scan_hash_gather_dag(
        QueryId(3),
        &bound,
        &assignments,
        partitions,
        key_columns.clone(),
        ScanPushDown::default(),
    );
    let mut executors = HashMap::new();
    for n in &nodes {
        executors.insert(
            n.node_id,
            Arc::new(ComputeExecutor::new(
                format!("n{}", n.node_id.0),
                Arc::clone(&store),
            )),
        );
    }
    let dispatcher = InProcessDispatcher::new(executors, Arc::new(LocalChannelExchange::new(8)));
    let instance_assignments: Vec<_> = assignments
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
    let result = dispatcher
        .exec(QueryId(3), &dag, &instance_assignments)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    assert_eq!(result.partitions.len(), partitions as usize);
    // Union of partitions == all input rows.
    let all_input = concat_batches(test_schema(), &[b0.clone(), b1.clone()]).unwrap();
    assert_eq!(
        sorted_fingerprints(&result.gathered),
        sorted_fingerprints(std::slice::from_ref(&all_input))
    );
    // Same non-NULL id key always lands in one partition.
    let mut key_to_part: BTreeMap<i64, usize> = BTreeMap::new();
    for (p, batches) in result.partitions.iter().enumerate() {
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                if ids.is_null(i) {
                    continue;
                }
                let id = ids.value(i);
                if let Some(prev) = key_to_part.insert(id, p) {
                    assert_eq!(prev, p, "key {id} split across partitions");
                }
                // Matches BUCKET_SCHEME_V1.
                let expected = bucket_hash(
                    BUCKET_SCHEME_V1,
                    &[HashInput::Bytes(&id.to_le_bytes())],
                    partitions,
                )
                .unwrap();
                assert_eq!(p as u32, expected);
            }
        }
    }
    assert!(key_to_part.contains_key(&1));
    assert!(key_to_part.contains_key(&2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_group_sum_matches_single_node() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let b0 = batch_from_rows(
        &[Some(1), Some(2)],
        &[Some(10), Some(10)],
        &[Some("a"), Some("b")],
    );
    let b1 = batch_from_rows(
        &[Some(3), Some(4)],
        &[Some(20), Some(10)],
        &[Some("c"), Some("d")],
    );
    let p0 = write_parquet_bytes(&b0);
    let p1 = write_parquet_bytes(&b1);
    put_bytes(store.as_ref(), "data/g0.parquet", p0.clone()).await;
    put_bytes(store.as_ref(), "data/g1.parquet", p1.clone()).await;
    let planned_files = vec![
        PlannedFile {
            path: Path::from("data/g0.parquet"),
            size: p0.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 0,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
        PlannedFile {
            path: Path::from("data/g1.parquet"),
            size: p1.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 1,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
    ];
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
    ];
    let bound = bind_scan_plan(snapshot_ref(1, 1), empty_scan_plan(planned_files));
    let assignments = bound
        .assign_to_nodes(
            QueryId(11),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    // Hash on grp column (index 1); leaf does partial sum of id (index 0) — wait, we need sum of a value col.
    // Schema is id, grp, name — sum id grouped by grp.
    let dag = split_scan_hash_gather_dag(
        QueryId(11),
        &bound,
        &assignments,
        4,
        vec![1],
        ScanPushDown::default(),
    );
    let mut executors = HashMap::new();
    for n in &nodes {
        executors.insert(
            n.node_id,
            Arc::new(ComputeExecutor::new(
                format!("n{}", n.node_id.0),
                Arc::clone(&store),
            )),
        );
    }
    let dispatcher = InProcessDispatcher::new(executors, Arc::new(LocalChannelExchange::new(8)));
    let instance_assignments: Vec<_> = assignments
        .iter()
        .enumerate()
        .map(|(idx, a)| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(11),
                fragment: FragmentId(idx as u32),
                index: 0,
            },
            node: a.node_id,
            files: a.files.clone(),
            row_visibility: None,
        })
        .collect();
    let dist = dispatcher
        .exec_group_sum(QueryId(11), &dag, &instance_assignments, 1, 0)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    // Leaf results must already be partial aggregates (distributed path), not raw rows.
    for leaf in &dist.leaf_results {
        for batch in &leaf.batches {
            assert_eq!(batch.num_columns(), 3, "partial group-sum schema");
            assert!(batch.num_rows() <= 2);
        }
    }
    let single = ComputeExecutor::new("single", Arc::clone(&store));
    let base_batches = single
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(1),
            fragment_id: FragmentId(0),
            snapshot: snapshot_ref(1, 1),
            files: vec![
                ScanFileRef {
                    path: "data/g0.parquet".into(),
                    size: p0.len() as u64,
                    bucket_id: 0,
                    format: SegmentFormatId::ParquetV0,
                },
                ScanFileRef {
                    path: "data/g1.parquet".into(),
                    size: p1.len() as u64,
                    bucket_id: 1,
                    format: SegmentFormatId::ParquetV0,
                },
            ],
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            row_visibility: None,
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap()
        .batches;
    let mut expected_parts = Vec::new();
    for b in &base_batches {
        expected_parts.push(partial_group_sum_i64(b, 1, 0).unwrap());
    }
    let expected = merge_group_sums_i64(&expected_parts).unwrap();
    let got = merge_group_sums_i64(&dist.gathered).unwrap();
    assert_eq!(
        sorted_fingerprints(&[got]),
        sorted_fingerprints(&[expected])
    );
}

#[tokio::test]
async fn prepare_failure_before_spawn_does_not_leak_running_entry() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let exchange = Arc::new(LocalChannelExchange::new(4));
    let dispatcher = InProcessDispatcher::new(HashMap::new(), Arc::clone(&exchange));
    let leaf = FragmentSpec {
        fragment_id: FragmentId(0),
        query_id: QueryId(55),
        kind: FragmentKind::ScanLeaf {
            snapshot: snapshot_ref(1, 1),
            files: vec![],
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
        },
        output: OutputPartitioning::Gather,
        inputs: vec![],
        parallelism: 1,
        pinned_node: Some(NodeId(99)),
        projection: None,
        filter_i64_eq: None,
    };
    let dag = FragmentSpecDag {
        fragments: vec![leaf],
        edges: vec![],
    };
    let err = match dispatcher.exec(QueryId(55), &dag, &[]).await {
        Ok(_) => panic!("expected resource exhausted"),
        Err(err) => err,
    };
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::ResourceExhausted);
    let mut executors = HashMap::new();
    executors.insert(NodeId(1), Arc::new(ComputeExecutor::new("n1", store)));
    let dispatcher = InProcessDispatcher::new(executors, exchange);
    let leaf = FragmentSpec {
        fragment_id: FragmentId(0),
        query_id: QueryId(56),
        kind: FragmentKind::ScanLeaf {
            snapshot: snapshot_ref(1, 1),
            files: vec![],
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
        },
        output: OutputPartitioning::Gather,
        inputs: vec![],
        parallelism: 1,
        pinned_node: Some(NodeId(1)),
        projection: None,
        filter_i64_eq: None,
    };
    let dag = FragmentSpecDag {
        fragments: vec![leaf],
        edges: vec![],
    };
    let result = dispatcher
        .exec(QueryId(56), &dag, &[])
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    assert!(result.leaf_results[0].batches.is_empty());
}

struct FailingReader {
    fail: Arc<AtomicBool>,
    hits: Arc<AtomicUsize>,
    inner: Arc<dyn crate::distributed::compute::SegmentBatchReader>,
}

#[async_trait::async_trait]
impl crate::distributed::compute::SegmentBatchReader for FailingReader {
    async fn read_file(&self, file: &ScanFileRef) -> ferrolap_common::Result<Vec<RecordBatch>> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            return Err(ferrolap_common::Error::internal("injected leaf failure"));
        }
        self.inner.read_file(file).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_leaf_failure_cancels_sibling_tasks() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = batch_from_rows(&[Some(1)], &[Some(1)], &[Some("a")]);
    let bytes = write_parquet_bytes(&batch);
    put_bytes(store.as_ref(), "data/ok.parquet", bytes.clone()).await;
    put_bytes(store.as_ref(), "data/fail.parquet", bytes.clone()).await;
    let fail_flag = Arc::new(AtomicBool::new(true));
    let hits = Arc::new(AtomicUsize::new(0));
    let base_reader = Arc::new(crate::distributed::compute::ObjectStoreSegmentReader::new(
        Arc::clone(&store),
    ));
    let failing = Arc::new(FailingReader {
        fail: Arc::clone(&fail_flag),
        hits: Arc::clone(&hits),
        inner: base_reader,
    });
    let mut executors = HashMap::new();
    executors.insert(
        NodeId(1),
        Arc::new(ComputeExecutor::with_reader(
            "n1",
            Arc::clone(&store),
            Arc::clone(&failing) as Arc<dyn crate::distributed::compute::SegmentBatchReader>,
        )),
    );
    executors.insert(
        NodeId(2),
        Arc::new(ComputeExecutor::new("n2", Arc::clone(&store))),
    );
    let assignments_meta = [
        (
            NodeId(1),
            ScanFileRef {
                path: "data/fail.parquet".into(),
                size: bytes.len() as u64,
                bucket_id: 0,
                format: SegmentFormatId::ParquetV0,
            },
        ),
        (
            NodeId(2),
            ScanFileRef {
                path: "data/ok.parquet".into(),
                size: bytes.len() as u64,
                bucket_id: 1,
                format: SegmentFormatId::ParquetV0,
            },
        ),
    ];
    let mut fragments = Vec::new();
    for (i, (node, file)) in assignments_meta.iter().enumerate() {
        fragments.push(FragmentSpec {
            fragment_id: FragmentId(i as u32),
            query_id: QueryId(77),
            kind: FragmentKind::ScanLeaf {
                snapshot: snapshot_ref(1, 1),
                files: vec![file.clone()],
                bucket_scheme_version: BUCKET_SCHEME_V1,
                pushdown: ScanPushDown::default(),
            },
            output: OutputPartitioning::Gather,
            inputs: vec![],
            parallelism: 1,
            pinned_node: Some(*node),
            projection: None,
            filter_i64_eq: None,
        });
    }
    let dag = FragmentSpecDag {
        fragments,
        edges: vec![],
    };
    let instance_assignments: Vec<_> = assignments_meta
        .iter()
        .enumerate()
        .map(|(i, (node, file))| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(77),
                fragment: FragmentId(i as u32),
                index: 0,
            },
            node: *node,
            files: vec![file.clone()],
            row_visibility: None,
        })
        .collect();
    let dispatcher = InProcessDispatcher::new(executors, Arc::new(LocalChannelExchange::new(4)));
    let err = dispatcher
        .exec(QueryId(77), &dag, &instance_assignments)
        .await
        .unwrap()
        .join()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("injected leaf failure"));
    assert!(hits.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn dispatcher_cancel_is_query_scoped() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut executors = HashMap::new();
    executors.insert(NodeId(1), Arc::new(ComputeExecutor::new("n1", store)));
    let exchange = Arc::new(LocalChannelExchange::new(2));
    let dispatcher = InProcessDispatcher::new(executors, Arc::clone(&exchange));
    dispatcher
        .cancel(QueryId(1), CancelReason::Test)
        .await
        .unwrap();
    let h = exchange
        .open_channel(
            QueryId(2),
            InstanceId {
                query: QueryId(2),
                fragment: FragmentId(0),
                index: 0,
            },
            InstanceId {
                query: QueryId(2),
                fragment: FragmentId(1),
                index: 0,
            },
            0,
            2,
        )
        .await
        .unwrap();
    h.send_batch(batch_from_rows(&[Some(1)], &[Some(1)], &[Some("x")]))
        .await
        .unwrap();
}

// ---------------------------------------------------------------------------
// S1-E8: SegmentBatchReader row-visibility capability & ComputeExecutor path
// ---------------------------------------------------------------------------

#[tokio::test]
async fn s1e8_default_reader_does_not_support_row_visibility_and_refuses_read_file_fallback() {
    use crate::distributed::compute::SegmentBatchReader;
    use crate::distributed::plan::RowVisibilityContext;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::atomic::AtomicUsize;

    struct ReadFileOnlyReader {
        read_file_calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl SegmentBatchReader for ReadFileOnlyReader {
        async fn read_file(
            &self,
            _file: &ScanFileRef,
        ) -> ferrolap_common::Result<Vec<datafusion::arrow::array::RecordBatch>> {
            self.read_file_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        }
    }

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let seg_path = "db_1/tbl_1/data/seg.row";
    store
        .put(
            &object_store::path::Path::from(seg_path),
            object_store::PutPayload::from(bytes::Bytes::from_static(b"dummy")),
        )
        .await
        .unwrap();

    let reader = Arc::new(ReadFileOnlyReader {
        read_file_calls: AtomicUsize::new(0),
    });
    assert!(!reader.supports_row_visibility());

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let visibility = RowVisibilityContext {
        schema: Arc::clone(&schema),
        pk_index_files: vec![ScanFileRef {
            path: "db_1/tbl_1/data/idx.pkidx".into(),
            size: 10,
            bucket_id: 0,
            format: ferrolap_storage_api::SegmentFormatId::PkIndexV0,
        }],
    };
    let err = reader
        .read_visible_files(&[ScanFileRef::row_segment(seg_path, 5, 1)], &visibility)
        .await
        .unwrap_err();
    assert_eq!(*err.kind(), ferrolap_common::ErrorKind::Unsupported);

    let exec = ComputeExecutor::with_reader("c1", Arc::clone(&store), Arc::clone(&reader) as _);
    assert!(!exec.supports_row_visibility());
    let err = exec
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(801),
            fragment_id: FragmentId(0),
            snapshot: TableSnapshotRef {
                table_id: TableId(1),
                version: Version(1),
                snapshot_path: "snap/1".into(),
                schema_version: 1,
            },
            files: vec![ScanFileRef::row_segment(seg_path, 5, 1)],
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            row_visibility: Some(visibility),
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(*err.kind(), ferrolap_common::ErrorKind::Unsupported);
    assert_eq!(
        reader.read_file_calls.load(Ordering::SeqCst),
        0,
        "must never fall back to bare read_file when row_visibility is Some"
    );
}

#[tokio::test]
async fn s1e8_compute_executor_visibility_path_applies_pushdown_and_dedups_files() {
    use crate::distributed::compute::SegmentBatchReader;
    use crate::distributed::plan::RowVisibilityContext;
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Mutex;

    struct VisibilityStubReader {
        seen_files: Mutex<Vec<Vec<String>>>,
        batch: RecordBatch,
    }

    #[async_trait::async_trait]
    impl SegmentBatchReader for VisibilityStubReader {
        async fn read_file(
            &self,
            _file: &ScanFileRef,
        ) -> ferrolap_common::Result<Vec<RecordBatch>> {
            panic!("read_file must not be called on visibility scan");
        }

        fn supports_row_visibility(&self) -> bool {
            true
        }

        async fn read_visible_files(
            &self,
            files: &[ScanFileRef],
            _visibility: &RowVisibilityContext,
        ) -> ferrolap_common::Result<Vec<RecordBatch>> {
            self.seen_files
                .lock()
                .unwrap()
                .push(files.iter().map(|f| f.path.clone()).collect());
            Ok(vec![self.batch.clone()])
        }
    }

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let seg_path = "db_1/tbl_1/data/seg1.row";
    store
        .put(
            &object_store::path::Path::from(seg_path),
            object_store::PutPayload::from(bytes::Bytes::from_static(b"row")),
        )
        .await
        .unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("grp", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![10, 20, 10])),
            Arc::new(Int64Array::from(vec![100, 200, 300])),
        ],
    )
    .unwrap();
    let reader = Arc::new(VisibilityStubReader {
        seen_files: Mutex::new(Vec::new()),
        batch,
    });
    let exec = ComputeExecutor::with_reader("c1", Arc::clone(&store), Arc::clone(&reader) as _);
    assert!(exec.supports_row_visibility());

    let res = exec
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(802),
            fragment_id: FragmentId(0),
            snapshot: TableSnapshotRef {
                table_id: TableId(1),
                version: Version(1),
                snapshot_path: "snap/1".into(),
                schema_version: 1,
            },
            files: vec![
                ScanFileRef::row_segment(seg_path, 3, 1),
                ScanFileRef::row_segment(seg_path, 3, 1), // duplicate path
                ScanFileRef::row_segment("db_1/tbl_1/data/missing.row", 3, 2),
            ],
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown {
                projection: Some(vec![0, 2]),
                filter_i64_eq: Some((1, 10)),
            },
            row_visibility: Some(RowVisibilityContext {
                schema: Arc::clone(&schema),
                pk_index_files: vec![ScanFileRef {
                    path: "db_1/tbl_1/data/idx.pkidx".into(),
                    size: 10,
                    bucket_id: 0,
                    format: ferrolap_storage_api::SegmentFormatId::PkIndexV0,
                }],
            }),
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();

    assert_eq!(res.present_paths, vec![seg_path.to_owned()]);
    assert_eq!(
        res.missing_paths,
        vec!["db_1/tbl_1/data/missing.row".to_owned()]
    );
    let seen = reader.seen_files.lock().unwrap();
    assert_eq!(seen.as_slice(), &[vec![seg_path.to_owned()]]);
    assert_eq!(res.batches.len(), 1);
    assert_eq!(res.batches[0].num_columns(), 2);
    assert_eq!(res.batches[0].num_rows(), 2);
    let vals = res.batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(vals.values(), &[100, 300]);
}
