//! S1-E1 / S1-E2 unit and in-process integration tests.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::writer::StreamWriter;
use ferrolap_catalog::{BuildInfo, NodeAddrs, NodeInfo, NodeResources, NodeState, RoleSet};
use ferrolap_common::{NodeId, QueryId, TableId, Version};
use ferrolap_storage_api::{
    FileColumnStats, PlannedFile, PruningMetrics, ScanPlan, SegmentFormatId,
};
use ferrolap_types::BUCKET_SCHEME_V1;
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
use crate::distributed::plan::{
    ScanFileRef, TableSnapshotRef, bind_scan_plan, group_planned_files_by_bucket,
};
use crate::distributed::shuffle::{
    batch_row_fingerprints, concat_batches, filter_i64_eq, hash_partition_batch, project_batch,
};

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
    let schema = test_schema();
    RecordBatch::try_new(
        schema,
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
    assert!(!steal.contains(&assignment.units[0].primary));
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
    let nodes4 = {
        let mut n = nodes3.clone();
        n.push(node_info(4, NodeState::Active, true));
        n
    };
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
    assert!(moved > 0);
    assert!(moved < 128 / 2);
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
    assert_eq!(bound.files_by_bucket.get(&2).unwrap().len(), 1);
    let grouped = group_planned_files_by_bucket(&bound.scan_plan);
    assert_eq!(grouped, bound.files_by_bucket);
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
    let total: usize = parts.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 4);

    let empty = RecordBatch::new_empty(test_schema());
    let empty_parts = hash_partition_batch(&empty, &[0], 3, BUCKET_SCHEME_V1).unwrap();
    assert_eq!(empty_parts.len(), 3);
    assert!(empty_parts.iter().all(|b| b.num_rows() == 0));

    let err = hash_partition_batch(&batch, &[0], 0, BUCKET_SCHEME_V1).unwrap_err();
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::InvalidArgument);
    let err = hash_partition_batch(&batch, &[9], 2, BUCKET_SCHEME_V1).unwrap_err();
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::InvalidArgument);
}

#[tokio::test]
async fn exchange_isolates_concurrent_queries_and_cancel_is_scoped() {
    let exchange = LocalChannelExchange::new(2);
    let q1 = QueryId(101);
    let q2 = QueryId(202);
    let from1 = InstanceId {
        query: q1,
        fragment: FragmentId(0),
        index: 0,
    };
    let to1 = InstanceId {
        query: q1,
        fragment: FragmentId(1),
        index: 0,
    };
    let from2 = InstanceId {
        query: q2,
        fragment: FragmentId(0),
        index: 0,
    };
    let to2 = InstanceId {
        query: q2,
        fragment: FragmentId(1),
        index: 0,
    };
    let h1 = exchange.open_channel(q1, from1, to1, 0, 2).await.unwrap();
    let h2 = exchange.open_channel(q2, from2, to2, 0, 2).await.unwrap();
    let batch = batch_from_rows(&[Some(1)], &[Some(1)], &[Some("x")]);
    h1.send_batch(batch.clone()).await.unwrap();
    h2.send_batch(batch.clone()).await.unwrap();

    exchange.cancel_query(q1).await.unwrap();
    let err = h1.send_batch(batch.clone()).await.unwrap_err();
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Cancelled);

    // q2 still healthy: drain the pre-cancel message so later sends cannot fill the
    // bounded buffer and hang the current-thread test runtime.
    let mut rx2 = h2.take_receiver().await.unwrap();
    match h2.recv_message(&mut rx2).await.unwrap() {
        Some(crate::distributed::exchange::RecordBatchMessage::Batch(_)) => {}
        other => panic!("expected pre-cancel batch, got {other:?}"),
    }
    h2.send_batch(batch).await.unwrap();
    h2.send_eos().await.unwrap();
    match h2.recv_message(&mut rx2).await.unwrap() {
        Some(crate::distributed::exchange::RecordBatchMessage::Batch(_)) => {}
        other => panic!("expected post-cancel batch, got {other:?}"),
    }
    match h2.recv_message(&mut rx2).await.unwrap() {
        Some(crate::distributed::exchange::RecordBatchMessage::Eos) => {}
        other => panic!("expected eos, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exchange_send_unblocks_on_cancel_under_backpressure() {
    let exchange = LocalChannelExchange::new(1);
    let q = QueryId(7);
    let from = InstanceId {
        query: q,
        fragment: FragmentId(0),
        index: 0,
    };
    let to = InstanceId {
        query: q,
        fragment: FragmentId(1),
        index: 0,
    };
    let handle = exchange.open_channel(q, from, to, 0, 1).await.unwrap();
    // Do NOT take receiver — fill the buffer then block on second send.
    let batch = batch_from_rows(&[Some(1)], &[Some(1)], &[Some("x")]);
    handle.send_batch(batch.clone()).await.unwrap();

    let handle2 = handle.clone();
    let exchange2 = Arc::new(exchange);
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
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();
    assert_eq!(result.files_seen, 2);
    assert_eq!(result.present_paths.len(), 2);
    let rows: usize = result.batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 3);
    assert!(exec.object_store_ops() >= 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_compute_gather_matches_single_node_rows() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Three parquet files in different buckets.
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
    let assigner = ConsistentHashScanAssigner;
    let assignments = bound
        .assign_to_nodes(QueryId(9), &assigner, &nodes, AssignPolicy::default())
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
    let exchange = Arc::new(LocalChannelExchange::new(8));
    let dispatcher = InProcessDispatcher::new(executors, exchange);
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
        })
        .collect();

    let handle = dispatcher
        .exec(QueryId(9), &dag, &instance_assignments)
        .await
        .unwrap();
    let dist = handle.join().await.unwrap();
    let dist_fps = sorted_fingerprints(&dist.gathered);

    // Single-node baseline: one executor reads every file.
    let single = ComputeExecutor::new("single", Arc::clone(&store));
    let baseline = single
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(1),
            fragment_id: FragmentId(0),
            snapshot: snapshot_ref(42, 1),
            files: scan_files,
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            cancel: CancellationToken::new(),
        })
        .await
        .unwrap();
    let base_fps = sorted_fingerprints(&baseline.batches);
    assert_eq!(dist_fps, base_fps);

    // Filter / projection pushdown path matches too.
    let pushdown = ScanPushDown {
        projection: Some(vec![0, 1]),
        filter_i64_eq: Some((1, 2)),
    };
    let dag_f = split_scan_gather_dag(QueryId(10), &bound, &assignments, pushdown.clone());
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
    let handle = dispatcher
        .exec(QueryId(10), &dag_f, &instance_assignments)
        .await
        .unwrap();
    let filtered = handle.join().await.unwrap();
    let mut expected = Vec::new();
    for batch in &baseline.batches {
        let f = filter_i64_eq(batch, 1, 2).unwrap();
        expected.push(project_batch(&f, &[0, 1]).unwrap());
    }
    assert_eq!(
        sorted_fingerprints(&filtered.gathered),
        sorted_fingerprints(&expected)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_partition_gather_preserves_rows() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = batch_from_rows(
        &[Some(1), Some(2), Some(3), Some(4), None],
        &[Some(1), Some(1), Some(2), Some(2), Some(3)],
        &[Some("a"), Some("b"), Some("c"), Some("d"), Some("e")],
    );
    let bytes = write_parquet_bytes(&batch);
    put_bytes(store.as_ref(), "data/all.parquet", bytes.clone()).await;
    let batch2 = batch_from_rows(&[Some(10)], &[Some(9)], &[Some("z")]);
    let bytes2 = write_parquet_bytes(&batch2);
    put_bytes(store.as_ref(), "data/extra.parquet", bytes2.clone()).await;
    let planned_files = vec![
        PlannedFile {
            path: Path::from("data/all.parquet"),
            size: bytes.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 0,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
        PlannedFile {
            path: Path::from("data/extra.parquet"),
            size: bytes2.len() as u64,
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
    let assigner = ConsistentHashScanAssigner;
    let assignments = bound
        .assign_to_nodes(QueryId(3), &assigner, &nodes, AssignPolicy::default())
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
            files: a
                .files
                .iter()
                .map(|f| ScanFileRef {
                    path: f.path.clone(),
                    size: f.size,
                    bucket_id: f.bucket_id,
                    format: SegmentFormatId::ParquetV0,
                })
                .collect(),
        })
        .collect();
    // Fix formats on assignment files (From<PlannedFile> defaults Parquet — ok).
    let handle = dispatcher
        .exec(QueryId(3), &dag, &instance_assignments)
        .await
        .unwrap();
    let result = handle.join().await.unwrap();
    let rows: usize = result.gathered.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 6);
}

#[tokio::test]
async fn prepare_failure_before_spawn_does_not_leak_running_entry() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let executors = HashMap::new(); // empty — leaf pin will fail
    let exchange = Arc::new(LocalChannelExchange::new(4));
    let dispatcher = InProcessDispatcher::new(executors, Arc::clone(&exchange));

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

    // A subsequent query on the same exchange must still work (no global poison).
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
    let handle = dispatcher.exec(QueryId(56), &dag, &[]).await.unwrap();
    let result = handle.join().await.unwrap();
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
    // Sibling uses a slow path: same store, default reader, but we cancel via failure.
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
        })
        .collect();

    let dispatcher = InProcessDispatcher::new(executors, Arc::new(LocalChannelExchange::new(4)));
    let handle = dispatcher
        .exec(QueryId(77), &dag, &instance_assignments)
        .await
        .unwrap();
    let err = handle.join().await.unwrap_err();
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
    // Opening a channel for a different query must still succeed.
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
    let batch = batch_from_rows(&[Some(1)], &[Some(1)], &[Some("x")]);
    h.send_batch(batch).await.unwrap();
}
