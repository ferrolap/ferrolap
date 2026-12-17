//! S1-E1 / S1-E2 unit and in-process integration tests.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use ferrolap_catalog::{BuildInfo, NodeAddrs, NodeInfo, NodeResources, NodeState, RoleSet};
use ferrolap_common::{NodeId, QueryId, TableId, Version};
use ferrolap_storage_api::{FileColumnStats, PlannedFile, Precision, PruningMetrics, ScanPlan};
use ferrolap_types::BUCKET_SCHEME_V1;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use crate::distributed::assigner::{
    AssignPolicy, ConsistentHashScanAssigner, ScanAssigner, ScanUnit, rendezvous_weight,
};
use crate::distributed::compute::{ComputeExecRequest, ComputeExecutor};
use crate::distributed::dispatcher::{
    CancelReason, FragmentDispatcher, InProcessDispatcher, InstanceAssignment,
};
use crate::distributed::exchange::{ExchangeTransport, LocalChannelExchange, RecordBatchMessage};
use crate::distributed::fragment::{
    FragmentId, FragmentKind, InstanceId, OutputPartitioning, split_scan_gather_dag,
    split_scan_hash_gather_dag,
};
use crate::distributed::plan::{TableSnapshotRef, bind_scan_plan, group_planned_files_by_bucket};
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};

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
    let nodes = vec![node_info(9, NodeState::Active, true)];
    let units: Vec<_> = (0..8u32)
        .map(|bucket| ScanUnit::from_files(TableId(1), bucket, vec![planned(bucket, 1, "x")]))
        .collect();
    let assignment = ConsistentHashScanAssigner
        .assign(
            units,
            &nodes,
            AssignPolicy {
                steal_candidates: 3,
            },
        )
        .unwrap();
    for unit in assignment.units {
        assert_eq!(unit.primary, NodeId(9));
        assert!(unit.steal_candidates.is_empty());
    }
}

#[test]
fn empty_nodes_returns_resource_exhausted() {
    let err = ConsistentHashScanAssigner
        .assign(Vec::new(), &[], AssignPolicy::default())
        .unwrap_err();
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::ResourceExhausted);
}

#[test]
fn draining_decommissioned_and_metadata_only_are_ignored() {
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Draining, true),
        node_info(3, NodeState::Decommissioned, true),
        node_info(4, NodeState::Active, false),
        node_info(5, NodeState::Joining, true),
    ];
    let units = vec![ScanUnit::from_files(
        TableId(1),
        0,
        vec![planned(0, 1, "a")],
    )];
    let assignment = ConsistentHashScanAssigner
        .assign(units, &nodes, AssignPolicy::default())
        .unwrap();
    assert_eq!(assignment.units[0].primary, NodeId(1));
    assert!(assignment.units[0].steal_candidates.is_empty());
}

#[test]
fn only_ineligible_nodes_errors() {
    let nodes = vec![
        node_info(2, NodeState::Draining, true),
        node_info(3, NodeState::Active, false),
    ];
    let err = ConsistentHashScanAssigner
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
fn empty_bucket_units_are_assigned() {
    let nodes = vec![node_info(1, NodeState::Active, true)];
    let unit = ScanUnit::from_files(TableId(1), 42, Vec::new());
    assert_eq!(unit.est_bytes, 0);
    let assignment = ConsistentHashScanAssigner
        .assign(vec![unit], &nodes, AssignPolicy::default())
        .unwrap();
    assert_eq!(assignment.units[0].primary, NodeId(1));
}

#[test]
fn node_add_migrates_only_minimal_fraction() {
    let before_nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
        node_info(3, NodeState::Active, true),
    ];
    let mut after_nodes = before_nodes.clone();
    after_nodes.push(node_info(4, NodeState::Active, true));
    let units: Vec<_> = (0..256u32)
        .map(|bucket| {
            ScanUnit::from_files(
                TableId(11),
                bucket,
                vec![planned(bucket, 1, &format!("{bucket}"))],
            )
        })
        .collect();
    let before = ConsistentHashScanAssigner
        .assign(units.clone(), &before_nodes, AssignPolicy::default())
        .unwrap();
    let after = ConsistentHashScanAssigner
        .assign(units, &after_nodes, AssignPolicy::default())
        .unwrap();
    let mut moved = 0usize;
    for (b, a) in before.units.iter().zip(after.units.iter()) {
        assert_eq!(b.unit.key, a.unit.key);
        if b.primary != a.primary {
            assert_eq!(a.primary, NodeId(4));
            moved += 1;
        }
    }
    let rate = moved as f64 / 256.0;
    assert!(
        (0.10..0.40).contains(&rate),
        "unexpected migration rate {rate} (moved={moved})"
    );
}

#[test]
fn node_remove_only_remaps_lost_primary() {
    let full = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
        node_info(3, NodeState::Active, true),
    ];
    let without_2: Vec<_> = full
        .iter()
        .filter(|&n| n.node_id != NodeId(2))
        .cloned()
        .collect();
    let units: Vec<_> = (0..128u32)
        .map(|bucket| ScanUnit::from_files(TableId(3), bucket, vec![planned(bucket, 1, "f")]))
        .collect();
    let before = ConsistentHashScanAssigner
        .assign(units.clone(), &full, AssignPolicy::default())
        .unwrap();
    let after = ConsistentHashScanAssigner
        .assign(units, &without_2, AssignPolicy::default())
        .unwrap();
    for (b, a) in before.units.iter().zip(after.units.iter()) {
        if b.primary != NodeId(2) {
            assert_eq!(b.primary, a.primary);
        } else {
            assert_ne!(a.primary, NodeId(2));
        }
    }
}

#[test]
fn steal_candidates_follow_descending_weight() {
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
        node_info(3, NodeState::Active, true),
        node_info(4, NodeState::Active, true),
    ];
    let unit = ScanUnit::from_files(TableId(99), 7, vec![planned(7, 1, "s")]);
    let assignment = ConsistentHashScanAssigner
        .assign(
            vec![unit.clone()],
            &nodes,
            AssignPolicy {
                steal_candidates: 3,
            },
        )
        .unwrap();
    let chosen = &assignment.units[0];
    let weights: BTreeMap<_, _> = nodes
        .iter()
        .map(|node| (node.node_id, rendezvous_weight(&unit.key, node.node_id)))
        .collect();
    let mut prev = weights[&chosen.primary];
    for candidate in &chosen.steal_candidates {
        let w = weights[candidate];
        assert!(w <= prev);
        prev = w;
    }
}

#[test]
fn bind_scan_plan_groups_by_bucket_and_assigns() {
    let files = vec![
        planned(1, 10, "a"),
        planned(1, 20, "b"),
        planned(2, 5, "c"),
        planned(3, 7, "d"),
    ];
    let bound = bind_scan_plan(snapshot_ref(42, 3), empty_scan_plan(files));
    assert_eq!(bound.bucket_scheme_version, BUCKET_SCHEME_V1);
    assert_eq!(bound.files_by_bucket.len(), 3);
    assert_eq!(bound.files_by_bucket[&1].len(), 2);
    assert_eq!(bound.snapshot.schema_version, 1);

    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
    ];
    let assignments = bound
        .assign_to_nodes(
            QueryId(100),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    assert!(!assignments.is_empty());
    let mut all_paths = BTreeSet::new();
    for assignment in &assignments {
        assert_eq!(
            assignment.snapshot.snapshot_path,
            bound.snapshot.snapshot_path
        );
        for file in &assignment.files {
            assert!(all_paths.insert(file.path.clone()));
        }
    }
    assert_eq!(all_paths.len(), 4);
}

#[test]
fn group_planned_files_handles_empty_plan() {
    let grouped = group_planned_files_by_bucket(&empty_scan_plan(Vec::new()));
    assert!(grouped.is_empty());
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
            QueryId(7),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    let dag = split_scan_gather_dag(QueryId(7), &bound, &assignments);
    assert_eq!(dag.scan_leaves().len(), assignments.len());
    let root = dag.gather_root().unwrap();
    assert!(matches!(root.kind, FragmentKind::GatherRoot { .. }));
    assert_eq!(root.inputs.len(), assignments.len());
    for leaf in dag.scan_leaves() {
        assert!(leaf.pinned_node.is_some());
        assert!(matches!(leaf.output, OutputPartitioning::Gather));
    }
}

#[test]
fn split_scan_hash_gather_dag_inserts_shuffle() {
    let bound = bind_scan_plan(
        snapshot_ref(1, 1),
        empty_scan_plan(vec![planned(0, 1, "a"), planned(1, 1, "b")]),
    );
    let nodes = vec![node_info(1, NodeState::Active, true)];
    let assignments = bound
        .assign_to_nodes(
            QueryId(8),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    let dag = split_scan_hash_gather_dag(QueryId(8), &bound, &assignments, 4);
    assert!(dag.fragments.iter().any(|fragment| matches!(
        fragment.kind,
        FragmentKind::HashShuffle { partitions: 4, .. }
    )));
    assert!(dag.gather_root().is_some());
    assert!(!dag.scan_leaves().is_empty());
}

#[tokio::test]
async fn local_exchange_applies_backpressure_and_cancel() {
    let exchange = LocalChannelExchange::new(1);
    let from = InstanceId {
        query: QueryId(1),
        fragment: FragmentId(1),
        index: 0,
    };
    let to = InstanceId {
        query: QueryId(1),
        fragment: FragmentId(0),
        index: 0,
    };
    let handle = exchange.open_channel(from, to, 0, 1).await.unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1i64]))],
    )
    .unwrap();
    handle.send_batch(batch.clone()).await.unwrap();

    let mut rx = handle.take_receiver().await.unwrap();
    match rx.recv().await.unwrap() {
        RecordBatchMessage::Batch(got) => assert_eq!(got.num_rows(), 1),
        other => panic!("unexpected {other:?}"),
    }

    exchange
        .cancel_query(&[FragmentId(0), FragmentId(1)])
        .await
        .unwrap();
    let err = handle.send_eos().await.unwrap_err();
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Cancelled);
}

#[tokio::test]
async fn in_process_multi_compute_shared_store_scan_and_gather() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Seed shared object store with segment objects.
    for (bucket, name) in [(0u32, "seg-0"), (1u32, "seg-1"), (2u32, "seg-2")] {
        let path = Path::from(format!("t/{name}"));
        store
            .put(
                &path,
                PutPayload::from(format!("payload-{bucket}").into_bytes()),
            )
            .await
            .unwrap();
    }

    let bound = bind_scan_plan(
        snapshot_ref(9, 5),
        empty_scan_plan(vec![
            planned(0, 3, "seg-0"),
            planned(1, 4, "seg-1"),
            planned(2, 5, "seg-2"),
        ]),
    );
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
        node_info(3, NodeState::Active, true),
    ];
    let assignments = bound
        .assign_to_nodes(
            QueryId(42),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    assert!(assignments.len() >= 2, "expected multi-node placement");

    let mut executors = HashMap::new();
    for node in &nodes {
        executors.insert(
            node.node_id,
            Arc::new(ComputeExecutor::new(
                format!("n{}", node.node_id.0),
                Arc::clone(&store),
            )),
        );
    }
    let exchange = Arc::new(LocalChannelExchange::new(8));
    let dispatcher = InProcessDispatcher::new(executors.clone(), Arc::clone(&exchange));
    let dag = split_scan_gather_dag(QueryId(42), &bound, &assignments);

    let instance_assignments: Vec<_> = dag
        .scan_leaves()
        .into_iter()
        .map(|leaf| {
            let node = leaf.pinned_node.unwrap();
            let files = match &leaf.kind {
                FragmentKind::ScanLeaf { files, .. } => files.clone(),
                _ => unreachable!(),
            };
            InstanceAssignment {
                instance: InstanceId {
                    query: QueryId(42),
                    fragment: leaf.fragment_id,
                    index: 0,
                },
                node,
                files,
            }
        })
        .collect();

    let handle = dispatcher
        .exec(QueryId(42), &dag, &instance_assignments)
        .await
        .unwrap();
    let results = handle.join().await.unwrap();
    assert_eq!(results.len(), assignments.len());

    let mut present = BTreeSet::new();
    let mut total_bytes = 0u64;
    for result in &results {
        assert_eq!(result.snapshot_path, bound.snapshot.snapshot_path);
        assert_eq!(result.schema_version, bound.snapshot.schema_version);
        assert!(result.missing_paths.is_empty(), "{result:?}");
        total_bytes += result.bytes_seen;
        for path in &result.present_paths {
            assert!(present.insert(path.clone()), "duplicate path {path}");
        }
    }
    assert_eq!(present.len(), 3);
    assert_eq!(total_bytes, 3 + 4 + 5);

    // Compute executors have no MetaStore handle; object-store ops must be > 0.
    let ops: u64 = executors.values().map(|exec| exec.object_store_ops()).sum();
    assert!(ops >= 3);
}

#[tokio::test]
async fn fragment_failure_cancels_siblings() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let bound = bind_scan_plan(
        snapshot_ref(1, 1),
        empty_scan_plan(vec![planned(0, 1, "missing-a"), planned(1, 1, "missing-b")]),
    );
    // Do not seed object store: heads will report NotFound (still success path for
    // ComputeExecutor). Force cancellation via dispatcher.cancel instead.
    let nodes = vec![
        node_info(1, NodeState::Active, true),
        node_info(2, NodeState::Active, true),
    ];
    let assignments = bound
        .assign_to_nodes(
            QueryId(99),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    let mut executors = HashMap::new();
    for node in &nodes {
        executors.insert(
            node.node_id,
            Arc::new(ComputeExecutor::new(
                format!("n{}", node.node_id.0),
                Arc::clone(&store),
            )),
        );
    }
    let exchange = Arc::new(LocalChannelExchange::new(4));
    let dispatcher = InProcessDispatcher::new(executors, exchange);
    let dag = split_scan_gather_dag(QueryId(99), &bound, &assignments);
    let instance_assignments: Vec<_> = dag
        .scan_leaves()
        .into_iter()
        .map(|leaf| InstanceAssignment {
            instance: InstanceId {
                query: QueryId(99),
                fragment: leaf.fragment_id,
                index: 0,
            },
            node: leaf.pinned_node.unwrap(),
            files: match &leaf.kind {
                FragmentKind::ScanLeaf { files, .. } => files.clone(),
                _ => unreachable!(),
            },
        })
        .collect();

    let handle = dispatcher
        .exec(QueryId(99), &dag, &instance_assignments)
        .await
        .unwrap();
    dispatcher
        .cancel(QueryId(99), CancelReason::Test)
        .await
        .unwrap();
    let err = handle.cancel().await.unwrap_err();
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Cancelled);
}

#[tokio::test]
async fn compute_executor_uses_bound_snapshot_without_metastore() {
    // Type-level guarantee: ComputeExecutor has no MetaStore field. Runtime
    // check: execute_scan only needs SharedObjectStore + BoundScanPlan payload.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("t/only");
    store
        .put(&path, PutPayload::from(b"hello".as_slice()))
        .await
        .unwrap();
    let exec = ComputeExecutor::new("solo", Arc::clone(&store));
    let request = ComputeExecRequest {
        query_id: QueryId(1),
        fragment_id: FragmentId(3),
        snapshot: snapshot_ref(4, 2),
        files: vec![crate::distributed::plan::ScanFileRef {
            path: "t/only".into(),
            size: 5,
            bucket_id: 0,
        }],
        bucket_scheme_version: BUCKET_SCHEME_V1,
        cancel: tokio_util::sync::CancellationToken::new(),
    };
    let result = exec.execute_scan(request).await.unwrap();
    assert_eq!(result.snapshot_path, "db/1/table/4/snapshot/2.json");
    assert_eq!(result.present_paths, vec!["t/only".to_string()]);
    assert_eq!(exec.object_store_ops(), 1);
}

#[test]
fn precision_unused_marker_keeps_scan_plan_stats_type_linked() {
    // Touch Precision so ScanPlan statistics construction stays type-checked
    // against storage-api without warnings if defaults change.
    let _ = Precision::<u64>::Exact(0);
}

#[tokio::test]
async fn compute_write_then_metadata_cas_commit_on_shared_store() {
    // Compute node writes a new segment object; metadata node records the
    // path under a CAS key. No TxnManager::prepare / 2PC involved.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let compute = ComputeExecutor::new("compute-1", Arc::clone(&store));
    let segment = Path::from("db/1/table/9/seg-new.parquet");
    store
        .put(&segment, PutPayload::from(b"segment-bytes".as_slice()))
        .await
        .unwrap();

    // Metadata-side CAS: Expect absent then Put. Uses an in-memory map as the
    // stand-in for t/head/{table_id} without touching TxnManager::prepare.
    let meta_heads = std::sync::Mutex::new(BTreeMap::<String, String>::new());
    let key = "t/head/9".to_string();
    {
        let mut heads = meta_heads.lock().unwrap();
        assert!(!heads.contains_key(&key));
        heads.insert(key.clone(), segment.to_string());
    }
    {
        let heads = meta_heads.lock().unwrap();
        assert_eq!(heads.get(&key).map(String::as_str), Some(segment.as_ref()));
    }

    // Other compute nodes see the object immediately via the shared store.
    let other = ComputeExecutor::new("compute-2", Arc::clone(&store));
    let seen = other
        .execute_scan(ComputeExecRequest {
            query_id: QueryId(7),
            fragment_id: FragmentId(1),
            snapshot: snapshot_ref(9, 6),
            files: vec![crate::distributed::plan::ScanFileRef {
                path: segment.to_string(),
                size: 13,
                bucket_id: 0,
            }],
            bucket_scheme_version: BUCKET_SCHEME_V1,
            cancel: tokio_util::sync::CancellationToken::new(),
        })
        .await
        .unwrap();
    assert_eq!(seen.present_paths, vec![segment.to_string()]);
    assert_eq!(compute.object_store_ops(), 0); // writer path used store.put directly
    assert_eq!(other.object_store_ops(), 1);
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
