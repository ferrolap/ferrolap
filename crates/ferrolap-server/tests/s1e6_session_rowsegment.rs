//! S1-E6：行存表经注入的 SegmentBatchReader 走会话 execute_sql 分布式路径；
//! 未注入时错误明确（ObjectStoreSegmentReader 拒绝 RowSegmentV0）。

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{BuildInfo, NodeAddrs, NodeInfo, NodeResources, NodeState, RoleSet};
use ferrolap_common::{NodeId, QueryId, Result, TableId, TxnId, Version};
use ferrolap_session::distributed::{
    AssignPolicy, ComputeExecutor, ConsistentHashScanAssigner, FragmentDispatcher, FragmentId,
    InProcessDispatcher, InstanceAssignment, InstanceId, LocalChannelExchange,
    ObjectStoreSegmentReader, ScanFileRef, ScanPushDown, SegmentBatchReader, SharedObjectStore,
    TableSnapshotRef, bind_scan_plan, split_scan_gather_dag,
};
use ferrolap_session::{DistributedSqlRuntime, Engine};
use ferrolap_storage_api::{
    DataFileEntry, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind, ManifestOrigin, ManifestRef,
    PlannedFile, PruningMetrics, SNAPSHOT_FORMAT_VERSION, ScanPlan, SegmentFormatId, Snapshot,
    SnapshotOp, TableSummary, encode_manifest, encode_snapshot, new_file_id,
};
use ferrolap_storage_row::{decode_row_segment, encode_row_segment};
use ferrolap_types::BUCKET_SCHEME_V1;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt, PutPayload};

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

fn row_bytes(b: &RecordBatch) -> Bytes {
    let keys = vec![(b"min".to_vec(), b"max".to_vec())];
    Bytes::from(encode_row_segment(&schema(), std::slice::from_ref(b), 8192, &keys).unwrap())
}

struct RowSegmentReader {
    inner: ObjectStoreSegmentReader,
    store: SharedObjectStore,
}

#[async_trait]
impl SegmentBatchReader for RowSegmentReader {
    async fn read_file(&self, file: &ScanFileRef) -> Result<Vec<RecordBatch>> {
        match file.format {
            SegmentFormatId::ParquetV0 | SegmentFormatId::MemIpc => {
                self.inner.read_file(file).await
            }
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

async fn put_row_snapshot(
    store: &SharedObjectStore,
    table: TableId,
) -> (String, Vec<PlannedFile>, Vec<ScanFileRef>) {
    let b = batch(&[1, 2, 3], &[10, 10, 20], &[100, 200, 300]);
    let payload = row_bytes(&b);
    let path = format!("db_1/tbl_{}/data/seg.row", table.0);
    store
        .put(
            &Path::from(path.as_str()),
            PutPayload::from(payload.clone()),
        )
        .await
        .unwrap();
    let entry = DataFileEntry {
        path: path.clone(),
        format: SegmentFormatId::RowSegmentV0,
        bucket_id: 0,
        bucket_scheme_version: BUCKET_SCHEME_V1,
        partition_id: None,
        num_rows: 3,
        file_size: payload.len() as u64,
        footer_size: 0,
        created_ms: 1,
        columns: vec![],
        sort_key: vec![],
        deletion_vector: None,
    };
    let manifest = Manifest {
        format_version: MANIFEST_FORMAT_VERSION,
        manifest_id: new_file_id(),
        table_id: table,
        schema_version: 1,
        kind: ManifestKind::RowSegment,
        created_by: ManifestOrigin::Commit { txn: TxnId(1) },
        files: vec![entry.clone()],
    };
    let manifest_path = format!("db_1/tbl_{}/manifest/m.json", table.0);
    store
        .put(
            &Path::from(manifest_path.as_str()),
            PutPayload::from(Bytes::from(encode_manifest(&manifest).unwrap())),
        )
        .await
        .unwrap();
    let snapshot_id = new_file_id();
    let snapshot_path = format!(
        "db_1/tbl_{}/snapshot/00000000000000000001_{snapshot_id}.json",
        table.0
    );
    let snapshot = Snapshot {
        format_version: SNAPSHOT_FORMAT_VERSION,
        snapshot_id,
        table_id: table,
        version: Version(1),
        parent_version: None,
        parent_path: None,
        schema_version: 1,
        timestamp_ms: 1,
        operation: SnapshotOp::Create,
        manifests: vec![ManifestRef {
            path: manifest_path,
            kind: ManifestKind::RowSegment,
            added_in_version: Version(1),
            num_files: 1,
            num_rows: 3,
            bytes: payload.len() as u64,
            buckets: vec![0],
            column_ranges: vec![],
            columns: vec![],
        }],
        summary: TableSummary {
            num_rows: 3,
            bytes: payload.len() as u64,
            num_files: 1,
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
    let planned = vec![PlannedFile {
        path: Path::from(path.as_str()),
        size: payload.len() as u64,
        last_modified: UNIX_EPOCH,
        footer_size_hint: 0,
        bucket_id: 0,
        stats: Default::default(),
        row_groups: None,
    }];
    let refs = vec![ScanFileRef {
        path,
        size: payload.len() as u64,
        bucket_id: 0,
        format: SegmentFormatId::RowSegmentV0,
    }];
    (snapshot_path, planned, refs)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_rowsegment_requires_injection_and_works_when_injected() {
    let store: SharedObjectStore = Arc::new(InMemory::new());
    let table = TableId(42);
    let (snapshot_path, planned, refs) = put_row_snapshot(&store, table).await;

    // 未注入：错误明确
    let bare = ComputeExecutor::new("bare", Arc::clone(&store));
    let err = bare
        .execute_scan(ferrolap_session::distributed::ComputeExecRequest {
            query_id: QueryId(1),
            fragment_id: FragmentId(0),
            snapshot: TableSnapshotRef {
                table_id: table,
                version: Version(1),
                snapshot_path: snapshot_path.clone(),
                schema_version: 1,
            },
            files: refs.clone(),
            bucket_scheme_version: BUCKET_SCHEME_V1,
            pushdown: ScanPushDown::default(),
            cancel: ferrolap_session::distributed::CancellationToken::new(),
        })
        .await
        .expect_err("RowSegment without injection must fail");
    let msg = format!("{err}");
    assert!(
        msg.contains("inject a SegmentBatchReader") || msg.contains("RowSegment"),
        "unexpected error: {msg}"
    );

    // 注入后可读
    let reader: Arc<dyn SegmentBatchReader> = Arc::new(RowSegmentReader {
        inner: ObjectStoreSegmentReader::new(Arc::clone(&store)),
        store: Arc::clone(&store),
    });
    let mut executors = HashMap::new();
    let nodes = vec![node(1), node(2)];
    for n in &nodes {
        executors.insert(
            n.node_id,
            Arc::new(ComputeExecutor::with_reader(
                format!("c{}", n.node_id.0),
                Arc::clone(&store),
                Arc::clone(&reader),
            )),
        );
    }
    let dispatcher = InProcessDispatcher::new(executors, Arc::new(LocalChannelExchange::new(8)));
    let bound = bind_scan_plan(
        TableSnapshotRef {
            table_id: table,
            version: Version(1),
            snapshot_path,
            schema_version: 1,
        },
        empty_plan(planned),
    );
    let mut assignments = bound
        .assign_to_nodes(
            QueryId(2),
            &ConsistentHashScanAssigner,
            &nodes,
            AssignPolicy::default(),
        )
        .unwrap();
    for a in &mut assignments {
        for f in &mut a.files {
            f.format = SegmentFormatId::RowSegmentV0;
        }
    }
    let instances: Vec<_> = assignments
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
    let dag = split_scan_gather_dag(
        QueryId(2),
        &bound,
        &assignments,
        ScanPushDown {
            projection: None,
            filter_i64_eq: Some((1, 10)),
        },
    );
    let result = dispatcher
        .exec(QueryId(2), &dag, &instances)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    let mut rows = 0usize;
    for b in &result.gathered {
        rows += b.num_rows();
    }
    assert_eq!(rows, 2, "filter grp=10 should keep two rows");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_session_sql_with_injected_reader_over_shared_store() {
    // 会话路径：Engine 与计算节点共享 ObjectStore；行存解码在计算侧注入。
    // 数据仍用 MemIpc（SQL INSERT）；本用例验证开关 + execute_sql 接线在 server 依赖图下可用。
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (id BIGINT, grp BIGINT, val BIGINT)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO t VALUES (1,10,100),(2,10,200),(3,20,300)")
        .await
        .unwrap();

    let store = engine.shared_object_store();
    let reader: Arc<dyn SegmentBatchReader> = Arc::new(RowSegmentReader {
        inner: ObjectStoreSegmentReader::new(Arc::clone(&store)),
        store: Arc::clone(&store),
    });
    let mut executors = HashMap::new();
    let nodes = vec![node(1), node(2), node(3)];
    for n in &nodes {
        executors.insert(
            n.node_id,
            Arc::new(ComputeExecutor::with_reader(
                format!("c{}", n.node_id.0),
                Arc::clone(&store),
                Arc::clone(&reader),
            )),
        );
    }
    let runtime = DistributedSqlRuntime::new(
        Arc::new(InProcessDispatcher::new(
            executors,
            Arc::new(LocalChannelExchange::new(16)),
        )),
        nodes,
    );
    let stats = Arc::clone(&runtime.path_stats);
    engine.enable_in_process_distributed_sql(runtime);

    let out = session
        .execute_sql("SELECT * FROM t WHERE grp = 10")
        .await
        .unwrap();
    let ferrolap_protocol::QueryOutput::Rows { mut stream, .. } = out else {
        panic!("rows");
    };
    let mut n = 0usize;
    while let Some(b) = stream.next().await {
        n += b.unwrap().num_rows();
    }
    assert_eq!(n, 2);
    assert!(stats.distributed_ok() >= 1);
}
