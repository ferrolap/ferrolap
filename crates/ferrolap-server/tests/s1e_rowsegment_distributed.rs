//! S1-E2：真实 Parquet + RowSegmentV0 在共享 ObjectStore 上的多计算节点扫描。
//!
//! 通过 `SegmentBatchReader` 注入 `decode_row_segment`，保持
//! `ComputeExecutor` 零 MetaStore / 零 storage-row 编译期依赖。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{BuildInfo, NodeAddrs, NodeInfo, NodeResources, NodeState, RoleSet};
use ferrolap_common::{NodeId, QueryId, Result, TableId, Version};
use ferrolap_session::distributed::{
    AssignPolicy, ComputeExecutor, ConsistentHashScanAssigner, FragmentDispatcher, FragmentId,
    InProcessDispatcher, InstanceAssignment, InstanceId, LocalChannelExchange,
    ObjectStoreSegmentReader, ScanFileRef, ScanPushDown, SegmentBatchReader, SharedObjectStore,
    TableSnapshotRef, batch_row_fingerprints, bind_scan_plan, concat_batches,
    split_scan_gather_dag,
};
use ferrolap_storage_api::{
    FileColumnStats, PlannedFile, PruningMetrics, ScanPlan, SegmentFormatId,
};
use ferrolap_storage_row::{decode_row_segment, encode_row_segment};
use ferrolap_types::BUCKET_SCHEME_V1;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]))
}

fn batch(ids: &[i64], vals: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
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
                let path = Path::from(file.path.as_str());
                let data = self
                    .store
                    .get(&path)
                    .await
                    .map_err(|err| ferrolap_common::Error::internal(format!("get: {err}")))?
                    .bytes()
                    .await
                    .map_err(|err| ferrolap_common::Error::internal(format!("bytes: {err}")))?;
                let segment = decode_row_segment(data.as_ref())?;
                segment.read_all_pages()
            }
            other => self.inner.read_file(file).await.map_err(|err| {
                ferrolap_common::Error::unsupported(format!("unsupported format {other:?}: {err}"))
            }),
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
        file_groups: vec![files],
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parquet_and_rowsegment_multi_compute_scan() {
    let store: SharedObjectStore = Arc::new(InMemory::new());
    let pq = batch(&[1, 2], &[10, 20]);
    let row = batch(&[3, 4], &[30, 40]);
    let pq_bytes = parquet_bytes(&pq);
    let row_bytes = Bytes::from(
        encode_row_segment(
            &schema(),
            std::slice::from_ref(&row),
            8192,
            &[(b"3".to_vec(), b"4".to_vec())],
        )
        .unwrap(),
    );
    store
        .put(
            &Path::from("data/col.parquet"),
            PutPayload::from(pq_bytes.clone()),
        )
        .await
        .unwrap();
    store
        .put(
            &Path::from("data/row.seg"),
            PutPayload::from(row_bytes.clone()),
        )
        .await
        .unwrap();

    let reader = Arc::new(ParquetAndRowSegmentReader {
        inner: ObjectStoreSegmentReader::new(Arc::clone(&store)),
        store: Arc::clone(&store),
    });

    let nodes = vec![node(1), node(2), node(3)];
    let mut executors = HashMap::new();
    for n in &nodes {
        executors.insert(
            n.node_id,
            Arc::new(ComputeExecutor::with_reader(
                format!("n{}", n.node_id.0),
                Arc::clone(&store),
                Arc::clone(&reader) as Arc<dyn SegmentBatchReader>,
            )),
        );
    }

    let files = vec![
        PlannedFile {
            path: Path::from("data/col.parquet"),
            size: pq_bytes.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 0,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
        PlannedFile {
            path: Path::from("data/row.seg"),
            size: row_bytes.len() as u64,
            last_modified: UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 1,
            stats: FileColumnStats::default(),
            row_groups: None,
        },
    ];
    // BoundScanPlan's From<PlannedFile> defaults format to Parquet; override after assign.
    let snap = TableSnapshotRef {
        table_id: TableId(1),
        version: Version(1),
        snapshot_path: "snap/v1.json".into(),
        schema_version: 1,
    };
    let bound = bind_scan_plan(snap, empty_plan(files));
    let assigner = ConsistentHashScanAssigner;
    let mut assignments = bound
        .assign_to_nodes(QueryId(1), &assigner, &nodes, AssignPolicy::default())
        .unwrap();
    for assignment in &mut assignments {
        for file in &mut assignment.files {
            if file.path.ends_with(".seg") {
                file.format = SegmentFormatId::RowSegmentV0;
            } else {
                file.format = SegmentFormatId::ParquetV0;
            }
        }
    }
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

    let dispatcher = InProcessDispatcher::new(executors, Arc::new(LocalChannelExchange::new(8)));
    let result = dispatcher
        .exec(QueryId(1), &dag, &instance_assignments)
        .await
        .unwrap()
        .join()
        .await
        .unwrap();
    let rows: usize = result.gathered.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 4);

    let expected = concat_batches(schema(), &[pq, row]).unwrap();
    let mut left = batch_row_fingerprints(&expected).unwrap();
    left.sort();
    let merged = concat_batches(schema(), &result.gathered).unwrap();
    let mut right = batch_row_fingerprints(&merged).unwrap();
    right.sort();
    assert_eq!(left, right);
    let _ = BUCKET_SCHEME_V1;
}
