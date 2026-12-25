//! S1-E6：行存表经注入的 SegmentBatchReader 走会话 `execute_sql` 分布式路径；
//! 未注入时错误明确。

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{BatchOutcome, MetaOp, ReadOptions};
use ferrolap_catalog::{
    BuildInfo, NodeAddrs, NodeInfo, NodeResources, NodeState, RoleSet, table_head_key,
};
use ferrolap_common::Config;
use ferrolap_common::{ErrorKind, NodeId, Result, TableId, TxnId, Version};
use ferrolap_session::distributed::{
    ObjectStoreSegmentReader, ScanFileRef, SegmentBatchReader, SharedObjectStore,
};
use ferrolap_session::{DistributedSqlRuntime, Engine};
use ferrolap_storage_api::{
    DataFileEntry, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind, ManifestOrigin, ManifestRef,
    SNAPSHOT_FORMAT_VERSION, SegmentFormatId, Snapshot, SnapshotOp, TableHead, TableSummary,
    decode_table_head, encode_manifest, encode_snapshot, encode_table_head, new_file_id,
};
use ferrolap_storage_row::{decode_row_segment, encode_row_segment};
use ferrolap_types::BUCKET_SCHEME_V1;
use futures::StreamExt;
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

/// 在引擎已有表上改写 head 为 RowSegment 快照（MemEngine INSERT 只写 MemIpc）。
async fn plant_rowsegment_head(engine: &Engine, table: TableId) -> String {
    let store = engine.shared_object_store();
    let meta = engine.metadata_store();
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
        files: vec![entry],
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

    let key = table_head_key(table);
    let prev = meta
        .get(key.as_slice(), ReadOptions::default())
        .await
        .unwrap();
    let head = if let Some(raw) = &prev {
        let mut h = decode_table_head(raw).unwrap();
        h.version = Version(h.version.0.saturating_add(1).max(1));
        h.snapshot_path = snapshot_path.clone();
        h
    } else {
        TableHead::new(Version(1), snapshot_path.clone(), 0)
    };
    let value = Bytes::from(encode_table_head(&head).unwrap());
    match meta
        .write_batch(vec![
            MetaOp::Expect {
                key: key.clone(),
                expected: prev,
            },
            MetaOp::Put { key, value },
        ])
        .await
        .unwrap()
    {
        BatchOutcome::Applied { .. } => {}
        BatchOutcome::Conflict { .. } => panic!("head CAS conflict"),
    }
    snapshot_path
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e6_execute_sql_rowsegment_requires_injection() {
    let mut config = Config::default();
    config.query.query_timeout = "5s".into();
    let engine = Engine::open_with_config(&config).unwrap();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    // 行表：PRIMARY KEY + orientation=row（验收口径）。
    session
        .execute_sql(
            "CREATE TABLE t (id BIGINT NOT NULL, grp BIGINT, val BIGINT)              PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    let table = engine.load_target("db", "t").await.unwrap();
    let _ = plant_rowsegment_head(&engine, table.id).await;

    let store = engine.shared_object_store();
    let nodes = vec![node(1), node(2)];

    // 未注入：execute_sql 分布式路径须给出明确错误（不能静默当成功）。
    let runtime_bare =
        DistributedSqlRuntime::new_with_shared_store(Arc::clone(&store), nodes.clone(), None);
    engine.enable_in_process_distributed_sql(runtime_bare);
    let err = match session.execute_sql("SELECT * FROM t WHERE grp = 10").await {
        Err(err) => err,
        Ok(_) => panic!("RowSegment without injection must fail via execute_sql"),
    };
    let msg = err.message().to_string();
    assert!(
        msg.contains("inject a SegmentBatchReader")
            || msg.contains("RowSegment")
            || *err.kind() == ErrorKind::Unsupported,
        "unexpected error: {msg} ({:?})",
        err.kind()
    );

    // 注入后：同一 SQL 经 execute_sql 走分布式成功。
    let reader: Arc<dyn SegmentBatchReader> = Arc::new(RowSegmentReader {
        inner: ObjectStoreSegmentReader::new(Arc::clone(&store)),
        store: Arc::clone(&store),
    });
    let runtime = DistributedSqlRuntime::new_with_shared_store(store, nodes, Some(reader));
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
    assert_eq!(n, 2, "filter grp=10 should keep two rows");
    assert!(stats.distributed_ok() >= 1);
}
