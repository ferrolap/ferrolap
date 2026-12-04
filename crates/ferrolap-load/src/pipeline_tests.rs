//! End-to-end Stream Load against the in-memory table format.
//!
//! These tests call [`crate::run_stream_load`] directly. HTTP routing and
//! authentication belong to the HTTP adapter.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arrow::array::{Int64Array, StringArray};
use bytes::Bytes;
use ferrolap_catalog::{
    AbortReason, BeginTxn, CatalogStore, ColumnMeta, MemMetaStore, MetaCatalogStore, MetaStore,
    MetaTxnManager, ReadOptions, TableMeta, TxnKind, TxnManager, TxnOwner, table_head_key,
};
use ferrolap_common::{ColumnId, DbId, ErrorKind, TableId};
use ferrolap_storage_api::{
    MemCommitter, MemEngine, ScanRequest, TableFormat, TableHandle, decode_table_head,
    initial_head_extras,
};
use ferrolap_types::LogicalType;
use futures::StreamExt;
use object_store::{ObjectStore, memory::InMemory};

use crate::{
    BeforeCommitHook, LoadHeaderInput, LoadResponse, LoadStatus, TimeoutLimits,
    stream_load_job_from_headers,
};

struct Lab {
    manager: Arc<MetaTxnManager<dyn MetaStore>>,
    meta: Arc<dyn MetaStore>,
    handle: Arc<dyn TableHandle>,
    committer: Arc<MemCommitter>,
    table: TableMeta,
    db: DbId,
}

impl Lab {
    async fn open(columns: Vec<ColumnMeta>) -> Self {
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = MetaCatalogStore::new(meta.clone());
        let db = catalog.create_database("db").await.unwrap();
        let id = catalog.allocate_table_id().await.unwrap();
        let table = TableMeta::duplicate_column(id, db, "t", columns);
        let engine = MemEngine::column(store.clone(), meta.clone());
        let head = engine.create(&table, store.clone()).await.unwrap();
        catalog
            .create_table(
                db,
                table.clone(),
                initial_head_extras(table.id, &head).unwrap(),
            )
            .await
            .unwrap();
        let handle = engine.open(&table, store.clone()).unwrap();
        let committer = Arc::new(MemCommitter::new(meta.clone(), store));
        let manager = Arc::new(MetaTxnManager::new(
            meta.clone(),
            TxnOwner {
                node_id: 1,
                incarnation: 1,
            },
            Arc::new(|| 1_700_000_000_000),
            Duration::from_secs(30 * 60),
        ));
        Self {
            manager,
            meta,
            handle,
            committer,
            table,
            db,
        }
    }

    fn input(&self, max_timeout: Duration) -> LoadHeaderInput {
        LoadHeaderInput {
            db: self.db,
            table: self.table.clone(),
            user: "root".to_owned(),
            client_addr: String::new(),
            http_path: "/api/db/t/_stream_load".to_owned(),
            max_bytes: crate::DEFAULT_STREAM_LOAD_MAX_BYTES,
            timeout_limits: TimeoutLimits {
                max_timeout,
                txn_timeout: Duration::from_secs(30 * 60),
            },
        }
    }

    async fn load(
        &self,
        headers: &[(&str, &str)],
        body: &'static [u8],
        before_commit: Option<BeforeCommitHook>,
    ) -> LoadResponse {
        let mut job =
            stream_load_job_from_headers(headers, self.input(Duration::from_secs(30 * 60)))
                .unwrap();
        job.before_commit = before_commit;
        crate::run_stream_load(
            self.manager.as_ref(),
            Arc::clone(&self.handle),
            self.committer.as_ref(),
            job,
            futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(body))]),
        )
        .await
    }

    async fn scanned(&self) -> Vec<(i64, String)> {
        let raw = self
            .meta
            .get(
                table_head_key(self.table.id).as_slice(),
                ReadOptions::default(),
            )
            .await
            .unwrap()
            .unwrap();
        let head = decode_table_head(&raw).unwrap();
        let snapshot = self.handle.load_snapshot(&head).await.unwrap();
        let reader = self.handle.reader(snapshot).unwrap();
        let mut stream = reader
            .scan(ScanRequest {
                projection: None,
                predicates: Vec::new(),
                limit: None,
                buckets: None,
                target_partitions: 1,
            })
            .unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let names = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for index in 0..batch.num_rows() {
                rows.push((ids.value(index), names.value(index).to_owned()));
            }
        }
        rows
    }
}

fn columns() -> Vec<ColumnMeta> {
    vec![
        ColumnMeta {
            id: ColumnId(1),
            name: "id".to_owned(),
            logical_type: LogicalType::BigInt,
            nullable: false,
            comment: None,
        },
        ColumnMeta {
            id: ColumnId(2),
            name: "name".to_owned(),
            logical_type: LogicalType::Varchar { chars: 16 },
            nullable: true,
            comment: None,
        },
    ]
}

#[tokio::test]
async fn load_is_visible_and_a_second_label_is_finished() {
    let lab = Lab::open(columns()).await;
    let response = lab
        .load(&[("label", "orders")], b"1\talice\n2\tbob\n", None)
        .await;
    assert_eq!(response.status, LoadStatus::Success);
    assert_eq!(response.label, "orders");
    assert_eq!(response.number_loaded_rows, 2);
    assert_eq!(response.number_unselected_rows, 0);
    assert_eq!(response.two_phase_commit, "false");
    assert!(response.existing_job_status.is_none());
    assert_eq!(
        lab.scanned().await,
        vec![(1, "alice".to_owned()), (2, "bob".to_owned())]
    );

    let polled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&polled);
    let job =
        stream_load_job_from_headers(&[("label", "orders")], lab.input(Duration::from_secs(60)))
            .unwrap();
    let again = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::once(async move {
            flag.store(true, Ordering::SeqCst);
            Ok::<_, std::io::Error>(Bytes::from_static(b"9\tnope\n"))
        }),
    )
    .await;
    assert_eq!(again.status, LoadStatus::LabelAlreadyExists);
    assert_eq!(again.existing_job_status.as_deref(), Some("FINISHED"));
    assert!(!polled.load(Ordering::SeqCst));
    assert_eq!(lab.scanned().await.len(), 2);
}

#[tokio::test]
async fn commit_label_taken_omits_existing_job_status() {
    let lab = Lab::open(vec![ColumnMeta {
        id: ColumnId(1),
        name: "id".to_owned(),
        logical_type: LogicalType::BigInt,
        nullable: true,
        comment: None,
    }])
    .await;
    let transactions = Arc::clone(&lab.manager);
    let table_id = lab.table.id;
    let db = lab.db;
    let hook: BeforeCommitHook = Arc::new(move |handle| {
        let transactions = Arc::clone(&transactions);
        Box::pin(async move {
            let label = handle.label().unwrap().to_owned();
            transactions
                .abort(
                    handle.clone(),
                    AbortReason {
                        message: "steal label".to_owned(),
                    },
                )
                .await?;
            transactions
                .begin(BeginTxn {
                    db,
                    tables: vec![table_id],
                    kind: TxnKind::StreamLoad,
                    label: Some(label),
                    timeout: Duration::from_secs(60),
                    ext: Bytes::from_static(b"{}"),
                })
                .await?;
            Ok(())
        })
    });
    let response = lab.load(&[("label", "race")], b"1\n", Some(hook)).await;
    assert_eq!(response.status, LoadStatus::LabelAlreadyExists);
    assert!(response.existing_job_status.is_none());
    let json: serde_json::Value = serde_json::from_str(&response.to_json()).unwrap();
    assert_eq!(json["Status"], "Label Already Exists");
    assert_eq!(json["TwoPhaseCommit"], "false");
    assert!(json.get("ExistingJobStatus").is_none(), "{json}");
}

#[tokio::test]
async fn headers_timeout_pk_and_byte_limit() {
    let err = match stream_load_job_from_headers(
        &[("two_phase_commit", "true")],
        LoadHeaderInput {
            db: DbId(1),
            table: TableMeta::duplicate_column(TableId(1), DbId(1), "t", columns()),
            user: "root".to_owned(),
            client_addr: String::new(),
            http_path: "/api/db/t/_stream_load".to_owned(),
            max_bytes: crate::DEFAULT_STREAM_LOAD_MAX_BYTES,
            timeout_limits: TimeoutLimits {
                max_timeout: Duration::from_secs(30),
                txn_timeout: Duration::from_secs(30),
            },
        },
    ) {
        Err(err) => err,
        Ok(_) => panic!("two_phase_commit must be unsupported"),
    };
    assert_eq!(err.kind(), &ErrorKind::Unsupported);
    let rejected = LoadResponse::not_started("lab", err.message());
    assert_eq!(rejected.status, LoadStatus::Fail);
    assert_eq!(rejected.two_phase_commit, "false");
    assert!(rejected.message.contains("two_phase_commit"));

    let err = match stream_load_job_from_headers(
        &[("delete", "true")],
        LoadHeaderInput {
            db: DbId(1),
            table: TableMeta::duplicate_column(TableId(1), DbId(1), "t", columns()),
            user: "root".to_owned(),
            client_addr: String::new(),
            http_path: "/api/db/t/_stream_load".to_owned(),
            max_bytes: 8,
            timeout_limits: TimeoutLimits {
                max_timeout: Duration::from_secs(30),
                txn_timeout: Duration::from_secs(30),
            },
        },
    ) {
        Err(err) => err,
        Ok(_) => panic!("delete must be unsupported"),
    };
    assert_eq!(err.kind(), &ErrorKind::Unsupported);
    assert!(err.message().contains("delete"));

    let lab = Lab::open(columns()).await;
    let job =
        stream_load_job_from_headers(&[("timeout", "7200")], lab.input(Duration::from_secs(30)))
            .unwrap();
    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"4\tx\n"))]),
    )
    .await;
    assert_eq!(
        response.status,
        LoadStatus::Success,
        "{:?}",
        response.message
    );
    assert!(
        response
            .warnings
            .iter()
            .any(|warning| warning.contains("exceeds stream_load_max_timeout 30s")),
        "{:?}",
        response.warnings
    );
    assert!(response.message.contains("warning:"));

    let pk = TableMeta::primary_key_row(
        TableId(9),
        DbId(1),
        "pk",
        vec![ColumnId(1)],
        vec![ColumnMeta {
            id: ColumnId(1),
            name: "id".to_owned(),
            logical_type: LogicalType::BigInt,
            nullable: false,
            comment: None,
        }],
    );
    let pk_job = stream_load_job_from_headers(
        &[] as &[(&str, &str)],
        LoadHeaderInput {
            db: DbId(1),
            table: pk,
            user: "root".to_owned(),
            client_addr: String::new(),
            http_path: "/api/db/pk/_stream_load".to_owned(),
            max_bytes: 64,
            timeout_limits: TimeoutLimits {
                max_timeout: Duration::from_secs(30),
                txn_timeout: Duration::from_secs(30),
            },
        },
    )
    .unwrap();
    let pk_response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        pk_job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"1\n"))]),
    )
    .await;
    assert_eq!(pk_response.status, LoadStatus::Fail);
    assert_eq!(pk_response.txn_id, 0);
    assert!(
        pk_response.message.contains("phase 0"),
        "{}",
        pk_response.message
    );

    let mut limited = lab.input(Duration::from_secs(60));
    limited.max_bytes = 4;
    let too_big = stream_load_job_from_headers(&[] as &[(&str, &str)], limited).unwrap();
    let failed = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        too_big,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"1\thello\n"))]),
    )
    .await;
    assert_eq!(failed.status, LoadStatus::Fail);
    assert!(failed.message.contains("byte limit"));
    let info = lab
        .manager
        .get(ferrolap_common::TxnId(failed.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.state, ferrolap_catalog::TxnState::Aborted);
}
