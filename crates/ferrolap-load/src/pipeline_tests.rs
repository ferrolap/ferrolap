//! End-to-end Stream Load against the in-memory table format.
//!
//! These tests call [`crate::run_stream_load`] directly. HTTP routing and
//! authentication belong to the HTTP adapter.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    AbortReason, BeginTxn, CatalogStore, ColumnMeta, CommitExtras, CommittedVersion, MemMetaStore,
    MetaCatalogStore, MetaKey, MetaStore, MetaTxnManager, MetaWrite, ReadOptions, TableMeta,
    TxnConflict, TxnHandle, TxnInfo, TxnKind, TxnManager, TxnOwner, TxnState, table_head_key,
};
use ferrolap_common::{ColumnId, DbId, Error, ErrorKind, Result, TableId, TxnId};
use ferrolap_storage_api::{
    CommitOutcome, Committer, DurableLocalFileSystem, MemCommitter, MemEngine, PendingCommit,
    ResolvedSnapshot, ScanRequest, TableFormat, TableHandle, TableReader, TableWriter,
    WriteOptions, decode_table_head, initial_head_extras, load_error_log_path,
};
use ferrolap_types::LogicalType;
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory};

use crate::convert::convert_chunk;
use crate::csv::CsvParser;
use crate::options::LoadFormat;
use crate::{
    BeforeCommitHook, LoadHeaderInput, LoadResponse, LoadStatus, TimeoutLimits,
    stream_load_job_from_headers,
};

struct Lab {
    manager: Arc<MetaTxnManager<dyn MetaStore>>,
    meta: Arc<dyn MetaStore>,
    handle: Arc<dyn TableHandle>,
    committer: Arc<MemCommitter>,
    store: Arc<dyn ObjectStore>,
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
        let committer = Arc::new(MemCommitter::new(meta.clone(), Arc::clone(&store)));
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
            store,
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
        job.objects = Some(Arc::clone(&self.store));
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
    let info = lab
        .manager
        .get(ferrolap_common::TxnId(response.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.state, ferrolap_catalog::TxnState::Aborted);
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
    // 阶段 1：主键行表不再在准入阶段被拒绝，事务已经开始。
    assert_ne!(pk_response.txn_id, 0, "{}", pk_response.message);
    assert!(
        !pk_response.message.contains("phase 0"),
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

fn chunk_body(body: &[u8], mode: &str) -> Vec<Vec<u8>> {
    match mode {
        "whole" => vec![body.to_vec()],
        "bytes" => body.iter().copied().map(|byte| vec![byte]).collect(),
        "random" => {
            let mut pieces = Vec::new();
            let mut index = 0;
            let mut state = 0x1234_5678u32;
            while index < body.len() {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let size = (state % 5) as usize + 1;
                let end = (index + size).min(body.len());
                pieces.push(body[index..end].to_vec());
                index = end;
            }
            pieces
        }
        other => panic!("unknown chunk mode {other}"),
    }
}

async fn load_pieces(lab: &Lab, headers: &[(&str, &str)], pieces: Vec<Vec<u8>>) -> LoadResponse {
    let mut job =
        stream_load_job_from_headers(headers, lab.input(Duration::from_secs(30 * 60))).unwrap();
    job.objects = Some(Arc::clone(&lab.store));
    crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter(
            pieces
                .into_iter()
                .map(|piece| Ok::<_, std::io::Error>(Bytes::from(piece))),
        ),
    )
    .await
}

#[tokio::test]
async fn filter_ratio_is_stable_across_body_chunks() {
    let body = b"1\n2\t3\n";
    let mut seen = Vec::new();
    for mode in ["whole", "bytes", "random"] {
        let lab = Lab::open(vec![ColumnMeta {
            id: ColumnId(1),
            name: "id".to_owned(),
            logical_type: LogicalType::BigInt,
            nullable: true,
            comment: None,
        }])
        .await;
        let response =
            load_pieces(&lab, &[("max_filter_ratio", "0.5")], chunk_body(body, mode)).await;
        assert_eq!(
            response.status,
            LoadStatus::Success,
            "{mode}: {}",
            response.message
        );
        assert_eq!(response.number_loaded_rows, 1, "{mode}");
        assert_eq!(response.number_filtered_rows, 1, "{mode}");
        assert_eq!(response.message, "OK", "{mode}");
        seen.push((
            response.status,
            response.number_loaded_rows,
            response.number_filtered_rows,
            response.message.clone(),
        ));
    }
    assert!(seen.windows(2).all(|pair| pair[0] == pair[1]), "{seen:?}");

    let bad = b"2\t3\n1\n";
    let mut failed = Vec::new();
    for mode in ["whole", "bytes", "random"] {
        let lab = Lab::open(vec![ColumnMeta {
            id: ColumnId(1),
            name: "id".to_owned(),
            logical_type: LogicalType::BigInt,
            nullable: true,
            comment: None,
        }])
        .await;
        let response =
            load_pieces(&lab, &[("max_filter_ratio", "0.5")], chunk_body(bad, mode)).await;
        assert_eq!(response.status, LoadStatus::Fail, "{mode}");
        assert_eq!(response.number_loaded_rows, 0, "{mode}");
        assert_eq!(response.number_filtered_rows, 1, "{mode}");
        assert!(
            response.message.contains("column count"),
            "{mode}: {}",
            response.message
        );
        failed.push(response.message);
    }
    assert!(
        failed.windows(2).all(|pair| pair[0] == pair[1]),
        "{failed:?}"
    );
}

fn wide_varchar() -> Vec<ColumnMeta> {
    vec![ColumnMeta {
        id: ColumnId(1),
        name: "name".to_owned(),
        logical_type: LogicalType::Varchar { chars: 1_000_000 },
        nullable: true,
        comment: None,
    }]
}

fn csv_lines(rows: &[Vec<u8>]) -> Vec<u8> {
    let mut body = Vec::new();
    for row in rows {
        body.extend_from_slice(row);
        body.push(b'\n');
    }
    body
}

/// Wide CSV rows flush on the 1 MiB budget before 8192 rows. Loaded and
/// filtered counts match converting the same rows as one chunk.
#[tokio::test]
async fn wide_csv_flushes_on_bytes_and_matches_one_chunk() {
    let width = 400_000;
    let good = vec![b'a'; width];
    let body = csv_lines(&[
        good.clone(),
        good.clone(),
        good.clone(),
        good.clone(),
        good.clone(),
        good,
    ]);
    let lab = Lab::open(wide_varchar()).await;
    let mut job =
        stream_load_job_from_headers(&[("label", "wide-csv")], lab.input(Duration::from_secs(60)))
            .unwrap();
    job.objects = Some(Arc::clone(&lab.store));
    let LoadFormat::Csv(dialect) = job.options.format.clone() else {
        panic!("csv format");
    };
    let binding = job.options.binding.clone();
    let table = job.table.clone();
    let strict = job.options.strict_mode;
    let ppm = job.options.max_filter_ratio_ppm;

    crate::begin_batch_capture();
    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from(body.clone()))]),
    )
    .await;
    let batches = crate::end_batch_capture();

    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    assert_eq!(response.number_loaded_rows, 6);
    assert_eq!(response.number_filtered_rows, 0);
    assert_eq!(response.number_total_rows, 6);
    assert!(
        batches.len() > 1,
        "wide rows should flush before 8192: {batches:?}"
    );
    assert_eq!(
        batches.iter().map(|(rows, _)| rows).sum::<usize>(),
        6,
        "{batches:?}"
    );
    for (rows, bytes) in &batches {
        assert!(*rows < 8192, "{batches:?}");
        assert!(
            *bytes >= crate::MAX_RECORD_BYTES,
            "flush was not the byte budget: {batches:?}"
        );
    }

    let mut parser = CsvParser::new(dialect).unwrap();
    let mut rows = parser.push(&body);
    rows.extend(parser.finish());
    let outcome = convert_chunk(&mut rows, &table, &binding, strict, ppm, 0, 0, 10).unwrap();
    assert!(!outcome.ratio_exceeded);
    assert_eq!(response.number_loaded_rows, outcome.loaded);
    assert_eq!(response.number_filtered_rows, outcome.filtered);
}

/// A filter-ratio stop that falls across a byte-sized batch counts the same
/// rows as converting the whole body in one chunk.
#[tokio::test]
async fn wide_csv_filter_ratio_matches_one_chunk() {
    let width = 400_000;
    let good = vec![b'a'; width];
    let mut bad = good.clone();
    bad.extend_from_slice(b"\tx");
    let body = csv_lines(&[good.clone(), bad.clone(), bad.clone(), good.clone(), good]);
    let lab = Lab::open(wide_varchar()).await;
    let mut job = stream_load_job_from_headers(
        &[("label", "wide-ratio"), ("max_filter_ratio", "0.5")],
        lab.input(Duration::from_secs(60)),
    )
    .unwrap();
    job.objects = Some(Arc::clone(&lab.store));
    let LoadFormat::Csv(dialect) = job.options.format.clone() else {
        panic!("csv format");
    };
    let binding = job.options.binding.clone();
    let table = job.table.clone();
    let strict = job.options.strict_mode;
    let ppm = job.options.max_filter_ratio_ppm;

    crate::begin_batch_capture();
    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from(body.clone()))]),
    )
    .await;
    let batches = crate::end_batch_capture();

    let mut parser = CsvParser::new(dialect).unwrap();
    let mut rows = parser.push(&body);
    rows.extend(parser.finish());
    assert_eq!(rows.len(), 5);
    let outcome = convert_chunk(&mut rows, &table, &binding, strict, ppm, 0, 0, 10).unwrap();
    assert!(outcome.ratio_exceeded);
    assert_eq!(response.status, LoadStatus::Fail, "{}", response.message);
    assert!(
        response.message.contains("max_filter_ratio exceeded"),
        "{}",
        response.message
    );
    assert_eq!(response.number_loaded_rows, outcome.loaded);
    assert_eq!(response.number_filtered_rows, outcome.filtered);
    assert_eq!(response.number_loaded_rows, 1);
    assert_eq!(response.number_filtered_rows, 2);
    assert_eq!(response.number_total_rows, 3);
    assert!(
        batches.len() > 1,
        "the ratio stop should cross a byte flush: {batches:?}"
    );
    assert!(
        batches
            .iter()
            .any(|(rows, bytes)| { *rows < 8192 && *bytes >= crate::MAX_RECORD_BYTES }),
        "no batch flushed on the byte budget: {batches:?}"
    );
    assert!(batches.iter().all(|(rows, _)| *rows < 8192), "{batches:?}");
}

#[tokio::test]
async fn byte_limit_accepts_an_exact_body_and_rejects_a_split_overrun() {
    let lab = Lab::open(columns()).await;
    let exact = b"1\tok\n";
    let mut job =
        stream_load_job_from_headers(&[] as &[(&str, &str)], lab.input(Duration::from_secs(60)))
            .unwrap();
    job.max_bytes = exact.len() as u64;
    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(exact))]),
    )
    .await;
    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    assert_eq!(response.load_bytes, exact.len() as u64);

    let mut over = lab.input(Duration::from_secs(60));
    over.max_bytes = 4;
    let job = stream_load_job_from_headers(&[] as &[(&str, &str)], over).unwrap();
    let failed = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([
            Ok::<_, std::io::Error>(Bytes::from_static(b"1\t")),
            Ok(Bytes::from_static(b"hello\n")),
        ]),
    )
    .await;
    assert_eq!(failed.status, LoadStatus::Fail);
    assert!(failed.message.contains("byte limit"), "{}", failed.message);
    let info = lab
        .manager
        .get(TxnId(failed.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.state, TxnState::Aborted);
}

#[tokio::test]
async fn body_read_error_and_writer_error_abort_the_transaction() {
    let lab = Lab::open(columns()).await;
    let job =
        stream_load_job_from_headers(&[] as &[(&str, &str)], lab.input(Duration::from_secs(60)))
            .unwrap();
    let failed = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Err::<Bytes, _>(std::io::Error::other("broken pipe"))]),
    )
    .await;
    assert_eq!(failed.status, LoadStatus::Fail);
    assert!(
        failed.message.contains("read request body"),
        "{}",
        failed.message
    );
    let info = lab
        .manager
        .get(TxnId(failed.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.state, TxnState::Aborted);

    let job =
        stream_load_job_from_headers(&[("label", "writer")], lab.input(Duration::from_secs(60)))
            .unwrap();
    let failed = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::new(FailWriteHandle {
            inner: Arc::clone(&lab.handle),
        }),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"1\tok\n"))]),
    )
    .await;
    assert_eq!(failed.status, LoadStatus::Fail);
    assert!(
        failed.message.contains("injected writer failure"),
        "{}",
        failed.message
    );
    let info = lab
        .manager
        .get(TxnId(failed.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.state, TxnState::Aborted);
}

struct FailWriteHandle {
    inner: Arc<dyn TableHandle>,
}

#[async_trait]
impl TableHandle for FailWriteHandle {
    async fn load_snapshot(
        &self,
        head: &ferrolap_storage_api::TableHead,
    ) -> Result<Arc<ResolvedSnapshot>> {
        self.inner.load_snapshot(head).await
    }

    fn reader(&self, snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>> {
        self.inner.reader(snapshot)
    }

    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>> {
        let inner = self.inner.writer(txn, opts).await?;
        Ok(Box::new(FailWriter(inner)))
    }
}

struct FailWriter(Box<dyn TableWriter>);

#[async_trait]
impl TableWriter for FailWriter {
    async fn write(&mut self, _batch: RecordBatch) -> Result<()> {
        Err(Error::internal("injected writer failure"))
    }

    async fn finish(self: Box<Self>) -> Result<PendingCommit> {
        self.0.finish().await
    }

    async fn abort(self: Box<Self>) -> Result<()> {
        self.0.abort().await
    }
}

struct ExtFail {
    inner: Arc<MetaTxnManager<dyn MetaStore>>,
    fail_ext: AtomicBool,
}

#[async_trait]
impl TxnManager for ExtFail {
    async fn begin(&self, req: BeginTxn) -> Result<TxnHandle> {
        self.inner.begin(req).await
    }

    fn commit_extras(&self, handle: &TxnHandle) -> CommitExtras {
        self.inner.commit_extras(handle)
    }

    fn commit_extras_with_ext(&self, handle: &TxnHandle, ext: Bytes) -> Result<CommitExtras> {
        if self.fail_ext.swap(false, Ordering::SeqCst) {
            return Err(Error::internal("injected commit_extras_with_ext failure"));
        }
        self.inner.commit_extras_with_ext(handle, ext)
    }

    fn on_committed(&self, handle: TxnHandle, committed: &CommittedVersion) {
        self.inner.on_committed(handle, committed);
    }

    async fn abort(&self, handle: TxnHandle, reason: AbortReason) -> Result<()> {
        self.inner.abort(handle, reason).await
    }

    async fn abort_with_ext(
        &self,
        handle: TxnHandle,
        reason: AbortReason,
        ext: Bytes,
    ) -> Result<()> {
        self.inner.abort_with_ext(handle, reason, ext).await
    }

    async fn oldest_active_start(&self) -> Result<Option<SystemTime>> {
        self.inner.oldest_active_start().await
    }

    async fn prepared_manifests(&self, table: TableId) -> Result<Vec<String>> {
        self.inner.prepared_manifests(table).await
    }

    async fn recover_on_startup(&self) -> Result<u64> {
        self.inner.recover_on_startup().await
    }

    async fn reap_expired(&self, now: SystemTime) -> Result<u64> {
        self.inner.reap_expired(now).await
    }

    async fn get(&self, txn: TxnId) -> Result<Option<TxnInfo>> {
        self.inner.get(txn).await
    }

    async fn by_label(&self, db: DbId, label: &str) -> Result<Option<TxnInfo>> {
        self.inner.by_label(db, label).await
    }

    fn classify_conflict(
        &self,
        handle: &TxnHandle,
        key: &MetaKey,
        actual: Option<&Bytes>,
    ) -> TxnConflict {
        self.inner.classify_conflict(handle, key, actual)
    }
}

#[tokio::test]
async fn commit_extras_with_ext_error_aborts_and_reuses_label() {
    let lab = Lab::open(columns()).await;
    let gate = ExtFail {
        inner: Arc::clone(&lab.manager),
        fail_ext: AtomicBool::new(true),
    };
    let job =
        stream_load_job_from_headers(&[("label", "again")], lab.input(Duration::from_secs(60)))
            .unwrap();
    let failed = crate::run_stream_load(
        &gate,
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"1\tok\n"))]),
    )
    .await;
    assert_eq!(failed.status, LoadStatus::Fail);
    assert!(
        failed
            .message
            .contains("injected commit_extras_with_ext failure"),
        "{}",
        failed.message
    );
    let info = lab
        .manager
        .get(TxnId(failed.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.state, TxnState::Aborted);

    let job =
        stream_load_job_from_headers(&[("label", "again")], lab.input(Duration::from_secs(60)))
            .unwrap();
    let response = crate::run_stream_load(
        &gate,
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"2\tok\n"))]),
    )
    .await;
    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    assert_eq!(lab.scanned().await, vec![(2, "ok".to_owned())]);
}

fn nested_array(depth: usize) -> String {
    let mut text = String::new();
    text.push_str(&"[".repeat(depth));
    text.push('1');
    text.push_str(&"]".repeat(depth));
    text
}

async fn head_version(lab: &Lab) -> u64 {
    let raw = lab
        .meta
        .get(
            table_head_key(lab.table.id).as_slice(),
            ReadOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    decode_table_head(&raw).unwrap().version.0
}

async fn text_column(lab: &Lab, index: usize) -> Vec<Option<String>> {
    let raw = lab
        .meta
        .get(
            table_head_key(lab.table.id).as_slice(),
            ReadOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    let head = decode_table_head(&raw).unwrap();
    let snapshot = lab.handle.load_snapshot(&head).await.unwrap();
    let reader = lab.handle.reader(snapshot).unwrap();
    let mut stream = reader
        .scan(ScanRequest {
            projection: None,
            predicates: Vec::new(),
            limit: None,
            buckets: None,
            target_partitions: 1,
        })
        .unwrap();
    let mut values = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let column = batch.column(index);
        let text = column.as_any().downcast_ref::<StringArray>().unwrap();
        for row in 0..batch.num_rows() {
            values.push((!text.is_null(row)).then(|| text.value(row).to_owned()));
        }
    }
    values
}

#[tokio::test]
async fn json_three_modes_load_the_same_row() {
    for (headers, body) in [
        (
            vec![("format", "json"), ("label", "obj")],
            br#"{"id":1,"name":"ada"}"#.to_vec(),
        ),
        (
            vec![
                ("format", "json"),
                ("strip_outer_array", "true"),
                ("label", "arr"),
            ],
            br#"[{"id":1,"name":"ada"}]"#.to_vec(),
        ),
        (
            vec![
                ("format", "json"),
                ("read_json_by_line", "true"),
                ("label", "line"),
            ],
            b"{\"id\":1,\"name\":\"ada\"}\n".to_vec(),
        ),
    ] {
        let lab = Lab::open(columns()).await;
        let response = load_pieces(&lab, &headers, vec![body]).await;
        assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
        assert_eq!(response.number_loaded_rows, 1, "{}", response.message);
        assert_eq!(response.number_filtered_rows, 0);
        assert_eq!(lab.scanned().await, vec![(1, "ada".to_owned())]);
    }
}

#[tokio::test]
async fn json_filter_ratio_counts_a_bad_line_and_abort_reuses_the_label() {
    let body = b"{\"id\":1,\"name\":\"ada\"}\nnot-json\n";
    let mut seen = Vec::new();
    for mode in ["whole", "bytes", "random"] {
        let lab = Lab::open(columns()).await;
        let response = load_pieces(
            &lab,
            &[
                ("format", "json"),
                ("read_json_by_line", "true"),
                ("max_filter_ratio", "0.5"),
                ("label", "ratio"),
            ],
            chunk_body(body, mode),
        )
        .await;
        assert_eq!(
            response.status,
            LoadStatus::Success,
            "{mode}: {}",
            response.message
        );
        assert_eq!(response.number_loaded_rows, 1, "{mode}");
        assert_eq!(response.number_filtered_rows, 1, "{mode}");
        assert_eq!(response.number_total_rows, 2, "{mode}");
        assert_eq!(response.message, "OK", "{mode}");
        seen.push((
            response.number_loaded_rows,
            response.number_filtered_rows,
            lab.scanned().await,
        ));
    }
    assert!(seen.windows(2).all(|pair| pair[0] == pair[1]), "{seen:?}");

    let lab = Lab::open(columns()).await;
    let failed = load_pieces(
        &lab,
        &[
            ("format", "json"),
            ("read_json_by_line", "true"),
            ("label", "again"),
        ],
        vec![b"not-json\n".to_vec()],
    )
    .await;
    assert_eq!(failed.status, LoadStatus::Fail, "{}", failed.message);
    assert_eq!(failed.number_filtered_rows, 1);
    assert_eq!(failed.number_loaded_rows, 0);
    assert!(
        failed.message.contains("not an object") || failed.message.contains("invalid json"),
        "{}",
        failed.message
    );
    let info = lab
        .manager
        .get(TxnId(failed.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.state, TxnState::Aborted);
    let again = load_pieces(
        &lab,
        &[
            ("format", "json"),
            ("read_json_by_line", "true"),
            ("label", "again"),
        ],
        vec![b"{\"id\":7,\"name\":\"re\"}\n".to_vec()],
    )
    .await;
    assert_eq!(again.status, LoadStatus::Success, "{}", again.message);
    assert_eq!(lab.scanned().await, vec![(7, "re".to_owned())]);
}

#[tokio::test]
async fn json_empty_body_and_empty_array_commit_zero_rows() {
    for (headers, body) in [
        (vec![("format", "json")], Vec::new()),
        (vec![("format", "json")], b" \n\t".to_vec()),
        (
            vec![("format", "json"), ("read_json_by_line", "true")],
            Vec::new(),
        ),
        (
            vec![("format", "json"), ("strip_outer_array", "true")],
            b"[]".to_vec(),
        ),
        (
            vec![("format", "json"), ("strip_outer_array", "true")],
            b"[ ]".to_vec(),
        ),
    ] {
        let lab = Lab::open(columns()).await;
        let before = head_version(&lab).await;
        let response = load_pieces(&lab, &headers, vec![body]).await;
        assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
        assert_eq!(response.number_total_rows, 0, "{}", response.message);
        assert_eq!(response.number_loaded_rows, 0);
        assert_eq!(response.number_filtered_rows, 0);
        assert!(head_version(&lab).await > before);
        assert!(lab.scanned().await.is_empty());
    }
}

#[tokio::test]
async fn json_headers_are_rejected_before_a_label_is_reserved() {
    let lab = Lab::open(columns()).await;
    for headers in [
        vec![
            ("format", "json"),
            ("strip_outer_array", "true"),
            ("read_json_by_line", "true"),
            ("label", "both"),
        ],
        vec![
            ("format", "json"),
            ("column_separator", ","),
            ("label", "sep"),
        ],
        vec![("strip_outer_array", "true"), ("label", "csv")],
        vec![("read_json_by_line", "true"), ("label", "omitted")],
    ] {
        let label = headers.last().unwrap().1;
        let err = match stream_load_job_from_headers(&headers, lab.input(Duration::from_secs(60))) {
            Err(err) => err,
            Ok(_) => panic!("headers for {label} should be rejected"),
        };
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{label}: {err}");
        assert!(
            lab.manager.by_label(lab.db, label).await.unwrap().is_none(),
            "{label}"
        );
    }
    let warned = lab
        .load(
            &[("strip_outer_array", "false"), ("label", "false")],
            b"1\tok\n",
            None,
        )
        .await;
    assert_eq!(warned.status, LoadStatus::Success, "{}", warned.message);
    assert!(
        warned
            .warnings
            .iter()
            .any(|warning| warning == "unknown header 'strip_outer_array' ignored"),
        "{:?}",
        warned.warnings
    );
}

#[tokio::test]
async fn json_object_depth_follows_the_column_it_is_written_to() {
    let deep = nested_array(10_000);
    let body = format!(r#"{{"v":{deep}}}"#);

    let json_col = Lab::open(vec![ColumnMeta {
        id: ColumnId(1),
        name: "v".to_owned(),
        logical_type: LogicalType::Json,
        nullable: true,
        comment: None,
    }])
    .await;
    let filtered = load_pieces(
        &json_col,
        &[
            ("format", "json"),
            ("max_filter_ratio", "1"),
            ("strict_mode", "false"),
        ],
        vec![body.as_bytes().to_vec()],
    )
    .await;
    assert_eq!(filtered.status, LoadStatus::Success, "{}", filtered.message);
    assert_eq!(filtered.number_filtered_rows, 1, "{}", filtered.message);
    assert_eq!(filtered.number_loaded_rows, 0);
    assert!(filtered.message.contains("127") || filtered.message == "OK");
    assert!(text_column(&json_col, 0).await.is_empty());

    let int_col = Lab::open(vec![ColumnMeta {
        id: ColumnId(1),
        name: "v".to_owned(),
        logical_type: LogicalType::Int,
        nullable: true,
        comment: None,
    }])
    .await;
    let as_int = load_pieces(
        &int_col,
        &[("format", "json"), ("max_filter_ratio", "1")],
        vec![body.as_bytes().to_vec()],
    )
    .await;
    assert_eq!(as_int.number_filtered_rows, 1, "{}", as_int.message);
    assert_eq!(as_int.number_loaded_rows, 0);

    let text_col = Lab::open(vec![ColumnMeta {
        id: ColumnId(1),
        name: "v".to_owned(),
        logical_type: LogicalType::Varchar { chars: 30_000 },
        nullable: true,
        comment: None,
    }])
    .await;
    let as_text = load_pieces(
        &text_col,
        &[("format", "json")],
        vec![body.as_bytes().to_vec()],
    )
    .await;
    assert_eq!(as_text.status, LoadStatus::Success, "{}", as_text.message);
    assert_eq!(as_text.number_loaded_rows, 1);
    assert_eq!(text_column(&text_col, 0).await, vec![Some(deep.clone())]);

    let kept = Lab::open(vec![ColumnMeta {
        id: ColumnId(1),
        name: "id".to_owned(),
        logical_type: LogicalType::BigInt,
        nullable: true,
        comment: None,
    }])
    .await;
    let extra = format!(r#"{{"id":1,"ignored":{deep}}}"#);
    let loaded = load_pieces(&kept, &[("format", "json")], vec![extra.into_bytes()]).await;
    assert_eq!(loaded.status, LoadStatus::Success, "{}", loaded.message);
    assert_eq!(loaded.number_loaded_rows, 1);
    assert_eq!(loaded.number_filtered_rows, 0);

    let boundary = Lab::open(vec![ColumnMeta {
        id: ColumnId(1),
        name: "v".to_owned(),
        logical_type: LogicalType::Json,
        nullable: true,
        comment: None,
    }])
    .await;
    let ok = format!(r#"{{"v":{}}}"#, nested_array(127));
    let accepted = load_pieces(&boundary, &[("format", "json")], vec![ok.into_bytes()]).await;
    assert_eq!(accepted.status, LoadStatus::Success, "{}", accepted.message);
    assert_eq!(accepted.number_loaded_rows, 1, "{}", accepted.message);
    let too_deep = format!(r#"{{"v":{}}}"#, nested_array(128));
    let rejected = load_pieces(
        &boundary,
        &[("format", "json"), ("max_filter_ratio", "1")],
        vec![too_deep.into_bytes()],
    )
    .await;
    assert_eq!(rejected.number_filtered_rows, 1, "{}", rejected.message);
    assert_eq!(rejected.number_loaded_rows, 0);

    let scalar = load_pieces(
        &boundary,
        &[("format", "json"), ("strict_mode", "false")],
        vec![br#"{"v":"abc"}"#.to_vec()],
    )
    .await;
    assert_eq!(scalar.status, LoadStatus::Success, "{}", scalar.message);
    assert_eq!(scalar.number_loaded_rows, 1, "{}", scalar.message);
    assert_eq!(scalar.number_filtered_rows, 0);
    assert_eq!(text_column(&boundary, 0).await.last().cloned(), Some(None));
}

async fn error_log_text(store: &dyn ObjectStore, txn_id: u64) -> Option<String> {
    match store
        .get(&ObjectPath::from(load_error_log_path(txn_id)))
        .await
    {
        Ok(got) => Some(String::from_utf8(got.bytes().await.unwrap().to_vec()).unwrap()),
        Err(_) => None,
    }
}

fn ext_ref(info: &TxnInfo) -> String {
    let parsed: serde_json::Value = serde_json::from_slice(&info.ext).unwrap();
    parsed["error_log_ref"].as_str().unwrap_or("").to_owned()
}

#[tokio::test]
async fn filtered_rows_publish_a_relative_error_url_before_the_terminal_batch() {
    let lab = Lab::open(columns()).await;
    let response = lab
        .load(
            &[("label", "bad-row"), ("max_filter_ratio", "1")],
            b"1\talice\nbad\n",
            None,
        )
        .await;
    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    assert_eq!(response.number_filtered_rows, 1);
    assert_eq!(
        response.error_url.as_deref(),
        Some(format!("/api/_load_error_log?file={}", response.txn_id)).as_deref()
    );
    assert!(!response.message.contains("ErrorURL"));
    let text = error_log_text(lab.store.as_ref(), response.txn_id)
        .await
        .unwrap();
    assert!(text.contains("column count mismatch (1 != 2)"));
    assert!(text.contains("\tbad\n"), "{text}");
    assert!(text.contains("format=csv"));
    let info = lab
        .manager
        .get(TxnId(response.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.state, TxnState::Visible);
    assert_eq!(ext_ref(&info), response.txn_id.to_string());

    let clean = lab.load(&[("label", "clean")], b"2\tbob\n", None).await;
    assert_eq!(clean.status, LoadStatus::Success, "{}", clean.message);
    assert!(clean.error_url.is_none(), "{}", clean.message);
    assert!(
        error_log_text(lab.store.as_ref(), clean.txn_id)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn filter_ratio_failure_keeps_the_error_log_on_the_aborted_transaction() {
    let lab = Lab::open(columns()).await;
    let response = lab.load(&[("label", "ratio")], b"bad\n", None).await;
    assert_eq!(response.status, LoadStatus::Fail, "{}", response.message);
    assert!(response.error_url.is_some(), "{}", response.message);
    let info = lab
        .manager
        .get(TxnId(response.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.state, TxnState::Aborted);
    assert_eq!(ext_ref(&info), response.txn_id.to_string());
    assert!(
        error_log_text(lab.store.as_ref(), response.txn_id)
            .await
            .unwrap()
            .contains("bad")
    );
}

#[tokio::test]
async fn a_failed_error_log_write_omits_the_url_and_keeps_the_load_result() {
    let lab = Lab::open(columns()).await;
    let mut job = stream_load_job_from_headers(
        &[("label", "nosave"), ("max_filter_ratio", "1")],
        lab.input(Duration::from_secs(60)),
    )
    .unwrap();
    job.objects = Some(Arc::clone(&lab.store));
    job.error_log_put_error = Some("disk full".to_owned());
    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"bad\n"))]),
    )
    .await;
    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    assert!(response.error_url.is_none());
    assert!(
        response
            .warnings
            .iter()
            .any(|warning| warning == "error log not saved: disk full")
    );
    assert!(response.message.contains("error log not saved: disk full"));
    let info = lab
        .manager
        .get(TxnId(response.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ext_ref(&info), "");
    assert!(
        error_log_text(lab.store.as_ref(), response.txn_id)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn error_log_write_timeout_leaves_the_load_result_and_omits_the_url() {
    let lab = Lab::open(columns()).await;
    let mut job = stream_load_job_from_headers(
        &[
            ("label", "slowlog"),
            ("timeout", "2"),
            ("max_filter_ratio", "1"),
        ],
        lab.input(Duration::from_secs(60)),
    )
    .unwrap();
    job.objects = Some(Arc::clone(&lab.store));
    job.error_log_put_delay = Duration::from_secs(30);
    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"bad\n"))]),
    )
    .await;
    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    assert!(response.error_url.is_none(), "{}", response.message);
    assert!(
        response
            .warnings
            .iter()
            .any(|warning| warning == "error log not saved: timeout")
    );
    assert!(response.message.contains("error log not saved: timeout"));
}

#[tokio::test]
async fn a_passed_deadline_skips_the_error_log_without_a_save_warning() {
    let lab = Lab::open(columns()).await;
    let job = {
        let mut job = stream_load_job_from_headers(
            &[
                ("label", "late"),
                ("timeout", "1"),
                ("max_filter_ratio", "1"),
            ],
            lab.input(Duration::from_secs(60)),
        )
        .unwrap();
        job.objects = Some(Arc::clone(&lab.store));
        job
    };
    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"bad\n"))]).chain(
            futures::stream::once(async {
                tokio::time::sleep(Duration::from_millis(1200)).await;
                Ok(Bytes::new())
            }),
        ),
    )
    .await;
    assert_eq!(response.status, LoadStatus::Fail, "{}", response.message);
    assert!(
        response.message.contains("deadline"),
        "{}",
        response.message
    );
    assert!(response.error_url.is_none(), "{}", response.message);
    assert!(
        !response.message.contains("error log not saved"),
        "{}",
        response.message
    );
    assert!(
        error_log_text(lab.store.as_ref(), response.txn_id)
            .await
            .is_none()
    );
}

struct ReplayCommitter {
    inner: Arc<MemCommitter>,
    meta: Arc<dyn MetaStore>,
}

#[async_trait]
impl Committer for ReplayCommitter {
    async fn commit(
        &self,
        table: ferrolap_common::TableId,
        pending: PendingCommit,
        extras: CommitExtras,
    ) -> Result<CommitOutcome> {
        let key = extras
            .writes
            .iter()
            .find_map(|write| match write {
                MetaWrite::Put { key, .. } if key.as_slice().starts_with(b"x/txn/") => {
                    Some(key.clone())
                }
                _ => None,
            })
            .expect("visible transaction put");
        let outcome = self.inner.commit(table, pending, extras).await?;
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
        let actual = self
            .meta
            .get(key.as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .unwrap();
        Ok(CommitOutcome::PreconditionFailed {
            key,
            actual: Some(actual),
        })
    }
}

#[tokio::test]
async fn already_visible_replay_keeps_the_error_url_and_does_not_abort() {
    let lab = Lab::open(columns()).await;
    let committer = ReplayCommitter {
        inner: Arc::clone(&lab.committer),
        meta: Arc::clone(&lab.meta),
    };
    let mut job = stream_load_job_from_headers(
        &[("label", "replay"), ("max_filter_ratio", "1")],
        lab.input(Duration::from_secs(60)),
    )
    .unwrap();
    job.objects = Some(Arc::clone(&lab.store));
    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        &committer,
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"bad\n"))]),
    )
    .await;
    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    assert_eq!(
        response.error_url.as_deref(),
        Some(format!("/api/_load_error_log?file={}", response.txn_id).as_str())
    );
    let info = lab
        .manager
        .get(TxnId(response.txn_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.state, TxnState::Visible);
    assert!(
        error_log_text(lab.store.as_ref(), response.txn_id)
            .await
            .is_some()
    );
}

#[tokio::test]
async fn local_error_log_is_published_by_hard_link_and_survives_reopen() {
    let lab = Lab::open(columns()).await;
    let dir = std::env::temp_dir().join(format!("ferrolap-error-log-{}", uuid::Uuid::now_v7()));
    let local = DurableLocalFileSystem::open(&dir).unwrap();
    let mut job = stream_load_job_from_headers(
        &[("label", "local"), ("max_filter_ratio", "1")],
        lab.input(Duration::from_secs(60)),
    )
    .unwrap();
    job.objects = Some(Arc::new(local.clone()));
    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"1\talice\nbad\n",
        ))]),
    )
    .await;
    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    let path = dir.join(format!("load_error_log/{}.log", response.txn_id));
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(text.contains("bad"), "{text}");
    let mut names = Vec::new();
    for entry in walkdir_files(&dir) {
        names.push(entry);
    }
    assert!(
        names.iter().all(|name| !name.contains('#')),
        "staging file left behind: {names:?}"
    );
    let reopened = DurableLocalFileSystem::open(&dir).unwrap();
    let again = reopened
        .get(&ObjectPath::from(load_error_log_path(response.txn_id)))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(again.as_ref(), text.as_bytes());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn error_log_lines_count_the_header_and_keep_a_quoted_newline_in_one_record() {
    let lab = Lab::open(columns()).await;
    let skipped = lab
        .load(
            &[
                ("label", "skip"),
                ("max_filter_ratio", "1"),
                ("skip_header", "1"),
            ],
            b"id\tname\nbad\n",
            None,
        )
        .await;
    let text = error_log_text(lab.store.as_ref(), skipped.txn_id)
        .await
        .unwrap();
    assert!(text.contains("\n2\tcolumn count mismatch"), "{text}");

    let quoted = lab
        .load(
            &[
                ("label", "quote"),
                ("max_filter_ratio", "1"),
                ("enclose", "\""),
            ],
            b"\"a\nb\"\n",
            None,
        )
        .await;
    let text = error_log_text(lab.store.as_ref(), quoted.txn_id)
        .await
        .unwrap();
    assert!(text.lines().any(|line| line.starts_with("1\t")), "{text}");
    assert!(text.contains("a\\nb"), "{text}");
}

#[tokio::test]
async fn stream_load_unquotes_a_quoted_field_after_a_quoted_or_unquoted_field() {
    let lab = Lab::open(columns()).await;
    let response = lab
        .load(
            &[("label", "adjacent_quotes"), ("enclose", "\"")],
            b"\"1\"\t\"x\ty\"\n2\t\"a\tb\"\n",
            None,
        )
        .await;
    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    assert_eq!(response.number_loaded_rows, 2, "{}", response.message);
    assert_eq!(response.number_filtered_rows, 0, "{}", response.message);
    assert_eq!(
        lab.scanned().await,
        vec![(1, "x\ty".to_owned()), (2, "a\tb".to_owned())]
    );
}

fn walkdir_files(root: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if let Some(name) = path.file_name().and_then(|name| name.to_str()) {
                out.push(name.to_owned());
            }
        }
    }
    out
}

// --- S1-L5: Stream Load columns expressions and where filtering ---

fn s1l5_columns() -> Vec<ColumnMeta> {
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
            name: "total".to_owned(),
            logical_type: LogicalType::BigInt,
            nullable: true,
            comment: None,
        },
        ColumnMeta {
            id: ColumnId(3),
            name: "tag".to_owned(),
            logical_type: LogicalType::Varchar { chars: 32 },
            nullable: true,
            comment: None,
        },
    ]
}

async fn read_s1l5_rows(lab: &Lab) -> Vec<(i64, Option<i64>, Option<String>)> {
    let raw = lab
        .meta
        .get(
            table_head_key(lab.table.id).as_slice(),
            ReadOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    let head = decode_table_head(&raw).unwrap();
    let snapshot = lab.handle.load_snapshot(&head).await.unwrap();
    let reader = lab.handle.reader(snapshot).unwrap();
    let mut stream = reader
        .scan(ScanRequest {
            projection: None,
            predicates: Vec::new(),
            limit: None,
            buckets: None,
            target_partitions: 1,
        })
        .unwrap();
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let totals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let tags = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            out.push((
                ids.value(i),
                if totals.is_null(i) {
                    None
                } else {
                    Some(totals.value(i))
                },
                if tags.is_null(i) {
                    None
                } else {
                    Some(tags.value(i).to_owned())
                },
            ));
        }
    }
    out
}

#[tokio::test]
async fn s1l5_csv_columns_expressions_and_temp_columns() {
    let lab = Lab::open(s1l5_columns()).await;
    let job = stream_load_job_from_headers(
        &[
            ("label", "s1l5-csv-expr"),
            ("column_separator", ","),
            (
                "columns",
                "raw_a, raw_b, raw_c, id = CAST(raw_a AS BIGINT), total = CAST(raw_b AS BIGINT) * 2, tag = UPPER(COALESCE(raw_c, 'none'))",
            ),
        ],
        lab.input(Duration::from_secs(60)),
    )
    .unwrap();
    assert!(job.options.transform.is_some());

    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"1,5,alpha\n2,10,\\N\n",
        ))]),
    )
    .await;
    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    assert_eq!(response.number_total_rows, 2);
    assert_eq!(response.number_loaded_rows, 2);
    assert_eq!(response.number_filtered_rows, 0);
    assert_eq!(response.number_unselected_rows, 0);
    assert_eq!(
        read_s1l5_rows(&lab).await,
        vec![
            (1, Some(10), Some("ALPHA".to_owned())),
            (2, Some(20), Some("NONE".to_owned())),
        ]
    );
}

#[tokio::test]
async fn s1l5_chained_temp_derived_columns_and_underscore_skip() {
    let lab = Lab::open(s1l5_columns()).await;
    let job = stream_load_job_from_headers(
        &[
            ("label", "s1l5-chained"),
            ("column_separator", ","),
            (
                "columns",
                "_, raw_a, _, tmp = CAST(raw_a AS BIGINT), id = tmp + 1, total = tmp * 3, tag = CONCAT('v', ',', raw_a)",
            ),
            ("where", "tmp >= 2"),
        ],
        lab.input(Duration::from_secs(60)),
    )
    .unwrap();
    let response = crate::run_stream_load(
        lab.manager.as_ref(),
        Arc::clone(&lab.handle),
        lab.committer.as_ref(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"skip1,1,skip2\nskip3,2,skip4\nskip5,5,skip6\n",
        ))]),
    )
    .await;
    assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
    assert_eq!(response.number_total_rows, 3);
    assert_eq!(response.number_loaded_rows, 2);
    assert_eq!(response.number_unselected_rows, 1);
    assert_eq!(response.number_filtered_rows, 0);
    assert_eq!(
        read_s1l5_rows(&lab).await,
        vec![
            (3, Some(6), Some("v,2".to_owned())),
            (6, Some(15), Some("v,5".to_owned())),
        ]
    );
}

#[tokio::test]
async fn s1l5_json_all_three_modes_with_expr_and_where_unselected() {
    // Mode 1: Object (unselected because where is NULL)
    let lab_obj = Lab::open(s1l5_columns()).await;
    let job_obj = stream_load_job_from_headers(
        &[
            ("label", "s1l5-json-obj"),
            ("format", "json"),
            ("max_filter_ratio", "0"),
            (
                "columns",
                "raw_id, raw_v, id = CAST(raw_id AS BIGINT), total = CAST(raw_v AS BIGINT) * 2",
            ),
            ("where", "total > 10"),
        ],
        lab_obj.input(Duration::from_secs(60)),
    )
    .unwrap();
    let resp_obj = crate::run_stream_load(
        lab_obj.manager.as_ref(),
        Arc::clone(&lab_obj.handle),
        lab_obj.committer.as_ref(),
        job_obj,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            br#"{"raw_id": 1, "raw_v": null}"#,
        ))]),
    )
    .await;
    assert_eq!(resp_obj.status, LoadStatus::Success, "{}", resp_obj.message);
    assert_eq!(resp_obj.number_total_rows, 1);
    assert_eq!(resp_obj.number_loaded_rows, 0);
    assert_eq!(resp_obj.number_filtered_rows, 0);
    assert_eq!(resp_obj.number_unselected_rows, 1);
    assert!(resp_obj.error_url.is_none());

    // Mode 2: Array (strip_outer_array: true)
    let lab_arr = Lab::open(s1l5_columns()).await;
    let mut job_arr = stream_load_job_from_headers(
        &[
            ("label", "s1l5-json-arr"),
            ("format", "json"),
            ("strip_outer_array", "true"),
            ("max_filter_ratio", "0"),
            (
                "columns",
                "raw_id, raw_v, id = CAST(raw_id AS BIGINT), total = CAST(raw_v AS BIGINT) * 2",
            ),
            ("where", "total > 10"),
        ],
        lab_arr.input(Duration::from_secs(60)),
    )
    .unwrap();
    job_arr.objects = Some(Arc::clone(&lab_arr.store));
    let resp_arr = crate::run_stream_load(
        lab_arr.manager.as_ref(),
        Arc::clone(&lab_arr.handle),
        lab_arr.committer.as_ref(),
        job_arr,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            br#"[{"raw_id": 1, "raw_v": 4}, {"raw_id": 2, "raw_v": null}, {"raw_id": 3, "raw_v": 6}]"#,
        ))]),
    )
    .await;
    assert_eq!(resp_arr.status, LoadStatus::Success, "{}", resp_arr.message);
    assert_eq!(resp_arr.number_total_rows, 3);
    assert_eq!(resp_arr.number_loaded_rows, 1);
    assert_eq!(resp_arr.number_filtered_rows, 0);
    assert_eq!(resp_arr.number_unselected_rows, 2);
    assert!(resp_arr.error_url.is_none());
    assert_eq!(read_s1l5_rows(&lab_arr).await, vec![(3, Some(12), None)]);

    // Mode 3: Lines (read_json_by_line: true), where without columns (numeric 9 > 10 is false!)
    let lab_lines = Lab::open(s1l5_columns()).await;
    let job_lines = stream_load_job_from_headers(
        &[
            ("label", "s1l5-json-lines"),
            ("format", "json"),
            ("read_json_by_line", "true"),
            ("max_filter_ratio", "0"),
            ("where", "total > 10"),
        ],
        lab_lines.input(Duration::from_secs(60)),
    )
    .unwrap();
    let resp_lines = crate::run_stream_load(
        lab_lines.manager.as_ref(),
        Arc::clone(&lab_lines.handle),
        lab_lines.committer.as_ref(),
        job_lines,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"{\"id\": 1, \"total\": 9}\n{\"id\": 2, \"total\": null}\n{\"id\": 3, \"total\": 20, \"tag\": \"ok\"}\n",
        ))]),
    )
    .await;
    assert_eq!(
        resp_lines.status,
        LoadStatus::Success,
        "{}",
        resp_lines.message
    );
    assert_eq!(resp_lines.number_total_rows, 3);
    assert_eq!(resp_lines.number_loaded_rows, 1);
    assert_eq!(resp_lines.number_filtered_rows, 0);
    assert_eq!(resp_lines.number_unselected_rows, 2);
    assert_eq!(
        read_s1l5_rows(&lab_lines).await,
        vec![(3, Some(20), Some("ok".to_owned()))]
    );
}

#[tokio::test]
async fn s1l5_expr_runtime_errors_respect_strict_mode_and_filter_ratio() {
    // 1) strict_mode = true, max_filter_ratio = 0 -> Fail with error detail
    let lab_fail = Lab::open(s1l5_columns()).await;
    let mut job_fail = stream_load_job_from_headers(
        &[
            ("label", "s1l5-err-fail"),
            ("column_separator", ","),
            ("strict_mode", "true"),
            ("max_filter_ratio", "0"),
            (
                "columns",
                "raw_a, raw_b, id = CAST(raw_a AS BIGINT), total = CAST(raw_b AS BIGINT)",
            ),
        ],
        lab_fail.input(Duration::from_secs(60)),
    )
    .unwrap();
    job_fail.objects = Some(Arc::clone(&lab_fail.store));
    let resp_fail = crate::run_stream_load(
        lab_fail.manager.as_ref(),
        Arc::clone(&lab_fail.handle),
        lab_fail.committer.as_ref(),
        job_fail,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"1,10\n2,abc\n",
        ))]),
    )
    .await;
    assert_eq!(resp_fail.status, LoadStatus::Fail);
    assert_eq!(resp_fail.number_filtered_rows, 1);
    assert_eq!(resp_fail.number_unselected_rows, 0);
    assert!(resp_fail.error_url.is_some());
    let log_text = error_log_text(lab_fail.store.as_ref(), resp_fail.txn_id)
        .await
        .expect("error log saved");
    assert!(log_text.contains("2,abc"), "{log_text}");

    // 2) strict_mode = true, max_filter_ratio = 0.5 -> Success, 1 loaded, 1 filtered + error log
    let lab_ok = Lab::open(s1l5_columns()).await;
    let mut job_ok = stream_load_job_from_headers(
        &[
            ("label", "s1l5-err-ok"),
            ("column_separator", ","),
            ("strict_mode", "true"),
            ("max_filter_ratio", "0.5"),
            (
                "columns",
                "raw_a, raw_b, id = CAST(raw_a AS BIGINT), total = CAST(raw_b AS BIGINT)",
            ),
        ],
        lab_ok.input(Duration::from_secs(60)),
    )
    .unwrap();
    job_ok.objects = Some(Arc::clone(&lab_ok.store));
    let resp_ok = crate::run_stream_load(
        lab_ok.manager.as_ref(),
        Arc::clone(&lab_ok.handle),
        lab_ok.committer.as_ref(),
        job_ok,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"1,10\n2,abc\n",
        ))]),
    )
    .await;
    assert_eq!(resp_ok.status, LoadStatus::Success, "{}", resp_ok.message);
    assert_eq!(resp_ok.number_loaded_rows, 1);
    assert_eq!(resp_ok.number_filtered_rows, 1);
    assert_eq!(resp_ok.number_unselected_rows, 0);
    assert!(resp_ok.error_url.is_some());
    assert_eq!(read_s1l5_rows(&lab_ok).await, vec![(1, Some(10), None)]);

    // 3) strict_mode = false on nullable total -> NULL stored, 0 filtered
    let lab_lenient = Lab::open(s1l5_columns()).await;
    let job_lenient = stream_load_job_from_headers(
        &[
            ("label", "s1l5-err-lenient"),
            ("column_separator", ","),
            ("strict_mode", "false"),
            ("max_filter_ratio", "0"),
            (
                "columns",
                "raw_a, raw_b, id = CAST(raw_a AS BIGINT), total = CAST(raw_b AS BIGINT)",
            ),
        ],
        lab_lenient.input(Duration::from_secs(60)),
    )
    .unwrap();
    let resp_lenient = crate::run_stream_load(
        lab_lenient.manager.as_ref(),
        Arc::clone(&lab_lenient.handle),
        lab_lenient.committer.as_ref(),
        job_lenient,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"1,10\n2,abc\n",
        ))]),
    )
    .await;
    assert_eq!(
        resp_lenient.status,
        LoadStatus::Success,
        "{}",
        resp_lenient.message
    );
    assert_eq!(resp_lenient.number_loaded_rows, 2);
    assert_eq!(resp_lenient.number_filtered_rows, 0);
    assert_eq!(
        read_s1l5_rows(&lab_lenient).await,
        vec![(1, Some(10), None), (2, None, None)]
    );
}

#[tokio::test]
async fn s1l5_static_whitelist_and_parse_errors_reject_before_label() {
    let lab = Lab::open(s1l5_columns()).await;
    let invalid_cases: &[(&[(&str, &str)], ErrorKind)] = &[
        (&[("where", "id IN (SELECT 1)")], ErrorKind::InvalidArgument),
        (
            &[("where", "EXISTS (SELECT 1)")],
            ErrorKind::InvalidArgument,
        ),
        (
            &[("columns", "raw_a, id = (SELECT 1)")],
            ErrorKind::InvalidArgument,
        ),
        (&[("where", "SUM(id) > 0")], ErrorKind::InvalidArgument),
        (
            &[("columns", "id, total = SUM(id)")],
            ErrorKind::InvalidArgument,
        ),
        (
            &[("columns", "id, total = ROW_NUMBER() OVER ()")],
            ErrorKind::InvalidArgument,
        ),
        (
            &[("columns", "id, total = unknown_col + 1")],
            ErrorKind::InvalidArgument,
        ),
        (&[("where", "other_tbl.id > 0")], ErrorKind::InvalidArgument),
        (&[("where", "id + 1")], ErrorKind::InvalidArgument),
        (&[("where", "id >")], ErrorKind::Parse),
        (&[("columns", "id = (1 +")], ErrorKind::Parse),
    ];

    for (headers, expected_kind) in invalid_cases {
        let err = stream_load_job_from_headers(headers, lab.input(Duration::from_secs(60)))
            .err()
            .unwrap_or_else(|| panic!("expected error for {headers:?}"));
        assert_eq!(
            err.kind(),
            expected_kind,
            "headers={headers:?} msg={}",
            err.message()
        );
    }

    // Pure column mapping keeps transform == None (fast path).
    let fast = stream_load_job_from_headers(
        &[("columns", "id, total")],
        lab.input(Duration::from_secs(60)),
    )
    .unwrap();
    assert!(fast.options.transform.is_none());
}

#[tokio::test]
async fn s1l5_direct_mapping_conversion_failure_before_where_is_filtered() {
    // Control: without where, a bad direct mapping is a filtered row and the load fails.
    let lab_plain = Lab::open(s1l5_columns()).await;
    let mut job_plain = stream_load_job_from_headers(
        &[
            ("label", "s1l5-direct-plain"),
            ("column_separator", ","),
            ("max_filter_ratio", "0"),
        ],
        lab_plain.input(Duration::from_secs(60)),
    )
    .unwrap();
    job_plain.objects = Some(Arc::clone(&lab_plain.store));
    let resp_plain = crate::run_stream_load(
        lab_plain.manager.as_ref(),
        Arc::clone(&lab_plain.handle),
        lab_plain.committer.as_ref(),
        job_plain,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"abc,1,x\n2,2,y\n",
        ))]),
    )
    .await;
    assert_eq!(
        resp_plain.status,
        LoadStatus::Fail,
        "{}",
        resp_plain.message
    );
    assert_eq!(resp_plain.number_filtered_rows, 1);
    assert_eq!(resp_plain.number_unselected_rows, 0);
    assert!(
        resp_plain
            .message
            .contains("conversion failed for column 'id'"),
        "{}",
        resp_plain.message
    );

    // where references the failed direct column. The failed conversion must
    // stay a filtered row, so strict_mode and max_filter_ratio = 0 reject the load.
    let lab_where = Lab::open(s1l5_columns()).await;
    let mut job_where = stream_load_job_from_headers(
        &[
            ("label", "s1l5-direct-where-ref"),
            ("column_separator", ","),
            ("strict_mode", "true"),
            ("max_filter_ratio", "0"),
            ("where", "id > 0"),
        ],
        lab_where.input(Duration::from_secs(60)),
    )
    .unwrap();
    assert!(job_where.options.transform.is_some());
    job_where.objects = Some(Arc::clone(&lab_where.store));
    let resp_where = crate::run_stream_load(
        lab_where.manager.as_ref(),
        Arc::clone(&lab_where.handle),
        lab_where.committer.as_ref(),
        job_where,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"abc,1,x\n2,2,y\n",
        ))]),
    )
    .await;
    assert_eq!(
        resp_where.status,
        LoadStatus::Fail,
        "{}",
        resp_where.message
    );
    assert_eq!(resp_where.number_filtered_rows, 1);
    assert_eq!(resp_where.number_unselected_rows, 0);
    assert!(
        resp_where
            .message
            .contains("conversion failed for column 'id'"),
        "{}",
        resp_where.message
    );
    assert!(resp_where.error_url.is_some(), "{}", resp_where.message);
    let log_text = error_log_text(lab_where.store.as_ref(), resp_where.txn_id)
        .await
        .expect("error log saved");
    assert!(log_text.contains("abc,1,x"), "{log_text}");

    // where does not reference the failed column: still a filtered row.
    let lab_other = Lab::open(s1l5_columns()).await;
    let mut job_other = stream_load_job_from_headers(
        &[
            ("label", "s1l5-direct-where-other"),
            ("column_separator", ","),
            ("strict_mode", "true"),
            ("max_filter_ratio", "0"),
            ("where", "total > 0"),
        ],
        lab_other.input(Duration::from_secs(60)),
    )
    .unwrap();
    job_other.objects = Some(Arc::clone(&lab_other.store));
    let resp_other = crate::run_stream_load(
        lab_other.manager.as_ref(),
        Arc::clone(&lab_other.handle),
        lab_other.committer.as_ref(),
        job_other,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"abc,1,x\n2,2,y\n",
        ))]),
    )
    .await;
    assert_eq!(
        resp_other.status,
        LoadStatus::Fail,
        "{}",
        resp_other.message
    );
    assert_eq!(resp_other.number_filtered_rows, 1);
    assert_eq!(resp_other.number_unselected_rows, 0);

    // A valid row rejected by where, including a NULL predicate, stays unselected.
    let lab_ok = Lab::open(s1l5_columns()).await;
    let job_ok = stream_load_job_from_headers(
        &[
            ("label", "s1l5-where-unselected-ok"),
            ("column_separator", ","),
            ("strict_mode", "true"),
            ("max_filter_ratio", "0"),
            ("where", "total > 10"),
        ],
        lab_ok.input(Duration::from_secs(60)),
    )
    .unwrap();
    let resp_ok = crate::run_stream_load(
        lab_ok.manager.as_ref(),
        Arc::clone(&lab_ok.handle),
        lab_ok.committer.as_ref(),
        job_ok,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(
            b"1,4,a\n2,\\N,b\n3,20,c\n",
        ))]),
    )
    .await;
    assert_eq!(resp_ok.status, LoadStatus::Success, "{}", resp_ok.message);
    assert_eq!(resp_ok.number_loaded_rows, 1);
    assert_eq!(resp_ok.number_filtered_rows, 0);
    assert_eq!(resp_ok.number_unselected_rows, 2);
    assert_eq!(
        read_s1l5_rows(&lab_ok).await,
        vec![(3, Some(20), Some("c".to_owned()))]
    );
}
