//! Unit and integration tests for S1-L7 Kafka Routine Load (using `MockKafkaConsumer`).

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array, StringArray};
use ferrolap_catalog::{
    CatalogStore, ColumnMeta, MemMetaStore, MetaCatalogStore, MetaStore, MetaTxnManager, TableMeta,
    TxnOwner, table_head_key,
};
use ferrolap_common::{ColumnId, DbId, Error, ErrorKind};
use ferrolap_sql::{ParsedStatement, RoutineLoadStmt, parse_statements};
use ferrolap_storage_api::{
    MemCommitter, MemEngine, ScanRequest, TableFormat, TableHandle, decode_table_head,
    initial_head_extras,
};
use ferrolap_types::LogicalType;
use futures::StreamExt;
use object_store::{ObjectStore, memory::InMemory};
use tokio::sync::{Notify, Semaphore};

use crate::routine_load::{
    KafkaConnectConfig, MockKafkaConsumer, RoutineLoadFormat, RoutineLoadJob, RoutineLoadScheduler,
    RoutineLoadState, RoutineLoadTaskEnv, TaskHooks, TaskOutcome, create_kafka_consumer,
    create_routine_load_job, kafka_feature_enabled, list_routine_load_jobs,
    list_routine_load_progress, load_routine_load_job_raw, transition_routine_load_job,
    validate_create_routine_load,
};

struct TestLab {
    meta: Arc<dyn MetaStore>,
    manager: Arc<MetaTxnManager<dyn MetaStore>>,
    handle: Arc<dyn TableHandle>,
    committer: Arc<MemCommitter>,
    table: TableMeta,
    db: DbId,
}

impl TestLab {
    async fn open() -> Self {
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = MetaCatalogStore::new(meta.clone());
        let db = catalog.create_database("db").await.unwrap();
        let id = catalog.allocate_table_id().await.unwrap();
        let columns = vec![
            ColumnMeta {
                id: ColumnId(1),
                name: "id".to_owned(),
                logical_type: LogicalType::BigInt,
                nullable: false,
                comment: None,
            },
            ColumnMeta {
                id: ColumnId(2),
                name: "val".to_owned(),
                logical_type: LogicalType::Varchar { chars: 64 },
                nullable: true,
                comment: None,
            },
        ];
        let table = TableMeta::duplicate_column(id, db, "events", columns);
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
            Duration::from_secs(600),
        ));
        Self {
            meta,
            manager,
            handle,
            committer,
            table,
            db,
        }
    }

    async fn read_rows(&self) -> Vec<(i64, Option<String>)> {
        let raw = self
            .meta
            .get(table_head_key(self.table.id).as_slice(), Default::default())
            .await
            .unwrap()
            .unwrap();
        let head = decode_table_head(&raw).unwrap();
        let snap = self.handle.load_snapshot(&head).await.unwrap();
        let reader = self.handle.reader(snap).unwrap();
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
            let vals = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let v = if vals.is_null(row) {
                    None
                } else {
                    Some(vals.value(row).to_owned())
                };
                out.push((ids.value(row), v));
            }
        }
        out.sort_by_key(|(id, _)| *id);
        out
    }

    async fn create_job(
        &self,
        name: &str,
        topic: &str,
        format: RoutineLoadFormat,
    ) -> RoutineLoadJob {
        let mut job = RoutineLoadJob {
            format_version: 1,
            job_id: 0,
            db_id: self.db.0,
            name: name.to_owned(),
            table_id: self.table.id.0,
            state: RoutineLoadState::Running,
            epoch: 1,
            topic: topic.to_owned(),
            brokers: "127.0.0.1:9092".to_owned(),
            partitions: Vec::new(),
            format,
            column_separator: ",".to_owned(),
            columns: Vec::new(),
            strict_mode: false,
            max_filter_ratio_ppm: 1_000_000,
            max_error_number: 0,
            max_batch_interval_ms: 1000,
            max_batch_rows: 1000,
            max_batch_bytes: 1024 * 1024,
            secret_name: String::new(),
            created_at_ms: 0,
            paused_at_ms: 0,
            reason: String::new(),
        };
        job = create_routine_load_job(self.meta.as_ref(), job)
            .await
            .unwrap();
        job
    }

    fn env<'a>(
        &'a self,
        consumer: &'a MockKafkaConsumer,
        hooks: TaskHooks,
    ) -> RoutineLoadTaskEnv<'a> {
        RoutineLoadTaskEnv {
            meta: self.meta.as_ref(),
            transactions: self.manager.as_ref(),
            table: &self.table,
            table_handle: self.handle.clone(),
            committer: self.committer.as_ref(),
            consumer,
            txn_timeout: Duration::from_secs(60),
            hooks,
        }
    }
}

#[tokio::test]
async fn exactly_once_fault_injection_after_write_before_commit_and_restart() {
    let lab = TestLab::open().await;
    let job = lab
        .create_job("rl_eo", "events_tp", RoutineLoadFormat::Csv)
        .await;
    let consumer = MockKafkaConsumer::new("events_tp");
    consumer.append(0, b"1,alpha".to_vec());
    consumer.append(0, b"2,beta".to_vec());

    let scheduler = RoutineLoadScheduler::new(4);

    // Fault 1: crash after writing segment, before writer.finish()
    let hooks1 = TaskHooks {
        after_write: Some(Arc::new(|| {
            Box::pin(async { Err(Error::internal("simulated crash after write")) })
        })),
        before_commit: None,
    };
    let err = scheduler
        .run_task_once(job.job_id, &lab.env(&consumer, hooks1))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Internal);
    assert!(lab.read_rows().await.is_empty());
    assert!(
        list_routine_load_progress(lab.meta.as_ref(), job.job_id)
            .await
            .unwrap()
            .is_empty()
    );

    // Fault 2: crash after writer.finish(), before Committer::commit
    let hooks2 = TaskHooks {
        after_write: None,
        before_commit: Some(Arc::new(|| {
            Box::pin(async { Err(Error::internal("simulated crash before commit")) })
        })),
    };
    let err = scheduler
        .run_task_once(job.job_id, &lab.env(&consumer, hooks2))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Internal);
    assert!(lab.read_rows().await.is_empty());
    assert!(
        list_routine_load_progress(lab.meta.as_ref(), job.job_id)
            .await
            .unwrap()
            .is_empty()
    );

    // Clean commit: both rows visible and offset == 2
    let outcome = scheduler
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap();
    match outcome {
        TaskOutcome::Committed {
            loaded_rows,
            committed_next_offsets,
            ..
        } => {
            assert_eq!(loaded_rows, 2);
            assert_eq!(committed_next_offsets.get(&0), Some(&2));
        }
        other => panic!("expected Committed, got {other:?}"),
    }
    assert_eq!(
        lab.read_rows().await,
        vec![(1, Some("alpha".to_owned())), (2, Some("beta".to_owned()))]
    );

    // Simulate restart (brand new scheduler instance) + new messages: no duplicates, no gaps
    let restarted = RoutineLoadScheduler::new(4);
    consumer.append(0, b"3,gamma".to_vec());
    let outcome2 = restarted
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap();
    match outcome2 {
        TaskOutcome::Committed {
            loaded_rows,
            committed_next_offsets,
            ..
        } => {
            assert_eq!(loaded_rows, 1);
            assert_eq!(committed_next_offsets.get(&0), Some(&3));
        }
        other => panic!("expected Committed, got {other:?}"),
    }
    assert_eq!(
        lab.read_rows().await,
        vec![
            (1, Some("alpha".to_owned())),
            (2, Some("beta".to_owned())),
            (3, Some("gamma".to_owned())),
        ]
    );
    let prog = list_routine_load_progress(lab.meta.as_ref(), job.job_id)
        .await
        .unwrap();
    assert_eq!(prog[&0].next_offset, 3);
    assert_eq!(prog[&0].last_end_offset, 2);
}

#[tokio::test]
async fn committed_batch_label_does_not_conflict_after_scheduler_restart() {
    let lab = TestLab::open().await;
    let job = lab
        .create_job(
            "rl_restart_visible",
            "events_restart",
            RoutineLoadFormat::Csv,
        )
        .await;
    let consumer = MockKafkaConsumer::new("events_restart");
    consumer.append(0, b"1,alpha".to_vec());

    // First scheduler commits one batch successfully, so its label points to a VISIBLE txn.
    let scheduler1 = RoutineLoadScheduler::new(4);
    let outcome1 = scheduler1
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap();
    match outcome1 {
        TaskOutcome::Committed {
            loaded_rows,
            committed_next_offsets,
            ..
        } => {
            assert_eq!(loaded_rows, 1);
            assert_eq!(committed_next_offsets.get(&0), Some(&1));
        }
        other => panic!("expected Committed, got {other:?}"),
    }

    // Simulate a process restart: a brand new scheduler must commit the next batch
    // without colliding with the VISIBLE label of the committed batch.
    let scheduler2 = RoutineLoadScheduler::new(4);
    consumer.append(0, b"2,beta".to_vec());
    let outcome2 = scheduler2
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .expect("batch after scheduler restart must commit");
    match outcome2 {
        TaskOutcome::Committed {
            loaded_rows,
            committed_next_offsets,
            ..
        } => {
            assert_eq!(loaded_rows, 1);
            assert_eq!(committed_next_offsets.get(&0), Some(&2));
        }
        other => panic!("expected Committed, got {other:?}"),
    }

    // A second restart keeps advancing.
    let scheduler3 = RoutineLoadScheduler::new(4);
    consumer.append(0, b"3,gamma".to_vec());
    scheduler3
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .expect("batch after second scheduler restart must commit");

    assert_eq!(
        lab.read_rows().await,
        vec![
            (1, Some("alpha".to_owned())),
            (2, Some("beta".to_owned())),
            (3, Some("gamma".to_owned())),
        ]
    );
    let prog = list_routine_load_progress(lab.meta.as_ref(), job.job_id)
        .await
        .unwrap();
    assert_eq!(prog.len(), 1);
    assert_eq!(prog[&0].next_offset, 3);
    assert_eq!(prog[&0].last_end_offset, 2);
}

#[tokio::test]
async fn transactional_aborted_messages_and_offset_gaps() {
    let lab = TestLab::open().await;
    let job = lab
        .create_job("rl_txn", "txn_tp", RoutineLoadFormat::Csv)
        .await;
    let consumer = MockKafkaConsumer::new("txn_tp");
    consumer.append(0, b"10,ok1".to_vec()); // offset 0
    consumer.append_aborted(0, b"99,aborted".to_vec()); // offset 1 (aborted)
    consumer.append(0, b"20,ok2".to_vec()); // offset 2
    // Control batch occupies offsets 3..=4, next committed message at offset 5
    consumer.append_at(0, 5, b"30,after_gap".to_vec());

    let scheduler = RoutineLoadScheduler::new(4);
    let outcome = scheduler
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap();
    match outcome {
        TaskOutcome::Committed {
            loaded_rows,
            committed_next_offsets,
            ..
        } => {
            assert_eq!(loaded_rows, 3);
            assert_eq!(committed_next_offsets.get(&0), Some(&6));
        }
        other => panic!("expected Committed, got {other:?}"),
    }
    assert_eq!(
        lab.read_rows().await,
        vec![
            (10, Some("ok1".to_owned())),
            (20, Some("ok2".to_owned())),
            (30, Some("after_gap".to_owned())),
        ]
    );
    let prog = list_routine_load_progress(lab.meta.as_ref(), job.job_id)
        .await
        .unwrap();
    assert_eq!(prog[&0].next_offset, 6);
    assert_eq!(prog[&0].last_end_offset, 5);
}

#[tokio::test]
async fn zombie_task_fencing_prevents_duplicate_rows() {
    let lab = Arc::new(TestLab::open().await);
    let job = lab
        .create_job("rl_zombie", "z_tp", RoutineLoadFormat::Csv)
        .await;
    let consumer = Arc::new(MockKafkaConsumer::new("z_tp"));
    consumer.append(0, b"1,once".to_vec());
    consumer.append(0, b"2,twice_never".to_vec());

    let scheduler = Arc::new(RoutineLoadScheduler::new(4));
    let task_a_ready = Arc::new(Notify::new());
    let release_task_a = Arc::new(Notify::new());

    // Task A reads start_offset = 0 and pauses right before Committer::commit.
    let hooks_a = TaskHooks {
        after_write: None,
        before_commit: Some({
            let ready = Arc::clone(&task_a_ready);
            let release = Arc::clone(&release_task_a);
            Arc::new(move || {
                let ready = Arc::clone(&ready);
                let release = Arc::clone(&release);
                Box::pin(async move {
                    ready.notify_one();
                    release.notified().await;
                    Ok(())
                })
            })
        }),
    };

    let lab_a = Arc::clone(&lab);
    let consumer_a = Arc::clone(&consumer);
    let sched_a = Arc::clone(&scheduler);
    let job_id = job.job_id;
    let handle_a = tokio::spawn(async move {
        sched_a
            .run_task_once(job_id, &lab_a.env(&consumer_a, hooks_a))
            .await
    });

    task_a_ready.notified().await;

    // Task B runs with the exact same start_offset = 0 and commits first.
    let outcome_b = scheduler
        .run_task_once(job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap();
    assert!(matches!(
        outcome_b,
        TaskOutcome::Committed { loaded_rows: 2, .. }
    ));

    // Release zombie Task A: its Expect(l/rl/prog == None) must fail and abort cleanly.
    release_task_a.notify_one();
    let outcome_a = handle_a.await.unwrap().unwrap();
    assert_eq!(outcome_a, TaskOutcome::ConflictAborted);

    // Table must have exactly 2 rows, zero duplicates.
    assert_eq!(
        lab.read_rows().await,
        vec![
            (1, Some("once".to_owned())),
            (2, Some("twice_never".to_owned()))
        ]
    );
}

#[tokio::test]
async fn offset_out_of_range_pauses_job_and_lifecycle_transitions_work() {
    let lab = TestLab::open().await;
    let job = lab
        .create_job("rl_oor", "oor_tp", RoutineLoadFormat::Csv)
        .await;
    let consumer = MockKafkaConsumer::new("oor_tp");
    consumer.append(0, b"1,a".to_vec());
    consumer.append(0, b"2,b".to_vec());

    let scheduler = RoutineLoadScheduler::new(4);
    let first = scheduler
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap();
    assert!(matches!(
        first,
        TaskOutcome::Committed { loaded_rows: 2, .. }
    ));

    // Kafka retention truncates offsets < 10 while our next_offset is 2.
    consumer.set_low_offset(0, 10);
    consumer.append_at(0, 10, b"10,after_retention".to_vec());

    let oor = scheduler
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap();
    match oor {
        TaskOutcome::Paused { reason } => {
            assert!(reason.contains("out of range"), "reason={reason}");
        }
        other => panic!("expected Paused, got {other:?}"),
    }
    let (reloaded, _) = load_routine_load_job_raw(lab.meta.as_ref(), job.job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reloaded.state, RoutineLoadState::Paused);
    assert_eq!(reloaded.epoch, 2);
    // Progress stayed at 2 (did not silently skip lost offsets).
    let prog = list_routine_load_progress(lab.meta.as_ref(), job.job_id)
        .await
        .unwrap();
    assert_eq!(prog[&0].next_offset, 2);

    // Manual RESUME -> PAUSE -> STOP lifecycle
    let resumed = transition_routine_load_job(
        lab.meta.as_ref(),
        job.job_id,
        RoutineLoadState::Running,
        String::new(),
    )
    .await
    .unwrap();
    assert_eq!(resumed.state, RoutineLoadState::Running);
    assert_eq!(resumed.epoch, 3);

    let stopped = transition_routine_load_job(
        lab.meta.as_ref(),
        job.job_id,
        RoutineLoadState::Stopped,
        "manual stop".to_owned(),
    )
    .await
    .unwrap();
    assert_eq!(stopped.state, RoutineLoadState::Stopped);
    assert_eq!(stopped.epoch, 4);

    // Resuming a STOPPED job is rejected.
    let err = transition_routine_load_job(
        lab.meta.as_ref(),
        job.job_id,
        RoutineLoadState::Running,
        String::new(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
}

#[tokio::test]
async fn data_quality_exceeded_pauses_job_without_auto_recovery() {
    let lab = TestLab::open().await;
    let job = lab
        .create_job("rl_dq", "dq_tp", RoutineLoadFormat::Csv)
        .await;
    let consumer = MockKafkaConsumer::new("dq_tp");
    consumer.append(0, b"1,good".to_vec());
    consumer.append(0, b"not_a_number,bad".to_vec());

    let scheduler = RoutineLoadScheduler::new(4);
    let outcome = scheduler
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap();
    assert!(matches!(outcome, TaskOutcome::Paused { .. }));
    assert!(lab.read_rows().await.is_empty());

    // Job stays paused and does not auto-recover on next schedule tick.
    let next = scheduler
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap();
    assert_eq!(next, TaskOutcome::SkippedNotRunning);
}

#[tokio::test]
async fn background_concurrency_limit_returns_resource_exhausted() {
    let lab = TestLab::open().await;
    let job = lab
        .create_job("rl_conc", "conc_tp", RoutineLoadFormat::Csv)
        .await;
    let consumer = MockKafkaConsumer::new("conc_tp");
    consumer.append(0, b"1,ok".to_vec());

    let sem = Arc::new(Semaphore::new(1));
    let _held = sem.clone().acquire_owned().await.unwrap();
    let scheduler = RoutineLoadScheduler::with_semaphore(sem, 1);

    let err = scheduler
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted);
}

#[tokio::test]
async fn json_format_messages_are_loaded() {
    let lab = TestLab::open().await;
    let job = lab
        .create_job("rl_json", "json_tp", RoutineLoadFormat::Json)
        .await;
    let consumer = MockKafkaConsumer::new("json_tp");
    consumer.append(0, br#"{"id": 101, "val": "hello"}"#.to_vec());
    consumer.append(0, br#"{"id": 102, "val": "world"}"#.to_vec());

    let scheduler = RoutineLoadScheduler::new(4);
    let outcome = scheduler
        .run_task_once(job.job_id, &lab.env(&consumer, TaskHooks::default()))
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        TaskOutcome::Committed { loaded_rows: 2, .. }
    ));
    assert_eq!(
        lab.read_rows().await,
        vec![
            (101, Some("hello".to_owned())),
            (102, Some("world".to_owned()))
        ]
    );
}

#[tokio::test]
async fn security_properties_and_secret_rejected_without_writing_metastore() {
    let lab = TestLab::open().await;
    let cases = [
        "CREATE ROUTINE LOAD db.j1 ON events FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't', 'property.security.protocol' = 'sasl_plaintext')",
        "CREATE ROUTINE LOAD db.j2 ON events FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't', 'property.security.protocol' = 'ssl')",
        "CREATE ROUTINE LOAD db.j3 ON events FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't', 'property.security.protocol' = 'sasl_ssl')",
        "CREATE ROUTINE LOAD db.j4 ON events FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't', 'property.sasl.mechanism' = 'PLAIN')",
        "CREATE ROUTINE LOAD db.j5 ON events FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't', 'property.sasl.username' = 'alice')",
        "CREATE ROUTINE LOAD db.j6 ON events PROPERTIES ('secret' = 'kafka_sec') FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't')",
        "CREATE ROUTINE LOAD db.j7 ON events FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't', 'secret' = 'kafka_sec')",
    ];
    for sql in cases {
        let stmts = parse_statements(sql).unwrap();
        let ParsedStatement::RoutineLoad(RoutineLoadStmt::Create(stmt)) = &stmts[0] else {
            panic!("expected CREATE ROUTINE LOAD");
        };
        let err = validate_create_routine_load(stmt, lab.db, &lab.table).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "sql={sql}, err={err}");
    }
    assert!(
        list_routine_load_jobs(lab.meta.as_ref(), None)
            .await
            .unwrap()
            .is_empty()
    );

    // Default build without `kafka` feature rejects creating real Kafka consumer.
    if !kafka_feature_enabled() {
        let cfg = KafkaConnectConfig {
            brokers: "127.0.0.1:9092".to_owned(),
            topic: "t".to_owned(),
            security_protocol: "plaintext".to_owned(),
            extra_properties: Default::default(),
        };
        let err = create_kafka_consumer(&cfg).err().unwrap();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
    }
}
