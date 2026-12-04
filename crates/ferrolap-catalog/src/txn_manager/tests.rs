use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use ferrolap_common::{AlreadyExistsTarget, ErrorKind, Version};

use crate::{MemMetaStore, MetaLimits};

use super::*;

const START: u64 = 1_000;
const DB: DbId = DbId(5);
const TABLE: TableId = TableId(8);
const OWNER: TxnOwner = TxnOwner {
    node_id: 2,
    incarnation: 3,
};

type Manager = MetaTxnManager<MemMetaStore>;

fn setup(store: MemMetaStore) -> (Manager, Arc<AtomicU64>) {
    let clock = Arc::new(AtomicU64::new(START));
    let now = Arc::clone(&clock);
    (
        MetaTxnManager::new(
            Arc::new(store),
            OWNER,
            Arc::new(move || now.load(Ordering::Relaxed)),
            Duration::from_secs(10),
        ),
        clock,
    )
}

fn request(label: Option<&str>) -> BeginTxn {
    BeginTxn {
        db: DB,
        tables: vec![TABLE],
        kind: TxnKind::Insert,
        label: label.map(str::to_owned),
        timeout: Duration::from_secs(30),
        ext: Bytes::from_static(b"\0\xff"),
    }
}

fn timestamp(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}

const INITIAL_EXT: &[u8] = br#"{"loaded_rows":0}"#;
const FINAL_EXT: &[u8] = br#"{"loaded_rows":2,"filtered_rows":1}"#;

fn stream_load(label: &str, ext: &[u8]) -> BeginTxn {
    BeginTxn {
        db: DB,
        tables: vec![TABLE],
        kind: TxnKind::StreamLoad,
        label: Some(label.to_owned()),
        timeout: Duration::from_secs(30),
        ext: Bytes::copy_from_slice(ext),
    }
}

fn ops(extras: CommitExtras) -> Vec<MetaOp> {
    extras
        .expects
        .into_iter()
        .map(|expect| MetaOp::Expect {
            key: expect.key,
            expected: expect.expected,
        })
        .chain(extras.writes.into_iter().map(write_op))
        .collect()
}

async fn commit<S: MetaStore + ?Sized>(
    manager: &MetaTxnManager<S>,
    handle: &TxnHandle,
) -> BatchOutcome {
    manager
        .store
        .write_batch(ops(manager.commit_extras(handle)))
        .await
        .unwrap()
}

async fn cancel<S: MetaStore + ?Sized>(
    manager: &MetaTxnManager<S>,
    handle: &TxnHandle,
) -> Result<()> {
    manager
        .abort(
            handle.clone(),
            AbortReason {
                message: "cancelled".into(),
            },
        )
        .await
}

fn assert_duplicate(error: Error, owner: &TxnHandle, state: TxnState) {
    let label = owner.label().unwrap();
    assert_eq!(
        error.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::Label {
            db: DB,
            label: label.into(),
            existing_txn: owner.txn(),
            existing_state: state,
        })
    );
    assert_eq!(
        error.message(),
        format!(
            "label '{label}' already used by txn {} ({state})",
            owner.txn().0
        )
    );
    assert!(!error.retryable());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_begin_reserves_label_once() {
    let (manager, _) = setup(MemMetaStore::new());
    let manager = Arc::new(manager);
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let begin = || {
        let manager = Arc::clone(&manager);
        let gate = Arc::clone(&gate);
        tokio::spawn(async move {
            gate.wait().await;
            manager.begin(request(Some("load"))).await
        })
    };
    let (first, second) = tokio::join!(begin(), begin());
    let (first, second) = (first.unwrap(), second.unwrap());
    let (winner, loser) = match (first, second) {
        (Ok(winner), Err(loser)) | (Err(loser), Ok(winner)) => (winner, loser),
        outcomes => panic!("expected one successful begin, got {outcomes:?}"),
    };
    assert_duplicate(loser, &winner, TxnState::Prepare);
    assert_eq!(
        manager.by_label(DB, "load").await.unwrap().unwrap().txn_id,
        winner.txn()
    );
    let range = KeyRange::prefix(TXN_PREFIX);
    assert_eq!(
        manager
            .store
            .list(range, 3, None, ReadOptions::default())
            .await
            .unwrap()
            .pairs
            .len(),
        1
    );
}

#[tokio::test]
async fn aborted_label_is_reusable_with_original_bytes() {
    let (manager, _) = setup(MemMetaStore::new());
    let original = manager.begin(request(Some("load"))).await.unwrap();
    cancel(&manager, &original).await.unwrap();
    // Noncanonical but valid JSON forces reuse to check the observed bytes.
    for key in [txn_key(original.txn()), label_key(DB, "load")] {
        let raw = manager.read(&key).await.unwrap().unwrap();
        let mut spaced = b" ".to_vec();
        spaced.extend_from_slice(&raw);
        assert!(applied(
            manager
                .apply(vec![MetaOp::Put {
                    key,
                    value: spaced.into()
                }])
                .await
                .unwrap()
        ));
    }
    let replacement = manager.begin(request(Some("load"))).await.unwrap();
    assert_ne!(original.txn(), replacement.txn());
    assert_eq!(
        manager.get(original.txn()).await.unwrap().unwrap().state,
        TxnState::Aborted
    );
    assert_eq!(
        manager.by_label(DB, "load").await.unwrap().unwrap().txn_id,
        replacement.txn()
    );
}

#[tokio::test]
async fn visible_label_reports_visible_owner() {
    let (manager, _) = setup(MemMetaStore::new());
    let handle = manager.begin(request(Some("load"))).await.unwrap();
    assert!(applied(commit(&manager, &handle).await));
    let error = manager.begin(request(Some("load"))).await.unwrap_err();
    assert_duplicate(error, &handle, TxnState::Visible);
}

#[tokio::test]
async fn commit_extras_are_exact_and_compose_with_opaque_head() {
    let (manager, clock) = setup(MemMetaStore::new());
    let handle = manager.begin(request(Some("雪/load"))).await.unwrap();
    let txn = handle.txn();
    let finish = START + 7;
    clock.store(finish, Ordering::Relaxed);
    let extras = manager.commit_extras(&handle);
    let reservation = manager.read(&label_key(DB, "雪/load")).await.unwrap();
    assert_eq!(
        extras.expects,
        [
            MetaExpect {
                key: label_key(DB, "雪/load"),
                expected: reservation
            },
            MetaExpect {
                key: txn_key(txn),
                expected: Some(handle.prepare_bytes().clone())
            },
        ]
    );
    let mut visible = decode_txn_record(handle.prepare_bytes()).unwrap();
    visible.state = TxnState::Visible;
    visible.finish_ms = finish;
    assert_eq!(
        extras.writes,
        [
            MetaWrite::Put {
                key: txn_key(txn),
                value: encode_txn_record(&visible).unwrap().into()
            },
            MetaWrite::Delete {
                key: run_key(START, txn)
            },
            MetaWrite::Put {
                key: exp_key(finish + LABELED_KEEP_MS, txn),
                value: Bytes::new()
            },
        ]
    );

    let head = table_head_key(TABLE);
    let opaque = Bytes::from_static(b"\xffnot a head record");
    let mut head_extras = CommitExtras {
        expects: vec![MetaExpect {
            key: head.clone(),
            expected: None,
        }],
        writes: vec![MetaWrite::Put {
            key: head.clone(),
            value: opaque.clone(),
        }],
    };
    head_extras.expects.extend(extras.expects);
    head_extras.writes.extend(extras.writes);
    assert!(applied(
        manager.store.write_batch(ops(head_extras)).await.unwrap()
    ));
    assert_eq!(manager.read(&head).await.unwrap(), Some(opaque));
}

#[tokio::test]
async fn commit_publishes_visible_and_replaces_running_index() {
    let (manager, _) = setup(MemMetaStore::new());
    let handle = manager.begin(request(None)).await.unwrap();
    let txn = handle.txn();
    assert_eq!(manager.commit_extras(&handle).expects.len(), 1);
    assert_eq!(
        manager.read(&run_key(START, txn)).await.unwrap(),
        Some(Bytes::new())
    );
    assert!(applied(commit(&manager, &handle).await));
    manager.on_committed(
        handle.clone(),
        &CommittedVersion {
            table: TABLE,
            version: Version(12),
            snapshot_path: "snapshot/example".into(),
        },
    );
    let info = manager.get(txn).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Visible);
    assert!(info.committed.is_empty());
    assert_eq!(info.finish_ms, Some(START));
    assert_eq!(manager.read(&run_key(START, txn)).await.unwrap(), None);
    assert_eq!(
        manager
            .read(&exp_key(START + UNLABELED_KEEP_MS, txn))
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    let BatchOutcome::Conflict { key, actual } = commit(&manager, &handle).await else {
        panic!("expected failed PREPARE precondition");
    };
    assert_eq!(
        manager.classify_conflict(&handle, &key, actual.as_ref()),
        TxnConflict::AlreadyVisible
    );
    let error = cancel(&manager, &handle).await.unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Conflict);
    assert!(!error.retryable());
    assert_eq!(manager.get(txn).await.unwrap(), Some(info));
}

#[tokio::test]
async fn rewritten_label_blocks_commit_and_is_classified() {
    let (manager, _) = setup(MemMetaStore::new());
    let handle = manager.begin(request(Some("load"))).await.unwrap();
    let stolen_key = label_key(DB, "load");
    let stolen_value = Bytes::from(encode_label_record(&LabelRecord::new(TxnId(99))).unwrap());
    assert!(applied(
        manager
            .apply(vec![MetaOp::Put {
                key: stolen_key.clone(),
                value: stolen_value.clone(),
            }])
            .await
            .unwrap()
    ));
    let outcome = commit(&manager, &handle).await;
    assert_eq!(
        outcome,
        BatchOutcome::Conflict {
            key: stolen_key.clone(),
            actual: Some(stolen_value.clone())
        }
    );
    assert_eq!(
        manager.classify_conflict(&handle, &stolen_key, Some(&stolen_value)),
        TxnConflict::LabelTaken
    );
    assert_eq!(
        manager.get(handle.txn()).await.unwrap().unwrap().state,
        TxnState::Prepare
    );
    assert_eq!(
        manager.classify_conflict(&handle, &table_head_key(TABLE), Some(&stolen_value)),
        TxnConflict::Unclassified
    );
}

#[tokio::test]
async fn abort_blocks_commit_and_preserves_label() {
    let (manager, _) = setup(MemMetaStore::new());
    let handle = manager.begin(request(Some("load"))).await.unwrap();
    cancel(&manager, &handle).await.unwrap();
    cancel(&manager, &handle).await.unwrap();
    let BatchOutcome::Conflict { key, actual } = commit(&manager, &handle).await else {
        panic!("expected failed PREPARE precondition");
    };
    assert_eq!(key, txn_key(handle.txn()));
    assert_eq!(
        manager.classify_conflict(&handle, &key, actual.as_ref()),
        TxnConflict::Aborted
    );
    let info = manager.by_label(DB, "load").await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Aborted);
    assert_eq!(info.reason.as_deref(), Some("cancelled"));
    assert_eq!(info.finish_ms, Some(START));
}

async fn mark_prepared(manager: &Manager, handle: &TxnHandle) {
    let mut record = decode_txn_record(handle.prepare_bytes()).unwrap();
    record.state = TxnState::Prepared;
    assert!(applied(
        manager
            .apply(vec![
                MetaOp::Put {
                    key: txn_key(record.txn_id),
                    value: encode_txn_record(&record).unwrap().into()
                },
                MetaOp::Delete {
                    key: run_key(record.start_ms, record.txn_id)
                },
            ])
            .await
            .unwrap()
    ));
}

#[tokio::test]
async fn oldest_active_start_counts_only_prepare() {
    let (manager, clock) = setup(MemMetaStore::new());
    let prepared = manager.begin(request(None)).await.unwrap();
    mark_prepared(&manager, &prepared).await;
    let finished = manager.begin(request(None)).await.unwrap();
    assert!(applied(commit(&manager, &finished).await));
    assert_eq!(manager.oldest_active_start().await.unwrap(), None);

    clock.store(START + 2, Ordering::Relaxed);
    let later = manager.begin(request(None)).await.unwrap();
    clock.store(START + 1, Ordering::Relaxed);
    let earlier = manager.begin(request(None)).await.unwrap();
    assert_eq!(
        manager.oldest_active_start().await.unwrap(),
        Some(timestamp(START + 1))
    );
    cancel(&manager, &earlier).await.unwrap();
    assert_eq!(
        manager.oldest_active_start().await.unwrap(),
        Some(timestamp(START + 2))
    );
    cancel(&manager, &later).await.unwrap();
    assert_eq!(manager.oldest_active_start().await.unwrap(), None);
}

#[tokio::test]
async fn recovery_aborts_only_prepare() {
    let (manager, _) = setup(MemMetaStore::new());
    let running = manager.begin(request(Some("running"))).await.unwrap();
    let prepared = manager.begin(request(Some("prepared"))).await.unwrap();
    let visible = manager.begin(request(None)).await.unwrap();
    let aborted = manager.begin(request(None)).await.unwrap();
    mark_prepared(&manager, &prepared).await;
    let error = manager.begin(request(Some("prepared"))).await.unwrap_err();
    assert_duplicate(error, &prepared, TxnState::Prepared);
    assert!(applied(commit(&manager, &visible).await));
    cancel(&manager, &aborted).await.unwrap();

    assert_eq!(manager.recover_on_startup().await.unwrap(), 1);
    assert_eq!(manager.recover_on_startup().await.unwrap(), 0);
    let restarted = manager.get(running.txn()).await.unwrap().unwrap();
    assert_eq!(restarted.state, TxnState::Aborted);
    assert_eq!(restarted.reason.as_deref(), Some("server restarted"));
    assert_eq!(
        manager.get(prepared.txn()).await.unwrap().unwrap().state,
        TxnState::Prepared
    );
    assert_eq!(
        manager.get(visible.txn()).await.unwrap().unwrap().state,
        TxnState::Visible
    );
    assert_eq!(
        manager
            .get(aborted.txn())
            .await
            .unwrap()
            .unwrap()
            .reason
            .as_deref(),
        Some("cancelled")
    );
    assert!(manager.prepared_manifests(TABLE).await.unwrap().is_empty());
    assert_eq!(
        manager.prepare(&running).await.unwrap_err().kind(),
        &ErrorKind::Unsupported
    );
}

#[tokio::test]
async fn reaping_times_out_active_transactions() {
    let (manager, _) = setup(MemMetaStore::new());
    let running = manager.begin(request(None)).await.unwrap();
    let prepared = manager.begin(request(None)).await.unwrap();
    mark_prepared(&manager, &prepared).await;
    let deadline = running.deadline_ms();
    assert_eq!(manager.reap_expired(timestamp(deadline)).await.unwrap(), 0);
    assert_eq!(
        manager.reap_expired(timestamp(deadline + 1)).await.unwrap(),
        2
    );
    for handle in [running, prepared] {
        let info = manager.get(handle.txn()).await.unwrap().unwrap();
        assert_eq!(info.state, TxnState::Aborted);
        assert_eq!(info.reason.as_deref(), Some("timeout"));
        assert_eq!(info.finish_ms, Some(deadline + 1));
    }
    assert_eq!(manager.oldest_active_start().await.unwrap(), None);
}

#[tokio::test]
async fn reaping_terminal_records_preserves_reused_label() {
    let (manager, clock) = setup(MemMetaStore::new());
    let unlabeled = manager.begin(request(None)).await.unwrap();
    assert!(applied(commit(&manager, &unlabeled).await));
    let old = manager.begin(request(Some("reuse"))).await.unwrap();
    let retained = manager.begin(request(Some("delete"))).await.unwrap();
    cancel(&manager, &old).await.unwrap();
    assert!(applied(commit(&manager, &retained).await));
    assert_eq!(
        manager
            .reap_expired(timestamp(START + UNLABELED_KEEP_MS))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        manager
            .reap_expired(timestamp(START + UNLABELED_KEEP_MS + 1))
            .await
            .unwrap(),
        1
    );
    assert!(manager.get(unlabeled.txn()).await.unwrap().is_none());
    assert!(manager.get(old.txn()).await.unwrap().is_some());
    assert!(manager.by_label(DB, "delete").await.unwrap().is_some());

    let later = START + LABELED_KEEP_MS + 1;
    clock.store(later, Ordering::Relaxed);
    let replacement = manager.begin(request(Some("reuse"))).await.unwrap();
    assert_eq!(manager.reap_expired(timestamp(later)).await.unwrap(), 2);
    assert_eq!(manager.reap_expired(timestamp(later)).await.unwrap(), 0);
    for handle in [old, retained] {
        assert!(manager.get(handle.txn()).await.unwrap().is_none());
        assert!(
            manager
                .read(&exp_key(START + LABELED_KEEP_MS, handle.txn()))
                .await
                .unwrap()
                .is_none()
        );
    }
    assert!(manager.by_label(DB, "delete").await.unwrap().is_none());
    assert_eq!(
        manager.by_label(DB, "reuse").await.unwrap().unwrap().txn_id,
        replacement.txn()
    );
}

#[tokio::test]
async fn lookups_convert_records_to_txn_info() {
    let (manager, _) = setup(MemMetaStore::new());
    assert_eq!(
        manager.begin(request(Some(""))).await.unwrap_err().kind(),
        &ErrorKind::InvalidArgument
    );
    let handle = manager.begin(request(None)).await.unwrap();
    assert_eq!(handle.txn(), TxnId(1));
    assert_eq!(handle.deadline_ms(), START + 10_000);
    assert_eq!(
        manager.read(&txn_key(handle.txn())).await.unwrap().as_ref(),
        Some(handle.prepare_bytes())
    );
    assert_eq!(
        manager.get(handle.txn()).await.unwrap().unwrap(),
        TxnInfo {
            txn_id: handle.txn(),
            db_id: DB,
            tables: vec![TABLE],
            label: None,
            kind: TxnKind::Insert,
            state: TxnState::Prepare,
            owner: OWNER,
            start_ms: START,
            deadline_ms: START + 10_000,
            finish_ms: None,
            committed: Vec::new(),
            reason: None,
            ext: vec![0, 255],
        }
    );
    let labeled = manager.begin(request(Some("雪/load"))).await.unwrap();
    let info = manager.by_label(DB, "雪/load").await.unwrap().unwrap();
    assert_eq!(info.label.as_deref(), Some("雪/load"));
    assert_eq!(manager.get(labeled.txn()).await.unwrap(), Some(info));
    assert_eq!(
        manager.by_label(DbId(DB.0 + 1), "雪/load").await.unwrap(),
        None
    );
    assert_eq!(manager.get(TxnId(99)).await.unwrap(), None);
}

#[tokio::test]
async fn lifecycle_batches_fit_seven_operations_across_pages() {
    let store = MemMetaStore::new()
        .with_limits(MetaLimits {
            max_batch_ops: 7,
            ..MetaLimits::phase0()
        })
        .unwrap();
    let (manager, clock) = setup(store);
    let old = manager.begin(request(Some("reuse"))).await.unwrap();
    cancel(&manager, &old).await.unwrap();
    let new = manager.begin(request(Some("reuse"))).await.unwrap();
    assert!(applied(commit(&manager, &new).await));
    for _ in 0..=PAGE_SIZE {
        manager.begin(request(None)).await.unwrap();
    }
    assert_eq!(
        manager.recover_on_startup().await.unwrap(),
        PAGE_SIZE as u64 + 1
    );
    let later = START + LABELED_KEEP_MS + 1;
    clock.store(later, Ordering::Relaxed);
    assert_eq!(
        manager.reap_expired(timestamp(later)).await.unwrap(),
        PAGE_SIZE as u64 + 3
    );
    assert_eq!(manager.by_label(DB, "reuse").await.unwrap(), None);
}

#[tokio::test]
async fn begin_reserves_two_ops_for_full_table_head_commit() {
    for max_batch_ops in [6, 7] {
        let (manager, _) = setup(
            MemMetaStore::new()
                .with_limits(MetaLimits {
                    max_batch_ops,
                    ..MetaLimits::phase0()
                })
                .unwrap(),
        );
        let result = manager.begin(request(Some("load"))).await;
        if max_batch_ops == 6 {
            assert_eq!(result.unwrap_err().kind(), &ErrorKind::InvalidArgument);
            assert!(manager.by_label(DB, "load").await.unwrap().is_none());
            assert!(manager.get(TxnId(1)).await.unwrap().is_none());
            assert!(manager.oldest_active_start().await.unwrap().is_none());
            continue;
        }

        let handle = result.unwrap();
        let key = table_head_key(TABLE);
        let old = Bytes::from_static(
            br#"{"format_version":1,"version":0,"snapshot_path":"snapshot/0.json","data_epoch":0}"#,
        );
        let new = Bytes::from_static(
            br#"{"format_version":1,"version":1,"snapshot_path":"snapshot/1.json","data_epoch":0}"#,
        );
        manager
            .store
            .write_batch(vec![MetaOp::Put {
                key: key.clone(),
                value: old.clone(),
            }])
            .await
            .unwrap();
        let mut batch = vec![
            MetaOp::Expect {
                key: key.clone(),
                expected: Some(old),
            },
            MetaOp::Put {
                key: key.clone(),
                value: new.clone(),
            },
        ];
        batch.extend(ops(manager.commit_extras(&handle)));
        assert_eq!(batch.len(), max_batch_ops);
        assert!(applied(manager.store.write_batch(batch).await.unwrap()));
        assert_eq!(manager.read(&key).await.unwrap(), Some(new));
        assert_eq!(
            manager.get(handle.txn()).await.unwrap().unwrap().state,
            TxnState::Visible
        );
    }
}

#[tokio::test]
async fn begin_checks_aborted_label_reuse_at_exact_byte_limit() {
    let req = request(Some("reuse"));
    let key = label_key(DB, "reuse");
    let (reference, _) = setup(MemMetaStore::new());
    let first = reference.begin(req.clone()).await.unwrap();
    cancel(&reference, &first).await.unwrap();
    let (_, aborted) = reference.read_txn(first.txn()).await.unwrap().unwrap();
    let second = reference.begin(req.clone()).await.unwrap();
    let new_label = reference.read(&key).await.unwrap().unwrap();
    // JSON whitespace makes the old label's raw bytes larger than its encoding.
    let mut old_label = encode_label_record(&LabelRecord::new(first.txn())).unwrap();
    old_label.extend([b' '; 1024]);
    let reuse_bytes = 2 * key.as_slice().len()
        + txn_key(first.txn()).as_slice().len()
        + txn_key(second.txn()).as_slice().len()
        + run_key(START, second.txn()).as_slice().len()
        + old_label.len()
        + aborted.len()
        + new_label.len()
        + second.prepare_bytes().len();

    for max_batch_bytes in [reuse_bytes - 1, reuse_bytes] {
        let (manager, _) = setup(
            MemMetaStore::new()
                .with_limits(MetaLimits {
                    max_batch_bytes,
                    ..MetaLimits::phase0()
                })
                .unwrap(),
        );
        let first = manager.begin(req.clone()).await.unwrap();
        cancel(&manager, &first).await.unwrap();
        let old_label = Bytes::copy_from_slice(&old_label);
        manager
            .store
            .write_batch(vec![MetaOp::Put {
                key: key.clone(),
                value: old_label.clone(),
            }])
            .await
            .unwrap();
        let result = manager.begin(req.clone()).await;
        if max_batch_bytes < reuse_bytes {
            let error = result.unwrap_err();
            assert_eq!(error.kind(), &ErrorKind::InvalidArgument);
            assert!(
                error
                    .message()
                    .starts_with("begin batch exceeds store limits:")
            );
            assert_eq!(manager.read(&key).await.unwrap(), Some(old_label));
            assert_eq!(
                manager.read(&txn_key(first.txn())).await.unwrap(),
                Some(aborted.clone())
            );
            assert!(manager.get(second.txn()).await.unwrap().is_none());
            assert!(manager.oldest_active_start().await.unwrap().is_none());
        } else {
            let handle = result.unwrap();
            assert_eq!(handle.txn(), second.txn());
            assert_eq!(manager.read(&key).await.unwrap(), Some(new_label.clone()));
            assert!(applied(commit(&manager, &handle).await));
        }
    }
}

// Use a fresh store for each boundary case so the transaction ID has the same
// encoded width as the reference record.
async fn boundary_sizes(req: BeginTxn) -> (usize, usize, usize) {
    let (manager, _) = setup(MemMetaStore::new());
    let handle = manager.begin(req).await.unwrap();
    let mut record = decode_txn_record(handle.prepare_bytes()).unwrap();
    record.state = TxnState::Aborted;
    record.finish_ms = u64::MAX;
    record.reason = "0123456789abcdef".into();
    let prepare = handle.prepare_bytes().len();
    let aborted = encode_txn_record(&record).unwrap().len();
    let keys = 2 * txn_key(handle.txn()).as_slice().len()
        + run_key(START, handle.txn()).as_slice().len()
        + exp_key(u64::MAX, handle.txn()).as_slice().len();
    (prepare, aborted, prepare + aborted + keys)
}

#[tokio::test]
async fn begin_rejects_prepare_that_leaves_no_terminal_space() {
    let mut req = request(Some("load"));
    req.ext = vec![0xff; 256].into();
    let (prepare, _, _) = boundary_sizes(req.clone()).await;
    let store = MemMetaStore::new()
        .with_limits(MetaLimits {
            max_value_bytes: prepare,
            ..MetaLimits::phase0()
        })
        .unwrap();
    let (manager, _) = setup(store);
    assert_eq!(
        manager.begin(req).await.unwrap_err().kind(),
        &ErrorKind::InvalidArgument
    );
    assert!(manager.by_label(DB, "load").await.unwrap().is_none());
    assert!(manager.get(TxnId(1)).await.unwrap().is_none());
    assert!(manager.oldest_active_start().await.unwrap().is_none());
}

#[tokio::test]
async fn begin_rejects_abort_batch_one_byte_over_limit() {
    let req = request(None);
    let (_, _, batch) = boundary_sizes(req.clone()).await;
    for limits in [
        MetaLimits {
            max_batch_bytes: batch - 1,
            ..MetaLimits::phase0()
        },
        MetaLimits {
            max_batch_ops: 3,
            ..MetaLimits::phase0()
        },
    ] {
        let (manager, _) = setup(MemMetaStore::new().with_limits(limits).unwrap());
        assert_eq!(
            manager.begin(req.clone()).await.unwrap_err().kind(),
            &ErrorKind::InvalidArgument
        );
        assert!(manager.get(TxnId(1)).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn terminal_paths_fit_reserved_value_and_batch_boundaries() {
    let mut labeled = request(Some("load"));
    labeled.ext = vec![0xff; 256].into();
    let unlabeled = request(None);
    let (_, value, _) = boundary_sizes(labeled.clone()).await;
    let (reference, clock) = setup(MemMetaStore::new());
    let handle = reference.begin(unlabeled.clone()).await.unwrap();
    clock.store(u64::MAX, Ordering::Relaxed);
    let extras = reference.commit_extras(&handle);
    let commit_bytes = handle.prepare_bytes().len()
        + extras
            .writes
            .iter()
            .map(|write| match write {
                MetaWrite::Put { key, value } => key.as_slice().len() + value.len(),
                MetaWrite::Delete { key } => key.as_slice().len(),
            })
            .sum::<usize>()
        + txn_key(handle.txn()).as_slice().len()
        + 2 * (table_head_key(TABLE).as_slice().len() + TABLE_HEAD_VALUE_BUDGET);
    let (manager, _) = setup(
        MemMetaStore::new()
            .with_limits(MetaLimits {
                max_batch_bytes: commit_bytes - 1,
                ..MetaLimits::phase0()
            })
            .unwrap(),
    );
    assert_eq!(
        manager.begin(unlabeled.clone()).await.unwrap_err().kind(),
        &ErrorKind::InvalidArgument
    );
    for (req, limits) in [
        (
            labeled,
            MetaLimits {
                max_value_bytes: value,
                ..MetaLimits::phase0()
            },
        ),
        (
            unlabeled,
            MetaLimits {
                max_batch_bytes: commit_bytes,
                ..MetaLimits::phase0()
            },
        ),
    ] {
        for (action, state, reason) in [
            ("abort", TxnState::Aborted, Some("0123456789abcdef")),
            ("commit", TxnState::Visible, None),
            ("reap", TxnState::Aborted, Some("timeout")),
            ("recover", TxnState::Aborted, Some("server restarted")),
        ] {
            let (manager, clock) = setup(MemMetaStore::new().with_limits(limits).unwrap());
            let handle = manager.begin(req.clone()).await.unwrap();
            clock.store(u64::MAX, Ordering::Relaxed);
            match action {
                "abort" => manager
                    .abort(
                        handle.clone(),
                        AbortReason {
                            message: reason.unwrap().into(),
                        },
                    )
                    .await
                    .unwrap(),
                "commit" => assert!(applied(commit(&manager, &handle).await)),
                "reap" => assert_eq!(manager.reap_expired(timestamp(u64::MAX)).await.unwrap(), 1),
                "recover" => assert_eq!(manager.recover_on_startup().await.unwrap(), 1),
                _ => unreachable!(),
            }
            let info = manager.get(handle.txn()).await.unwrap().unwrap();
            assert_eq!(info.state, state);
            assert_eq!(info.reason.as_deref(), reason);
            assert_eq!(info.finish_ms, Some(u64::MAX));
            assert!(manager.oldest_active_start().await.unwrap().is_none());
        }
    }
}

#[tokio::test]
async fn abort_replaces_oversized_json_reason_and_releases_label() {
    let req = request(Some("load"));
    let (_, value, _) = boundary_sizes(req.clone()).await;
    for message in ["雪".repeat(100), "\0".repeat(3)] {
        let (manager, _) = setup(
            MemMetaStore::new()
                .with_limits(MetaLimits {
                    max_value_bytes: value,
                    ..MetaLimits::phase0()
                })
                .unwrap(),
        );
        let handle = manager.begin(req.clone()).await.unwrap();
        manager
            .abort(handle, AbortReason { message })
            .await
            .unwrap();
        let info = manager.by_label(DB, "load").await.unwrap().unwrap();
        assert_eq!(info.reason.as_deref(), Some("reason too long"));
        assert_eq!(
            manager
                .reap_expired(timestamp(START + LABELED_KEEP_MS + 1))
                .await
                .unwrap(),
            1
        );
        assert!(manager.begin(req.clone()).await.is_ok());
    }
}

#[test]
fn transaction_keys_use_ordered_fixed_width_segments() {
    assert_eq!(
        txn_key(TxnId(0x102)).as_slice(),
        b"x/txn/\0\0\0\0\0\0\x01\x02"
    );
    assert_eq!(
        label_key(DbId(0x102), "雪/load").as_slice(),
        b"x/lbl/\0\0\0\0\0\0\x01\x02/\xe9\x9b\xaa/load"
    );
    for make_key in [run_key, exp_key] {
        assert!(make_key(255, TxnId(u64::MAX)).0 < make_key(256, TxnId(1)).0);
        assert!(make_key(256, TxnId(255)).0 < make_key(256, TxnId(256)).0);
    }
    assert_eq!(
        run_key(47, TxnId(0x2f)).as_slice(),
        b"x/run/\0\0\0\0\0\0\0//\0\0\0\0\0\0\0/"
    );
    assert_eq!(
        indexed_txn(&run_key(47, TxnId(0x2f)), RUN_PREFIX).unwrap(),
        TxnId(0x2f)
    );
}

/// Counts metadata reads and records each `write_batch` so tests can show that
/// conflict classification does not reload a job, and that a terminal `ext`
/// rides in the same batch as the state change.
struct ReadLog {
    inner: MemMetaStore,
    gets: AtomicU64,
    lists: AtomicU64,
    many: AtomicU64,
    written: Mutex<Vec<Vec<MetaOp>>>,
}

impl ReadLog {
    fn new() -> Self {
        Self {
            inner: MemMetaStore::new(),
            gets: AtomicU64::new(0),
            lists: AtomicU64::new(0),
            many: AtomicU64::new(0),
            written: Mutex::new(Vec::new()),
        }
    }

    fn reset(&self) {
        self.gets.store(0, Ordering::Relaxed);
        self.lists.store(0, Ordering::Relaxed);
        self.many.store(0, Ordering::Relaxed);
        self.written.lock().unwrap().clear();
    }

    fn reads(&self) -> u64 {
        self.gets.load(Ordering::Relaxed)
            + self.lists.load(Ordering::Relaxed)
            + self.many.load(Ordering::Relaxed)
    }

    fn batches(&self) -> Vec<Vec<MetaOp>> {
        self.written.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl MetaStore for ReadLog {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> crate::MetaResult<Option<Bytes>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.inner.get(key, opt).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<crate::ListCursor>,
        opt: ReadOptions,
    ) -> crate::MetaResult<crate::ListPage> {
        self.lists.fetch_add(1, Ordering::Relaxed);
        self.inner.list(range, limit, cursor, opt).await
    }

    async fn write_batch(&self, ops: Vec<MetaOp>) -> crate::MetaResult<BatchOutcome> {
        self.written.lock().unwrap().push(ops.clone());
        self.inner.write_batch(ops).await
    }

    async fn next_id(&self, seq: IdSequence, n: u64) -> crate::MetaResult<std::ops::Range<u64>> {
        self.inner.next_id(seq, n).await
    }

    fn limits(&self) -> crate::MetaLimits {
        self.inner.limits()
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> crate::MetaResult<(crate::Revision, Vec<Option<Bytes>>)> {
        self.many.fetch_add(1, Ordering::Relaxed);
        self.inner.get_many(keys, opt).await
    }

    async fn lease_grant(&self, ttl: Duration) -> crate::MetaResult<crate::LeaseInfo> {
        self.inner.lease_grant(ttl).await
    }

    async fn lease_keep_alive(&self, id: crate::LeaseId) -> crate::MetaResult<crate::LeaseInfo> {
        self.inner.lease_keep_alive(id).await
    }

    async fn lease_revoke(&self, id: crate::LeaseId) -> crate::MetaResult<()> {
        self.inner.lease_revoke(id).await
    }

    async fn watch(
        &self,
        range: KeyRange,
        start: crate::WatchStart,
    ) -> crate::MetaResult<crate::WatchStream> {
        self.inner.watch(range, start).await
    }
}

fn recorded() -> (MetaTxnManager<ReadLog>, Arc<ReadLog>, Arc<AtomicU64>) {
    let store = Arc::new(ReadLog::new());
    let clock = Arc::new(AtomicU64::new(START));
    let now = Arc::clone(&clock);
    (
        MetaTxnManager::new(
            Arc::clone(&store),
            OWNER,
            Arc::new(move || now.load(Ordering::Relaxed)),
            Duration::from_secs(10),
        ),
        store,
        clock,
    )
}

fn write_bytes(writes: &[MetaWrite], txn: TxnId) -> &Bytes {
    let key = txn_key(txn);
    writes
        .iter()
        .find_map(|write| match write {
            MetaWrite::Put {
                key: put_key,
                value,
            } if put_key == &key => Some(value),
            _ => None,
        })
        .expect("transaction put")
}

fn batch_txn_put(ops: &[MetaOp], txn: TxnId) -> Bytes {
    let key = txn_key(txn);
    ops.iter()
        .find_map(|op| match op {
            MetaOp::Put {
                key: put_key,
                value,
            } if put_key == &key => Some(value.clone()),
            _ => None,
        })
        .expect("transaction put")
}

#[tokio::test]
async fn stream_load_begin_reports_existing_state() {
    let (manager, _) = setup(MemMetaStore::new());
    let running = manager
        .begin(stream_load("running", INITIAL_EXT))
        .await
        .unwrap();
    let info = manager.get(running.txn()).await.unwrap().unwrap();
    assert_eq!(info.kind, TxnKind::StreamLoad);
    assert_eq!(info.state, TxnState::Prepare);
    assert_eq!(info.label.as_deref(), Some("running"));
    assert_eq!(info.ext, INITIAL_EXT);
    assert_eq!(
        manager
            .by_label(DB, "running")
            .await
            .unwrap()
            .unwrap()
            .txn_id,
        running.txn()
    );

    let error = manager
        .begin(stream_load("running", FINAL_EXT))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        Error::label_already_exists(DB, "running", running.txn(), TxnState::Prepare)
    );
    assert!(!matches!(
        error.kind(),
        ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey)
    ));

    let visible = manager
        .begin(stream_load("visible", INITIAL_EXT))
        .await
        .unwrap();
    assert!(applied(commit(&manager, &visible).await));
    let error = manager
        .begin(stream_load("visible", INITIAL_EXT))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        Error::label_already_exists(DB, "visible", visible.txn(), TxnState::Visible)
    );

    let prepared = manager
        .begin(stream_load("prepared", INITIAL_EXT))
        .await
        .unwrap();
    mark_prepared(&manager, &prepared).await;
    let error = manager
        .begin(stream_load("prepared", INITIAL_EXT))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        Error::label_already_exists(DB, "prepared", prepared.txn(), TxnState::Prepared)
    );
    assert_eq!(
        manager.prepare(&prepared).await.unwrap_err().kind(),
        &ErrorKind::Unsupported
    );

    let aborted = manager
        .begin(stream_load("again", INITIAL_EXT))
        .await
        .unwrap();
    cancel(&manager, &aborted).await.unwrap();
    let reused = manager
        .begin(stream_load("again", FINAL_EXT))
        .await
        .unwrap();
    assert_ne!(aborted.txn(), reused.txn());
    let info = manager.by_label(DB, "again").await.unwrap().unwrap();
    assert_eq!(info.txn_id, reused.txn());
    assert_eq!(info.state, TxnState::Prepare);
    assert_eq!(info.ext, FINAL_EXT);
    assert_eq!(
        manager.get(aborted.txn()).await.unwrap().unwrap().state,
        TxnState::Aborted
    );
}

#[tokio::test]
async fn commit_label_taken_does_not_read_job_status() {
    let (manager, log, _) = recorded();
    let occupier = manager
        .begin(stream_load("owner", INITIAL_EXT))
        .await
        .unwrap();
    assert!(applied(commit(&manager, &occupier).await));
    let holder = manager
        .begin(stream_load("load", INITIAL_EXT))
        .await
        .unwrap();
    let stolen_key = label_key(DB, "load");
    let stolen_value = Bytes::from(encode_label_record(&LabelRecord::new(occupier.txn())).unwrap());
    assert!(applied(
        manager
            .apply(vec![MetaOp::Put {
                key: stolen_key.clone(),
                value: stolen_value.clone(),
            }])
            .await
            .unwrap()
    ));

    let outcome = commit(&manager, &holder).await;
    assert_eq!(
        outcome,
        BatchOutcome::Conflict {
            key: stolen_key.clone(),
            actual: Some(stolen_value.clone()),
        }
    );
    let BatchOutcome::Conflict { key, actual } = outcome else {
        unreachable!("matched above");
    };
    log.reset();
    let conflict = manager.classify_conflict(&holder, &key, actual.as_ref());
    assert_eq!(conflict, TxnConflict::LabelTaken);
    assert!(matches!(conflict, TxnConflict::LabelTaken));
    let missing = Bytes::from(encode_label_record(&LabelRecord::new(TxnId(u64::MAX))).unwrap());
    assert_eq!(
        manager.classify_conflict(&holder, &stolen_key, Some(&missing)),
        TxnConflict::LabelTaken
    );
    assert_eq!(
        manager.classify_conflict(&holder, &stolen_key, None),
        TxnConflict::Unclassified
    );
    let own = Bytes::from(encode_label_record(&LabelRecord::new(holder.txn())).unwrap());
    assert_eq!(
        manager.classify_conflict(&holder, &stolen_key, Some(&own)),
        TxnConflict::Unclassified
    );
    assert_eq!(log.reads(), 0);
    assert!(log.batches().is_empty());

    let label = decode_label_record(&stolen_value).unwrap();
    assert_eq!(label.txn_id, occupier.txn());
    assert_eq!(
        manager.get(occupier.txn()).await.unwrap().unwrap().state,
        TxnState::Visible
    );
}

#[tokio::test]
async fn commit_extras_with_ext_publishes_final_ext_with_visible() {
    let (manager, log, clock) = recorded();
    let handle = manager
        .begin(stream_load("load", INITIAL_EXT))
        .await
        .unwrap();
    let info = manager.get(handle.txn()).await.unwrap().unwrap();
    assert_eq!(info.kind, TxnKind::StreamLoad);
    assert_eq!(info.state, TxnState::Prepare);
    assert_eq!(info.ext, INITIAL_EXT);

    clock.store(START + 7, Ordering::Relaxed);
    log.reset();
    let unchanged = manager.commit_extras(&handle);
    let same = manager
        .commit_extras_with_ext(&handle, Bytes::copy_from_slice(INITIAL_EXT))
        .unwrap();
    let replaced = manager
        .commit_extras_with_ext(&handle, Bytes::copy_from_slice(FINAL_EXT))
        .unwrap();
    assert!(log.batches().is_empty());
    assert_eq!(log.reads(), 0);
    assert_eq!(same, unchanged);
    assert_eq!(replaced.expects, unchanged.expects);
    assert_eq!(replaced.writes.len(), 3);

    let txn = handle.txn();
    let plain = decode_txn_record(write_bytes(&unchanged.writes, txn)).unwrap();
    let updated = decode_txn_record(write_bytes(&replaced.writes, txn)).unwrap();
    assert_eq!(plain.state, TxnState::Visible);
    assert_eq!(plain.ext, INITIAL_EXT);
    assert_eq!(plain.finish_ms, START + 7);
    assert_eq!(updated.state, TxnState::Visible);
    assert_eq!(updated.ext, FINAL_EXT);
    assert_eq!(updated.finish_ms, plain.finish_ms);
    assert_eq!(replaced.writes[1], unchanged.writes[1]);
    assert_eq!(replaced.writes[2], unchanged.writes[2]);
    assert_eq!(
        &replaced.expects[0],
        &MetaExpect {
            key: label_key(DB, "load"),
            expected: Some(encode_label_record(&LabelRecord::new(txn)).unwrap().into()),
        }
    );

    log.reset();
    assert!(applied(
        manager.store.write_batch(ops(replaced)).await.unwrap()
    ));
    assert_eq!(log.batches().len(), 1);
    let published = decode_txn_record(&batch_txn_put(&log.batches()[0], txn)).unwrap();
    assert_eq!(published.state, TxnState::Visible);
    assert_eq!(published.ext, FINAL_EXT);
    let info = manager.get(txn).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Visible);
    assert_eq!(info.ext, FINAL_EXT);
    manager.on_committed(
        handle,
        &CommittedVersion {
            table: TABLE,
            version: Version(1),
            snapshot_path: "snapshot/example".into(),
        },
    );
    assert_eq!(
        manager.get(txn).await.unwrap().unwrap().ext,
        FINAL_EXT.to_vec()
    );
}

#[tokio::test]
async fn abort_with_ext_writes_final_ext_in_the_aborted_batch() {
    let (manager, log, _) = recorded();
    let kept = manager
        .begin(stream_load("kept", INITIAL_EXT))
        .await
        .unwrap();
    cancel(&manager, &kept).await.unwrap();
    let kept_info = manager.get(kept.txn()).await.unwrap().unwrap();
    assert_eq!(kept_info.state, TxnState::Aborted);
    assert_eq!(kept_info.ext, INITIAL_EXT);

    let handle = manager
        .begin(stream_load("load", INITIAL_EXT))
        .await
        .unwrap();
    log.reset();
    manager
        .abort_with_ext(
            handle.clone(),
            AbortReason {
                message: "cancelled".into(),
            },
            Bytes::copy_from_slice(FINAL_EXT),
        )
        .await
        .unwrap();
    let batches = log.batches();
    assert_eq!(batches.len(), 1);
    let ops = &batches[0];
    assert_eq!(ops.len(), 4);
    assert!(ops.iter().any(|op| matches!(
        op,
        MetaOp::Expect {
            key,
            expected: Some(raw)
        } if key == &txn_key(handle.txn()) && raw == handle.prepare_bytes()
    )));
    let record = decode_txn_record(&batch_txn_put(ops, handle.txn())).unwrap();
    assert_eq!(record.state, TxnState::Aborted);
    assert_eq!(record.reason, "cancelled");
    assert_eq!(record.ext, FINAL_EXT);
    let info = manager.by_label(DB, "load").await.unwrap().unwrap();
    assert_eq!(info.txn_id, handle.txn());
    assert_eq!(info.state, TxnState::Aborted);
    assert_eq!(info.ext, FINAL_EXT);

    let txn = handle.txn();
    log.reset();
    manager
        .abort_with_ext(
            handle,
            AbortReason {
                message: "again".into(),
            },
            Bytes::from_static(br#"{"loaded_rows":9}"#),
        )
        .await
        .unwrap();
    let info = manager.get(txn).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Aborted);
    assert_eq!(info.reason.as_deref(), Some("cancelled"));
    assert_eq!(info.ext, FINAL_EXT);
}

#[tokio::test]
async fn empty_ext_clears_begin_bytes() {
    let (manager, _) = setup(MemMetaStore::new());
    let visible = manager
        .begin(stream_load("visible", INITIAL_EXT))
        .await
        .unwrap();
    let extras = manager
        .commit_extras_with_ext(&visible, Bytes::new())
        .unwrap();
    let record = decode_txn_record(write_bytes(&extras.writes, visible.txn())).unwrap();
    assert_eq!(record.state, TxnState::Visible);
    assert!(record.ext.is_empty());
    assert!(applied(
        manager.store.write_batch(ops(extras)).await.unwrap()
    ));
    assert!(
        manager
            .get(visible.txn())
            .await
            .unwrap()
            .unwrap()
            .ext
            .is_empty()
    );

    let aborted = manager
        .begin(stream_load("aborted", INITIAL_EXT))
        .await
        .unwrap();
    manager
        .abort_with_ext(
            aborted.clone(),
            AbortReason {
                message: "cancelled".into(),
            },
            Bytes::new(),
        )
        .await
        .unwrap();
    let info = manager.get(aborted.txn()).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Aborted);
    assert!(info.ext.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_final_ext_keeps_one_complete_value() {
    let (manager, _) = setup(MemMetaStore::new());
    let manager = Arc::new(manager);
    let left = Bytes::from_static(br#"{"loaded_rows":1}"#);
    let right = Bytes::from_static(br#"{"loaded_rows":2,"note":"other"}"#);

    let committing = manager
        .begin(stream_load("commit", INITIAL_EXT))
        .await
        .unwrap();
    let left_ops = ops(manager
        .commit_extras_with_ext(&committing, left.clone())
        .unwrap());
    let right_ops = ops(manager
        .commit_extras_with_ext(&committing, right.clone())
        .unwrap());
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let publish = |ops: Vec<MetaOp>| {
        let manager = Arc::clone(&manager);
        let gate = Arc::clone(&gate);
        tokio::spawn(async move {
            gate.wait().await;
            manager.store.write_batch(ops).await.unwrap()
        })
    };
    let (first, second) = tokio::join!(publish(left_ops), publish(right_ops));
    let (first, second) = (first.unwrap(), second.unwrap());
    assert!(applied(first) ^ applied(second));
    let committed = manager.get(committing.txn()).await.unwrap().unwrap().ext;
    assert!(committed.as_slice() == left.as_ref() || committed.as_slice() == right.as_ref());

    let aborting = manager
        .begin(stream_load("abort", INITIAL_EXT))
        .await
        .unwrap();
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let abort_one = |ext: Bytes| {
        let manager = Arc::clone(&manager);
        let gate = Arc::clone(&gate);
        let handle = aborting.clone();
        tokio::spawn(async move {
            gate.wait().await;
            manager
                .abort_with_ext(
                    handle,
                    AbortReason {
                        message: "cancelled".into(),
                    },
                    ext,
                )
                .await
                .unwrap();
        })
    };
    let (first, second) = tokio::join!(abort_one(left.clone()), abort_one(right.clone()));
    first.unwrap();
    second.unwrap();
    let aborted = manager.get(aborting.txn()).await.unwrap().unwrap();
    assert_eq!(aborted.state, TxnState::Aborted);
    assert!(aborted.ext.as_slice() == left.as_ref() || aborted.ext.as_slice() == right.as_ref());
}

#[tokio::test]
async fn abort_with_ext_over_limit_rejects_prepare_and_accepts_aborted() {
    let initial = Bytes::from_static(b"{}");
    // Small records fit in 1024 bytes. The replacement below does not, so the
    // size check fails before the PREPARE expectation.
    let huge = Bytes::from(vec![b'y'; 2048]);
    let (manager, _) = setup(
        MemMetaStore::new()
            .with_limits(MetaLimits {
                max_value_bytes: 1024,
                ..MetaLimits::phase0()
            })
            .unwrap(),
    );
    let reason = AbortReason {
        message: "cancelled".into(),
    };

    let open = manager.begin(stream_load("open", &initial)).await.unwrap();
    let error = manager
        .abort_with_ext(open.clone(), reason.clone(), huge.clone())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::InvalidArgument);
    assert!(error.message().contains("exceeds"));
    let info = manager.get(open.txn()).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Prepare);
    assert_eq!(info.ext, initial);

    let fitted = Bytes::from_static(br#"{"done":1}"#);
    manager
        .abort_with_ext(open.clone(), reason.clone(), fitted.clone())
        .await
        .unwrap();
    let info = manager.get(open.txn()).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Aborted);
    assert_eq!(info.ext, fitted);
    manager
        .abort_with_ext(open.clone(), reason.clone(), huge.clone())
        .await
        .unwrap();
    let info = manager.get(open.txn()).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Aborted);
    assert_eq!(info.ext, fitted);

    let visible = manager
        .begin(stream_load("visible", &initial))
        .await
        .unwrap();
    assert!(applied(commit(&manager, &visible).await));
    let error = manager
        .abort_with_ext(visible.clone(), reason, huge)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Conflict);
    assert!(error.message().contains("VISIBLE"));
    assert_eq!(
        manager.get(visible.txn()).await.unwrap().unwrap().ext,
        initial
    );
}

/// After an oversized `write_batch` fails, and before `oversize_abort` reads
/// the transaction, applies one caller-supplied batch on the inner store.
struct OversizeGate {
    inner: MemMetaStore,
    after_too_large: Mutex<Option<Vec<MetaOp>>>,
}

impl OversizeGate {
    fn new(inner: MemMetaStore) -> Self {
        Self {
            inner,
            after_too_large: Mutex::new(None),
        }
    }

    fn arm(&self, ops: Vec<MetaOp>) {
        *self.after_too_large.lock().unwrap() = Some(ops);
    }
}

#[async_trait::async_trait]
impl MetaStore for OversizeGate {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> crate::MetaResult<Option<Bytes>> {
        self.inner.get(key, opt).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<crate::ListCursor>,
        opt: ReadOptions,
    ) -> crate::MetaResult<crate::ListPage> {
        self.inner.list(range, limit, cursor, opt).await
    }

    async fn write_batch(&self, ops: Vec<MetaOp>) -> crate::MetaResult<BatchOutcome> {
        let result = self.inner.write_batch(ops).await;
        let injected = {
            let mut slot = self.after_too_large.lock().unwrap();
            if matches!(result, Err(crate::MetaError::TooLarge { .. })) {
                slot.take()
            } else {
                None
            }
        };
        if let Some(ops) = injected {
            self.inner
                .write_batch(ops)
                .await
                .expect("interleaved transaction write");
        }
        result
    }

    async fn next_id(&self, seq: IdSequence, n: u64) -> crate::MetaResult<std::ops::Range<u64>> {
        self.inner.next_id(seq, n).await
    }

    fn limits(&self) -> crate::MetaLimits {
        self.inner.limits()
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> crate::MetaResult<(crate::Revision, Vec<Option<Bytes>>)> {
        self.inner.get_many(keys, opt).await
    }

    async fn lease_grant(&self, ttl: Duration) -> crate::MetaResult<crate::LeaseInfo> {
        self.inner.lease_grant(ttl).await
    }

    async fn lease_keep_alive(&self, id: crate::LeaseId) -> crate::MetaResult<crate::LeaseInfo> {
        self.inner.lease_keep_alive(id).await
    }

    async fn lease_revoke(&self, id: crate::LeaseId) -> crate::MetaResult<()> {
        self.inner.lease_revoke(id).await
    }

    async fn watch(
        &self,
        range: KeyRange,
        start: crate::WatchStart,
    ) -> crate::MetaResult<crate::WatchStream> {
        self.inner.watch(range, start).await
    }
}

fn tight_store() -> MemMetaStore {
    MemMetaStore::new()
        .with_limits(MetaLimits {
            max_value_bytes: 1024,
            ..MetaLimits::phase0()
        })
        .unwrap()
}

/// The `None` arm is a control: no second write is armed, so the re-read still
/// sees PREPARE. `Some` arms one put of a small ext that is neither the begin
/// ext nor the oversized ext.
#[tokio::test]
async fn oversize_abort_with_ext_reread_sees_interleaved_state() {
    let initial = Bytes::from_static(br#"{"loaded_rows":0}"#);
    let raced_ext = Bytes::from_static(br#"{"racer":1}"#);
    let huge = Bytes::from(vec![b'y'; 2048]);
    assert_ne!(initial, raced_ext);
    assert_ne!(raced_ext.as_ref(), huge.as_ref());
    let reason = AbortReason {
        message: "cancelled".into(),
    };
    for raced in [Some(TxnState::Aborted), Some(TxnState::Visible), None] {
        let store = Arc::new(OversizeGate::new(tight_store()));
        let manager = MetaTxnManager::new(
            Arc::clone(&store),
            OWNER,
            Arc::new(|| START),
            Duration::from_secs(10),
        );
        let handle = manager.begin(stream_load("load", &initial)).await.unwrap();
        if let Some(state) = raced {
            let mut record = decode_txn_record(handle.prepare_bytes()).unwrap();
            record.state = state;
            record.finish_ms = START;
            record.ext = raced_ext.to_vec();
            if state == TxnState::Aborted {
                record.reason = "raced".into();
            }
            store.arm(vec![MetaOp::Put {
                key: txn_key(handle.txn()),
                value: encode_txn_record(&record).unwrap().into(),
            }]);
        }

        let result = manager
            .abort_with_ext(handle.clone(), reason.clone(), huge.clone())
            .await;
        let info = manager.get(handle.txn()).await.unwrap().unwrap();
        match raced {
            Some(TxnState::Aborted) => {
                result.expect("re-read of ABORTED is success");
                assert_eq!(info.state, TxnState::Aborted);
                assert_eq!(info.reason.as_deref(), Some("raced"));
                assert_eq!(info.ext, raced_ext);
            }
            Some(TxnState::Visible) => {
                let error = result.expect_err("re-read of VISIBLE is Conflict");
                assert_eq!(error.kind(), &ErrorKind::Conflict);
                assert!(!error.retryable());
                assert!(error.message().contains("VISIBLE"));
                assert_eq!(info.state, TxnState::Visible);
                assert_eq!(info.ext, raced_ext);
            }
            None => {
                let error = result.expect_err("PREPARE control stays InvalidArgument");
                assert_eq!(error.kind(), &ErrorKind::InvalidArgument);
                assert!(error.message().contains("exceeds"));
                assert_eq!(info.state, TxnState::Prepare);
                assert_eq!(info.ext, initial);
            }
            Some(state) => panic!("unexpected raced state {state}"),
        }
    }
}
