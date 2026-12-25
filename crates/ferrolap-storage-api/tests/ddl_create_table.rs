use std::collections::VecDeque;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
use tokio::sync::Notify;
use uuid::Uuid;

use ferrolap_catalog::{
    BatchOutcome, BucketScheme, CatalogStore, CommitExtras, DatabaseMeta, DatabaseState, Ddl,
    IdSequence, KeyRange, KeysType, LeaseId, LeaseInfo, ListCursor, ListPage, MemMetaStore,
    MetaCatalogStore, MetaError, MetaExpect, MetaKey, MetaLimits, MetaOp, MetaResult, MetaStore,
    MetaWrite, Orientation, OrphanTombstone, ReadOptions, Revision, StoredView, TableDefinition,
    TableMeta, TableName, ViewDefinition, ViewValidator, WatchStart, WatchStream, database_key,
    database_name_key, decode_table_drop, drop_table_key, encode_database_meta,
    encode_orphan_tombstone, orphan_table_key, table_head_key, table_key, table_name_key,
};
use ferrolap_common::{
    AlreadyExistsTarget, ColumnId, DbId, Error, ErrorKind, Result, TableId, Version,
};
use ferrolap_storage_api::{
    DdlExecutor, DdlOutcome, MemEngine, TableFormat, TableHead, check_create_age, decode_snapshot,
    decode_table_head, encode_table_head, initial_head_extras, prefix_from_snapshot_path,
};
use ferrolap_types::LogicalType;

const MAX_AGE: Duration = Duration::from_millis(10);

async fn drop_table_from_head(
    store: &dyn MetaStore,
    catalog: &dyn CatalogStore,
    db: DbId,
    table: TableId,
) -> Result<()> {
    let head_raw = store
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .map_err(|err| Error::internal(format!("could not read table head for DROP: {err}")))?
        .ok_or_else(|| Error::internal("missing table head for DROP"))?;
    let head = decode_table_head(&head_raw)?;
    let storage_prefix = prefix_from_snapshot_path(&head.snapshot_path)?;
    catalog.drop_table(db, table, &storage_prefix).await
}

async fn create_table_with_retry(
    catalog: &dyn CatalogStore,
    db: DbId,
    mut table_meta: impl FnMut(TableId) -> TableMeta,
    objects: &Arc<dyn ObjectStore>,
    mut now_ms: impl FnMut(&TableHead) -> u64,
) -> Result<TableId> {
    // One initial attempt plus at most three retries.
    const MAX_RETRIES: usize = 3;
    let mut retries = 0;
    loop {
        let id = catalog.allocate_table_id().await?;
        let meta = table_meta(id);
        let format = match meta.orientation {
            Orientation::Hybrid => MemEngine::hybrid(objects.clone()),
            _ => MemEngine::row(objects.clone()),
        };
        let head = format.create(&meta, objects.clone()).await?;
        let extras = initial_head_extras(id, &head)?;
        let result = match check_create_age(&head, now_ms(&head), MAX_AGE) {
            Ok(()) => catalog.create_table(db, meta, extras).await,
            Err(err) => Err(err),
        };
        match result {
            Ok(()) => return Ok(id),
            Err(err)
                if err.kind() == &ErrorKind::Conflict
                    && err.retryable()
                    && retries < MAX_RETRIES =>
            {
                retries += 1;
            }
            Err(err) => return Err(err),
        }
    }
}

// Derive a deterministic test clock from each generated snapshot's UUIDv7.
fn created_ms(head: &TableHead) -> u64 {
    let (_, file) = head.snapshot_path.rsplit_once('/').unwrap();
    let (_, id) = file.strip_suffix(".json").unwrap().split_once('_').unwrap();
    (id.parse::<Uuid>().unwrap().as_u128() >> 80) as u64
}

fn table(id: TableId, db: DbId, name: &str) -> TableMeta {
    let mut meta = TableMeta::primary_key_row(
        id,
        db,
        name,
        vec![ColumnId(1)],
        vec![ferrolap_catalog::ColumnMeta {
            id: ColumnId(1),
            name: "id".into(),
            logical_type: LogicalType::BigInt,
            nullable: false,
            comment: None,
        }],
    );
    meta.clustering_key = vec![ColumnId(1)];
    meta
}

async fn raw(store: &MemMetaStore, key: &MetaKey) -> Option<Bytes> {
    store
        .get(key.as_slice(), ReadOptions::default())
        .await
        .unwrap()
}

async fn assert_table_absent(store: &MemMetaStore, db: DbId, id: TableId, name: &str) {
    assert!(raw(store, &table_key(id)).await.is_none());
    assert!(raw(store, &table_head_key(id)).await.is_none());
    assert!(raw(store, &table_name_key(db, name)).await.is_none());
}

async fn setup() -> (Arc<MemMetaStore>, MetaCatalogStore<MemMetaStore>, DbId) {
    let store = Arc::new(MemMetaStore::new());
    let catalog = MetaCatalogStore::new(store.clone());
    let db = catalog.create_database("Db").await.unwrap();
    (store, catalog, db)
}

async fn apply(store: &MemMetaStore, ops: Vec<MetaOp>) {
    assert!(matches!(
        store.write_batch(ops).await.unwrap(),
        BatchOutcome::Applied { .. }
    ));
}

fn put(key: MetaKey, bytes: impl Into<Bytes>) -> MetaOp {
    MetaOp::Put {
        key,
        value: bytes.into(),
    }
}

fn expect(key: MetaKey, expected: Option<Bytes>) -> MetaOp {
    MetaOp::Expect { key, expected }
}

fn opaque_head(id: TableId) -> CommitExtras {
    CommitExtras {
        expects: vec![MetaExpect {
            key: table_head_key(id),
            expected: None,
        }],
        writes: vec![MetaWrite::Put {
            key: table_head_key(id),
            value: Bytes::from_static(b"opaque head"),
        }],
    }
}

#[tokio::test]
async fn database_creation_lookup_and_duplicate_are_atomic() {
    let (store, catalog, db) = setup().await;
    let meta = DatabaseMeta::new(db, "Db");
    assert_eq!(catalog.get_database(db).await.unwrap(), Some(meta.clone()));
    assert_eq!(catalog.database_by_name("Db").await.unwrap(), Some(meta));
    assert_eq!(
        raw(&store, &database_name_key("Db"))
            .await
            .unwrap()
            .as_ref(),
        br#"{"format_version":1,"db_id":1}"#
    );
    assert!(catalog.database_by_name("db").await.unwrap().is_none());
    let err = catalog.create_database("Db").await.unwrap_err();
    assert_eq!(
        err.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::Database)
    );
    assert!(
        catalog
            .get_database(DbId(db.0 + 1))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(catalog.create_database("db").await.unwrap(), DbId(db.0 + 2));
}

#[tokio::test]
async fn ddl_round_trips_pk_row_and_unique_hybrid() {
    let (store, catalog, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for (name, keys_type, orientation) in [
        ("表/T", KeysType::PrimaryKeys, Orientation::Row),
        ("表/t", KeysType::UniqueKeys, Orientation::Hybrid),
    ] {
        let build = |id| TableMeta {
            keys_type,
            orientation,
            ..table(id, db, name)
        };
        let id = create_table_with_retry(&catalog, db, build, &objects, created_ms)
            .await
            .unwrap();
        assert_eq!(catalog.get_table(id).await.unwrap(), Some(build(id)));
        assert_eq!(
            catalog.table_by_name(db, name).await.unwrap(),
            Some(build(id))
        );
        assert_eq!(
            raw(&store, &table_name_key(db, name))
                .await
                .unwrap()
                .as_ref(),
            format!(r#"{{"format_version":1,"table_id":{}}}"#, id.0).as_bytes()
        );

        let head = decode_table_head(&raw(&store, &table_head_key(id)).await.unwrap()).unwrap();
        assert_eq!(head.version, Version(0));
        assert_eq!(head.data_epoch, 0);
        let payload = objects
            .get(&Path::from(head.snapshot_path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let snapshot = decode_snapshot(&head.snapshot_path, &payload).unwrap();
        assert_eq!(snapshot.version, Version(0));
        assert_eq!(snapshot.summary.num_rows, 0);
    }
    assert!(catalog.table_by_name(db, "表/Ｔ").await.unwrap().is_none());
    assert!(
        catalog
            .table_by_name(DbId(db.0 + 1), "表/T")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn duplicate_table_preserves_only_the_original_batch() {
    let (store, catalog, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let original =
        create_table_with_retry(&catalog, db, |id| table(id, db, "t"), &objects, created_ms)
            .await
            .unwrap();
    let head = raw(&store, &table_head_key(original)).await.unwrap();
    let mut attempts = Vec::new();
    let err = create_table_with_retry(
        &catalog,
        db,
        |id| {
            attempts.push(id);
            table(id, db, "t")
        },
        &objects,
        created_ms,
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::Table)
    );
    let [duplicate] = attempts.as_slice() else {
        panic!("expected one attempt")
    };
    assert!(raw(&store, &table_key(*duplicate)).await.is_none());
    assert!(raw(&store, &table_head_key(*duplicate)).await.is_none());
    assert_eq!(
        catalog.table_by_name(db, "t").await.unwrap(),
        Some(table(original, db, "t"))
    );
    assert_eq!(raw(&store, &table_head_key(original)).await, Some(head));
}

#[tokio::test]
async fn orphan_and_age_conflicts_retry_with_new_ids() {
    let (store, catalog, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let tombstone = encode_orphan_tombstone(&OrphanTombstone::new(0, "db_1/tbl_1")).unwrap();
    apply(
        &store,
        vec![put(orphan_table_key(TableId(1)), tombstone.clone())],
    )
    .await;
    let mut attempts = Vec::new();
    let mut clocks = 0;
    let id = create_table_with_retry(
        &catalog,
        db,
        |id| {
            attempts.push(id);
            table(id, db, "t")
        },
        &objects,
        |head| {
            clocks += 1;
            created_ms(head) + if clocks == 2 { 11 } else { 0 }
        },
    )
    .await
    .unwrap();

    assert_eq!(attempts, [TableId(1), TableId(2), TableId(3)]);
    assert_eq!(id, TableId(3));
    assert_eq!(
        raw(&store, &orphan_table_key(TableId(1))).await.unwrap(),
        tombstone
    );
    for old_id in &attempts[..2] {
        assert!(raw(&store, &table_key(*old_id)).await.is_none());
        assert!(raw(&store, &table_head_key(*old_id)).await.is_none());
    }
    assert_eq!(
        catalog.table_by_name(db, "t").await.unwrap(),
        Some(table(id, db, "t"))
    );
}

#[tokio::test]
async fn retry_exhaustion_returns_the_last_orphan_or_age_conflict() {
    for (tombstoned, reason) in [(true, "OrphanTombstoned"), (false, "CreateTooSlow")] {
        let (store, catalog, db) = setup().await;
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        if tombstoned {
            let ops = (1..=4)
                .map(|id| {
                    put(
                        orphan_table_key(TableId(id)),
                        encode_orphan_tombstone(&OrphanTombstone::new(0, format!("db_1/tbl_{id}")))
                            .unwrap(),
                    )
                })
                .collect();
            apply(&store, ops).await;
        }
        let mut attempts = Vec::new();
        let err = create_table_with_retry(
            &catalog,
            db,
            |id| {
                attempts.push(id);
                table(id, db, "t")
            },
            &objects,
            |head| created_ms(head) + if tombstoned { 0 } else { 11 },
        )
        .await
        .unwrap_err();

        // Dependency checks forbid reaching the MySQL protocol implementation from storage-api.
        assert_eq!(err.kind(), &ErrorKind::Conflict);
        assert!(err.retryable());
        assert!(err.to_string().contains(reason));
        assert_eq!(attempts, [TableId(1), TableId(2), TableId(3), TableId(4)]);
        for id in attempts {
            assert_table_absent(&store, db, id, "t").await;
        }
    }
}

#[tokio::test]
async fn ddl_rejects_missing_or_dropping_database() {
    let (store, catalog, db) = setup().await;
    let mut dropping = DatabaseMeta::new(db, "Db");
    dropping.state = DatabaseState::Dropping;
    apply(
        &store,
        vec![put(
            database_key(db),
            encode_database_meta(&dropping).unwrap(),
        )],
    )
    .await;
    assert_eq!(catalog.get_database(db).await.unwrap(), Some(dropping));
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    for db in [db, DbId(db.0 + 1)] {
        let mut attempts = Vec::new();
        let err = create_table_with_retry(
            &catalog,
            db,
            |id| {
                attempts.push(id);
                table(id, db, "t")
            },
            &objects,
            created_ms,
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::DatabaseNotFound);
        assert_eq!(attempts.len(), 1);
        assert_table_absent(&store, db, attempts[0], "t").await;
    }
}

#[tokio::test]
async fn invalid_db_id_and_head_shapes_send_no_batch() {
    let (store, _, db) = setup().await;
    let observer = Arc::new(ObservedStore::new(store.clone(), []));
    let catalog = MetaCatalogStore::new(observer.clone());
    let id = catalog.allocate_table_id().await.unwrap();
    let good = opaque_head(id);
    let invalid = [
        CommitExtras {
            expects: vec![MetaExpect {
                key: table_key(id),
                expected: None,
            }],
            ..good.clone()
        },
        CommitExtras {
            writes: vec![MetaWrite::Put {
                key: table_key(id),
                value: Bytes::new(),
            }],
            ..good.clone()
        },
        CommitExtras {
            writes: vec![good.writes[0].clone(); 2],
            ..good.clone()
        },
        CommitExtras {
            writes: vec![MetaWrite::Delete {
                key: table_head_key(id),
            }],
            ..good.clone()
        },
        CommitExtras {
            writes: vec![],
            ..good.clone()
        },
    ];
    for head in invalid {
        let err = catalog
            .create_table(db, table(id, db, "t"), head)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal);
    }
    let err = catalog
        .create_table(db, table(id, DbId(db.0 + 1), "t"), good)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Internal);
    assert!(observer.submitted.lock().unwrap().is_empty());
    assert_table_absent(&store, db, id, "t").await;
}

#[tokio::test]
async fn head_precondition_failure_preserves_existing_head() {
    let (store, catalog, db) = setup().await;
    let id = catalog.allocate_table_id().await.unwrap();
    let old_head = Bytes::from_static(b"existing head");
    apply(&store, vec![put(table_head_key(id), old_head.clone())]).await;
    let err = catalog
        .create_table(db, table(id, db, "t"), opaque_head(id))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Internal);
    assert!(raw(&store, &table_key(id)).await.is_none());
    assert!(raw(&store, &table_name_key(db, "t")).await.is_none());
    assert_eq!(raw(&store, &table_head_key(id)).await, Some(old_head));
}

#[tokio::test]
async fn oversized_batch_is_resource_exhausted_and_atomic() {
    let store = Arc::new(
        MemMetaStore::new()
            .with_limits(MetaLimits {
                max_batch_ops: 6,
                ..MetaLimits::phase0()
            })
            .unwrap(),
    );
    let catalog = MetaCatalogStore::new(store.clone());
    let db = catalog.create_database("Db").await.unwrap();
    let id = catalog.allocate_table_id().await.unwrap();
    let err = catalog
        .create_table(db, table(id, db, "t"), opaque_head(id))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted);
    assert_table_absent(&store, db, id, "t").await;
}

#[tokio::test]
async fn db_removed_or_changed_to_dropping_before_batch() {
    for remove in [false, true] {
        let (store, _, db) = setup().await;
        let key = database_key(db);
        let mut dropping = DatabaseMeta::new(db, "Db");
        dropping.state = DatabaseState::Dropping;
        let change = if remove {
            MetaOp::Delete { key }
        } else {
            put(key, encode_database_meta(&dropping).unwrap())
        };
        let observer = Arc::new(ObservedStore::new(store.clone(), [change]));
        let catalog = MetaCatalogStore::new(observer.clone());
        let id = catalog.allocate_table_id().await.unwrap();
        let err = catalog
            .create_table(db, table(id, db, "t"), opaque_head(id))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::DatabaseNotFound);
        assert_eq!(observer.submitted.lock().unwrap().len(), 1);
        assert_table_absent(&store, db, id, "t").await;
    }
}

#[tokio::test]
async fn ddl_batch_order_and_single_db_cas_retry_preserve_raw_bytes() {
    use ferrolap_catalog::encode_table_meta;

    let (store, _, db) = setup().await;
    let db_key = database_key(db);
    let original = raw(&store, &db_key).await.unwrap();
    let mut changed_db = DatabaseMeta::new(db, "Db");
    changed_db.table_epoch = 4;
    let changed = Bytes::from(format!(
        " {} ",
        String::from_utf8(encode_database_meta(&changed_db).unwrap()).unwrap()
    ));
    let observer = Arc::new(ObservedStore::new(
        store.clone(),
        [put(db_key.clone(), changed.clone())],
    ));
    let catalog = MetaCatalogStore::new(observer.clone());
    let id = catalog.allocate_table_id().await.unwrap();
    let meta = table(id, db, "t");
    let head_key = table_head_key(id);
    let name_key = table_name_key(db, "t");
    let mut extras = opaque_head(id);
    extras.expects.push(extras.expects[0].clone());
    catalog
        .create_table(db, meta.clone(), extras)
        .await
        .unwrap();
    let ops = [
        expect(db_key.clone(), Some(original)),
        expect(orphan_table_key(id), None),
        expect(name_key.clone(), None),
        expect(head_key.clone(), None),
        expect(head_key.clone(), None),
        put(table_key(id), encode_table_meta(&meta).unwrap()),
        put(name_key, br#"{"format_version":1,"table_id":1}"#.as_slice()),
        put(head_key.clone(), "opaque head"),
        put(
            db_key.clone(),
            br#"{"format_version":1,"id":1,"name":"Db","state":"normal","table_epoch":1}"#
                .as_slice(),
        ),
    ];
    {
        let batches = observer.submitted.lock().unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0], ops);
        assert_eq!(batches[1][0], expect(db_key.clone(), Some(changed)));
        assert_eq!(batches[1][1..8], ops[1..8]);
        changed_db.table_epoch = 5;
        assert_eq!(
            batches[1][8],
            put(db_key, encode_database_meta(&changed_db).unwrap())
        );
    }
    assert_eq!(catalog.get_database(db).await.unwrap(), Some(changed_db));
    assert_eq!(raw(&store, &head_key).await.unwrap(), "opaque head");
}

#[tokio::test]
async fn second_db_cas_failure_stops_retrying() {
    let (store, _, db) = setup().await;
    let key = database_key(db);
    let observer = Arc::new(ObservedStore::new(
        store.clone(),
        [
            put(
                key.clone(),
                encode_database_meta(&DatabaseMeta::new(db, "changed once")).unwrap(),
            ),
            put(
                key,
                encode_database_meta(&DatabaseMeta::new(db, "changed twice")).unwrap(),
            ),
        ],
    ));
    let catalog = MetaCatalogStore::new(observer.clone());
    let id = catalog.allocate_table_id().await.unwrap();
    let err = catalog
        .create_table(db, table(id, db, "t"), opaque_head(id))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Conflict);
    assert!(!err.retryable());
    assert_eq!(observer.submitted.lock().unwrap().len(), 2);
    assert_table_absent(&store, db, id, "t").await;
}

#[tokio::test]
async fn malformed_name_index_ids_are_internal() {
    let (store, catalog, db) = setup().await;
    apply(
        &store,
        vec![
            put(database_name_key("bad"), "short"),
            put(table_name_key(db, "bad"), "too long!"),
        ],
    )
    .await;
    assert_eq!(
        catalog.database_by_name("bad").await.unwrap_err().kind(),
        &ErrorKind::Internal
    );
    assert_eq!(
        catalog.table_by_name(db, "bad").await.unwrap_err().kind(),
        &ErrorKind::Internal
    );
}

#[tokio::test]
async fn drop_table_from_head_preserves_snapshot_prefix_and_allows_same_name() {
    let (store, catalog, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let id = catalog.allocate_table_id().await.unwrap();
    // Model a table whose objects remained in their original database after a rename.
    let original_db = DbId(123);
    let head = MemEngine::row(objects.clone())
        .create(&table(id, original_db, "t"), objects.clone())
        .await
        .unwrap();
    let actual_prefix = format!("db_{}/tbl_{}/", original_db.0, id.0);
    assert!(head.snapshot_path.starts_with(&actual_prefix));
    catalog
        .create_table(
            db,
            table(id, db, "t"),
            initial_head_extras(id, &head).unwrap(),
        )
        .await
        .unwrap();

    drop_table_from_head(store.as_ref(), &catalog, db, id)
        .await
        .unwrap();
    assert_table_absent(&store, db, id, "t").await;
    let marker = decode_table_drop(&raw(&store, &drop_table_key(id)).await.unwrap()).unwrap();
    assert_eq!(marker.db_id, db);
    assert_eq!(marker.storage_prefix, actual_prefix);
    assert!(
        objects
            .get(&Path::from(head.snapshot_path.as_str()))
            .await
            .is_ok()
    );

    let replacement = create_table_with_retry(
        &catalog,
        db,
        |new_id| table(new_id, db, "t"),
        &objects,
        created_ms,
    )
    .await
    .unwrap();
    assert!(replacement.0 > id.0);
    assert_eq!(
        catalog.table_by_name(db, "t").await.unwrap().unwrap().id,
        replacement
    );
}

#[tokio::test]
async fn drop_table_from_head_rejects_missing_or_invalid_head() {
    let (store, catalog, db) = setup().await;
    let id = catalog.allocate_table_id().await.unwrap();
    catalog
        .create_table(db, table(id, db, "t"), opaque_head(id))
        .await
        .unwrap();
    let head_key = table_head_key(id);
    let invalid_path = TableHead::new(Version(0), "", 0);
    let invalid_filename = TableHead::new(Version(0), "original/table/snapshot/current", 0);
    let keys = [table_key(id), table_name_key(db, "t"), drop_table_key(id)];
    let mut before = Vec::new();
    for key in &keys {
        before.push(raw(&store, key).await);
    }
    for change in [
        MetaOp::Delete {
            key: head_key.clone(),
        },
        put(head_key.clone(), "malformed head"),
        put(head_key.clone(), encode_table_head(&invalid_path).unwrap()),
        put(
            head_key.clone(),
            encode_table_head(&invalid_filename).unwrap(),
        ),
    ] {
        apply(&store, vec![change]).await;
        let head_before = raw(&store, &head_key).await;
        let err = drop_table_from_head(store.as_ref(), &catalog, db, id)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal);
        assert_eq!(raw(&store, &head_key).await, head_before);
        for (key, value) in keys.iter().zip(&before) {
            assert_eq!(&raw(&store, key).await, value);
        }
    }
}

#[tokio::test]
async fn drop_table_rejects_invalid_prefix_without_writing() {
    let (store, catalog, db) = setup().await;
    let id = catalog.allocate_table_id().await.unwrap();
    catalog
        .create_table(db, table(id, db, "t"), opaque_head(id))
        .await
        .unwrap();
    let observer = Arc::new(ObservedStore::new(store.clone(), []));
    let catalog = MetaCatalogStore::new(observer.clone());
    let nested = format!("db_8/tbl_{}/snapshot/", id.0);
    let wrong_table = format!("db_8/tbl_{}/", id.0 + 1);
    for prefix in [
        "db_8/",
        &nested,
        &wrong_table,
        "db_18446744073709551616/tbl_1/",
        "db_8/tbl_18446744073709551616/",
        "db_+8/tbl_1/",
        "db_8/tbl_+1/",
        "db_8/tbl_/",
        "db_8/tbl_１/",
        "db_8/tbl_1//",
        "",
        "/",
        "/root/",
        "root",
        "root//",
        "root/./",
        "root/../",
        "root\\table/",
        "root\ntable/",
    ] {
        let err = catalog.drop_table(db, id, prefix).await.unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal, "{prefix:?}");
    }
    assert!(observer.submitted.lock().unwrap().is_empty());
    assert_eq!(
        catalog.table_by_name(db, "t").await.unwrap(),
        Some(table(id, db, "t"))
    );
    assert_eq!(
        raw(&store, &table_head_key(id)).await.unwrap(),
        "opaque head"
    );
    assert!(raw(&store, &drop_table_key(id)).await.is_none());
}

#[tokio::test]
async fn drop_table_catalog_treats_heads_as_opaque_and_releases_name() {
    let (store, catalog, db) = setup().await;
    let mut previous = TableId(0);
    for head in [b"opaque head".as_slice(), br#"{ "version": 0 }"#, b""] {
        let id = catalog.allocate_table_id().await.unwrap();
        assert!(id.0 > previous.0);
        previous = id;
        catalog
            .create_table(db, table(id, db, "t"), opaque_head(id))
            .await
            .unwrap();
        let head_key = table_head_key(id);
        apply(
            &store,
            vec![
                put(head_key, head),
                put(
                    table_name_key(db, "t"),
                    format!(r#" {{ "table_id": {}, "format_version": 1 }} "#, id.0),
                ),
            ],
        )
        .await;

        let prefix = format!("db_8/tbl_{}/", id.0);
        catalog.drop_table(db, id, &prefix).await.unwrap();
        assert_table_absent(&store, db, id, "t").await;
        let marker = decode_table_drop(&raw(&store, &drop_table_key(id)).await.unwrap()).unwrap();
        assert_eq!(marker.db_id, db);
        assert_eq!(marker.storage_prefix, prefix);
        assert!(marker.dropped_ms > 0);
        assert_eq!(
            catalog
                .drop_table(db, id, &prefix)
                .await
                .unwrap_err()
                .kind(),
            &ErrorKind::TableNotFound
        );
    }
}

#[tokio::test]
async fn drop_table_cas_conflicts_leave_all_keys_unchanged_by_drop() {
    for changed in 0..3 {
        let (store, catalog, db) = setup().await;
        let id = catalog.allocate_table_id().await.unwrap();
        let head = TableHead::new(
            Version(0),
            format!(
                "db_8/tbl_{}/snapshot/00000000000000000000_00000000-04d2-7000-8000-000000000001.json",
                id.0
            ),
            0,
        );
        catalog
            .create_table(
                db,
                table(id, db, "t"),
                initial_head_extras(id, &head).unwrap(),
            )
            .await
            .unwrap();
        let keys = [table_name_key(db, "t"), table_key(id), table_head_key(id)];
        let mut expected = Vec::new();
        for key in &keys {
            expected.push(raw(&store, key).await.unwrap());
        }
        let replacement = if changed == 0 {
            let new_id = catalog.allocate_table_id().await.unwrap();
            Bytes::from(format!(r#"{{"format_version":1,"table_id":{}}}"#, new_id.0))
        } else {
            Bytes::from_static(b"concurrent change")
        };
        let observer = Arc::new(ObservedStore::new(
            store.clone(),
            [put(keys[changed].clone(), replacement.clone())],
        ));
        let catalog = MetaCatalogStore::new(observer.clone());
        assert_eq!(
            drop_table_from_head(observer.as_ref(), &catalog, db, id)
                .await
                .unwrap_err()
                .kind(),
            &ErrorKind::Conflict
        );
        assert_eq!(observer.submitted.lock().unwrap().len(), 1);
        expected[changed] = replacement;
        for (key, value) in keys.iter().zip(expected) {
            assert_eq!(raw(&store, key).await, Some(value));
        }
        assert!(raw(&store, &drop_table_key(id)).await.is_none());
    }
}

#[tokio::test]
async fn drop_table_rejects_missing_table_wrong_database_and_wrong_name_owner() {
    let (store, catalog, db) = setup().await;
    let id = catalog.allocate_table_id().await.unwrap();
    let prefix = format!("db_8/tbl_{}/", id.0);
    assert_eq!(
        catalog
            .drop_table(db, id, &prefix)
            .await
            .unwrap_err()
            .kind(),
        &ErrorKind::TableNotFound
    );
    catalog
        .create_table(db, table(id, db, "t"), opaque_head(id))
        .await
        .unwrap();
    let other = catalog.create_database("other").await.unwrap();
    assert_eq!(
        catalog
            .drop_table(other, id, &prefix)
            .await
            .unwrap_err()
            .kind(),
        &ErrorKind::TableNotFound
    );

    let name_key = table_name_key(db, "t");
    let replacement = Bytes::from_static(br#"{"format_version":1,"table_id":99}"#);
    apply(&store, vec![put(name_key.clone(), replacement.clone())]).await;
    assert_eq!(
        catalog
            .drop_table(db, id, &prefix)
            .await
            .unwrap_err()
            .kind(),
        &ErrorKind::Conflict
    );
    assert_eq!(raw(&store, &name_key).await, Some(replacement));
    assert_eq!(
        catalog.get_table(id).await.unwrap(),
        Some(table(id, db, "t"))
    );
    assert_eq!(
        raw(&store, &table_head_key(id)).await.unwrap(),
        "opaque head"
    );
    assert!(raw(&store, &drop_table_key(id)).await.is_none());
}

#[tokio::test]
async fn drop_table_rejects_head_removed_between_reads_without_writing() {
    let (store, catalog, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let id = create_table_with_retry(&catalog, db, |id| table(id, db, "t"), &objects, created_ms)
        .await
        .unwrap();
    let head_key = table_head_key(id);
    let mut observer = ObservedStore::new(store.clone(), []);
    observer.delete_after_get = Some(head_key.clone());
    let observer = Arc::new(observer);
    let catalog = MetaCatalogStore::new(observer.clone());
    let keys = [table_key(id), table_name_key(db, "t"), drop_table_key(id)];
    let mut before = Vec::new();
    for key in &keys {
        before.push(raw(&store, key).await);
    }

    let err = drop_table_from_head(observer.as_ref(), &catalog, db, id)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Internal);
    assert!(observer.submitted.lock().unwrap().is_empty());
    assert!(raw(&store, &head_key).await.is_none());
    for (key, value) in keys.iter().zip(before) {
        assert_eq!(raw(&store, key).await, value);
    }
}

#[tokio::test]
async fn drop_table_second_head_read_errors_are_internal_without_submitting_batch() {
    let (store, catalog, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let id = create_table_with_retry(&catalog, db, |id| table(id, db, "t"), &objects, created_ms)
        .await
        .unwrap();
    let keys = [
        table_head_key(id),
        table_key(id),
        table_name_key(db, "t"),
        drop_table_key(id),
    ];
    let mut before = Vec::new();
    for key in &keys {
        before.push(raw(&store, key).await);
    }

    for error in [
        MetaError::Timeout,
        MetaError::Unavailable,
        MetaError::Unsupported("injected read failure".into()),
    ] {
        let mut observer = ObservedStore::new(store.clone(), []);
        observer.second_get_error = Some((table_head_key(id), error.clone()));
        let observer = Arc::new(observer);
        let catalog = MetaCatalogStore::new(observer.clone());

        let err = drop_table_from_head(observer.as_ref(), &catalog, db, id)
            .await
            .unwrap_err();
        assert_eq!(observer.observed_gets.load(Ordering::Relaxed), 2);
        assert_eq!(err.kind(), &ErrorKind::Internal, "{error}");
        assert!(observer.submitted.lock().unwrap().is_empty());
        for (key, value) in keys.iter().zip(&before) {
            assert_eq!(&raw(&store, key).await, value);
        }
    }
}

#[tokio::test]
async fn stale_drop_cannot_remove_concurrently_recreated_table() {
    let (store, catalog, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let create =
        || create_table_with_retry(&catalog, db, |id| table(id, db, "t"), &objects, created_ms);
    let old = create().await.unwrap();
    let mut observer = ObservedStore::new(store.clone(), []);
    observer.batch_pause = Some((Notify::new(), Notify::new()));
    let observer = Arc::new(observer);
    let stale_catalog = MetaCatalogStore::new(observer.clone());
    let (ready, resume) = observer.batch_pause.as_ref().unwrap();
    let name_key = table_name_key(db, "t");
    let old_name = raw(&store, &name_key).await.unwrap();

    let stale_drop = drop_table_from_head(observer.as_ref(), &stale_catalog, db, old);
    let recreate = async {
        tokio::time::timeout(Duration::from_secs(5), ready.notified())
            .await
            .expect("stale DROP did not reach its batch");
        assert_eq!(
            observer.submitted.lock().unwrap()[0][0],
            expect(name_key.clone(), Some(old_name))
        );
        drop_table_from_head(store.as_ref(), &catalog, db, old)
            .await
            .unwrap();
        let new = create().await.unwrap();
        assert_ne!(old, new);
        assert_eq!(
            catalog.table_by_name(db, "t").await.unwrap().unwrap().id,
            new
        );
        let keys = [
            name_key,
            table_key(new),
            table_head_key(new),
            drop_table_key(old),
            drop_table_key(new),
        ];
        let mut before = Vec::new();
        for key in &keys {
            before.push(raw(&store, key).await);
        }
        resume.notify_one();
        (keys, before)
    };
    let (result, (keys, before)) = tokio::join!(stale_drop, recreate);
    assert_eq!(result.unwrap_err().kind(), &ErrorKind::Conflict);
    for (key, value) in keys.iter().zip(before) {
        assert_eq!(raw(&store, key).await, value);
    }
    assert!(raw(&store, &table_key(old)).await.is_none());
    assert!(raw(&store, &table_head_key(old)).await.is_none());
}

fn ddl_head_prefix(raw: &[u8]) -> Result<String> {
    prefix_from_snapshot_path(&decode_table_head(raw)?.snapshot_path)
}

#[tokio::test]
async fn ddl_executor_honors_existence_flags_and_records_primary_and_unique_models() {
    let (store, catalog, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let format = MemEngine::row(objects.clone());
    let executor = DdlExecutor::new(
        &catalog,
        store.as_ref(),
        &format,
        objects.clone(),
        Duration::from_secs(60),
    );
    let create_db = |if_not_exists| Ddl::CreateDatabase {
        name: "Db".into(),
        if_not_exists,
    };
    assert_eq!(
        executor
            .execute(create_db(false), None)
            .await
            .unwrap_err()
            .kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::Database),
    );
    assert_eq!(
        executor.execute(create_db(true), None).await.unwrap(),
        DdlOutcome::Complete
    );
    executor
        .execute(
            Ddl::CreateDatabase {
                name: "db".into(),
                if_not_exists: false,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(catalog.list_databases().await.unwrap().len(), 2);

    let first_id = TableId(1);
    let tombstone = OrphanTombstone::new(1, "db_1/tbl_1/");
    apply(
        &store,
        vec![put(
            orphan_table_key(first_id),
            encode_orphan_tombstone(&tombstone).unwrap(),
        )],
    )
    .await;

    for (name, keys_type, logical_type) in [
        ("T", KeysType::PrimaryKeys, LogicalType::BigInt),
        (
            "t",
            KeysType::UniqueKeys,
            LogicalType::Decimal {
                precision: 38,
                scale: 2,
            },
        ),
    ] {
        let name = TableName {
            database: Some("Db".into()),
            table: name.into(),
        };
        let build = |if_not_exists| {
            Ddl::CreateTable(TableDefinition {
                name: name.clone(),
                if_not_exists,
                keys_type,
                key: vec![ColumnId(1)],
                orientation: Orientation::Row,
                bucket_scheme: BucketScheme::Hash {
                    columns: vec![ColumnId(1)],
                    buckets: 4,
                },
                columns: vec![ferrolap_catalog::ColumnMeta {
                    id: ColumnId(1),
                    name: "Id".into(),
                    logical_type: logical_type.clone(),
                    nullable: false,
                    comment: Some("identifier".into()),
                }],
            })
        };
        assert_eq!(
            executor.execute(build(false), None).await.unwrap(),
            DdlOutcome::Complete
        );
        let meta = catalog
            .table_by_name(db, &name.table)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(meta.id, first_id);
        assert_eq!(meta.keys_type, keys_type);
        assert_eq!(meta.orientation, Orientation::Row);
        assert_eq!(meta.primary_key, [ColumnId(1)]);
        assert_eq!(meta.clustering_key, [ColumnId(1)]);
        assert_eq!(meta.columns[0].comment.as_deref(), Some("identifier"));
        let head_raw = raw(&store, &table_head_key(meta.id)).await.unwrap();
        let head = decode_table_head(&head_raw).unwrap();
        let payload = objects
            .get(&Path::from(head.snapshot_path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let snapshot = decode_snapshot(&head.snapshot_path, &payload).unwrap();
        assert_eq!(snapshot.version, Version(0));
        assert_eq!(snapshot.summary.num_rows, 0);

        assert_eq!(
            executor
                .execute(build(false), None)
                .await
                .unwrap_err()
                .kind(),
            &ErrorKind::AlreadyExists(AlreadyExistsTarget::Table)
        );
        assert_eq!(
            executor.execute(build(true), None).await.unwrap(),
            DdlOutcome::Complete
        );
        assert_eq!(
            catalog.table_by_name(db, &name.table).await.unwrap(),
            Some(meta.clone())
        );
        assert_eq!(
            executor
                .execute(
                    Ddl::TruncateTable {
                        name: name.clone(),
                        if_exists: false
                    },
                    None
                )
                .await
                .unwrap(),
            DdlOutcome::TruncateTarget(Some(meta.id))
        );
        assert_eq!(
            raw(&store, &table_head_key(meta.id)).await.unwrap(),
            head_raw
        );
    }
    assert_eq!(catalog.list_tables(db).await.unwrap().len(), 2);

    assert!(raw(&store, &table_head_key(first_id)).await.is_none());
    let missing = Ddl::DropTable {
        name: TableName {
            database: Some("missing".into()),
            table: "T".into(),
        },
        if_exists: true,
    };
    assert_eq!(
        executor.execute(missing, None).await.unwrap(),
        DdlOutcome::Complete
    );

    let name = TableName {
        database: None,
        table: "T".into(),
    };
    let drop = |if_exists| Ddl::DropTable {
        name: name.clone(),
        if_exists,
    };
    executor.execute(drop(false), Some("Db")).await.unwrap();
    assert_eq!(
        executor
            .execute(drop(false), Some("Db"))
            .await
            .unwrap_err()
            .kind(),
        &ErrorKind::TableNotFound
    );
    assert_eq!(
        executor.execute(drop(true), Some("Db")).await.unwrap(),
        DdlOutcome::Complete
    );
    assert!(catalog.table_by_name(db, "t").await.unwrap().is_some());
    assert_eq!(
        executor
            .execute(
                Ddl::TruncateTable {
                    name,
                    if_exists: false
                },
                Some("Db")
            )
            .await
            .unwrap_err()
            .kind(),
        &ErrorKind::TableNotFound
    );
}

#[tokio::test]
async fn drop_empty_database_and_if_exists_use_the_two_batch_lifecycle() {
    let (store, _, db) = setup().await;
    let observer = Arc::new(ObservedStore::new(store.clone(), []));
    let catalog = MetaCatalogStore::new(observer.clone());
    let marker = MetaKey::new([b"g/dropdb/".as_slice(), &db.0.to_be_bytes()].concat());

    catalog
        .drop_database("Db", false, false, ddl_head_prefix)
        .await
        .unwrap();
    assert!(catalog.get_database(db).await.unwrap().is_none());
    assert!(catalog.database_by_name("Db").await.unwrap().is_none());
    assert!(catalog.list_databases().await.unwrap().is_empty());
    assert!(raw(&store, &marker).await.is_none());
    catalog
        .drop_database("Db", true, false, ddl_head_prefix)
        .await
        .unwrap();
    assert_eq!(
        catalog
            .drop_database("Db", false, false, ddl_head_prefix)
            .await
            .unwrap_err()
            .kind(),
        &ErrorKind::DatabaseNotFound
    );

    let batches = observer.submitted.lock().unwrap();
    assert_eq!(batches.len(), 2);
    assert!(
        batches[0]
            .iter()
            .any(|op| matches!(op, MetaOp::Put { key, .. } if key == &marker))
    );
    assert!(
        batches[1]
            .iter()
            .any(|op| matches!(op, MetaOp::Delete { key } if key == &marker))
    );
}

#[tokio::test]
async fn nonempty_database_without_force_keeps_normal_and_submits_no_batch() {
    let (store, catalog, db) = setup().await;
    let id = catalog.allocate_table_id().await.unwrap();
    let meta = table(id, db, "t");
    catalog
        .create_table(db, meta.clone(), opaque_head(id))
        .await
        .unwrap();
    let observer = Arc::new(ObservedStore::new(store.clone(), []));
    let observed = MetaCatalogStore::new(observer.clone());
    let error = observed
        .drop_database("Db", true, false, ddl_head_prefix)
        .await
        .unwrap_err();

    assert_eq!(error.kind(), &ErrorKind::Internal);
    assert_eq!(
        error.message(),
        "database 'Db' is not empty; drop the tables first or use FORCE"
    );
    assert!(!error.retryable());
    assert!(observer.submitted.lock().unwrap().is_empty());
    let db_meta = observed.database_by_name("Db").await.unwrap().unwrap();
    assert_eq!(db_meta.state, DatabaseState::Normal);
    assert_eq!(db_meta.table_epoch, 1);
    assert_eq!(observed.list_tables(db).await.unwrap(), [meta]);
}

#[tokio::test]
async fn force_drop_cascades_using_current_head_prefixes() {
    let (store, catalog, db) = setup().await;
    let original_db = DbId(901);
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let format = MemEngine::row(objects.clone());
    let executor = DdlExecutor::new(&catalog, store.as_ref(), &format, objects.clone(), MAX_AGE);
    let mut ids = Vec::new();
    for name in ["T", "t"] {
        let id = catalog.allocate_table_id().await.unwrap();
        let head = format
            .create(&table(id, original_db, name), objects.clone())
            .await
            .unwrap();
        catalog
            .create_table(
                db,
                table(id, db, name),
                initial_head_extras(id, &head).unwrap(),
            )
            .await
            .unwrap();
        ids.push((id, name));
    }
    assert_eq!(
        executor
            .execute(
                Ddl::DropDatabase {
                    name: "Db".into(),
                    if_exists: false,
                    force: true
                },
                None
            )
            .await
            .unwrap(),
        DdlOutcome::Complete,
    );
    for (id, name) in ids {
        assert_table_absent(&store, db, id, name).await;
        let marker = decode_table_drop(&raw(&store, &drop_table_key(id)).await.unwrap()).unwrap();
        assert_eq!(
            marker.storage_prefix,
            format!("db_{}/tbl_{}/", original_db.0, id.0)
        );
    }
    assert!(catalog.get_database(db).await.unwrap().is_none());
}

#[tokio::test]
async fn interrupted_force_drop_hides_dropping_database_and_resumes_by_id() {
    let (store, catalog, db) = setup().await;
    let id = catalog.allocate_table_id().await.unwrap();
    catalog
        .create_table(db, table(id, db, "t"), opaque_head(id))
        .await
        .unwrap();

    assert_eq!(
        catalog
            .drop_database("Db", false, true, ddl_head_prefix)
            .await
            .unwrap_err()
            .kind(),
        &ErrorKind::Internal
    );
    assert_eq!(
        catalog.get_database(db).await.unwrap().unwrap().state,
        DatabaseState::Dropping
    );
    assert!(catalog.list_databases().await.unwrap().is_empty());
    assert!(catalog.list_tables(db).await.unwrap().is_empty());
    assert!(catalog.table_by_name(db, "t").await.unwrap().is_none());
    assert!(catalog.database_by_name("Db").await.unwrap().is_none());

    let replacement = catalog.create_database("Db").await.unwrap();
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let head = MemEngine::row(objects.clone())
        .create(&table(id, db, "t"), objects)
        .await
        .unwrap();
    apply(
        &store,
        vec![put(table_head_key(id), encode_table_head(&head).unwrap())],
    )
    .await;
    catalog
        .finish_drop_database(db, ddl_head_prefix)
        .await
        .unwrap();
    assert!(catalog.get_database(db).await.unwrap().is_none());
    assert_eq!(
        catalog.database_by_name("Db").await.unwrap().unwrap().id,
        replacement
    );
    assert_table_absent(&store, db, id, "t").await;
}

#[tokio::test]
async fn concurrent_create_cannot_make_unforced_drop_cascade() {
    let (store, catalog, db) = setup().await;
    let db_key = database_key(db);
    let original = raw(&store, &db_key).await.unwrap();
    let mut observer = ObservedStore::new(store, []);
    observer.batch_pause = Some((Notify::new(), Notify::new()));
    let observer = Arc::new(observer);
    let observed = MetaCatalogStore::new(observer.clone());
    let (ready, resume) = observer.batch_pause.as_ref().unwrap();

    let drop = observed.drop_database("Db", false, false, ddl_head_prefix);
    let create = async {
        ready.notified().await;
        let id = catalog.allocate_table_id().await.unwrap();
        let meta = table(id, db, "t");
        catalog
            .create_table(db, meta.clone(), opaque_head(id))
            .await
            .unwrap();
        resume.notify_one();
        meta
    };
    let (result, meta) = tokio::join!(drop, create);
    let error = result.unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Internal);
    assert!(!error.retryable());
    assert_eq!(
        error.message(),
        "database 'Db' is not empty; drop the tables first or use FORCE"
    );
    let current = catalog.database_by_name("Db").await.unwrap().unwrap();
    assert_eq!(current.state, DatabaseState::Normal);
    assert_eq!(current.table_epoch, 1);
    assert_eq!(catalog.list_tables(db).await.unwrap(), [meta]);

    let batches = observer.submitted.lock().unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].len(), 5);
    assert_eq!(batches[0][0], expect(db_key, Some(original)));
}

#[tokio::test]
async fn drop_database_retries_with_refreshed_epoch() {
    for force in [false, true] {
        let (store, _, db) = setup().await;
        let db_key = database_key(db);
        let original = raw(&store, &db_key).await.unwrap();
        let mut changed_db = DatabaseMeta::new(db, "Db");
        changed_db.table_epoch = 1;
        let changed = Bytes::from(encode_database_meta(&changed_db).unwrap());

        let observer = Arc::new(ObservedStore::new(
            store,
            [put(db_key.clone(), changed.clone())],
        ));
        let catalog = MetaCatalogStore::new(observer.clone());
        catalog
            .drop_database("Db", false, force, ddl_head_prefix)
            .await
            .unwrap();
        assert!(catalog.get_database(db).await.unwrap().is_none());

        let batches = observer.submitted.lock().unwrap();
        assert_eq!(batches.len(), 3);
        assert_eq!(batches[0][0], expect(db_key.clone(), Some(original)));
        assert_eq!(batches[1][0], expect(db_key.clone(), Some(changed)));
        changed_db.state = DatabaseState::Dropping;
        let dropping = Bytes::from(encode_database_meta(&changed_db).unwrap());
        assert_eq!(batches[1][3], put(db_key.clone(), dropping.clone()));
        assert_eq!(batches[2][0], expect(db_key, Some(dropping)));
    }
}

fn view(name: &str) -> StoredView {
    view_as(name, "SELECT 1")
}

fn view_as(name: &str, query: &str) -> StoredView {
    StoredView {
        name: name.into(),
        columns: Vec::new(),
        query: query.into(),
    }
}

struct AcceptAll;

#[async_trait]
impl ViewValidator for AcceptAll {
    async fn validate(&self, _: &DatabaseMeta, _: &StoredView) -> Result<()> {
        Ok(())
    }
}

struct RejectAll;

#[async_trait]
impl ViewValidator for RejectAll {
    async fn validate(&self, _: &DatabaseMeta, view: &StoredView) -> Result<()> {
        Err(Error::new(
            ErrorKind::TableNotFound,
            format!("rejected {}", view.name),
        ))
    }
}

// CREATE TABLE holds the table/view name claim until its batch lands, so a
// concurrent CREATE VIEW of the same name waits and then sees the table.
#[tokio::test]
async fn table_and_view_cannot_both_claim_one_name() {
    let (store, _, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut observer = ObservedStore::new(store.clone(), []);
    observer.batch_pause = Some((Notify::new(), Notify::new()));
    let observer = Arc::new(observer);
    let catalog = MetaCatalogStore::new(observer.clone());
    let (ready, resume) = observer.batch_pause.as_ref().unwrap();

    let create_table =
        create_table_with_retry(&catalog, db, |id| table(id, db, "t"), &objects, created_ms);
    let create_view = async {
        tokio::time::timeout(Duration::from_secs(5), ready.notified())
            .await
            .expect("CREATE TABLE did not reach its batch");
        let view = catalog.create_view(db, view("t"), false, false, &AcceptAll);
        tokio::pin!(view);
        // Sync point: the table batch is paused while holding the name claim.
        assert!(futures::poll!(view.as_mut()).is_pending());
        resume.notify_one();
        view.await
    };
    let (table_result, view_result) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(create_table, create_view)
    })
    .await
    .expect("DDL deadlocked");
    table_result.unwrap();
    let error = view_result.unwrap_err();
    assert_eq!(
        error.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::Table),
        "{error}"
    );
    assert!(catalog.view_by_name(db, "t").await.unwrap().is_none());
}

#[tokio::test]
async fn view_name_blocks_create_table() {
    let (_, catalog, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    catalog
        .create_view(db, view("u"), false, false, &AcceptAll)
        .await
        .unwrap();
    let error =
        create_table_with_retry(&catalog, db, |id| table(id, db, "u"), &objects, created_ms)
            .await
            .unwrap_err();
    assert_eq!(
        error.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::Table),
        "{error}"
    );
    assert!(catalog.table_by_name(db, "u").await.unwrap().is_none());
}

// Name conflicts and IF NOT EXISTS are settled before validation, and only a
// validated definition is published.
#[tokio::test]
async fn create_view_settles_conflicts_before_validation() {
    let (_, catalog, db) = setup().await;
    catalog
        .create_view(db, view_as("v", "SELECT 1"), false, false, &AcceptAll)
        .await
        .unwrap();
    // IF NOT EXISTS on an existing view is a no-op even for an invalid candidate.
    catalog
        .create_view(db, view_as("v", "SELECT 2"), false, true, &RejectAll)
        .await
        .unwrap();
    // A plain duplicate reports the conflict, not the candidate's problem.
    let error = catalog
        .create_view(db, view_as("v", "SELECT 3"), false, false, &RejectAll)
        .await
        .unwrap_err();
    assert_eq!(
        error.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::Table),
        "{error}"
    );
    // A rejected replacement keeps the old definition; a rejected new view is not published.
    let error = catalog
        .create_view(db, view_as("v", "SELECT 4"), true, false, &RejectAll)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::TableNotFound, "{error}");
    let error = catalog
        .create_view(db, view("w"), false, false, &RejectAll)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::TableNotFound, "{error}");
    assert_eq!(
        catalog.view_by_name(db, "v").await.unwrap().unwrap().query,
        "SELECT 1"
    );
    assert!(catalog.view_by_name(db, "w").await.unwrap().is_none());
}

// Pauses inside validation so a second CREATE VIEW can race the first.
struct PausedValidator {
    entered: Notify,
    resume: Notify,
}

#[async_trait]
impl ViewValidator for PausedValidator {
    async fn validate(&self, _: &DatabaseMeta, _: &StoredView) -> Result<()> {
        self.entered.notify_one();
        self.resume.notified().await;
        Ok(())
    }
}

// Records the definition of `a` that the validator of a later CREATE VIEW sees.
struct SeesA<'a> {
    catalog: &'a MetaCatalogStore<MemMetaStore>,
    db: DbId,
    seen: Mutex<Option<String>>,
}

#[async_trait]
impl ViewValidator for SeesA<'_> {
    async fn validate(&self, _: &DatabaseMeta, _: &StoredView) -> Result<()> {
        let a = self.catalog.view_by_name(self.db, "a").await?;
        *self.seen.lock().unwrap() = a.map(|view| view.query);
        Ok(())
    }
}

// Two concurrent CREATE OR REPLACE VIEW statements cannot both validate against
// the other's old definition (which could publish a cycle): the second waits
// until the first has validated and published.
#[tokio::test]
async fn concurrent_view_replacements_validate_one_at_a_time() {
    let (_, catalog, db) = setup().await;
    for name in ["a", "b"] {
        catalog
            .create_view(db, view_as(name, "SELECT 1"), false, false, &AcceptAll)
            .await
            .unwrap();
    }
    let paused = PausedValidator {
        entered: Notify::new(),
        resume: Notify::new(),
    };
    let sees_a = SeesA {
        catalog: &catalog,
        db,
        seen: Mutex::new(None),
    };
    let replace_a = catalog.create_view(db, view_as("a", "SELECT * FROM b"), true, false, &paused);
    let replace_b = async {
        tokio::time::timeout(Duration::from_secs(5), paused.entered.notified())
            .await
            .expect("first replacement did not reach validation");
        let replace =
            catalog.create_view(db, view_as("b", "SELECT * FROM a"), true, false, &sees_a);
        tokio::pin!(replace);
        // Sync point: the first replacement is mid-validation and holds the name claim.
        assert!(futures::poll!(replace.as_mut()).is_pending());
        assert!(sees_a.seen.lock().unwrap().is_none());
        paused.resume.notify_one();
        replace.await
    };
    let (a, b) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(replace_a, replace_b)
    })
    .await
    .expect("replacements deadlocked");
    a.unwrap();
    b.unwrap();
    assert_eq!(
        sees_a.seen.lock().unwrap().as_deref(),
        Some("SELECT * FROM b")
    );
}

// DROP TABLE waits for an in-flight view validation, so a validated view never
// publishes after its dependency was dropped mid-validation.
#[tokio::test]
async fn drop_table_waits_for_view_validation() {
    let (store, catalog, db) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let id = create_table_with_retry(&catalog, db, |id| table(id, db, "t"), &objects, created_ms)
        .await
        .unwrap();
    let paused = PausedValidator {
        entered: Notify::new(),
        resume: Notify::new(),
    };
    let create = catalog.create_view(db, view_as("v", "SELECT * FROM t"), false, false, &paused);
    let drop = async {
        tokio::time::timeout(Duration::from_secs(5), paused.entered.notified())
            .await
            .expect("CREATE VIEW did not reach validation");
        let drop = drop_table_from_head(store.as_ref(), &catalog, db, id);
        tokio::pin!(drop);
        // Sync point: validation is in progress and holds the name claim.
        assert!(futures::poll!(drop.as_mut()).is_pending());
        assert!(catalog.table_by_name(db, "t").await.unwrap().is_some());
        paused.resume.notify_one();
        drop.await
    };
    let (created, dropped) =
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(create, drop) })
            .await
            .expect("CREATE VIEW and DROP TABLE deadlocked");
    created.unwrap();
    dropped.unwrap();
    assert!(catalog.view_by_name(db, "v").await.unwrap().is_some());
    assert!(catalog.table_by_name(db, "t").await.unwrap().is_none());
}

#[tokio::test]
async fn ddl_executor_rejects_create_view_without_a_validator() {
    let (store, catalog, _) = setup().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let format = MemEngine::row(objects.clone());
    let executor = DdlExecutor::new(&catalog, store.as_ref(), &format, objects.clone(), MAX_AGE);
    let ddl = Ddl::CreateView(ViewDefinition {
        name: TableName {
            database: Some("Db".into()),
            table: "v".into(),
        },
        or_replace: false,
        if_not_exists: false,
        columns: Vec::new(),
        query: "SELECT 1".into(),
    });
    let error = executor.execute(ddl.clone(), None).await.unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Unsupported, "{error}");
    let db = catalog.database_by_name("Db").await.unwrap().unwrap().id;
    assert!(catalog.view_by_name(db, "v").await.unwrap().is_none());
    executor
        .with_view_validator(&AcceptAll)
        .execute(ddl, None)
        .await
        .unwrap();
    assert!(catalog.view_by_name(db, "v").await.unwrap().is_some());
}

// DROP DATABASE moves the database to Dropping while holding the name claim,
// so a racing CREATE VIEW cannot store a view under the dropped database ID.
#[tokio::test]
async fn view_cannot_land_in_a_dropping_database() {
    let (store, _, db) = setup().await;
    let mut observer = ObservedStore::new(store.clone(), []);
    observer.batch_pause = Some((Notify::new(), Notify::new()));
    let observer = Arc::new(observer);
    let catalog = MetaCatalogStore::new(observer.clone());
    let (ready, resume) = observer.batch_pause.as_ref().unwrap();

    let drop_db = catalog.drop_database("Db", false, false, ddl_head_prefix);
    let create_view = async {
        tokio::time::timeout(Duration::from_secs(5), ready.notified())
            .await
            .expect("DROP DATABASE did not reach its batch");
        let view = catalog.create_view(db, view("v"), false, false, &AcceptAll);
        tokio::pin!(view);
        assert!(futures::poll!(view.as_mut()).is_pending());
        resume.notify_one();
        let result = view.await;
        // Release the second (final cleanup) batch of the drop.
        tokio::time::timeout(Duration::from_secs(5), ready.notified())
            .await
            .expect("DROP DATABASE did not reach its cleanup batch");
        resume.notify_one();
        result
    };
    let (drop_result, view_result) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(drop_db, create_view)
    })
    .await
    .expect("DDL deadlocked");
    drop_result.unwrap();
    let error = view_result.unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::DatabaseNotFound, "{error}");
    assert!(catalog.view_by_name(db, "v").await.unwrap().is_none());
    assert!(catalog.get_database(db).await.unwrap().is_none());
}

// Records catalog batches and applies a queued competing write immediately before each batch.
struct ObservedStore {
    inner: Arc<MemMetaStore>,
    changes: Mutex<VecDeque<MetaOp>>,
    submitted: Mutex<Vec<Vec<MetaOp>>>,
    delete_after_get: Option<MetaKey>,
    second_get_error: Option<(MetaKey, MetaError)>,
    observed_gets: AtomicUsize,
    batch_pause: Option<(Notify, Notify)>,
}

impl ObservedStore {
    fn new(inner: Arc<MemMetaStore>, changes: impl IntoIterator<Item = MetaOp>) -> Self {
        Self {
            inner,
            changes: Mutex::new(changes.into_iter().collect()),
            submitted: Mutex::default(),
            delete_after_get: None,
            second_get_error: None,
            observed_gets: AtomicUsize::default(),
            batch_pause: None,
        }
    }
}

#[async_trait]
impl MetaStore for ObservedStore {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        if let Some((observed_key, error)) = &self.second_get_error
            && observed_key.as_slice() == key
            && self.observed_gets.fetch_add(1, Ordering::Relaxed) == 1
        {
            return Err(error.clone());
        }
        let value = self.inner.get(key, opt).await?;
        if let Some(head_key) = &self.delete_after_get
            && head_key.as_slice() == key
            && value.is_some()
        {
            apply(
                &self.inner,
                vec![MetaOp::Delete {
                    key: head_key.clone(),
                }],
            )
            .await;
        }
        Ok(value)
    }

    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        self.submitted.lock().unwrap().push(ops.clone());
        if let Some((ready, resume)) = &self.batch_pause {
            ready.notify_one();
            resume.notified().await;
        }
        let change = self.changes.lock().unwrap().pop_front();
        if let Some(change) = change {
            apply(&self.inner, vec![change]).await;
        }
        self.inner.write_batch(ops).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        self.inner.list(range, limit, cursor, opt).await
    }

    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<Range<u64>> {
        self.inner.next_id(seq, n).await
    }

    fn limits(&self) -> MetaLimits {
        self.inner.limits()
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        self.inner.get_many(keys, opt).await
    }

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo> {
        self.inner.lease_grant(ttl).await
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo> {
        self.inner.lease_keep_alive(id).await
    }

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()> {
        self.inner.lease_revoke(id).await
    }

    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        self.inner.watch(range, start).await
    }
}

#[tokio::test]
async fn s1p1_list_views_orders_filters_and_default_impl_is_empty() {
    let (_store, catalog, db) = setup().await;
    assert!(catalog.list_views(db).await.unwrap().is_empty());
    for name in ["zeta", "Alpha", "beta", "Mid"] {
        catalog
            .create_view(
                db,
                view_as(name, &format!("SELECT '{name}'")),
                false,
                false,
                &AcceptAll,
            )
            .await
            .unwrap();
    }
    let other = catalog.create_database("Other").await.unwrap();
    catalog
        .create_view(other, view("elsewhere"), false, false, &AcceptAll)
        .await
        .unwrap();
    let listed = catalog.list_views(db).await.unwrap();
    let names: Vec<&str> = listed.iter().map(|view| view.name.as_str()).collect();
    assert_eq!(names, ["Alpha", "beta", "Mid", "zeta"]);
    assert_eq!(listed[0].query, "SELECT 'Alpha'");
    let names: Vec<String> = catalog
        .list_views(other)
        .await
        .unwrap()
        .into_iter()
        .map(|view| view.name)
        .collect();
    assert_eq!(names, ["elsewhere"]);

    catalog.drop_view(db, "beta", false).await.unwrap();
    let names: Vec<String> = catalog
        .list_views(db)
        .await
        .unwrap()
        .into_iter()
        .map(|view| view.name)
        .collect();
    assert_eq!(names, ["Alpha", "Mid", "zeta"]);

    catalog
        .drop_database("Db", false, true, ddl_head_prefix)
        .await
        .unwrap();
    assert!(catalog.list_views(db).await.unwrap().is_empty());

    // 未覆盖 list_views 的 CatalogStore 使用默认空实现。
    let plain = DefaultOnlyCatalog;
    assert!(plain.list_views(DbId(1)).await.unwrap().is_empty());
}

/// 只实现 CatalogStore 必需方法的测试替身，用于验证 list_views 默认实现。
struct DefaultOnlyCatalog;

#[async_trait]
impl CatalogStore for DefaultOnlyCatalog {
    async fn create_database(&self, _name: &str) -> Result<DbId> {
        unreachable!()
    }
    async fn database_by_name(&self, _name: &str) -> Result<Option<DatabaseMeta>> {
        unreachable!()
    }
    async fn list_databases(&self) -> Result<Vec<DatabaseMeta>> {
        unreachable!()
    }
    async fn list_tables(&self, _db: DbId) -> Result<Vec<TableMeta>> {
        unreachable!()
    }
    async fn drop_database(
        &self,
        _name: &str,
        _if_exists: bool,
        _force: bool,
        _head_prefix: ferrolap_catalog::HeadPrefix,
    ) -> Result<()> {
        unreachable!()
    }
    async fn finish_drop_database(
        &self,
        _db: DbId,
        _head_prefix: ferrolap_catalog::HeadPrefix,
    ) -> Result<()> {
        unreachable!()
    }
    async fn get_database(&self, _db: DbId) -> Result<Option<DatabaseMeta>> {
        unreachable!()
    }
    async fn allocate_table_id(&self) -> Result<TableId> {
        unreachable!()
    }
    async fn create_table(&self, _db: DbId, _meta: TableMeta, _head: CommitExtras) -> Result<()> {
        unreachable!()
    }
    async fn drop_table(&self, _db: DbId, _table: TableId, _storage_prefix: &str) -> Result<()> {
        unreachable!()
    }
    async fn get_table(&self, _table: TableId) -> Result<Option<TableMeta>> {
        unreachable!()
    }
    async fn table_by_name(&self, _db: DbId, _name: &str) -> Result<Option<TableMeta>> {
        unreachable!()
    }
    async fn alter_table_add_column(
        &self,
        _table: TableId,
        _expected: &TableMeta,
        _column: ferrolap_catalog::AddColumnDefinition,
        _if_not_exists: bool,
    ) -> Result<TableMeta> {
        unreachable!()
    }
    async fn alter_table_drop_column(
        &self,
        _table: TableId,
        _expected: &TableMeta,
        _column_name: &str,
        _if_exists: bool,
    ) -> Result<TableMeta> {
        unreachable!()
    }
    async fn create_external_catalog(
        &self,
        _name: &str,
        _kind: ferrolap_catalog::ExternalCatalogKind,
        _properties: std::collections::BTreeMap<String, String>,
    ) -> Result<ferrolap_common::ExternalCatalogId> {
        unreachable!()
    }
    async fn drop_external_catalog(&self, _name: &str, _if_exists: bool) -> Result<()> {
        unreachable!()
    }
    async fn get_external_catalog(
        &self,
        _name: &str,
    ) -> Result<Option<ferrolap_catalog::ExternalCatalogMeta>> {
        unreachable!()
    }
    async fn list_external_catalogs(&self) -> Result<Vec<ferrolap_catalog::ExternalCatalogMeta>> {
        unreachable!()
    }
}
