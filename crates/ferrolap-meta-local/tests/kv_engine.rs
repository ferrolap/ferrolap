//! KvEngine / MetaStore tests for the redb backend (M3 P2).
//!
//! These tests drive the public `RedbMetaStore` API. The reusable cases come
//! from `ferrolap_catalog::conformance`, including G7/G8 lease and watch.
//! Persistence across close/reopen is a minimal G5 check; the full kill -9
//! suite is P5.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use ferrolap_catalog::conformance;
use ferrolap_catalog::{
    BatchOutcome, IdSequence, MetaKey, MetaLimits, MetaOp, MetaStore, ReadOptions, Revision,
};
use ferrolap_meta_local::{COMMIT_DURABILITY, KvEngine, RedbMetaStore};

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-redb-kv-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn db_path(&self) -> PathBuf {
        self.0.join("ferrolap.redb")
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(dir: &ScratchDir) -> RedbMetaStore {
    RedbMetaStore::open(dir.db_path()).expect("open redb MetaStore")
}

fn open_arc(dir: &ScratchDir) -> Arc<RedbMetaStore> {
    Arc::new(open(dir))
}

#[tokio::test]
async fn limits_and_commit_durability_are_phase0_immediate() {
    let dir = ScratchDir::new("limits");
    let store = open(&dir);
    assert_eq!(store.limits(), MetaLimits::phase0());
    assert!(matches!(COMMIT_DURABILITY, redb::Durability::Immediate));
}

#[tokio::test]
async fn put_get_delete_roundtrip() {
    let dir = ScratchDir::new("roundtrip");
    conformance::put_get_delete_roundtrip(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn batch_applies_all_ops_in_order() {
    let dir = ScratchDir::new("order");
    conformance::batch_applies_all_ops_in_order(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn batch_is_atomic_when_expect_fails() {
    let dir = ScratchDir::new("atomic");
    conformance::batch_is_atomic_when_expect_fails(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn expect_conflict_reports_first_failing_key_in_batch_order() {
    let dir = ScratchDir::new("first-conflict");
    conformance::expect_conflict_reports_first_failing_key_in_batch_order(open_arc(&dir).as_ref())
        .await;
}

#[tokio::test]
async fn expects_see_state_before_the_batch() {
    let dir = ScratchDir::new("pre-batch");
    conformance::expects_see_state_before_the_batch(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn expect_compares_raw_bytes() {
    let dir = ScratchDir::new("raw-bytes");
    conformance::expect_compares_raw_bytes(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn revisions_increase_per_applied_batch() {
    let dir = ScratchDir::new("revisions");
    conformance::revisions_increase_per_applied_batch(open_arc(&dir).as_ref()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_cas_has_exactly_one_winner() {
    let dir = ScratchDir::new("cas");
    conformance::concurrent_cas_has_exactly_one_winner(open_arc(&dir).as_ref()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_counter_increment_via_cas_loses_nothing() {
    let dir = ScratchDir::new("counter");
    conformance::concurrent_counter_increment_via_cas_loses_nothing(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn self_proving_precondition_makes_replay_conflict() {
    let dir = ScratchDir::new("replay");
    conformance::self_proving_precondition_makes_replay_conflict(open_arc(&dir).as_ref()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn next_id_is_monotonic_and_unique() {
    let dir = ScratchDir::new("next-id");
    conformance::next_id_is_monotonic_and_unique(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn get_many_returns_one_consistent_revision() {
    let dir = ScratchDir::new("get-many");
    conformance::get_many_returns_one_consistent_revision(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn list_prefix_is_sorted_and_paginates() {
    let dir = ScratchDir::new("list");
    conformance::list_prefix_is_sorted_and_paginates(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn reads_reject_future_minimum_revision() {
    let dir = ScratchDir::new("min-rev");
    conformance::reads_reject_future_minimum_revision(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn list_ranges_include_maximum_key() {
    let dir = ScratchDir::new("max-key");
    conformance::list_ranges_include_maximum_key(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn limits_are_enforced_without_side_effects() {
    let dir = ScratchDir::new("too-large");
    conformance::limits_are_enforced_without_side_effects(open_arc(&dir).as_ref()).await;
}

#[tokio::test]
async fn applied_batch_and_next_id_survive_reopen() {
    let dir = ScratchDir::new("reopen");
    let key = MetaKey::new("p2/reopen");
    let value = Bytes::from_static(b"persisted");
    let first_ids;
    {
        let store = open(&dir);
        let outcome = store
            .write_batch(vec![MetaOp::Put {
                key: key.clone(),
                value: value.clone(),
            }])
            .await
            .expect("put");
        let BatchOutcome::Applied { revision } = outcome else {
            panic!("put must apply, got {outcome:?}");
        };
        first_ids = store
            .next_id(IdSequence::Table, 3)
            .await
            .expect("allocate table IDs");
        assert_eq!(first_ids, 1..4);
        assert_eq!(
            store
                .get(key.as_slice(), ReadOptions::default())
                .await
                .expect("read before close"),
            Some(value.clone())
        );
        let _ = revision;
        drop(store);
    }
    let store = open(&dir);
    assert_eq!(
        store
            .get(key.as_slice(), ReadOptions::default())
            .await
            .expect("read after reopen"),
        Some(value)
    );
    let next = store
        .next_id(IdSequence::Table, 1)
        .await
        .expect("table IDs must not go backwards after reopen");
    assert_eq!(next, 4..5);
    assert_eq!(
        store
            .next_id(IdSequence::Db, 1)
            .await
            .expect("other sequences stay independent"),
        1..2
    );
}

#[tokio::test]
async fn lease_grant_keep_alive_revoke() {
    let dir = ScratchDir::new("lease");
    conformance::lease_grant_keep_alive_revoke(open_arc(&dir).as_ref()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_now_delivers_later_events_in_revision_order() {
    let dir = ScratchDir::new("watch-now");
    conformance::watch_now_delivers_later_events_in_revision_order(open_arc(&dir).as_ref()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_initial_snapshot_then_live() {
    let dir = ScratchDir::new("watch-snap");
    conformance::watch_initial_snapshot_then_live(open_arc(&dir).as_ref()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_from_revision_replays_history() {
    let dir = ScratchDir::new("watch-hist");
    conformance::watch_from_revision_replays_history(open_arc(&dir).as_ref()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_conflicting_batch_emits_no_events() {
    let dir = ScratchDir::new("watch-quiet");
    conformance::watch_conflicting_batch_emits_no_events(open_arc(&dir).as_ref()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redb_conformance_run_all() {
    // Keep scratch directories alive until every case has finished; run_all
    // drops each store after the case, but the temp files must outlive that.
    let dirs = Mutex::new(Vec::new());
    conformance::run_all(|| {
        let dir = ScratchDir::new("run-all");
        let store = open_arc(&dir);
        dirs.lock().expect("scratch dir list").push(dir);
        store
    })
    .await;
}

#[tokio::test]
async fn apply_batch_reaps_expired_leases_before_applying() {
    let dir = ScratchDir::new("apply-batch-reap");
    let bound = MetaKey::new("p3/reap/bound");
    let other = MetaKey::new("p3/reap/other");
    let revision_before;
    {
        let store = open(&dir);
        let lease = store
            .lease_grant(Duration::from_millis(50))
            .await
            .expect("grant");
        let outcome = store
            .write_batch(vec![MetaOp::PutLeased {
                key: bound.clone(),
                value: Bytes::from_static(b"leased"),
                lease: lease.id,
            }])
            .await
            .expect("put leased");
        let BatchOutcome::Applied { revision } = outcome else {
            panic!("put leased must apply, got {outcome:?}");
        };
        revision_before = revision;
        tokio::time::sleep(Duration::from_millis(80)).await;
        drop(store);
    }
    {
        let db = redb::Database::open(dir.db_path()).expect("reopen redb");
        let mut txn = db.begin_write().expect("begin write");
        txn.set_durability(COMMIT_DURABILITY)
            .expect("Immediate durability");
        let outcome = KvEngine::apply_batch(
            &txn,
            &[MetaOp::Put {
                key: other.clone(),
                value: Bytes::from_static(b"other"),
            }],
        )
        .expect("apply_batch");
        let BatchOutcome::Applied { revision } = outcome else {
            panic!("apply_batch must apply, got {outcome:?}");
        };
        // Reclamation of the bound key takes one revision; the put takes the next.
        assert_eq!(
            revision,
            Revision(revision_before.0 + 2),
            "apply_batch must reap expired bindings before applying the batch"
        );
        txn.commit().expect("commit");
    }
    let store = open(&dir);
    assert_eq!(
        store
            .get(bound.as_slice(), ReadOptions::default())
            .await
            .expect("get bound"),
        None,
        "expired leased key must be deleted, not only hidden"
    );
    assert_eq!(
        store
            .get(other.as_slice(), ReadOptions::default())
            .await
            .expect("get other"),
        Some(Bytes::from_static(b"other"))
    );
}
