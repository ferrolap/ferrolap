//! Reusable conformance suite for the `MetaStore` in `docs/design/metadata.md`
//! §1.3, covering the single-node aspects of §1.4 (G1–G9) and §1.7 limits.
//! Durability (G5), cluster behavior and fault injection are out of scope.
//! Clock-driven lease expiry (G8) is checked in the memory store's unit tests
//! with `ManualClock`.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{FutureExt, StreamExt, future::join_all};

use crate::{
    BatchOutcome, IdSequence, KEY_SPACE_END_LEN, KeyRange, LimitKind, MetaError, MetaKey, MetaOp,
    MetaStore, ReadConsistency, ReadOptions, Revision, WatchEvent, WatchStart, WatchStream,
};

const READ: ReadOptions = ReadOptions {
    consistency: ReadConsistency::Linearizable,
    min_revision: None,
};

fn put(key: &str, value: &'static str) -> MetaOp {
    MetaOp::Put {
        key: MetaKey::new(key.to_owned()),
        value: Bytes::from_static(value.as_bytes()),
    }
}

fn delete(key: &'static str) -> MetaOp {
    MetaOp::Delete {
        key: MetaKey::new(key),
    }
}

fn expect(key: &'static str, value: Option<&'static str>) -> MetaOp {
    MetaOp::Expect {
        key: MetaKey::new(key),
        expected: value.map(Bytes::from),
    }
}

async fn apply(store: &impl MetaStore, ops: Vec<MetaOp>) -> Revision {
    match store
        .write_batch(ops)
        .await
        .expect("valid batch must succeed")
    {
        BatchOutcome::Applied { revision } => revision,
        conflict => panic!("expected Applied, got {conflict:?}"),
    }
}

async fn value(store: &impl MetaStore, key: &str) -> Option<Bytes> {
    store
        .get(key.as_bytes(), READ)
        .await
        .expect("linearizable read must succeed")
}

async fn conflict(
    store: &impl MetaStore,
    ops: Vec<MetaOp>,
    key: &'static str,
    actual: Option<&'static str>,
) {
    assert_eq!(
        store.write_batch(ops).await,
        Ok(BatchOutcome::Conflict {
            key: MetaKey::new(key),
            actual: actual.map(Bytes::from)
        }),
        "batch must return its first failing expectation and current bytes"
    );
}

fn put_event(key: &'static str, value: &'static str, revision: Revision) -> WatchEvent {
    WatchEvent::Put {
        key: MetaKey::new(key),
        value: Bytes::from(value),
        revision,
    }
}

async fn events(stream: &mut WatchStream, expected: &[WatchEvent]) {
    for event in expected {
        assert_eq!(
            stream.next().await.as_ref(),
            Some(&Ok(event.clone())),
            "unexpected watch event"
        );
    }
    assert!(
        stream.next().now_or_never().is_none(),
        "watch should stay open without extra events"
    );
}

/// Checks linearizable reads after a put and a delete, including a missing key.
pub async fn put_get_delete_roundtrip<S: MetaStore>(store: &S) {
    let key = "conf/roundtrip/key";
    apply(store, vec![put(key, "value")]).await;
    assert_eq!(
        value(store, key).await,
        Some(Bytes::from_static(b"value")),
        "read must see the applied put"
    );
    apply(store, vec![delete(key)]).await;
    assert_eq!(
        value(store, key).await,
        None,
        "read must see the applied delete"
    );
    assert_eq!(
        value(store, "conf/roundtrip/missing").await,
        None,
        "unknown key must be absent"
    );
}

/// Checks that later writes to the same key win within a batch.
pub async fn batch_applies_all_ops_in_order<S: MetaStore>(store: &S) {
    let kept = "conf/order/kept";
    let removed = "conf/order/removed";
    let revision = apply(
        store,
        vec![
            put(kept, "first"),
            put(kept, "last"),
            put(removed, "first"),
            delete(removed),
        ],
    )
    .await;
    let (observed, values) = store
        .get_many(&[MetaKey::new(kept), MetaKey::new(removed)], READ)
        .await
        .expect("get_many");
    assert_eq!(
        values,
        [Some(Bytes::from_static(b"last")), None],
        "later operations must win"
    );
    assert!(
        observed >= revision,
        "snapshot must include the applied batch"
    );
}

/// Checks that a conflict leaves both data and the write revision unchanged.
pub async fn batch_is_atomic_when_expect_fails<S: MetaStore>(store: &S) {
    let (a, b, c) = ("conf/atomic/a", "conf/atomic/b", "conf/atomic/c");
    let before = apply(store, vec![put(b, "original")]).await;
    conflict(
        store,
        vec![put(a, "new"), expect(b, Some("wrong")), put(c, "new")],
        b,
        Some("original"),
    )
    .await;
    assert_eq!(
        value(store, a).await,
        None,
        "write before failed expectation leaked"
    );
    assert_eq!(
        value(store, c).await,
        None,
        "write after failed expectation leaked"
    );
    assert_eq!(
        apply(store, vec![put(b, "next")]).await.0,
        before.0 + 1,
        "conflict consumed a revision"
    );
}

/// Checks that conflicting expectations are reported in batch order.
pub async fn expect_conflict_reports_first_failing_key_in_batch_order<S: MetaStore>(store: &S) {
    let (x, y) = ("conf/first/x", "conf/first/y");
    apply(store, vec![put(x, "x"), put(y, "y")]).await;
    conflict(
        store,
        vec![expect(x, Some("wrong")), expect(y, Some("wrong"))],
        x,
        Some("x"),
    )
    .await;
    conflict(
        store,
        vec![expect(y, Some("wrong")), expect(x, Some("wrong"))],
        y,
        Some("y"),
    )
    .await;
    conflict(store, vec![expect(x, None)], x, Some("x")).await;
    let absent = "conf/first/absent";
    conflict(store, vec![expect(absent, Some("wrong"))], absent, None).await;
}

/// Checks that all expectations see the pre-batch state.
pub async fn expects_see_state_before_the_batch<S: MetaStore>(store: &S) {
    let key = "conf/prestate/key";
    conflict(
        store,
        vec![put(key, "v"), expect(key, Some("v"))],
        key,
        None,
    )
    .await;
    apply(store, vec![expect(key, None), put(key, "v")]).await;
    assert_eq!(
        value(store, key).await,
        Some(Bytes::from_static(b"v")),
        "successful conditional put must be visible"
    );
}

/// Checks that expectations compare exact bytes.
pub async fn expect_compares_raw_bytes<S: MetaStore>(store: &S) {
    let key = "conf/raw/json";
    let json = r#"{"a":1}"#;
    apply(store, vec![put(key, json)]).await;
    conflict(
        store,
        vec![expect(key, Some(r#"{ "a": 1 }"#))],
        key,
        Some(json),
    )
    .await;
    apply(store, vec![expect(key, Some(json))]).await;
}

/// Checks increasing write revisions and monotonic read revisions.
pub async fn revisions_increase_per_applied_batch<S: MetaStore>(store: &S) {
    let key = "conf/revisions/key";
    let mut previous = apply(store, vec![put(key, "one")]).await;
    for contents in ["two", "three"] {
        let applied = apply(store, vec![put(key, contents)]).await;
        assert!(applied > previous, "applied batches must advance revision");
        let page = store
            .list(KeyRange::prefix(b"conf/revisions/"), 1, None, READ)
            .await
            .expect("list");
        assert!(page.revision >= applied, "list revision regressed");
        let (observed, _) = store
            .get_many(&[MetaKey::new(key)], READ)
            .await
            .expect("get_many");
        assert!(observed >= page.revision, "get_many revision regressed");
        previous = observed;
    }
}

/// Checks that exactly one concurrent insert-if-absent succeeds.
pub async fn concurrent_cas_has_exactly_one_winner<S: MetaStore>(store: &S) {
    let key = MetaKey::new("conf/cas/key");
    let outcomes = join_all((0..16).map(|id| {
        let key = &key;
        async move {
            let candidate = Bytes::from(id.to_string());
            let outcome = store
                .write_batch(vec![
                    MetaOp::Expect {
                        key: key.clone(),
                        expected: None,
                    },
                    MetaOp::Put {
                        key: key.clone(),
                        value: candidate.clone(),
                    },
                ])
                .await
                .expect("CAS write");
            (candidate, outcome)
        }
    }))
    .await;
    let winners: Vec<_> = outcomes
        .iter()
        .filter(|(_, outcome)| matches!(outcome, BatchOutcome::Applied { .. }))
        .collect();
    assert_eq!(winners.len(), 1, "exactly one CAS must win");
    let winner = &winners[0].0;
    for (candidate, outcome) in &outcomes {
        if candidate != winner {
            assert_eq!(
                *outcome,
                BatchOutcome::Conflict {
                    key: key.clone(),
                    actual: Some(winner.clone())
                },
                "loser must observe the winner's value"
            );
        }
    }
    assert_eq!(
        value(store, "conf/cas/key").await.as_ref(),
        Some(winner),
        "winner must be visible"
    );
}

/// Checks that CAS retries preserve every concurrent counter increment.
pub async fn concurrent_counter_increment_via_cas_loses_nothing<S: MetaStore>(store: &S) {
    let name = "conf/counter/key";
    let key = MetaKey::new(name);
    apply(store, vec![put(name, "0")]).await;
    join_all((0..8).map(|_| async {
        for _ in 0..25 {
            // Every legitimate conflict corresponds to an increment by another worker.
            for attempt in 0..200 {
                let current = value(store, name).await.expect("counter exists");
                let count: u32 = std::str::from_utf8(&current)
                    .expect("UTF-8")
                    .parse()
                    .expect("decimal counter");
                let outcome = store
                    .write_batch(vec![
                        MetaOp::Expect {
                            key: key.clone(),
                            expected: Some(current),
                        },
                        MetaOp::Put {
                            key: key.clone(),
                            value: Bytes::from((count + 1).to_string()),
                        },
                    ])
                    .await
                    .expect("counter CAS");
                if matches!(outcome, BatchOutcome::Applied { .. }) {
                    break;
                }
                assert!(
                    attempt < 199,
                    "counter CAS repeatedly failed without progress"
                );
            }
        }
    }))
    .await;
    assert_eq!(
        value(store, name).await,
        Some(Bytes::from_static(b"200")),
        "all increments must be retained"
    );
}

/// Checks that a self-proving expectation identifies a completed batch on replay.
pub async fn self_proving_precondition_makes_replay_conflict<S: MetaStore>(store: &S) {
    let (txn, other) = ("conf/replay/txn", "conf/replay/other");
    apply(store, vec![put(txn, "PREPARE")]).await;
    let batch = vec![
        expect(txn, Some("PREPARE")),
        put(txn, "VISIBLE"),
        put(other, "side effect"),
    ];
    apply(store, batch.clone()).await;
    assert_eq!(
        value(store, other).await,
        Some(Bytes::from_static(b"side effect")),
        "first apply must write the companion key"
    );
    apply(store, vec![put(other, "later write")]).await;
    conflict(store, batch, txn, Some("VISIBLE")).await;
    assert_eq!(
        value(store, other).await,
        Some(Bytes::from_static(b"later write")),
        "replay must preserve the companion key"
    );
}

/// Checks that independent sequences start at one, ignore zero allocations,
/// and yield unique IDs under concurrency.
pub async fn next_id_is_monotonic_and_unique<S: MetaStore>(store: &S) {
    let sequences = [
        IdSequence::Db,
        IdSequence::Table,
        IdSequence::Partition,
        IdSequence::Txn,
        IdSequence::Stage,
        IdSequence::RlJob,
        IdSequence::Node,
        IdSequence::Pin,
        IdSequence::ExternalCatalog,
    ];
    for seq in sequences {
        assert_eq!(
            store
                .next_id(seq, 0)
                .await
                .expect("initial zero allocation"),
            1..1,
            "an unused sequence must start at one"
        );
        assert_eq!(
            store.next_id(seq, 3).await.expect("first allocation"),
            1..4,
            "first allocation must contain IDs one through three"
        );
    }
    for seq in sequences {
        assert_eq!(
            store.next_id(seq, 0).await.expect("zero allocation"),
            4..4,
            "zero allocation must leave the sequence unchanged"
        );
        assert_eq!(
            store.next_id(seq, 2).await.expect("next allocation"),
            4..6,
            "other sequences must leave this sequence unchanged"
        );
    }
    let mut ids: Vec<_> = join_all((0..16).map(|_| store.next_id(IdSequence::Db, 10)))
        .await
        .into_iter()
        .flat_map(|result| result.expect("concurrent ID allocation"))
        .collect();
    assert_eq!(ids.len(), 160, "all allocations must return ten IDs");
    ids.sort_unstable();
    assert!(
        ids.windows(2).all(|pair| pair[0] < pair[1]),
        "concurrent IDs must be unique"
    );
}

/// Checks that multi-key reads preserve request order and return one revision.
pub async fn get_many_returns_one_consistent_revision<S: MetaStore>(store: &S) {
    let (a, b) = ("conf/many/a", "conf/many/b");
    let applied = apply(store, vec![put(a, "a"), put(b, "b")]).await;
    let keys = [
        MetaKey::new(b),
        MetaKey::new("conf/many/missing"),
        MetaKey::new(a),
        MetaKey::new(b),
    ];
    let (revision, found) = store
        .get_many(&keys, READ)
        .await
        .expect("multi-key snapshot");
    assert!(
        revision >= applied,
        "snapshot must include the applied batch"
    );
    assert_eq!(
        found,
        [
            Some(Bytes::from_static(b"b")),
            None,
            Some(Bytes::from_static(b"a")),
            Some(Bytes::from_static(b"b"))
        ],
        "results must follow the requested key order"
    );
    let (empty_revision, empty) = store.get_many(&[], READ).await.expect("empty snapshot");
    assert!(empty.is_empty(), "empty read must have no values");
    assert!(empty_revision >= revision, "empty read revision regressed");
}

/// Checks byte-sorted prefix scans, opaque cursor pagination, and zero-limit errors.
pub async fn list_prefix_is_sorted_and_paginates<S: MetaStore>(store: &S) {
    let range = KeyRange::prefix(b"conf/list/p/");
    let expected: Vec<_> = (0..7)
        .map(|id| {
            (
                MetaKey::new(format!("conf/list/p/{id}")),
                Bytes::from_static(b"v"),
            )
        })
        .collect();
    let mut ops: Vec<_> = expected
        .iter()
        .rev()
        .map(|(key, value)| MetaOp::Put {
            key: key.clone(),
            value: value.clone(),
        })
        .collect();
    ops.extend([
        put("conf/list/p.", "outside"),
        put("conf/list/p0", "outside"),
        put("conf/list/q/key", "outside"),
    ]);
    let revision = apply(store, ops).await;
    let page = store
        .list(range.clone(), 10, None, READ)
        .await
        .expect("full prefix scan");
    assert_eq!(
        page.pairs, expected,
        "prefix scan must return only sorted matching keys"
    );
    assert_eq!(page.next, None, "full scan has no next cursor");
    let empty = store
        .list(KeyRange::new("", ""), 10, None, READ)
        .await
        .expect("empty range scan");
    assert!(empty.pairs.is_empty());
    assert_eq!(empty.next, None);
    let mut cursor = None;
    let mut previous = revision;
    for chunk in expected.chunks(3) {
        let page = store
            .list(range.clone(), 3, cursor, READ)
            .await
            .expect("prefix page");
        assert_eq!(
            page.pairs, chunk,
            "page must return the next keys without gaps"
        );
        assert!(page.revision >= previous, "page revision regressed");
        previous = page.revision;
        cursor = page.next;
        assert_eq!(
            cursor.is_none(),
            chunk.len() < 3,
            "cursor must exist only before the final page"
        );
    }
    assert!(
        matches!(
            store.list(range, 0, None, READ).await,
            Err(MetaError::Internal(_))
        ),
        "zero page limit must be rejected with an internal error"
    );
}

/// Checks that single-node reads accept the current revision and reject a future one.
pub async fn reads_reject_future_minimum_revision<S: MetaStore>(store: &S) {
    let key = "conf/min-revision/key";
    let revision = apply(store, vec![put(key, "value")]).await;
    let keys = [MetaKey::new(key)];
    for consistency in [
        ReadConsistency::Linearizable,
        ReadConsistency::LeaseRead,
        ReadConsistency::Local,
    ] {
        let current = ReadOptions {
            consistency,
            min_revision: Some(revision),
        };
        assert!(store.get(key.as_bytes(), current).await.is_ok());
        assert!(store.get_many(&keys, current).await.is_ok());
        assert!(store.list(KeyRange::all(), 1, None, current).await.is_ok());

        let opt = ReadOptions {
            consistency,
            min_revision: Some(Revision(revision.0 + 1)),
        };
        assert_eq!(
            store.get(key.as_bytes(), opt).await,
            Err(MetaError::Unavailable)
        );
        assert_eq!(
            store.get_many(&keys, opt).await,
            Err(MetaError::Unavailable)
        );
        assert_eq!(
            store.list(KeyRange::all(), 1, None, opt).await,
            Err(MetaError::Unavailable)
        );
    }
}

/// Checks that full and all-`0xFF` prefix scans include the largest accepted key.
pub async fn list_ranges_include_maximum_key<S: MetaStore>(store: &S) {
    let max_key_bytes = store.limits().max_key_bytes;
    assert!(
        max_key_bytes < KEY_SPACE_END_LEN,
        "Metadata r2.7 §1.10 requires every implementation's max_key_bytes to be at most 1024; got {max_key_bytes}"
    );

    let key = MetaKey::new(vec![u8::MAX; max_key_bytes]);
    let mut expected = Vec::new();
    if let Some(shorter_len) = max_key_bytes.checked_sub(1) {
        expected.push((MetaKey::new(vec![u8::MAX; shorter_len]), Bytes::new()));
    }
    expected.push((key.clone(), Bytes::new()));
    let ops = expected
        .iter()
        .map(|(key, value)| MetaOp::Put {
            key: key.clone(),
            value: value.clone(),
        })
        .collect();
    apply(store, ops).await;

    let page = store
        .list(KeyRange::prefix(key.as_slice()), 2, None, READ)
        .await
        .expect("all-0xFF prefix scan");
    assert_eq!(page.pairs, [(key, Bytes::new())]);
    assert_eq!(page.next, None);

    let page = store
        .list(KeyRange::all(), 2, None, READ)
        .await
        .expect("full boundary scan");
    assert_eq!(page.pairs, expected);
    assert_eq!(page.next, None);
}

async fn rejected(store: &impl MetaStore, ops: Vec<MetaOp>, limit: LimitKind, actual: usize) {
    assert_eq!(
        store.write_batch(ops).await,
        Err(MetaError::TooLarge {
            limit,
            actual: actual as u64
        }),
        "oversized batch must report the violated limit"
    );
    assert_eq!(
        value(store, "conf/limits/first").await,
        None,
        "oversized batch leaked a write"
    );
}

/// Checks reported batch limits, rejection atomicity and the exact operation limit.
pub async fn limits_are_enforced_without_side_effects<S: MetaStore>(store: &S) {
    const BUDGET: usize = 64 * 1024 * 1024;
    const FIRST: &str = "conf/limits/first";
    let limits = store.limits();
    if let Some(count) = limits.max_batch_ops.checked_add(1)
        && count <= BUDGET / std::mem::size_of::<MetaOp>()
    {
        let mut ops = vec![expect("conf/limits/absent", None); count];
        ops[0] = put(FIRST, "");
        rejected(store, ops, LimitKind::BatchOps, count).await;
    }
    let can_prepend = limits.max_batch_ops >= 2
        && limits.max_key_bytes >= FIRST.len()
        && limits.max_batch_bytes >= FIRST.len();
    if let Some(size) = limits.max_key_bytes.checked_add(1)
        && size <= BUDGET - FIRST.len()
        && limits.max_batch_ops > 0
    {
        let key = MetaKey::new(vec![b'k'; size]);
        let mut ops = Vec::new();
        if can_prepend {
            ops.push(put(FIRST, ""));
        }
        ops.push(MetaOp::Put {
            key: key.clone(),
            value: Bytes::new(),
        });
        rejected(store, ops, LimitKind::KeyBytes, size).await;
        assert_eq!(
            store
                .get(key.as_slice(), READ)
                .await
                .expect("oversized key read"),
            None,
            "oversized key leaked"
        );
    }
    if let Some(size) = limits.max_value_bytes.checked_add(1)
        && size <= BUDGET - FIRST.len()
        && limits.max_batch_ops > 0
        && limits.max_key_bytes >= FIRST.len()
    {
        let mut ops = Vec::new();
        if can_prepend {
            ops.push(put(FIRST, ""));
        }
        ops.push(MetaOp::Put {
            key: MetaKey::new(FIRST),
            value: Bytes::from(vec![0; size]),
        });
        rejected(store, ops, LimitKind::ValueBytes, size).await;
    }

    if limits.max_batch_bytes < BUDGET && limits.max_key_bytes >= FIRST.len() {
        let bytes_per_op = FIRST.len() + limits.max_value_bytes.min(BUDGET - FIRST.len());
        let count = limits.max_batch_bytes / bytes_per_op + 1;
        let total = limits.max_batch_bytes + 1;
        let actual = ((count - 1) * bytes_per_op + FIRST.len()).max(total);
        if count <= limits.max_batch_ops
            && count <= BUDGET.saturating_sub(actual) / std::mem::size_of::<MetaOp>()
        {
            let ops: Vec<_> = (0..count)
                .map(|index| {
                    let remaining = total - index * bytes_per_op;
                    let value = vec![0; remaining.clamp(FIRST.len(), bytes_per_op) - FIRST.len()];
                    MetaOp::Put {
                        key: MetaKey::new(FIRST),
                        value: Bytes::from(value),
                    }
                })
                .collect();
            rejected(store, ops, LimitKind::BatchBytes, actual).await;
        }
    }

    let max_ops = limits.max_batch_ops;
    let last_key_len = max_ops.checked_sub(2).map_or(FIRST.len(), |last| {
        format!("conf/limits/check/{last}").len()
    });
    if max_ops > 0
        && max_ops <= BUDGET / (std::mem::size_of::<MetaOp>() + last_key_len)
        && limits.max_key_bytes >= last_key_len.max(FIRST.len())
    {
        let mut bytes = FIRST.len();
        let ops = (0..max_ops - 1)
            .map(|index| {
                let key = format!("conf/limits/check/{index}");
                bytes += key.len();
                MetaOp::Expect {
                    key: MetaKey::new(key),
                    expected: None,
                }
            })
            .chain(std::iter::once(put(FIRST, "")))
            .collect();
        if bytes <= limits.max_batch_bytes {
            apply(store, ops).await;
            assert_eq!(
                value(store, FIRST).await,
                Some(Bytes::new()),
                "exact operation limit must be accepted"
            );
        }
    }
}

/// Checks lease lifecycle, missing-lease atomicity and detaching plain puts.
pub async fn lease_grant_keep_alive_revoke<S: MetaStore>(store: &S) {
    let ttl = Duration::from_secs(3600);
    let first = store.lease_grant(ttl).await.expect("first lease");
    let second = store.lease_grant(ttl).await.expect("second lease");
    assert_ne!(first.id, second.id, "leases must have distinct IDs");
    assert_eq!(
        store.lease_keep_alive(first.id).await,
        Ok(first.clone()),
        "keep alive must preserve lease identity and TTL"
    );
    let (bound, detached, other) = (
        "conf/lease/bound",
        "conf/lease/detached",
        "conf/lease/other",
    );
    let leased = |key| MetaOp::PutLeased {
        key: MetaKey::new(key),
        value: Bytes::from_static(b"leased"),
        lease: first.id,
    };
    apply(store, vec![leased(bound), leased(detached)]).await;
    assert_eq!(
        value(store, bound).await,
        Some(Bytes::from_static(b"leased")),
        "leased key must be readable"
    );
    apply(store, vec![put(detached, "plain")]).await;
    store.lease_revoke(first.id).await.expect("revoke lease");
    assert_eq!(
        value(store, bound).await,
        None,
        "revoke must delete bound key"
    );
    assert_eq!(
        value(store, detached).await,
        Some(Bytes::from_static(b"plain")),
        "plain put must detach the key"
    );
    assert_eq!(
        store.lease_revoke(first.id).await,
        Err(MetaError::LeaseNotFound(first.id)),
        "second revoke must reject missing lease"
    );
    assert_eq!(
        store.lease_keep_alive(first.id).await,
        Err(MetaError::LeaseNotFound(first.id)),
        "renewal must reject missing lease"
    );
    assert_eq!(
        store
            .write_batch(vec![put(other, "new"), leased(bound)])
            .await,
        Err(MetaError::LeaseNotFound(first.id)),
        "put must reject missing lease"
    );
    assert_eq!(
        value(store, other).await,
        None,
        "missing lease must reject the entire batch"
    );
}

/// Checks that a watch from now delivers later matching events in batch order.
pub async fn watch_now_delivers_later_events_in_revision_order<S: MetaStore>(store: &S) {
    let (a, b) = ("conf/now/a", "conf/now/b");
    apply(store, vec![put("conf/now/old", "old")]).await;
    let mut watch = store
        .watch(KeyRange::prefix(b"conf/now/"), WatchStart::Now)
        .await
        .expect("watch now");
    let first = apply(store, vec![put(a, "first"), put(b, "second")]).await;
    let second = apply(store, vec![delete(a), put("conf/other", "outside")]).await;
    let third = apply(store, vec![put(b, "third")]).await;
    assert!(
        first < second && second < third,
        "write revisions must increase"
    );
    events(
        &mut watch,
        &[
            put_event(a, "first", first),
            put_event(b, "second", first),
            WatchEvent::Delete {
                key: MetaKey::new(a),
                revision: second,
            },
            put_event(b, "third", third),
        ],
    )
    .await;
}

/// Checks key-ordered initial snapshots, the sync marker and subsequent live events.
pub async fn watch_initial_snapshot_then_live<S: MetaStore>(store: &S) {
    let (a, b) = ("conf/snapshot/a", "conf/snapshot/b");
    apply(store, vec![put(b, "older")]).await;
    let newer = apply(store, vec![put(a, "newer")]).await;
    let mut watch = store
        .watch(
            KeyRange::prefix(b"conf/snapshot/"),
            WatchStart::InitialSnapshot,
        )
        .await
        .expect("snapshot watch");
    let live = apply(store, vec![put(a, "live")]).await;
    assert!(live > newer, "live revision must follow snapshot");
    events(
        &mut watch,
        &[
            put_event(a, "newer", newer),
            put_event(b, "older", newer),
            WatchEvent::Synced { revision: newer },
            put_event(a, "live", live),
        ],
    )
    .await;
}

/// Checks inclusive replay and its transition to live events.
pub async fn watch_from_revision_replays_history<S: MetaStore>(store: &S) {
    let key = "conf/history/key";
    apply(store, vec![put(key, "first")]).await;
    let second = apply(store, vec![put(key, "second")]).await;
    let third = apply(store, vec![put(key, "third")]).await;
    let mut watch = store
        .watch(
            KeyRange::prefix(b"conf/history/"),
            WatchStart::FromRevision(second),
        )
        .await
        .expect("replay watch");
    let live = apply(store, vec![put(key, "live")]).await;
    events(
        &mut watch,
        &[
            put_event(key, "second", second),
            put_event(key, "third", third),
            put_event(key, "live", live),
        ],
    )
    .await;
}

/// Checks that a conflicting batch publishes no events.
pub async fn watch_conflicting_batch_emits_no_events<S: MetaStore>(store: &S) {
    let key = "conf/quiet/key";
    let mut watch = store
        .watch(KeyRange::prefix(b"conf/quiet/"), WatchStart::Now)
        .await
        .expect("watch now");
    conflict(
        store,
        vec![put(key, "new"), expect(key, Some("wrong"))],
        key,
        None,
    )
    .await;
    assert!(
        watch.next().now_or_never().is_none(),
        "conflict must leave the watch open and empty"
    );
    let revision = apply(store, vec![put(key, "live")]).await;
    events(&mut watch, &[put_event(key, "live", revision)]).await;
}

/// Runs every conformance case, constructing a fresh store before each case.
///
/// Run under a test deadline so a backend that stops delivering watch events
/// fails the test even if its stream stays open.
pub async fn run_all<S, F>(make: F)
where
    S: MetaStore,
    F: Fn() -> Arc<S>,
{
    put_get_delete_roundtrip(make().as_ref()).await;
    batch_applies_all_ops_in_order(make().as_ref()).await;
    batch_is_atomic_when_expect_fails(make().as_ref()).await;
    expect_conflict_reports_first_failing_key_in_batch_order(make().as_ref()).await;
    expects_see_state_before_the_batch(make().as_ref()).await;
    expect_compares_raw_bytes(make().as_ref()).await;
    revisions_increase_per_applied_batch(make().as_ref()).await;
    concurrent_cas_has_exactly_one_winner(make().as_ref()).await;
    concurrent_counter_increment_via_cas_loses_nothing(make().as_ref()).await;
    self_proving_precondition_makes_replay_conflict(make().as_ref()).await;
    next_id_is_monotonic_and_unique(make().as_ref()).await;
    get_many_returns_one_consistent_revision(make().as_ref()).await;
    list_prefix_is_sorted_and_paginates(make().as_ref()).await;
    reads_reject_future_minimum_revision(make().as_ref()).await;
    list_ranges_include_maximum_key(make().as_ref()).await;
    limits_are_enforced_without_side_effects(make().as_ref()).await;
    lease_grant_keep_alive_revoke(make().as_ref()).await;
    watch_now_delivers_later_events_in_revision_order(make().as_ref()).await;
    watch_initial_snapshot_then_live(make().as_ref()).await;
    watch_from_revision_replays_history(make().as_ref()).await;
    watch_conflicting_batch_emits_no_events(make().as_ref()).await;
}
