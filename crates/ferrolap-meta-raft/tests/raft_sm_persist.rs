//! Persist last_applied / snapshot build+install for RedbRaftStateMachine.

use bytes::Bytes;
use ferrolap_catalog::{IdSequence, MetaKey, MetaOp, MetaStore, ReadConsistency, ReadOptions};
use ferrolap_meta_raft::{IdSequenceWire, RaftCommand, RedbRaftStateMachine, TypeConfig};
use futures::stream;
use openraft::EntryPayload;
use openraft::entry::RaftEntry;
use openraft::storage::RaftSnapshotBuilder;
use openraft::storage::RaftStateMachine;
use openraft::testing::log_id;
use openraft::testing::membership_ent;
use openraft::type_config::alias::EntryOf;
use std::collections::BTreeSet;

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("ferrolap-raft-sm-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn put(key: &str, value: &str) -> RaftCommand {
    RaftCommand::write_batch(&[MetaOp::Put {
        key: MetaKey::new(key.as_bytes().to_vec()),
        value: Bytes::from(value.as_bytes().to_vec()),
    }])
}

async fn apply_normal(sm: &mut RedbRaftStateMachine, index: u64, cmd: RaftCommand) {
    let entry =
        EntryOf::<TypeConfig>::new(log_id::<TypeConfig>(1, 1, index), EntryPayload::Normal(cmd));
    sm.apply(stream::iter([Ok((entry, None))]))
        .await
        .expect("apply");
}

#[tokio::test]
async fn restart_restores_applied_and_does_not_reallocate_ids() {
    let dir = temp_dir("restart");
    let path = dir.join("kv.redb");

    let applied_before = {
        let mut sm = RedbRaftStateMachine::open(&path).expect("open");
        // Membership first so last_membership is non-default.
        let mem = membership_ent::<TypeConfig>(1, 1, 1, vec![BTreeSet::from([1])]);
        sm.apply(stream::iter([Ok((mem, None))]))
            .await
            .expect("membership");

        apply_normal(
            &mut sm,
            2,
            RaftCommand::NextId {
                seq: IdSequenceWire::Txn,
                n: 3,
            },
        )
        .await;
        apply_normal(&mut sm, 3, RaftCommand::LeaseGrant { ttl_ms: 60_000 }).await;
        apply_normal(&mut sm, 4, put("k", "v")).await;

        let (last, membership) = sm.applied_state().await.expect("applied");
        assert_eq!(last.map(|id| id.index), Some(4));
        assert!(membership.membership().voter_ids().any(|id| id == 1));

        // IDs 1..4 allocated (n=3 starting at 1).
        let again = sm
            .store()
            .next_id(IdSequence::Txn, 1)
            .await
            .expect("direct next_id after apply");
        // Direct MetaStore next_id bypasses raft meta; only used to observe counter.
        // Applied raft NextId consumed 1..4, so counter is at 4; direct alloc -> 4..5.
        assert_eq!(again, 4..5);
        last
    };

    // Re-open: applied meta restored; NextId via apply must not restart at 1.
    {
        let mut sm = RedbRaftStateMachine::open(&path).expect("reopen");
        let (last, membership) = sm.applied_state().await.expect("applied after reopen");
        assert_eq!(last, applied_before);
        assert!(membership.membership().voter_ids().any(|id| id == 1));

        let got = sm
            .store()
            .get(
                b"k",
                ReadOptions {
                    consistency: ReadConsistency::Local,
                    min_revision: None,
                },
            )
            .await
            .expect("get");
        assert_eq!(got.as_deref(), Some(b"v".as_slice()));

        apply_normal(
            &mut sm,
            5,
            RaftCommand::NextId {
                seq: IdSequenceWire::Txn,
                n: 1,
            },
        )
        .await;
        // After restart the sys counter is 5 (4 from raft + 1 direct). Next raft alloc -> 5..6.
        // Wait - on reopen we only have raft-applied state. The direct next_id(4..5) was
        // also persisted to sys. So counter is 5. Raft NextId n=1 -> 5..6.
        // Actually the test intent: raft NextId must not re-issue 1..4.
        // Verify by checking the response path through apply_with_raft_meta via store counter:
        let peek = sm.store().next_id(IdSequence::Txn, 0).await.expect("peek");
        assert!(
            peek.start >= 5,
            "txn id counter must not reset after restart, got {peek:?}"
        );

        apply_normal(&mut sm, 6, RaftCommand::LeaseGrant { ttl_ms: 60_000 }).await;
        // Second lease must not reuse id 1 if first lease still live — grant always increments.
        // Just ensure apply succeeds without resetting last_lease_id to 0.
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn snapshot_checksum_and_atomic_install() {
    let dir = temp_dir("snap");
    let path_a = dir.join("a.redb");
    let path_b = dir.join("b.redb");

    let mut sm_a = RedbRaftStateMachine::open(&path_a).expect("open a");
    let mem = membership_ent::<TypeConfig>(1, 1, 1, vec![BTreeSet::from([1])]);
    sm_a.apply(stream::iter([Ok((mem, None))]))
        .await
        .expect("membership");
    apply_normal(
        &mut sm_a,
        2,
        RaftCommand::NextId {
            seq: IdSequenceWire::Table,
            n: 2,
        },
    )
    .await;
    apply_normal(&mut sm_a, 3, RaftCommand::LeaseGrant { ttl_ms: 30_000 }).await;
    apply_normal(&mut sm_a, 4, put("snap/k", "snap-v")).await;

    let mut builder = sm_a.get_snapshot_builder().await;
    let snapshot = builder.build_snapshot().await.expect("build_snapshot");
    let meta = snapshot.meta.clone();
    let data = snapshot.snapshot.into_inner();

    // Corrupted checksum must be rejected.
    {
        let mut bogus = data.clone();
        // Flip a byte in the JSON envelope (checksum field or payload).
        if let Some(b) = bogus.last_mut() {
            *b ^= 0xff;
        }
        let mut sm_b = RedbRaftStateMachine::open(&path_b).expect("open b");
        let err = sm_b
            .install_snapshot(&meta, std::io::Cursor::new(bogus))
            .await
            .expect_err("corrupt snapshot must fail");
        assert!(
            err.to_string().contains("checksum") || err.kind() == std::io::ErrorKind::InvalidData,
            "unexpected error: {err}"
        );
    }

    // Fresh SM installs clean snapshot and serves state.
    {
        let path_c = dir.join("c.redb");
        let mut sm_c = RedbRaftStateMachine::open(&path_c).expect("open c");
        sm_c.install_snapshot(&meta, std::io::Cursor::new(data.clone()))
            .await
            .expect("install");
        let (last, membership) = sm_c.applied_state().await.expect("applied");
        assert_eq!(last, meta.last_log_id);
        assert_eq!(
            membership.membership().voter_ids().collect::<BTreeSet<_>>(),
            meta.last_membership
                .membership()
                .voter_ids()
                .collect::<BTreeSet<_>>()
        );

        let got = sm_c
            .store()
            .get(
                b"snap/k",
                ReadOptions {
                    consistency: ReadConsistency::Local,
                    min_revision: None,
                },
            )
            .await
            .expect("get");
        assert_eq!(got.as_deref(), Some(b"snap-v".as_slice()));

        let peek = sm_c
            .store()
            .next_id(IdSequence::Table, 0)
            .await
            .expect("peek table ids");
        assert_eq!(peek.start, 3, "table id counter restored from snapshot");

        // Re-open after install: applied + counters survive.
        drop(sm_c);
        let mut sm_c = RedbRaftStateMachine::open(&path_c).expect("reopen c");
        let (last2, _) = sm_c.applied_state().await.expect("applied");
        assert_eq!(last2, meta.last_log_id);
        let peek2 = sm_c
            .store()
            .next_id(IdSequence::Table, 1)
            .await
            .expect("alloc after restore");
        assert_eq!(peek2, 3..4);
    }

    let _ = std::fs::remove_dir_all(&dir);
}
