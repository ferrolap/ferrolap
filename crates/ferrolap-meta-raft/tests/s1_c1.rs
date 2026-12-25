use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ferrolap_catalog::conformance;
use ferrolap_catalog::{
    BatchOutcome, BuildInfo, LimitKind, ManualClock, MemMetaStore, MetaError, MetaKey, MetaOp,
    MetaStore, NodeAddrs, NodeInfo, NodeRegistry, NodeResources, NodeState, RoleSet,
};
use ferrolap_meta_local::RedbMetaStore;
use ferrolap_meta_raft::{
    ChannelMetaStore, MAX_LOG_ENTRY_BYTES, MAX_LOG_ENTRY_OPS, MetaStateMachine, RaftCommand,
};

fn put(key: &str, value: &str) -> MetaOp {
    MetaOp::Put {
        key: MetaKey::new(key.as_bytes().to_vec()),
        value: Bytes::from(value.as_bytes().to_vec()),
    }
}

#[test]
fn command_round_trip() {
    let ops = vec![
        put("a", "1"),
        MetaOp::Expect {
            key: MetaKey::new(b"a".as_slice()),
            expected: Some(Bytes::from_static(b"1")),
        },
        MetaOp::Delete {
            key: MetaKey::new(b"a".as_slice()),
        },
    ];
    let cmd = RaftCommand::write_batch(&ops);
    let bytes = cmd.encode().unwrap();
    let decoded = RaftCommand::decode(&bytes).unwrap();
    assert_eq!(decoded, cmd);
}

#[test]
fn rejects_too_many_ops() {
    let ops: Vec<MetaOp> = (0..MAX_LOG_ENTRY_OPS + 1)
        .map(|i| put(&format!("k{i}"), "v"))
        .collect();
    let err = RaftCommand::write_batch(&ops).encode().unwrap_err();
    assert!(matches!(
        err,
        MetaError::TooLarge {
            limit: LimitKind::BatchOps,
            ..
        }
    ));
}

#[test]
fn rejects_oversized_payload() {
    let big = vec![b'x'; MAX_LOG_ENTRY_BYTES];
    let ops = vec![MetaOp::Put {
        key: MetaKey::new(b"k".as_slice()),
        value: Bytes::from(big),
    }];
    let err = RaftCommand::write_batch(&ops).encode().unwrap_err();
    assert!(matches!(err, MetaError::TooLarge { .. }));
}

#[tokio::test]
async fn channel_store_passes_conformance_on_memory() {
    conformance::run_all(|| {
        let backend = Arc::new(MemMetaStore::new());
        Arc::new(ChannelMetaStore::new(MetaStateMachine::new(backend)))
    })
    .await;
}

#[tokio::test]
async fn channel_store_redb_restart_recovers_keys() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("ferrolap-meta-raft-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("meta.redb");
    {
        let backend = Arc::new(RedbMetaStore::open(&file).unwrap());
        let store = ChannelMetaStore::new(MetaStateMachine::new(backend));
        match store
            .write_batch(vec![put("persist", "yes")])
            .await
            .unwrap()
        {
            BatchOutcome::Applied { .. } => {}
            other => panic!("unexpected {other:?}"),
        }
    }
    let backend = Arc::new(RedbMetaStore::open(&file).unwrap());
    let store = ChannelMetaStore::new(MetaStateMachine::new(backend));
    let got = store
        .get(b"persist", ferrolap_catalog::ReadOptions::default())
        .await
        .unwrap();
    assert_eq!(got.as_deref(), Some(b"yes".as_slice()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn node_registry_on_channel_stub() {
    let clock = ManualClock::new();
    let backend = Arc::new(MemMetaStore::new().with_manual_clock(clock.clone()));
    let store = Arc::new(ChannelMetaStore::new(MetaStateMachine::new(backend)));
    let registry = NodeRegistry::new(Arc::clone(&store));
    let id = registry.allocate_node_id().await.unwrap();
    let info = NodeInfo::joining(
        id,
        1,
        RoleSet::all(),
        "default",
        NodeAddrs::default(),
        NodeResources::default(),
        "",
        BuildInfo::default(),
    );
    let lease = registry
        .register(info, Duration::from_secs(5))
        .await
        .unwrap();
    registry.mark_active(id, 1, lease.id).await.unwrap();
    assert_eq!(
        registry.get_node(id).await.unwrap().unwrap().state,
        NodeState::Active
    );
    clock.advance(Duration::from_secs(6));
    assert!(registry.get_node(id).await.unwrap().is_none());
}
