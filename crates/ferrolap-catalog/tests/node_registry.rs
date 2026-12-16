//! NodeRegistry against in-memory MetaStore.

use std::sync::Arc;
use std::time::Duration;

use ferrolap_catalog::{
    BuildInfo, DEFAULT_NODE_LEASE_TTL, ManualClock, MemMetaStore, NodeAddrs, NodeInfo,
    NodeRegistry, NodeResources, NodeState, RoleSet,
};
use ferrolap_common::{ErrorKind, NodeId};

fn sample_info(id: NodeId, started_ms: u64) -> NodeInfo {
    NodeInfo::joining(
        id,
        started_ms,
        RoleSet::all(),
        "default",
        NodeAddrs {
            rpc: "127.0.0.1:19000".into(),
            flight: "127.0.0.1:19001".into(),
            mysql: "127.0.0.1:9030".into(),
            http: "127.0.0.1:8030".into(),
        },
        NodeResources {
            cpu_cores: 4,
            memory_bytes: 8 << 30,
            cache_bytes: 1 << 30,
        },
        "az-a",
        BuildInfo {
            version: "0.1.0".into(),
            git_sha: "abc".into(),
        },
    )
}

#[tokio::test]
async fn register_join_active_drain_and_list() {
    let store = Arc::new(MemMetaStore::new());
    let registry = NodeRegistry::new(Arc::clone(&store));
    let id = registry.allocate_node_id().await.unwrap();
    let info = sample_info(id, 100);
    let lease = registry
        .register(info.clone(), DEFAULT_NODE_LEASE_TTL)
        .await
        .unwrap();

    let got = registry.get_node(id).await.unwrap().unwrap();
    assert_eq!(got.state, NodeState::Joining);
    assert_eq!(got.started_ms, 100);

    let active = registry.mark_active(id, 100, lease.id).await.unwrap();
    assert_eq!(active.state, NodeState::Active);
    assert_eq!(registry.list_active_nodes().await.unwrap().len(), 1);
    assert_eq!(registry.list_active_compute_nodes().await.unwrap().len(), 1);

    let draining = registry.begin_drain(id, 100, lease.id).await.unwrap();
    assert_eq!(draining.state, NodeState::Draining);
    assert!(registry.list_active_nodes().await.unwrap().is_empty());

    let done = registry
        .mark_decommissioned(id, 100, lease.id)
        .await
        .unwrap();
    assert_eq!(done.state, NodeState::Decommissioned);

    registry.revoke(lease.id).await.unwrap();
    assert!(registry.get_node(id).await.unwrap().is_none());
}

#[tokio::test]
async fn cas_rejects_wrong_state_and_stale_incarnation() {
    let store = Arc::new(MemMetaStore::new());
    let registry = NodeRegistry::new(Arc::clone(&store));
    let id = NodeId(42);
    let lease = registry
        .register(sample_info(id, 10), Duration::from_secs(30))
        .await
        .unwrap();

    let err = registry
        .begin_drain(id, 10, lease.id)
        .await
        .expect_err("Joining cannot drain");
    assert_eq!(err.kind(), &ErrorKind::Conflict);

    let err = registry
        .mark_active(id, 999, lease.id)
        .await
        .expect_err("stale incarnation");
    assert_eq!(err.kind(), &ErrorKind::Conflict);

    registry.mark_active(id, 10, lease.id).await.unwrap();
    let err = registry
        .mark_active(id, 10, lease.id)
        .await
        .expect_err("already Active");
    assert_eq!(err.kind(), &ErrorKind::Conflict);
}

#[tokio::test]
async fn concurrent_register_of_same_id_has_one_winner() {
    let store = Arc::new(MemMetaStore::new());
    let registry = NodeRegistry::new(Arc::clone(&store));
    let id = NodeId(7);
    let a = sample_info(id, 1);
    let b = sample_info(id, 2);

    let (ra, rb) = tokio::join!(
        registry.register(a, Duration::from_secs(30)),
        registry.register(b, Duration::from_secs(30)),
    );
    let wins = [ra.is_ok(), rb.is_ok()]
        .into_iter()
        .filter(|ok| *ok)
        .count();
    assert_eq!(wins, 1);
    let info = registry.get_node(id).await.unwrap().unwrap();
    assert!(info.started_ms == 1 || info.started_ms == 2);
}

#[tokio::test]
async fn keep_alive_and_lease_expiry_evicts_node() {
    let clock = ManualClock::new();
    let store = Arc::new(MemMetaStore::new().with_manual_clock(clock.clone()));
    let registry = NodeRegistry::new(Arc::clone(&store));
    let id = NodeId(3);
    let lease = registry
        .register(sample_info(id, 1), Duration::from_secs(10))
        .await
        .unwrap();

    registry.keep_alive(lease.id).await.unwrap();
    assert!(registry.get_node(id).await.unwrap().is_some());

    // Stop heartbeats and advance past TTL; next read reaps the lease.
    clock.advance(Duration::from_secs(11));
    assert!(registry.get_node(id).await.unwrap().is_none());
    assert!(registry.list_nodes().await.unwrap().is_empty());
}
