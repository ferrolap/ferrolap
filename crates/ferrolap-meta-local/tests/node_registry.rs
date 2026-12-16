//! NodeRegistry against ferrolap-meta-local (redb).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ferrolap_catalog::{
    BuildInfo, NodeAddrs, NodeInfo, NodeRegistry, NodeResources, NodeState, RoleSet,
};
use ferrolap_common::NodeId;
use ferrolap_meta_local::RedbMetaStore;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("ferrolap-node-registry-{tag}-{nanos}"));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn sample(id: NodeId, started_ms: u64) -> NodeInfo {
    NodeInfo::joining(
        id,
        started_ms,
        RoleSet::compute_only(),
        "default",
        NodeAddrs::default(),
        NodeResources::default(),
        "",
        BuildInfo::default(),
    )
}

#[tokio::test]
async fn redb_register_active_keepalive_and_revoke() {
    let dir = ScratchDir::new("node");
    let store = Arc::new(RedbMetaStore::open(dir.path().join("meta.redb")).unwrap());
    let registry = NodeRegistry::new(Arc::clone(&store));
    let id = registry.allocate_node_id().await.unwrap();
    let lease = registry
        .register(sample(id, 50), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(
        registry.get_node(id).await.unwrap().unwrap().state,
        NodeState::Joining
    );
    registry.mark_active(id, 50, lease.id).await.unwrap();
    registry.keep_alive(lease.id).await.unwrap();
    assert_eq!(registry.list_active_compute_nodes().await.unwrap().len(), 1);
    registry.begin_drain(id, 50, lease.id).await.unwrap();
    registry.revoke(lease.id).await.unwrap();
    assert!(registry.get_node(id).await.unwrap().is_none());
}

#[tokio::test]
async fn redb_cas_conflict_on_stale_incarnation() {
    let dir = ScratchDir::new("cas");
    let store = Arc::new(RedbMetaStore::open(dir.path().join("meta.redb")).unwrap());
    let registry = NodeRegistry::new(store);
    let id = NodeId(9);
    let lease = registry
        .register(sample(id, 1), Duration::from_secs(30))
        .await
        .unwrap();
    let err = registry.mark_active(id, 2, lease.id).await.unwrap_err();
    assert!(err.to_string().contains("incarnation"));
}
