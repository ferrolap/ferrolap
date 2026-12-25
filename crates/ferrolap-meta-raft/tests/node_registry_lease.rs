//! S1-E3: Raft 3 节点元数据集群下 NodeRegistry 租约过期自动摘除与主动 revoke 验证。

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ferrolap_catalog::{
    BuildInfo, NodeAddrs, NodeInfo, NodeRegistry, NodeResources, NodeState, RoleSet,
};
use ferrolap_meta_raft::{MetaClient, start_three_node_cluster};

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("ferrolap-s1e3-raft-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

macro_rules! compute_node {
    ($id:expr, $started:expr, $rpc:expr) => {
        NodeInfo::joining(
            $id,
            $started,
            RoleSet::compute_only(),
            "default",
            NodeAddrs {
                rpc: $rpc.into(),
                flight: String::new(),
                mysql: String::new(),
                http: String::new(),
            },
            NodeResources {
                cpu_cores: 4,
                memory_bytes: 8 << 30,
                cache_bytes: 1 << 30,
            },
            "",
            BuildInfo {
                version: "0.1.0".into(),
                git_sha: String::new(),
            },
        )
    };
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_node_registry_evicts_expired_compute_node_while_renewed_node_stays_active() {
    let dir = temp_dir("lease-evict");
    let nodes = start_three_node_cluster(&dir)
        .await
        .expect("start raft cluster");
    let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
    let client = Arc::new(MetaClient::new(endpoints));
    let registry = NodeRegistry::new(Arc::clone(&client));

    let ttl = Duration::from_millis(600);
    let id1 = registry.allocate_node_id().await.expect("alloc id1");
    let id2 = registry.allocate_node_id().await.expect("alloc id2");
    assert_ne!(id1, id2);

    let lease1 = registry
        .register(compute_node!(id1, 1001, "127.0.0.1:40001"), ttl)
        .await
        .expect("register node1");
    let lease2 = registry
        .register(compute_node!(id2, 1002, "127.0.0.1:40002"), ttl)
        .await
        .expect("register node2");

    registry
        .mark_active(id1, 1001, lease1.id)
        .await
        .expect("mark active node1");
    registry
        .mark_active(id2, 1002, lease2.id)
        .await
        .expect("mark active node2");

    let active = registry
        .list_active_compute_nodes()
        .await
        .expect("list active");
    assert_eq!(active.len(), 2);

    // 仅续期 node1，模拟 node2 进程异常退出不再续期。
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut evicted = false;
    while Instant::now() < deadline {
        registry
            .keep_alive(lease1.id)
            .await
            .expect("keep alive node1");
        tokio::time::sleep(Duration::from_millis(150)).await;
        let current = registry
            .list_active_compute_nodes()
            .await
            .expect("list active during expiry");
        if current.len() == 1 && current[0].node_id == id1 {
            evicted = true;
            break;
        }
    }
    assert!(
        evicted,
        "expired compute node2 should disappear within TTL window"
    );
    assert!(
        registry.get_node(id2).await.expect("get node2").is_none(),
        "get_node(id2) must return None after lease expiry"
    );
    let n1 = registry
        .get_node(id1)
        .await
        .expect("get node1")
        .expect("node1 must still be visible");
    assert_eq!(n1.state, NodeState::Active);

    // 正常退出时主动 revoke，立即从 NodeRegistry 消失。
    registry.revoke(lease1.id).await.expect("revoke node1");
    assert!(
        registry
            .list_active_compute_nodes()
            .await
            .expect("list after revoke")
            .is_empty(),
        "revoked node1 must disappear immediately"
    );

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
