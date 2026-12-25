use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;
use ferrolap_catalog::{BatchOutcome, MetaKey, MetaOp, MetaStore, ReadConsistency, ReadOptions};
use ferrolap_common::ErrorKind;
use ferrolap_meta_raft::{
    MembershipError, MetaClient, MetaNode, NodeAddrs, RaftRole, start_three_node_cluster,
};
use openraft::BasicNode;

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("ferrolap-s1c3-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn put(key: &str, value: &str) -> MetaOp {
    MetaOp::Put {
        key: MetaKey::new(key.as_bytes().to_vec()),
        value: Bytes::from(value.as_bytes().to_vec()),
    }
}

fn lin_read() -> ReadOptions {
    ReadOptions {
        consistency: ReadConsistency::Linearizable,
        min_revision: None,
    }
}

async fn find_leader_idx(nodes: &[MetaNode], timeout: Duration) -> usize {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        for (idx, n) in nodes.iter().enumerate() {
            let st = n.cluster_status();
            if st.role == RaftRole::Leader
                && st.current_leader == Some(n.id)
                && st.last_applied_index.is_some()
                && nodes
                    .iter()
                    .all(|peer| peer.cluster_status().current_leader == Some(n.id))
            {
                return idx;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for stable leader among {:?}",
            nodes
                .iter()
                .map(|n| (n.id, n.cluster_status()))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

async fn wait_applied_at_least(node: &MetaNode, min_index: u64, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if node.cluster_status().last_applied_index.unwrap_or(0) >= min_index {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "node {} did not reach applied index {} (status={:?})",
            node.id,
            min_index,
            node.cluster_status()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_voters_eq(node: &MetaNode, expected: &[u64], timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if node.cluster_status().voters == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "node {} voters {:?} != expected {:?}",
            node.id,
            node.cluster_status().voters,
            expected
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scale_out_three_to_five_with_snapshot_and_logs() {
    let dir = temp_dir("scale-out");
    let [n1, n2, n3] = start_three_node_cluster(&dir).await.expect("cluster");
    let addrs = n1.addrs.clone();
    let mut nodes = vec![n1, n2, n3];

    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let client = MetaClient::new(nodes.iter().map(|n| n.addr.clone()).collect());

    // Write initial batch before triggering snapshot.
    for i in 0..20 {
        let out = client
            .write_batch(vec![put(&format!("snap/k{i:02}"), &format!("v{i:02}"))])
            .await
            .expect("pre-snapshot write");
        assert!(matches!(out, BatchOutcome::Applied { .. }));
    }

    // Trigger snapshot on leader and wait for it to complete.
    nodes[leader_idx]
        .raft
        .trigger()
        .snapshot()
        .await
        .expect("trigger snapshot");
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Write additional entries after snapshot so new nodes catch up via both snapshot and logs.
    for i in 0..10 {
        let out = client
            .write_batch(vec![put(&format!("post/k{i:02}"), &format!("p{i:02}"))])
            .await
            .expect("post-snapshot write");
        assert!(matches!(out, BatchOutcome::Applied { .. }));
    }

    // Start nodes 4 and 5 and promote them to voters one by one.
    let n4 = MetaNode::start(4, dir.join("n4"), NodeAddrs::default())
        .await
        .expect("start n4");
    let n5 = MetaNode::start(5, dir.join("n5"), NodeAddrs::default())
        .await
        .expect("start n5");

    let n4_addr = n4.addr.clone();
    let n5_addr = n5.addr.clone();
    nodes[leader_idx]
        .promote_or_add_voter(4, n4_addr.clone())
        .await
        .expect("promote n4");
    nodes[leader_idx]
        .promote_or_add_voter(5, n5_addr.clone())
        .await
        .expect("promote n5");

    nodes.push(n4);
    nodes.push(n5);

    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let target_applied = nodes[leader_idx]
        .cluster_status()
        .last_applied_index
        .expect("leader applied index");
    for n in &nodes {
        wait_voters_eq(n, &[1, 2, 3, 4, 5], Duration::from_secs(5)).await;
        wait_applied_at_least(n, target_applied, Duration::from_secs(5)).await;
        assert!(n.cluster_status().learners.is_empty());
    }

    // Verify all historical keys via linearizable reads routed through new nodes 4 and 5.
    let c4 = MetaClient::new(vec![n4_addr]);
    let c5 = MetaClient::new(vec![n5_addr]);
    for i in 0..20 {
        let key = format!("snap/k{i:02}");
        let expected = Some(Bytes::from(format!("v{i:02}")));
        assert_eq!(
            c4.get(key.as_bytes(), lin_read()).await.expect("c4 get"),
            expected
        );
        assert_eq!(
            c5.get(key.as_bytes(), lin_read()).await.expect("c5 get"),
            expected
        );
    }
    for i in 0..10 {
        let key = format!("post/k{i:02}");
        let expected = Some(Bytes::from(format!("p{i:02}")));
        assert_eq!(
            c4.get(key.as_bytes(), lin_read()).await.expect("c4 get"),
            expected
        );
        assert_eq!(
            c5.get(key.as_bytes(), lin_read()).await.expect("c5 get"),
            expected
        );
    }

    // Also verify local replicas on nodes 4 and 5 directly serve all historical keys.
    let local_opt = ReadOptions {
        consistency: ReadConsistency::Local,
        min_revision: None,
    };
    for c in [&c4, &c5] {
        assert_eq!(
            c.get(b"snap/k00", local_opt).await.expect("local get"),
            Some(Bytes::from_static(b"v00"))
        );
        assert_eq!(
            c.get(b"post/k09", local_opt).await.expect("local get"),
            Some(Bytes::from_static(b"p09"))
        );
    }

    assert!(addrs.get(4).await.is_some());
    assert!(addrs.get(5).await.is_some());

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scale_in_five_to_three_cleans_node_addrs() {
    let dir = temp_dir("scale-in");
    let [n1, n2, n3] = start_three_node_cluster(&dir).await.expect("cluster");
    let shared_addrs = n1.addrs.clone();
    let mut nodes = vec![n1, n2, n3];

    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let n4 = MetaNode::start(4, dir.join("n4"), NodeAddrs::default())
        .await
        .expect("start n4");
    let n5 = MetaNode::start(5, dir.join("n5"), NodeAddrs::default())
        .await
        .expect("start n5");
    nodes[leader_idx]
        .promote_or_add_voter(4, n4.addr.clone())
        .await
        .expect("promote n4");
    nodes[leader_idx]
        .promote_or_add_voter(5, n5.addr.clone())
        .await
        .expect("promote n5");
    nodes.push(n4);
    nodes.push(n5);

    // Scale back in from 5 to 3 by removing voters 5 and 4.
    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    // Ensure leader is among {1, 2, 3} or handle leader step-down cleanly; here leader was already 1..=3.
    let leader_id = nodes[leader_idx].id;
    assert!(leader_id <= 3, "unexpected leader {leader_id}");

    nodes[leader_idx].remove_voter(5).await.expect("remove 5");
    nodes[leader_idx].remove_voter(4).await.expect("remove 4");

    // Shut down removed nodes 4 and 5.
    let n5 = nodes.pop().unwrap();
    let n4 = nodes.pop().unwrap();
    n5.shutdown().await.expect("shutdown n5");
    n4.shutdown().await.expect("shutdown n4");

    // Verify removed nodes are cleaned from leader's NodeAddrs.
    assert_eq!(shared_addrs.get(4).await, None);
    assert_eq!(shared_addrs.get(5).await, None);
    assert!(shared_addrs.get(1).await.is_some());
    assert!(shared_addrs.get(2).await.is_some());
    assert!(shared_addrs.get(3).await.is_some());

    // Remaining 3 nodes have voters [1, 2, 3] and continue serving reads/writes.
    for n in &nodes {
        wait_voters_eq(n, &[1, 2, 3], Duration::from_secs(5)).await;
        assert!(n.cluster_status().learners.is_empty());
    }

    let client = MetaClient::new(nodes.iter().map(|n| n.addr.clone()).collect());
    let out = client
        .write_batch(vec![put("after/scale-in", "ok")])
        .await
        .expect("write after scale-in");
    assert!(matches!(out, BatchOutcome::Applied { .. }));
    assert_eq!(
        client
            .get(b"after/scale-in", lin_read())
            .await
            .expect("read after scale-in"),
        Some(Bytes::from_static(b"ok"))
    );

    // Stop current leader among remaining 3 and verify election + write/read still work.
    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let old_leader = nodes.remove(leader_idx);
    old_leader.shutdown().await.expect("shutdown old leader");

    let _new_leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let out = client
        .write_batch(vec![put("after/election", "yes")])
        .await
        .expect("write after election");
    assert!(matches!(out, BatchOutcome::Applied { .. }));
    assert_eq!(
        client
            .get(b"after/election", lin_read())
            .await
            .expect("read after election"),
        Some(Bytes::from_static(b"yes"))
    );

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_failed_follower_restores_three_node_fault_tolerance() {
    let dir = temp_dir("replace-failed");
    let [n1, n2, n3] = start_three_node_cluster(&dir).await.expect("cluster");
    let mut nodes = vec![n1, n2, n3];

    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let client = MetaClient::new(nodes.iter().map(|n| n.addr.clone()).collect());
    client
        .write_batch(vec![put("before/fail", "v1")])
        .await
        .expect("initial write");

    // Pick a follower and shut it down to simulate node failure.
    let dead_idx = (0..nodes.len()).find(|&i| i != leader_idx).unwrap();
    let dead_node = nodes.remove(dead_idx);
    let dead_id = dead_node.id;
    dead_node.shutdown().await.expect("stop failed follower");

    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    // Remove dead follower first, then add node 4.
    nodes[leader_idx]
        .remove_voter(dead_id)
        .await
        .expect("remove dead voter");

    let n4 = MetaNode::start(4, dir.join("n4"), NodeAddrs::default())
        .await
        .expect("start n4");
    let n4_addr = n4.addr.clone();
    nodes[leader_idx]
        .promote_or_add_voter(4, n4_addr.clone())
        .await
        .expect("promote replacement n4");
    nodes.push(n4);

    let mut expected_voters: Vec<u64> = nodes.iter().map(|n| n.id).collect();
    expected_voters.sort_unstable();
    assert_eq!(expected_voters.len(), 3);
    assert!(expected_voters.contains(&4));
    assert!(!expected_voters.contains(&dead_id));

    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let target_applied = nodes[leader_idx]
        .cluster_status()
        .last_applied_index
        .expect("leader applied");
    for n in &nodes {
        wait_voters_eq(n, &expected_voters, Duration::from_secs(5)).await;
        wait_applied_at_least(n, target_applied, Duration::from_secs(5)).await;
    }

    // Update client endpoints via set_endpoints and verify linearizable read/write.
    client
        .set_endpoints(nodes.iter().map(|n| n.addr.clone()).collect())
        .await
        .expect("set_endpoints");

    // Stop another node to prove 3-node fault tolerance is restored.
    let second_dead_idx = (0..nodes.len())
        .find(|&i| nodes[i].id != 4 && i != leader_idx)
        .unwrap();
    let second_dead = nodes.remove(second_dead_idx);
    second_dead.shutdown().await.expect("stop second node");

    let _new_leader = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let out = client
        .write_batch(vec![put("after/replace", "v2")])
        .await
        .expect("write with 2 of 3 alive");
    assert!(matches!(out, BatchOutcome::Applied { .. }));
    assert_eq!(
        client
            .get(b"before/fail", lin_read())
            .await
            .expect("read historical"),
        Some(Bytes::from_static(b"v1"))
    );
    assert_eq!(
        client
            .get(b"after/replace", lin_read())
            .await
            .expect("read new"),
        Some(Bytes::from_static(b"v2"))
    );

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn membership_error_variants_and_client_set_endpoints() {
    let dir = temp_dir("errors");
    let [n1, n2, n3] = start_three_node_cluster(&dir).await.expect("cluster");
    let nodes = vec![n1, n2, n3];

    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let follower_idx = (0..nodes.len()).find(|&i| i != leader_idx).unwrap();
    let leader_id = nodes[leader_idx].id;
    let leader_addr = nodes[leader_idx].addr.clone();
    let follower = &nodes[follower_idx];

    // 1. Follower add_learner -> NotLeader with LeaderHint, and NodeAddrs is unchanged.
    let before_addrs = follower.addrs.all().await;
    let err = follower
        .add_learner(99, "127.0.0.1:49999".into(), false)
        .await
        .expect_err("follower add_learner must fail");
    match err {
        MembershipError::NotLeader(hint) => {
            assert_eq!(hint.leader_id, Some(leader_id));
            assert_eq!(hint.addr.as_deref(), Some(leader_addr.as_str()));
        }
        other => panic!("expected NotLeader, got {other:?}"),
    }
    assert_eq!(follower.addrs.all().await, before_addrs);

    // Existing member address must also not be clobbered on follower NotLeader failure.
    let err = follower
        .add_learner(leader_id, "127.0.0.1:49998".into(), false)
        .await
        .expect_err("follower add_learner for existing id must fail");
    assert!(matches!(err, MembershipError::NotLeader(_)));
    assert_eq!(follower.addrs.all().await, before_addrs);

    // 2. Follower change_membership -> NotLeader with LeaderHint.
    let err = follower
        .change_membership(BTreeSet::from([1, 2]), false)
        .await
        .expect_err("follower change_membership must fail");
    match err {
        MembershipError::NotLeader(hint) => {
            assert_eq!(hint.leader_id, Some(leader_id));
            assert_eq!(hint.addr.as_deref(), Some(leader_addr.as_str()));
        }
        other => panic!("expected NotLeader, got {other:?}"),
    }

    // 3. InvalidArgument checks: empty learner addr, empty voter set, removing last voter.
    let err = nodes[leader_idx]
        .add_learner(99, "   ".into(), false)
        .await
        .expect_err("empty learner addr");
    assert!(matches!(err, MembershipError::InvalidArgument(_)));

    let err = nodes[leader_idx]
        .change_membership(BTreeSet::new(), false)
        .await
        .expect_err("empty voter set");
    assert!(matches!(err, MembershipError::InvalidArgument(_)));

    // Single-node cluster: removing the only voter must fail with InvalidArgument.
    let single_dir = dir.join("single");
    let single_addrs = NodeAddrs::default();
    let single = MetaNode::start(1, &single_dir, single_addrs)
        .await
        .expect("single node");
    single
        .initialize(BTreeMap::from([(
            1,
            BasicNode {
                addr: single.addr.clone(),
            },
        )]))
        .await
        .expect("init single");
    let _ = single
        .wait_leader(Duration::from_secs(5))
        .await
        .expect("single leader");
    let err = single
        .remove_voter(1)
        .await
        .expect_err("cannot remove last voter");
    assert!(matches!(err, MembershipError::InvalidArgument(_)));
    single.shutdown().await.expect("shutdown single");

    // 4. MetaClient::set_endpoints validation + redirect learning + non-destructive retry.
    let follower_addr = follower.addr.clone();
    let client = MetaClient::new(vec![follower_addr.clone()]);
    let err = client
        .set_endpoints(vec![])
        .await
        .expect_err("empty set_endpoints must fail");
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
    assert_eq!(client.endpoints().await, vec![follower_addr.clone()]);

    let err = client
        .set_endpoints(vec!["  ".into()])
        .await
        .expect_err("blank endpoint must fail");
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
    assert_eq!(client.endpoints().await, vec![follower_addr.clone()]);

    // Contact follower; redirect learns leader_addr into client endpoints without duplicates.
    client
        .write_batch(vec![put("redirect/test", "ok")])
        .await
        .expect("write via redirect");
    let learned = client.endpoints().await;
    assert!(learned.contains(&follower_addr));
    assert!(learned.contains(&leader_addr));
    assert_eq!(learned.len(), 2);

    // Calling with an unreachable endpoint first must not permanently drop it from endpoints.
    let dead_ep = "127.0.0.1:1".to_string();
    client
        .set_endpoints(vec![
            dead_ep.clone(),
            leader_addr.clone(),
            leader_addr.clone(),
        ])
        .await
        .expect("set_endpoints with dedup");
    assert_eq!(
        client.endpoints().await,
        vec![dead_ep.clone(), leader_addr.clone()]
    );
    assert_eq!(
        client
            .get(b"redirect/test", lin_read())
            .await
            .expect("read after failing first endpoint"),
        Some(Bytes::from_static(b"ok"))
    );
    assert!(client.endpoints().await.contains(&dead_ep));

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_status_snapshot_across_leader_follower_and_learner() {
    let dir = temp_dir("status");
    let [n1, n2, n3] = start_three_node_cluster(&dir).await.expect("cluster");
    let mut nodes = vec![n1, n2, n3];

    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let n4 = MetaNode::start(4, dir.join("n4"), NodeAddrs::default())
        .await
        .expect("start learner n4");
    nodes[leader_idx]
        .add_learner(4, n4.addr.clone(), true)
        .await
        .expect("add learner n4");
    nodes.push(n4);

    let client = MetaClient::new(vec![nodes[leader_idx].addr.clone()]);
    client
        .write_batch(vec![put("status/k1", "v1")])
        .await
        .expect("write");

    let leader_idx = find_leader_idx(&nodes, Duration::from_secs(5)).await;
    let leader_status = nodes[leader_idx].cluster_status();
    let target_applied = leader_status
        .last_applied_index
        .expect("leader last_applied_index");

    for n in &nodes {
        wait_applied_at_least(n, target_applied, Duration::from_secs(5)).await;
    }

    let leader_status = nodes[leader_idx].cluster_status();
    assert_eq!(leader_status.role, RaftRole::Leader);
    assert_eq!(leader_status.current_leader, Some(nodes[leader_idx].id));
    assert_eq!(leader_status.voters, vec![1, 2, 3]);
    assert_eq!(leader_status.learners, vec![4]);
    assert!(leader_status.last_log_index.unwrap_or(0) >= target_applied);

    for (idx, n) in nodes.iter().enumerate() {
        let st = n.cluster_status();
        assert_eq!(st.node_id, n.id);
        if idx == leader_idx {
            assert_eq!(st.role, RaftRole::Leader);
        } else if n.id == 4 {
            assert_eq!(st.role, RaftRole::Learner);
        } else {
            assert_eq!(st.role, RaftRole::Follower);
        }
        assert_eq!(st.current_term, leader_status.current_term);
        assert_eq!(st.current_leader, leader_status.current_leader);
        assert_eq!(st.voters, leader_status.voters);
        assert_eq!(st.learners, leader_status.learners);
        assert_eq!(st.last_applied_index, leader_status.last_applied_index);
    }

    // Verify Shutdown role is reported once Raft shuts down.
    let learner = nodes.pop().unwrap();
    let _ = learner.raft.shutdown().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(learner.cluster_status().role, RaftRole::Shutdown);
    let _ = learner.shutdown().await;

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
