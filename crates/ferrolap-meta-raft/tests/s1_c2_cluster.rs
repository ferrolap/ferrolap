use std::time::Duration;

use bytes::Bytes;
use ferrolap_catalog::conformance;
use ferrolap_catalog::{
    BatchOutcome, KeyRange, MetaKey, MetaOp, MetaStore, ReadConsistency, ReadOptions,
};
use ferrolap_meta_raft::{MetaClient, MetaNode, NodeAddrs, start_three_node_cluster};

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("ferrolap-s1c2-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn put(key: &str, value: &str) -> MetaOp {
    MetaOp::Put {
        key: MetaKey::new(key.as_bytes().to_vec()),
        value: Bytes::from(value.as_bytes().to_vec()),
    }
}

async fn wipe(store: &impl MetaStore) {
    let opt = ReadOptions {
        consistency: ReadConsistency::Linearizable,
        min_revision: None,
    };
    loop {
        let page = store
            .list(KeyRange::all(), 512, None, opt)
            .await
            .expect("wipe list");
        if page.pairs.is_empty() {
            break;
        }
        let ops: Vec<MetaOp> = page
            .pairs
            .into_iter()
            .map(|(key, _)| MetaOp::Delete { key })
            .collect();
        match store.write_batch(ops).await.expect("wipe delete") {
            BatchOutcome::Applied { .. } => {}
            other => panic!("wipe unexpected {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_conformance() {
    let dir = temp_dir("conf");
    let nodes = start_three_node_cluster(&dir).await.expect("cluster");
    let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
    let client = MetaClient::new(endpoints);

    // Catalog `run_all` builds a fresh store per case; wipe between cases so a
    // shared 3-node cluster still looks empty to `KeyRange::all` scans.
    wipe(&client).await;
    conformance::put_get_delete_roundtrip(&client).await;
    wipe(&client).await;
    conformance::batch_applies_all_ops_in_order(&client).await;
    wipe(&client).await;
    conformance::batch_is_atomic_when_expect_fails(&client).await;
    wipe(&client).await;
    conformance::expect_conflict_reports_first_failing_key_in_batch_order(&client).await;
    wipe(&client).await;
    conformance::expects_see_state_before_the_batch(&client).await;
    wipe(&client).await;
    conformance::expect_compares_raw_bytes(&client).await;
    wipe(&client).await;
    conformance::revisions_increase_per_applied_batch(&client).await;
    wipe(&client).await;
    conformance::concurrent_cas_has_exactly_one_winner(&client).await;
    wipe(&client).await;
    conformance::concurrent_counter_increment_via_cas_loses_nothing(&client).await;
    wipe(&client).await;
    conformance::self_proving_precondition_makes_replay_conflict(&client).await;
    wipe(&client).await;
    conformance::next_id_is_monotonic_and_unique(&client).await;
    wipe(&client).await;
    conformance::get_many_returns_one_consistent_revision(&client).await;
    wipe(&client).await;
    conformance::list_prefix_is_sorted_and_paginates(&client).await;
    wipe(&client).await;
    conformance::reads_reject_future_minimum_revision(&client).await;
    wipe(&client).await;
    conformance::list_ranges_include_maximum_key(&client).await;
    wipe(&client).await;
    conformance::limits_are_enforced_without_side_effects(&client).await;
    wipe(&client).await;
    conformance::lease_grant_keep_alive_revoke(&client).await;
    wipe(&client).await;
    conformance::watch_now_delivers_later_events_in_revision_order(&client).await;
    wipe(&client).await;
    conformance::watch_initial_snapshot_then_live(&client).await;
    wipe(&client).await;
    conformance::watch_from_revision_replays_history(&client).await;
    wipe(&client).await;
    conformance::watch_conflicting_batch_emits_no_events(&client).await;

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_restart_recovers_keys() {
    let dir = temp_dir("restart");
    let (saved_addrs, endpoints) = {
        let nodes = start_three_node_cluster(&dir).await.expect("cluster");
        let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
        let socks: Vec<_> = nodes.iter().map(|n| n.socket_addr()).collect();
        let client = MetaClient::new(endpoints.clone());
        match client
            .write_batch(vec![put("persist", "yes")])
            .await
            .unwrap()
        {
            BatchOutcome::Applied { .. } => {}
            other => panic!("unexpected {other:?}"),
        }
        for n in nodes {
            n.shutdown().await.expect("shutdown");
        }
        // Give the OS a moment to release the ports.
        tokio::time::sleep(Duration::from_millis(100)).await;
        (socks, endpoints)
    };

    let addrs = NodeAddrs::default();
    let n1 = MetaNode::start_on(1, dir.join("n1"), addrs.clone(), Some(saved_addrs[0]))
        .await
        .expect("n1");
    let n2 = MetaNode::start_on(2, dir.join("n2"), addrs.clone(), Some(saved_addrs[1]))
        .await
        .expect("n2");
    let n3 = MetaNode::start_on(3, dir.join("n3"), addrs.clone(), Some(saved_addrs[2]))
        .await
        .expect("n3");
    addrs.insert(1, n1.addr.clone()).await;
    addrs.insert(2, n2.addr.clone()).await;
    addrs.insert(3, n3.addr.clone()).await;

    assert_eq!(n1.addr, endpoints[0]);
    let _leader = n1
        .wait_leader(Duration::from_secs(10))
        .await
        .expect("leader after restart");

    let client = MetaClient::new(endpoints);
    let got = client
        .get(
            b"persist",
            ReadOptions {
                consistency: ReadConsistency::Linearizable,
                min_revision: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(got.as_deref(), Some(b"yes".as_slice()));

    for n in [n1, n2, n3] {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_failover_redirects_client() {
    let dir = temp_dir("failover");
    let mut nodes: Vec<MetaNode> =
        Vec::from(start_three_node_cluster(&dir).await.expect("cluster"));
    let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
    let client = MetaClient::new(endpoints);

    match client
        .write_batch(vec![put("failover/k", "v1")])
        .await
        .unwrap()
    {
        BatchOutcome::Applied { .. } => {}
        other => panic!("unexpected {other:?}"),
    }

    let leader_id = nodes[0].current_leader().await.expect("leader known");
    let leader_idx = (leader_id as usize) - 1;
    let leader = nodes.swap_remove(leader_idx);
    leader.shutdown().await.expect("shutdown leader");

    let mut new_leader = None;
    for _ in 0..100 {
        for n in &nodes {
            if let Some(id) = n.current_leader().await
                && id != leader_id
            {
                new_leader = Some(id);
                break;
            }
        }
        if new_leader.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let new_leader = new_leader.expect("new leader elected");
    assert_ne!(new_leader, leader_id);

    let lin = ReadOptions {
        consistency: ReadConsistency::Linearizable,
        min_revision: None,
    };
    let lease = ReadOptions {
        consistency: ReadConsistency::LeaseRead,
        min_revision: None,
    };

    let mut ok = false;
    for _ in 0..40 {
        match client.get(b"failover/k", lin).await {
            Ok(Some(v)) if v.as_ref() == b"v1" => {
                ok = true;
                break;
            }
            _ => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    assert!(ok, "linearizable read after failover");

    let got = client.get(b"failover/k", lease).await.expect("lease read");
    assert_eq!(got.as_deref(), Some(b"v1".as_slice()));

    match client
        .write_batch(vec![put("failover/k", "v2")])
        .await
        .expect("write after failover")
    {
        BatchOutcome::Applied { .. } => {}
        other => panic!("unexpected {other:?}"),
    }
    let got = client.get(b"failover/k", lin).await.unwrap();
    assert_eq!(got.as_deref(), Some(b"v2".as_slice()));

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
