//! S1-C4: Raft metadata metrics and `MetaClient::watch` re-subscription.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, KeyRange, MetaError, MetaKey, MetaOp, MetaStore, Revision, WatchEvent,
    WatchStart, WatchStream,
};
use ferrolap_common::OpsMetrics;
use ferrolap_meta_raft::{MetaClient, MetaNode, RaftRole, start_three_node_cluster};
use futures::StreamExt;

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("ferrolap-s1c4-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn put(key: &str, value: &str) -> MetaOp {
    MetaOp::Put {
        key: MetaKey::new(key.as_bytes().to_vec()),
        value: Bytes::from(value.as_bytes().to_vec()),
    }
}

async fn apply(client: &MetaClient, key: &str) -> Revision {
    match client
        .write_batch(vec![put(key, key)])
        .await
        .expect("write")
    {
        BatchOutcome::Applied { revision, .. } => revision,
        other => panic!("unexpected {other:?}"),
    }
}

async fn next_event(
    stream: &mut WatchStream,
    timeout: Duration,
) -> Option<Result<WatchEvent, MetaError>> {
    tokio::time::timeout(timeout, stream.next())
        .await
        .expect("watch stream item timed out")
}

async fn find_leader_idx(nodes: &[MetaNode], timeout: Duration) -> usize {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        for (idx, n) in nodes.iter().enumerate() {
            let st = n.cluster_status();
            if st.role == RaftRole::Leader
                && st.current_leader == Some(n.id)
                && nodes
                    .iter()
                    .all(|peer| peer.cluster_status().current_leader == Some(n.id))
            {
                return idx;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for stable leader"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

/// TCP forwarder in front of one node. `MetaNode::shutdown` is graceful and waits
/// for open watch streams, so the test cuts client connections through the proxy
/// to model a forcibly closed node.
struct Proxy {
    addr: String,
    accept: tokio::task::AbortHandle,
    cut: tokio::sync::watch::Sender<bool>,
}

impl Proxy {
    async fn start(target: String) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (cut, _) = tokio::sync::watch::channel(false);
        let cut_rx = cut.subscribe();
        let accept = tokio::spawn(async move {
            while let Ok((mut inbound, _)) = listener.accept().await {
                let target = target.clone();
                let mut cut_rx = cut_rx.clone();
                tokio::spawn(async move {
                    let forward = async move {
                        if let Ok(mut outbound) = tokio::net::TcpStream::connect(&target).await {
                            let _ =
                                tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                        }
                    };
                    tokio::select! {
                        _ = forward => { }
                        _ = cut_rx.wait_for(|c| *c) => { }
                    }
                });
            }
        });
        Self {
            addr,
            accept: accept.abort_handle(),
            cut,
        }
    }

    /// Stop accepting and drop every forwarded connection.
    fn cut(&self) {
        self.accept.abort();
        let _ = self.cut.send(true);
    }
}

fn metric_line(text: &str, prefix: &str) -> u64 {
    text.lines()
        .find_map(|line| line.strip_prefix(prefix))
        .unwrap_or_else(|| panic!("missing metric line {prefix:?} in:\n{text}"))
        .trim()
        .parse()
        .expect("metric value")
}

fn role_label(role: RaftRole) -> &'static str {
    match role {
        RaftRole::Leader => "leader",
        RaftRole::Follower => "follower",
        RaftRole::Learner => "learner",
        RaftRole::Candidate => "candidate",
        RaftRole::Shutdown => "shutdown",
    }
}

/// Acceptance 1: stopping the watched leader forces a leader change; the watch
/// re-subscribes elsewhere and delivers every later write exactly once in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_resubscribes_after_leader_stops_without_loss_or_duplicates() {
    let dir = temp_dir("reconnect");
    let mut nodes: Vec<Option<MetaNode>> = start_three_node_cluster(&dir)
        .await
        .expect("cluster")
        .into_iter()
        .map(Some)
        .collect();
    let leader = {
        let leader_id = nodes[0]
            .as_ref()
            .unwrap()
            .wait_leader(Duration::from_secs(10))
            .await
            .expect("leader");
        nodes
            .iter()
            .position(|n| n.as_ref().unwrap().id == leader_id)
            .expect("leader node")
    };
    let mut proxies = Vec::new();
    for n in &nodes {
        proxies.push(Proxy::start(n.as_ref().unwrap().addr.clone()).await);
    }
    // Put the leader first so a fresh client's watch is served by the leader.
    let mut order: Vec<String> = vec![proxies[leader].addr.clone()];
    for (idx, proxy) in proxies.iter().enumerate() {
        if idx != leader {
            order.push(proxy.addr.clone());
        }
    }
    let metrics = Arc::new(OpsMetrics::new());
    let client = MetaClient::new(order).with_metrics(Arc::clone(&metrics));

    let first = apply(&client, "s1c4/seed").await;
    // The seed write may cache the leader's real address from a redirect hint;
    // reset endpoints so the watch itself is served through the proxy.
    client
        .set_endpoints(
            client
                .endpoints()
                .await
                .iter()
                .filter(|e| proxies.iter().any(|p| &p.addr == *e))
                .cloned()
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
    let mut stream = client
        .watch(KeyRange::all(), WatchStart::FromRevision(first))
        .await
        .expect("watch");
    match next_event(&mut stream, Duration::from_secs(10)).await {
        Some(Ok(WatchEvent::Put { revision, .. })) => assert_eq!(revision, first),
        other => panic!("expected seed event, got {other:?}"),
    }
    assert_eq!(metrics.meta_raft_watch_reconnects(), 0);

    // Forcibly cut the watched leader's client connections, then stop the leader
    // so the remaining voters elect a new one.
    proxies[leader].cut();
    let stopped = nodes[leader].take().unwrap();
    tokio::spawn(async move {
        let _ = stopped.shutdown().await;
    });

    // Writes go straight to the surviving nodes' real addresses.
    let alive: Vec<String> = nodes.iter().flatten().map(|n| n.addr.clone()).collect();
    let writer = MetaClient::new(alive);
    let mut expected = Vec::new();
    for i in 0..20 {
        let key = format!("s1c4/after/{i:02}");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            match writer.write_batch(vec![put(&key, &key)]).await {
                Ok(BatchOutcome::Applied { revision, .. }) => {
                    expected.push(revision);
                    break;
                }
                Ok(other) => panic!("unexpected {other:?}"),
                Err(err) => {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "write {key} kept failing: {err:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }

    let mut got = Vec::new();
    while got.len() < 20 {
        match next_event(&mut stream, Duration::from_secs(30)).await {
            Some(Ok(WatchEvent::Put { revision, .. })) => got.push(revision),
            other => panic!("expected put event, got {other:?}"),
        }
    }
    assert_eq!(got, expected, "all 20 writes delivered in revision order");
    assert!(got.windows(2).all(|w| w[0] < w[1]), "strictly increasing");
    assert!(
        metrics.meta_raft_watch_reconnects() >= 1,
        "reconnect counter must increase"
    );
    // No duplicate or extra event is queued right after the 20 writes.
    assert!(
        tokio::time::timeout(Duration::from_millis(300), stream.next())
            .await
            .is_err(),
        "no extra event expected"
    );

    drop(stream);
    for proxy in &proxies {
        proxy.cut();
    }
    for node in nodes.into_iter().flatten() {
        let _ = tokio::time::timeout(Duration::from_secs(10), node.shutdown()).await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Acceptance 2: a compacted cursor yields the in-stream Compacted event, then
/// the stream ends without reconnecting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compacted_watch_delivers_event_and_ends_without_reconnect() {
    let dir = temp_dir("compacted");
    let nodes = start_three_node_cluster(&dir).await.expect("cluster");
    let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
    let metrics = Arc::new(OpsMetrics::new());
    let client = MetaClient::new(endpoints).with_metrics(Arc::clone(&metrics));
    apply(&client, "s1c4/compacted").await;

    // A fresh store treats revision 0 as already compacted.
    let mut stream = client
        .watch(KeyRange::all(), WatchStart::FromRevision(Revision(0)))
        .await
        .expect("watch");
    match next_event(&mut stream, Duration::from_secs(10)).await {
        Some(Ok(WatchEvent::Compacted { oldest_available })) => {
            assert!(oldest_available >= Revision(1));
        }
        other => panic!("expected Compacted event, got {other:?}"),
    }
    assert_eq!(
        next_event(&mut stream, Duration::from_secs(10)).await,
        None,
        "stream ends after Compacted"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        metrics.meta_raft_watch_reconnects(),
        0,
        "Compacted must not trigger reconnect"
    );

    for node in nodes {
        let _ = node.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Acceptance 3: with every node stopped, the watch ends with an error after
/// bounded retries instead of hanging.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_ends_with_error_after_all_nodes_stop() {
    let dir = temp_dir("all-stop");
    let nodes = start_three_node_cluster(&dir).await.expect("cluster");
    let mut proxies = Vec::new();
    for n in &nodes {
        proxies.push(Proxy::start(n.addr.clone()).await);
    }
    let endpoints: Vec<String> = proxies.iter().map(|p| p.addr.clone()).collect();
    let metrics = Arc::new(OpsMetrics::new());
    let client = MetaClient::new(endpoints.clone()).with_metrics(Arc::clone(&metrics));

    let first = apply(&client, "s1c4/seed").await;
    // The seed write may cache the leader's real address from a redirect hint;
    // reset endpoints so the watch itself is served through the proxy.
    client
        .set_endpoints(
            client
                .endpoints()
                .await
                .iter()
                .filter(|e| proxies.iter().any(|p| &p.addr == *e))
                .cloned()
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
    let mut stream = client
        .watch(KeyRange::all(), WatchStart::FromRevision(first))
        .await
        .expect("watch");
    match next_event(&mut stream, Duration::from_secs(10)).await {
        Some(Ok(WatchEvent::Put { .. })) => {}
        other => panic!("expected seed event, got {other:?}"),
    }

    for proxy in &proxies {
        proxy.cut();
    }
    for node in nodes {
        tokio::spawn(async move {
            let _ = node.shutdown().await;
        });
    }

    let started = tokio::time::Instant::now();
    let outcome = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match stream.next().await {
                Some(Err(err)) => return Some(err),
                Some(Ok(_)) => {}
                None => return None,
            }
        }
    })
    .await
    .expect("watch must not hang after all nodes stop");
    match outcome {
        Some(MetaError::Unavailable | MetaError::Internal(_)) => {}
        other => panic!("expected terminal unavailable/internal error, got {other:?}"),
    }
    assert_eq!(stream.next().await, None, "stream ends after the error");
    assert!(started.elapsed() < Duration::from_secs(60));
    assert_eq!(metrics.meta_raft_watch_reconnects(), 0);

    // A new watch against the stopped cluster also fails instead of hanging.
    let fresh = MetaClient::new(endpoints);
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        fresh.watch(KeyRange::all(), WatchStart::Now),
    )
    .await
    .expect("initial watch must not hang");
    assert!(result.is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Acceptance 4: publish_metrics renders all six series and matches cluster_status.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publish_metrics_matches_cluster_status_for_leader_and_follower() {
    let dir = temp_dir("metrics");
    let nodes = start_three_node_cluster(&dir).await.expect("cluster");
    let leader = find_leader_idx(&nodes, Duration::from_secs(10)).await;
    // Followers report Learner with an empty membership until they apply it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !nodes.iter().enumerate().all(|(idx, n)| {
        let st = n.cluster_status();
        st.voters.len() == 3
            && if idx == leader {
                st.role == RaftRole::Leader
            } else {
                st.role == RaftRole::Follower
            }
    }) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "membership not applied on all nodes: {:?}",
            nodes.iter().map(|n| n.cluster_status()).collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let fresh = OpsMetrics::new().render();
    for role in ["leader", "follower", "learner", "candidate", "shutdown"] {
        assert_eq!(
            metric_line(
                &fresh,
                &format!("ferrolap_meta_raft_role{{role=\"{role}\"}} ")
            ),
            0
        );
    }
    for name in [
        "ferrolap_meta_raft_current_term ",
        "ferrolap_meta_raft_last_applied_index ",
        "ferrolap_meta_raft_voters ",
        "ferrolap_meta_raft_learners ",
        "ferrolap_meta_raft_watch_reconnects_total ",
    ] {
        assert_eq!(metric_line(&fresh, name), 0, "{name}");
    }

    let mut saw_leader = false;
    let mut saw_follower = false;
    for (idx, node) in nodes.iter().enumerate() {
        let metrics = OpsMetrics::new();
        node.publish_metrics(&metrics);
        let status = node.cluster_status();
        let text = metrics.render();
        for series in [
            "ferrolap_meta_raft_role",
            "ferrolap_meta_raft_current_term",
            "ferrolap_meta_raft_last_applied_index",
            "ferrolap_meta_raft_voters",
            "ferrolap_meta_raft_learners",
            "ferrolap_meta_raft_watch_reconnects_total",
        ] {
            assert!(
                text.lines().any(|l| l == format!("# TYPE {series} gauge")
                    || l == format!("# TYPE {series} counter")),
                "missing series {series} in:\n{text}"
            );
        }
        for role in ["leader", "follower", "learner", "candidate", "shutdown"] {
            let value = metric_line(
                &text,
                &format!("ferrolap_meta_raft_role{{role=\"{role}\"}} "),
            );
            assert_eq!(value, u64::from(role == role_label(status.role)), "{role}");
        }
        assert_eq!(
            metric_line(&text, "ferrolap_meta_raft_current_term "),
            status.current_term
        );
        assert_eq!(
            metric_line(&text, "ferrolap_meta_raft_last_applied_index "),
            status.last_applied_index.unwrap_or(0)
        );
        assert_eq!(
            metric_line(&text, "ferrolap_meta_raft_voters "),
            status.voters.len() as u64
        );
        assert_eq!(
            metric_line(&text, "ferrolap_meta_raft_learners "),
            status.learners.len() as u64
        );
        if idx == leader {
            assert_eq!(status.role, RaftRole::Leader);
            saw_leader = true;
        } else if status.role == RaftRole::Follower {
            saw_follower = true;
        }
    }
    assert!(saw_leader && saw_follower);

    for node in nodes {
        let _ = node.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

fn key_of(event: &WatchEvent) -> Vec<u8> {
    match event {
        WatchEvent::Put { key, .. } | WatchEvent::Delete { key, .. } => key.as_slice().to_vec(),
        other => panic!("expected put or delete, got {other:?}"),
    }
}

async fn start_cluster(label: &str) -> (std::path::PathBuf, Vec<MetaNode>) {
    let dir = temp_dir(label);
    let nodes = start_three_node_cluster(&dir).await.expect("cluster");
    let _ = find_leader_idx(&nodes, Duration::from_secs(10)).await;
    (dir, nodes.into())
}

async fn stop_nodes(nodes: Vec<MetaNode>, dir: &std::path::Path) {
    for node in nodes {
        let _ = tokio::time::timeout(Duration::from_secs(10), node.shutdown()).await;
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// 验收 5：同一修订号的 3 个事件断在第 1 个之后，续订后恰好补齐其余 2 个。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_revision_batch_resumes_after_partial_delivery() {
    let (dir, nodes) = start_cluster("same-rev").await;
    let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
    let fault = Arc::new(ferrolap_meta_raft::WatchTestFault::new());
    let metrics = Arc::new(OpsMetrics::new());
    let client = MetaClient::new(endpoints)
        .with_metrics(Arc::clone(&metrics))
        .with_watch_test_fault(Arc::clone(&fault));
    let writer = MetaClient::new(nodes.iter().map(|n| n.addr.clone()).collect());

    let seed = apply(&writer, "s1c4/batch/seed").await;
    let mut stream = client
        .watch(
            KeyRange::prefix(b"s1c4/batch/"),
            WatchStart::FromRevision(Revision(seed.0 + 1)),
        )
        .await
        .expect("watch");

    let batch = writer
        .write_batch(vec![
            put("s1c4/batch/a", "a"),
            put("s1c4/batch/b", "b"),
            put("s1c4/batch/c", "c"),
        ])
        .await
        .expect("batch");
    let BatchOutcome::Applied { revision: r, .. } = batch else {
        panic!("batch not applied: {batch:?}");
    };

    match next_event(&mut stream, Duration::from_secs(10)).await {
        Some(Ok(event @ WatchEvent::Put { revision, .. })) => {
            assert_eq!(revision, r);
            assert_eq!(key_of(&event), b"s1c4/batch/a");
        }
        other => panic!("expected first batch event, got {other:?}"),
    }
    // 已交付第 1 个事件后，在读取下一条消息前注入一次断流。
    fault.cut_after(fault.messages_read());

    let mut rest = Vec::new();
    for _ in 0..2 {
        match next_event(&mut stream, Duration::from_secs(20)).await {
            Some(Ok(event @ WatchEvent::Put { revision, .. })) => {
                assert_eq!(revision, r);
                rest.push(key_of(&event));
            }
            other => panic!("expected remaining batch event, got {other:?}"),
        }
    }
    assert_eq!(
        rest,
        vec![b"s1c4/batch/b".to_vec(), b"s1c4/batch/c".to_vec()]
    );
    assert!(fault.watch_opened() >= 2, "watch must have resubscribed");
    assert!(metrics.meta_raft_watch_reconnects() >= 1);

    let later = apply(&writer, "s1c4/batch/d").await;
    match next_event(&mut stream, Duration::from_secs(10)).await {
        Some(Ok(event @ WatchEvent::Put { revision, .. })) => {
            assert_eq!(revision, later);
            assert!(revision > r);
            assert_eq!(key_of(&event), b"s1c4/batch/d");
        }
        other => panic!("expected later event, got {other:?}"),
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(300), stream.next())
            .await
            .is_err(),
        "no duplicate event expected"
    );

    drop(stream);
    stop_nodes(nodes, &dir).await;
}

/// 验收 6：快照中途断流时合成 Compacted { S + 1 } 并结束，不续订。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_disconnect_delivers_synthesized_compacted_and_ends() {
    let (dir, nodes) = start_cluster("snapshot").await;
    let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
    let fault = Arc::new(ferrolap_meta_raft::WatchTestFault::new());
    let metrics = Arc::new(OpsMetrics::new());
    let client = MetaClient::new(endpoints)
        .with_metrics(Arc::clone(&metrics))
        .with_watch_test_fault(Arc::clone(&fault));
    let writer = MetaClient::new(nodes.iter().map(|n| n.addr.clone()).collect());
    for key in ["s1c4/snap/a", "s1c4/snap/b", "s1c4/snap/c"] {
        apply(&writer, key).await;
    }

    let mut stream = client
        .watch(KeyRange::prefix(b"s1c4/snap/"), WatchStart::InitialSnapshot)
        .await
        .expect("watch");
    let s = match next_event(&mut stream, Duration::from_secs(10)).await {
        Some(Ok(event @ WatchEvent::Put { revision, .. })) => {
            assert_eq!(key_of(&event), b"s1c4/snap/a");
            revision
        }
        other => panic!("expected first snapshot put, got {other:?}"),
    };
    fault.cut_after(fault.messages_read());
    apply(&writer, "s1c4/snap/d").await;
    writer
        .write_batch(vec![MetaOp::Delete {
            key: MetaKey::new(b"s1c4/snap/a".to_vec()),
        }])
        .await
        .expect("delete");

    match next_event(&mut stream, Duration::from_secs(20)).await {
        Some(Ok(WatchEvent::Compacted { oldest_available })) => {
            assert_eq!(oldest_available, Revision(s.0 + 1));
        }
        other => panic!("expected synthesized compacted, got {other:?}"),
    }
    assert_eq!(stream.next().await, None, "stream ends after compacted");
    assert_eq!(metrics.meta_raft_watch_reconnects(), 0);
    assert_eq!(
        fault.watch_opened(),
        1,
        "snapshot disconnect must not resubscribe"
    );

    stop_nodes(nodes, &dir).await;
}

/// 验收 7：Synced 之后断流，以 FromRevision(S + 1) 续订，恰好收到断流期间的 2 条。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synced_disconnect_resumes_from_next_revision() {
    let (dir, nodes) = start_cluster("synced").await;
    let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
    let fault = Arc::new(ferrolap_meta_raft::WatchTestFault::new());
    let metrics = Arc::new(OpsMetrics::new());
    let client = MetaClient::new(endpoints)
        .with_metrics(Arc::clone(&metrics))
        .with_watch_test_fault(Arc::clone(&fault));
    let writer = MetaClient::new(nodes.iter().map(|n| n.addr.clone()).collect());
    apply(&writer, "s1c4/synced/a").await;

    let mut stream = client
        .watch(
            KeyRange::prefix(b"s1c4/synced/"),
            WatchStart::InitialSnapshot,
        )
        .await
        .expect("watch");
    let s = loop {
        match next_event(&mut stream, Duration::from_secs(10)).await {
            Some(Ok(WatchEvent::Put { .. })) => {}
            Some(Ok(WatchEvent::Synced { revision })) => break revision,
            other => panic!("expected snapshot then synced, got {other:?}"),
        }
    };
    fault.cut_after(fault.messages_read());
    let w1 = apply(&writer, "s1c4/synced/b").await;
    let w2 = apply(&writer, "s1c4/synced/c").await;

    let mut got = Vec::new();
    for _ in 0..2 {
        match next_event(&mut stream, Duration::from_secs(20)).await {
            Some(Ok(WatchEvent::Put { revision, .. })) => {
                assert!(revision > s);
                got.push(revision);
            }
            other => panic!("expected post-sync put, got {other:?}"),
        }
    }
    assert_eq!(got, vec![w1, w2]);
    assert!(fault.watch_opened() >= 2);
    assert!(metrics.meta_raft_watch_reconnects() >= 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), stream.next())
            .await
            .is_err(),
        "exactly the two writes"
    );

    drop(stream);
    stop_nodes(nodes, &dir).await;
}

/// 验收 8：Now 起点尚未交付任何事件就断流，续订后不遗漏断流期间的 2 条写入。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn now_disconnect_before_delivery_loses_nothing() {
    let (dir, nodes) = start_cluster("now").await;
    let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
    let fault = Arc::new(ferrolap_meta_raft::WatchTestFault::new());
    let client = MetaClient::new(endpoints).with_watch_test_fault(Arc::clone(&fault));
    let writer = MetaClient::new(nodes.iter().map(|n| n.addr.clone()).collect());
    apply(&writer, "s1c4/now/seed").await;

    // 首次读取前注入断流，此时调用方尚未收到任何事件。
    fault.cut_after(0);
    let mut stream = client
        .watch(KeyRange::prefix(b"s1c4/now/"), WatchStart::Now)
        .await
        .expect("watch");
    let w1 = apply(&writer, "s1c4/now/a").await;
    let w2 = apply(&writer, "s1c4/now/b").await;

    let mut got = Vec::new();
    for _ in 0..2 {
        match next_event(&mut stream, Duration::from_secs(20)).await {
            Some(Ok(WatchEvent::Put { revision, .. })) => got.push(revision),
            other => panic!("expected write after now, got {other:?}"),
        }
    }
    assert_eq!(got, vec![w1, w2]);
    assert!(
        fault.watch_opened() >= 2,
        "must resubscribe from rewritten revision"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(300), stream.next())
            .await
            .is_err(),
        "no extra event expected"
    );

    drop(stream);
    stop_nodes(nodes, &dir).await;
}

/// 验收 9：无法解码的消息交付带解码失败标记的 Internal，结束流且不重连。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decode_failure_ends_stream_without_reconnect() {
    let (dir, nodes) = start_cluster("decode").await;
    let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
    let fault = Arc::new(ferrolap_meta_raft::WatchTestFault::new());
    let metrics = Arc::new(OpsMetrics::new());
    let client = MetaClient::new(endpoints)
        .with_metrics(Arc::clone(&metrics))
        .with_watch_test_fault(Arc::clone(&fault));

    let mut stream = client
        .watch(KeyRange::all(), WatchStart::Now)
        .await
        .expect("watch");
    fault.corrupt_next();
    apply(&client, "s1c4/decode/a").await;

    match next_event(&mut stream, Duration::from_secs(10)).await {
        Some(Err(MetaError::Internal(msg))) => {
            assert!(
                msg.contains("watch decode failure"),
                "decode failure must be distinguishable, got {msg}"
            );
        }
        other => panic!("expected decode failure, got {other:?}"),
    }
    assert_eq!(
        stream.next().await,
        None,
        "stream ends after decode failure"
    );
    assert_eq!(metrics.meta_raft_watch_reconnects(), 0);
    assert_eq!(fault.watch_opened(), 1);

    stop_nodes(nodes, &dir).await;
}

/// 验收 10：全部端点不可达时，Now 起点的 watch 在有界重试后返回错误，不返回流。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn now_watch_returns_error_when_all_endpoints_unreachable() {
    // 绑定后立刻释放端口，得到确定不可达的本地地址。
    let mut dead = Vec::new();
    for _ in 0..3 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        dead.push(listener.local_addr().unwrap().to_string());
        drop(listener);
    }
    let fault = Arc::new(ferrolap_meta_raft::WatchTestFault::new());
    let metrics = Arc::new(OpsMetrics::new());
    let client = MetaClient::new(dead)
        .with_metrics(Arc::clone(&metrics))
        .with_watch_test_fault(Arc::clone(&fault));

    let started = tokio::time::Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        client.watch(KeyRange::all(), WatchStart::Now),
    )
    .await
    .expect("now watch must return after bounded retries");
    match result {
        Err(MetaError::Unavailable | MetaError::Timeout) => {}
        Err(other) => panic!("expected unavailable or timeout, got {other:?}"),
        Ok(_) => panic!("watch must not return a stream or fall back to Now registration"),
    }
    assert!(started.elapsed() < Duration::from_secs(30));
    assert_eq!(
        fault.watch_opened(),
        0,
        "list failure must not register watch"
    );
    assert_eq!(metrics.meta_raft_watch_reconnects(), 0);
    // 首次 list 失败后按退避重试 16 次，共 17 次调用。
    assert_eq!(
        fault.list_calls(),
        17,
        "unavailable list must retry 16 times"
    );
    assert!(
        started.elapsed() >= Duration::from_millis(6_000),
        "retries must back off instead of returning immediately"
    );
}

/// 验收 10（b）：Now 起点的 list 返回 Internal 时直接返回，不重试，也不注册 watch。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn now_watch_returns_internal_list_error_without_retry() {
    let (dir, nodes) = start_cluster("now-internal").await;
    let endpoints: Vec<String> = nodes.iter().map(|n| n.addr.clone()).collect();
    let fault = Arc::new(ferrolap_meta_raft::WatchTestFault::new());
    let metrics = Arc::new(OpsMetrics::new());
    let client = MetaClient::new(endpoints)
        .with_metrics(Arc::clone(&metrics))
        .with_watch_test_fault(Arc::clone(&fault));
    fault.fail_list_with(MetaError::Internal("injected list failure".into()));

    let started = tokio::time::Instant::now();
    let result = client.watch(KeyRange::all(), WatchStart::Now).await;
    match result {
        Err(MetaError::Internal(msg)) => assert!(msg.contains("injected list failure")),
        Err(other) => panic!("expected injected internal error, got {other:?}"),
        Ok(_) => panic!("watch must not return a stream when list fails"),
    }
    assert_eq!(
        fault.list_calls(),
        1,
        "internal list error must not be retried"
    );
    assert_eq!(
        fault.watch_opened(),
        0,
        "list failure must not register watch"
    );
    assert_eq!(metrics.meta_raft_watch_reconnects(), 0);
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "internal error must return without backoff"
    );

    stop_nodes(nodes, &dir).await;
}
