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
