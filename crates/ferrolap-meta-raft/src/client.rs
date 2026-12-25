//! MetaClient: MetaStore over KvApi with leader cache and redirect retry.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::BatchOutcome;
use ferrolap_catalog::IdSequence;
use ferrolap_catalog::KeyRange;
use ferrolap_catalog::LeaseId;
use ferrolap_catalog::LeaseInfo;
use ferrolap_catalog::ListCursor;
use ferrolap_catalog::ListPage;
use ferrolap_catalog::MetaError;
use ferrolap_catalog::MetaKey;
use ferrolap_catalog::MetaLimits;
use ferrolap_catalog::MetaOp;
use ferrolap_catalog::MetaResult;
use ferrolap_catalog::MetaStore;
use ferrolap_catalog::ReadOptions;
use ferrolap_catalog::Revision;
use ferrolap_catalog::WatchEvent;
use ferrolap_catalog::WatchStart;
use ferrolap_catalog::WatchStream;
use ferrolap_catalog::watch_stream_from_fn;
use ferrolap_common::OpsMetrics;
use futures::StreamExt;
use tokio::sync::Mutex;

use crate::command::IdSequenceWire;
use crate::command::MetaOpWire;
use crate::grpc::KvApiClient;
use crate::grpc::kv_svc::KvRequest;
use crate::grpc::kv_svc::KvResponse;
use crate::grpc::kv_svc::LeaderHint;
use crate::grpc::kv_svc::WireBatchOutcome;
use crate::grpc::kv_svc::WireLeaseInfo;
use crate::grpc::kv_svc::WireListPage;
use crate::grpc::kv_svc::WireMetaError;
use crate::grpc::kv_svc::WireReadOptions;
use crate::grpc::kv_svc::WireWatchEvent;
use crate::grpc::kv_svc::WireWatchStart;
use crate::grpc::messages::BytesMsg;

const MAX_REDIRECTS: usize = 8;

/// First backoff before re-subscribing a dropped watch stream.
const WATCH_BACKOFF_INITIAL: Duration = Duration::from_millis(50);
/// Upper bound of the watch re-subscribe backoff.
const WATCH_BACKOFF_MAX: Duration = Duration::from_millis(500);
/// Maximum re-subscribe attempts for a single watch disconnect.
const WATCH_MAX_RETRIES: usize = 16;

/// Shared client state; watch streams outlive the `&self` borrow of `watch`.
struct ClientInner {
    endpoints: Mutex<Vec<String>>,
    leader: Mutex<Option<String>>,
    metrics: Option<Arc<OpsMetrics>>,
}

/// MetaStore client with leader endpoint cache.
pub struct MetaClient {
    inner: Arc<ClientInner>,
    limits: MetaLimits,
}

impl MetaClient {
    /// Create a client that may contact any of `endpoints` (`host:port`).
    pub fn new(endpoints: Vec<String>) -> Self {
        Self {
            inner: Arc::new(ClientInner {
                endpoints: Mutex::new(endpoints),
                leader: Mutex::new(None),
                metrics: None,
            }),
            limits: MetaLimits::phase0(),
        }
    }

    /// Attach optional metrics; successful watch re-subscriptions increment
    /// `ferrolap_meta_raft_watch_reconnects_total`.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<OpsMetrics>) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("fresh meta client is uniquely owned");
        inner.metrics = Some(metrics);
        self
    }

    /// Shared handle.
    pub fn shared(endpoints: Vec<String>) -> Arc<Self> {
        Arc::new(Self::new(endpoints))
    }

    /// Snapshot of currently known endpoints.
    pub async fn endpoints(&self) -> Vec<String> {
        self.inner.endpoints.lock().await.clone()
    }

    /// Replace the known endpoint list.
    ///
    /// Rejects an empty list (or blank addresses) with `ErrorKind::InvalidArgument`
    /// while leaving the existing endpoints intact.
    pub async fn set_endpoints(&self, endpoints: Vec<String>) -> ferrolap_common::Result<()> {
        if endpoints.is_empty() || endpoints.iter().any(|ep| ep.trim().is_empty()) {
            return Err(ferrolap_common::Error::invalid_argument(
                "meta client endpoints must be non-empty",
            ));
        }
        let mut deduped = Vec::with_capacity(endpoints.len());
        for ep in endpoints {
            if !deduped.iter().any(|existing| existing == &ep) {
                deduped.push(ep);
            }
        }
        {
            let mut leader = self.inner.leader.lock().await;
            if let Some(cur) = leader.as_ref()
                && !deduped.iter().any(|ep| ep == cur)
            {
                *leader = None;
            }
        }
        *self.inner.endpoints.lock().await = deduped;
        Ok(())
    }

    async fn preferred_addrs(&self) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(leader) = self.inner.leader.lock().await.clone() {
            out.push(leader);
        }
        let eps = self.inner.endpoints.lock().await.clone();
        for ep in eps {
            if !out.iter().any(|a| a == &ep) {
                out.push(ep);
            }
        }
        out
    }

    async fn remember_leader(&self, hint: &LeaderHint) {
        if let Some(addr) = &hint.addr {
            if addr.trim().is_empty() {
                return;
            }
            {
                *self.inner.leader.lock().await = Some(addr.clone());
            }
            let mut eps = self.inner.endpoints.lock().await;
            if !eps.iter().any(|ep| ep == addr) {
                eps.push(addr.clone());
            }
        }
    }

    async fn call_with_redirect(&self, mut req: KvRequest) -> MetaResult<KvResponse> {
        let mut tried = Vec::new();
        let mut addrs = self.preferred_addrs().await;
        for _ in 0..MAX_REDIRECTS {
            if addrs.is_empty() {
                addrs = self.inner.endpoints.lock().await.clone();
            }
            let Some(addr) = addrs.first().cloned() else {
                return Err(MetaError::Unavailable);
            };
            tried.push(addr.clone());
            let mut client = match KvApiClient::connect(&addr).await {
                Ok(c) => c,
                Err(_) => {
                    addrs.remove(0);
                    // Prefer another known endpoint.
                    continue;
                }
            };
            match client.call(req.clone()).await {
                Ok(KvResponse::Redirect(hint)) => {
                    self.remember_leader(&hint).await;
                    if let Some(next) = hint.addr.clone() {
                        addrs = vec![next];
                        // Keep request as-is for retry.
                        let _ = &mut req;
                        continue;
                    }
                    addrs.remove(0);
                    continue;
                }
                Ok(other) => {
                    // Successful contact — remember this addr as leader-ish for writes/linearizable.
                    *self.inner.leader.lock().await = Some(addr);
                    return Ok(other);
                }
                Err(status) => {
                    // Transport / RPC failure: try next.
                    tracing::debug!(%status, %addr, "kv call failed");
                    addrs.remove(0);
                    continue;
                }
            }
        }
        Err(MetaError::Unavailable)
    }

    fn decode_response_body<T: for<'de> serde::Deserialize<'de>>(
        resp: KvResponse,
    ) -> MetaResult<T> {
        match resp {
            KvResponse::Ok { body } => serde_json::from_slice(&body)
                .map_err(|e| MetaError::Internal(format!("decode kv ok: {e}"))),
            KvResponse::Err { body } => {
                let w: WireMetaError = serde_json::from_slice(&body)
                    .map_err(|e| MetaError::Internal(format!("decode kv err: {e}")))?;
                Err(MetaError::from(w))
            }
            KvResponse::Redirect(_) => Err(MetaError::Unavailable),
        }
    }

    fn wire_ops(ops: &[MetaOp]) -> Vec<MetaOpWire> {
        ops.iter().map(MetaOpWire::from_op).collect()
    }
}

#[async_trait]
impl MetaStore for MetaClient {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        let resp = self
            .call_with_redirect(KvRequest::Get {
                key: key.to_vec(),
                opt: WireReadOptions::from(&opt),
            })
            .await?;
        let v: Option<Vec<u8>> = Self::decode_response_body(resp)?;
        Ok(v.map(Bytes::from))
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        let resp = self
            .call_with_redirect(KvRequest::List {
                start: range.start.as_slice().to_vec(),
                end: range.end.as_slice().to_vec(),
                limit,
                cursor: cursor.map(|c| c.0.to_vec()),
                opt: WireReadOptions::from(&opt),
            })
            .await?;
        let page: WireListPage = Self::decode_response_body(resp)?;
        Ok(ListPage {
            revision: Revision(page.revision),
            pairs: page
                .pairs
                .into_iter()
                .map(|(k, v)| (MetaKey::new(k), Bytes::from(v)))
                .collect(),
            next: page.next.map(|c| ListCursor(Bytes::from(c))),
        })
    }

    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        let resp = self
            .call_with_redirect(KvRequest::WriteBatch {
                ops: Self::wire_ops(&ops),
            })
            .await?;
        let outcome: WireBatchOutcome = Self::decode_response_body(resp)?;
        Ok(BatchOutcome::from(outcome))
    }

    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<Range<u64>> {
        let resp = self
            .call_with_redirect(KvRequest::NextId {
                seq: IdSequenceWire::from(seq),
                n,
            })
            .await?;
        let (start, end): (u64, u64) = Self::decode_response_body(resp)?;
        Ok(start..end)
    }

    fn limits(&self) -> MetaLimits {
        self.limits
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        let resp = self
            .call_with_redirect(KvRequest::GetMany {
                keys: keys.iter().map(|k| k.as_slice().to_vec()).collect(),
                opt: WireReadOptions::from(&opt),
            })
            .await?;
        let (rev, vals): (u64, Vec<Option<Vec<u8>>>) = Self::decode_response_body(resp)?;
        Ok((
            Revision(rev),
            vals.into_iter().map(|v| v.map(Bytes::from)).collect(),
        ))
    }

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo> {
        let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
        let resp = self
            .call_with_redirect(KvRequest::LeaseGrant { ttl_ms })
            .await?;
        let info: WireLeaseInfo = Self::decode_response_body(resp)?;
        Ok(LeaseInfo::from(info))
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo> {
        let resp = self
            .call_with_redirect(KvRequest::LeaseKeepAlive { id: id.0 })
            .await?;
        let info: WireLeaseInfo = Self::decode_response_body(resp)?;
        Ok(LeaseInfo::from(info))
    }

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()> {
        let resp = self
            .call_with_redirect(KvRequest::LeaseRevoke { id: id.0 })
            .await?;
        let _: () = Self::decode_response_body(resp)?;
        Ok(())
    }

    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        // Watch is local-replica safe; pick any reachable endpoint.
        let inner = Arc::clone(&self.inner);
        let (stream, addr) = open_watch(&inner, &range, start, None).await?;
        let session = WatchSession {
            inner,
            range,
            initial_start: start,
            stream: Some(stream),
            current_addr: Some(addr),
            last_delivered_revision: None,
            delivered_any: false,
            synced: false,
            delivered_snapshot: HashSet::new(),
            dedup_snapshot: false,
            pending: None,
            done: false,
        };
        Ok(watch_stream_from_fn(session, |session| async move {
            step_watch(session).await
        }))
    }
}

type RawWatchStream = tonic::Streaming<BytesMsg>;

fn wire_watch_start(start: WatchStart) -> WireWatchStart {
    match start {
        WatchStart::Now => WireWatchStart::Now,
        WatchStart::FromRevision(r) => WireWatchStart::FromRevision(r.0),
        WatchStart::InitialSnapshot => WireWatchStart::InitialSnapshot,
    }
}

/// Try to open a watch stream, preferring endpoints other than `avoid`.
async fn open_watch(
    inner: &ClientInner,
    range: &KeyRange,
    start: WatchStart,
    avoid: Option<&str>,
) -> MetaResult<(RawWatchStream, String)> {
    let req = KvRequest::Watch {
        start: range.start.as_slice().to_vec(),
        end: range.end.as_slice().to_vec(),
        mode: wire_watch_start(start),
    };
    let mut addrs = preferred_addrs(inner).await;
    if let Some(avoid) = avoid
        && addrs.len() > 1
        && let Some(pos) = addrs.iter().position(|a| a == avoid)
    {
        let dropped = addrs.remove(pos);
        addrs.push(dropped);
    }
    let mut last_err = MetaError::Unavailable;
    for addr in addrs {
        let mut client = match KvApiClient::connect(&addr).await {
            Ok(c) => c,
            Err(e) => {
                last_err = MetaError::Internal(format!("watch connect {addr}: {e}"));
                continue;
            }
        };
        match client.watch(req.clone()).await {
            Ok(stream) => return Ok((stream, addr)),
            Err(e) => {
                last_err = MetaError::Internal(format!("watch rpc {addr}: {e}"));
            }
        }
    }
    Err(last_err)
}

async fn preferred_addrs(inner: &ClientInner) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(leader) = inner.leader.lock().await.clone() {
        out.push(leader);
    }
    let eps = inner.endpoints.lock().await.clone();
    for ep in eps {
        if !out.iter().any(|a| a == &ep) {
            out.push(ep);
        }
    }
    out
}

/// State of one caller-facing watch stream across re-subscriptions.
struct WatchSession {
    inner: Arc<ClientInner>,
    range: KeyRange,
    initial_start: WatchStart,
    stream: Option<RawWatchStream>,
    current_addr: Option<String>,
    last_delivered_revision: Option<u64>,
    delivered_any: bool,
    /// `Synced` of an `InitialSnapshot` start has been delivered.
    synced: bool,
    /// Snapshot `(key, revision)` pairs already delivered before `Synced`.
    delivered_snapshot: HashSet<(Vec<u8>, u64)>,
    /// Drop replayed snapshot items until `Synced` on the current stream.
    dedup_snapshot: bool,
    /// Item to yield before reading the stream again.
    pending: Option<MetaResult<WatchEvent>>,
    done: bool,
}

async fn step_watch(mut session: WatchSession) -> Option<(MetaResult<WatchEvent>, WatchSession)> {
    let this = &mut session;
    loop_step(this).await;
    if let Some(item) = session.pending.take() {
        return Some((item, session));
    }
    None
}

async fn loop_step(session: &mut WatchSession) {
    loop {
        if session.pending.is_some() || session.done {
            return;
        }
        let Some(stream) = session.stream.as_mut() else {
            session.done = true;
            continue;
        };
        let next = stream.next().await;
        let item = match next {
            None => {
                // Abnormal EOF: the watch is long-lived.
                session.resubscribe(MetaError::Unavailable).await;
                continue;
            }
            Some(Err(status)) => {
                session
                    .resubscribe(MetaError::Internal(format!("watch stream: {status}")))
                    .await;
                continue;
            }
            Some(Ok(msg)) => decode_watch_msg(&msg),
        };
        match item {
            Err(err) => {
                // In-stream errors (Unavailable / Internal) are treated as a
                // transport-level drop and retried with backoff.
                session.resubscribe(err).await;
            }
            Ok(WatchEvent::Compacted { oldest_available }) => {
                // Compaction is delivered in-stream; hand it to the caller and end.
                session.stream = None;
                session.done = true;
                session.pending = Some(Ok(WatchEvent::Compacted { oldest_available }));
            }
            Ok(event) => {
                if session.dedup_snapshot {
                    match &event {
                        WatchEvent::Synced { .. } => {
                            session.dedup_snapshot = false;
                        }
                        WatchEvent::Put { key, revision, .. }
                        | WatchEvent::Delete { key, revision } => {
                            if session
                                .delivered_snapshot
                                .contains(&(key.as_slice().to_vec(), revision.0))
                            {
                                continue;
                            }
                        }
                        WatchEvent::Compacted { .. } => unreachable!(),
                    }
                }
                session.record_delivery(&event);
                session.pending = Some(Ok(event));
            }
        }
    }
}

impl WatchSession {
    fn record_delivery(&mut self, event: &WatchEvent) {
        self.delivered_any = true;
        let revision = match event {
            WatchEvent::Put { key, revision, .. } => {
                if self.initial_start == WatchStart::InitialSnapshot && !self.synced {
                    self.delivered_snapshot
                        .insert((key.as_slice().to_vec(), revision.0));
                }
                revision.0
            }
            WatchEvent::Delete { revision, .. } => revision.0,
            WatchEvent::Synced { revision } => {
                self.synced = true;
                revision.0
            }
            WatchEvent::Compacted { .. } => return,
        };
        self.last_delivered_revision = Some(
            self.last_delivered_revision
                .map_or(revision, |prev| prev.max(revision)),
        );
    }

    /// Choose the `WatchStart` for the next re-subscription.
    fn resume_start(&mut self) -> WatchStart {
        let snapshot_incomplete = self.initial_start == WatchStart::InitialSnapshot
            && !self.synced
            && !self.delivered_snapshot.is_empty();
        if snapshot_incomplete {
            self.dedup_snapshot = true;
            return WatchStart::InitialSnapshot;
        }
        self.dedup_snapshot = false;
        match self.last_delivered_revision {
            Some(last) if self.delivered_any => {
                WatchStart::FromRevision(ferrolap_catalog::Revision(last.saturating_add(1)))
            }
            _ => self.initial_start,
        }
    }

    /// Re-subscribe after a drop with bounded exponential backoff.
    async fn resubscribe(&mut self, err: MetaError) {
        self.stream = None;
        let start = self.resume_start();
        let mut last_err = err;
        let mut backoff = WATCH_BACKOFF_INITIAL;
        let avoid = self.current_addr.clone();
        for _ in 0..WATCH_MAX_RETRIES {
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(WATCH_BACKOFF_MAX);
            match open_watch(&self.inner, &self.range, start, avoid.as_deref()).await {
                Ok((stream, addr)) => {
                    self.stream = Some(stream);
                    self.current_addr = Some(addr);
                    if let Some(metrics) = &self.inner.metrics {
                        metrics.record_meta_raft_watch_reconnect();
                    }
                    return;
                }
                Err(e) => last_err = e,
            }
        }
        self.dedup_snapshot = false;
        self.done = true;
        self.pending = Some(Err(last_err));
    }
}

fn decode_watch_msg(msg: &BytesMsg) -> MetaResult<WatchEvent> {
    let resp: KvResponse = msg
        .decode_json()
        .map_err(|e| MetaError::Internal(format!("watch decode: {e}")))?;
    match resp {
        KvResponse::Ok { body } => {
            let wire: WireWatchEvent = serde_json::from_slice(&body)
                .map_err(|e| MetaError::Internal(format!("watch event: {e}")))?;
            Ok(WatchEvent::from(wire))
        }
        KvResponse::Err { body } => {
            let w: WireMetaError = serde_json::from_slice(&body)
                .map_err(|e| MetaError::Internal(format!("watch err: {e}")))?;
            Err(MetaError::from(w))
        }
        KvResponse::Redirect(_) => Err(MetaError::Unavailable),
    }
}
