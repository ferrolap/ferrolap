//! MetaClient: MetaStore over KvApi with leader cache and redirect retry.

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

/// MetaStore client with leader endpoint cache.
pub struct MetaClient {
    endpoints: Mutex<Vec<String>>,
    leader: Mutex<Option<String>>,
    limits: MetaLimits,
}

impl MetaClient {
    /// Create a client that may contact any of `endpoints` (`host:port`).
    pub fn new(endpoints: Vec<String>) -> Self {
        Self {
            endpoints: Mutex::new(endpoints),
            leader: Mutex::new(None),
            limits: MetaLimits::phase0(),
        }
    }

    /// Shared handle.
    pub fn shared(endpoints: Vec<String>) -> Arc<Self> {
        Arc::new(Self::new(endpoints))
    }

    /// Snapshot of currently known endpoints.
    pub async fn endpoints(&self) -> Vec<String> {
        self.endpoints.lock().await.clone()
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
            let mut leader = self.leader.lock().await;
            if let Some(cur) = leader.as_ref()
                && !deduped.iter().any(|ep| ep == cur)
            {
                *leader = None;
            }
        }
        *self.endpoints.lock().await = deduped;
        Ok(())
    }

    async fn preferred_addrs(&self) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(leader) = self.leader.lock().await.clone() {
            out.push(leader);
        }
        let eps = self.endpoints.lock().await.clone();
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
                *self.leader.lock().await = Some(addr.clone());
            }
            let mut eps = self.endpoints.lock().await;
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
                addrs = self.endpoints.lock().await.clone();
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
                    *self.leader.lock().await = Some(addr);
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
        // Watch is local-replica safe; pick any reachable endpoint (prefer non-leader first later).
        let mode = match start {
            WatchStart::Now => WireWatchStart::Now,
            WatchStart::FromRevision(r) => WireWatchStart::FromRevision(r.0),
            WatchStart::InitialSnapshot => WireWatchStart::InitialSnapshot,
        };
        let req = KvRequest::Watch {
            start: range.start.as_slice().to_vec(),
            end: range.end.as_slice().to_vec(),
            mode,
        };
        let mut last_err = MetaError::Unavailable;
        for addr in self.preferred_addrs().await {
            let mut client = match KvApiClient::connect(&addr).await {
                Ok(c) => c,
                Err(e) => {
                    last_err = MetaError::Internal(format!("watch connect {addr}: {e}"));
                    continue;
                }
            };
            match client.watch(req.clone()).await {
                Ok(stream) => {
                    let mapped = watch_stream_from_fn(stream, |mut stream| async move {
                        match stream.next().await {
                            None => None,
                            Some(Ok(msg)) => match decode_watch_msg(&msg) {
                                Ok(ev) => Some((Ok(ev), stream)),
                                Err(e) => Some((Err(e), stream)),
                            },
                            Some(Err(status)) => Some((
                                Err(MetaError::Internal(format!("watch stream: {status}"))),
                                stream,
                            )),
                        }
                    });
                    return Ok(mapped);
                }
                Err(e) => {
                    last_err = MetaError::Internal(format!("watch rpc {addr}: {e}"));
                }
            }
        }
        Err(last_err)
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
