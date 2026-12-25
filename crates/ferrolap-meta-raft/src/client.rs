//! MetaClient: MetaStore over KvApi with leader cache and redirect retry.

use std::collections::VecDeque;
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

/// 断流后续订前的首次退避时间。
const WATCH_BACKOFF_INITIAL: Duration = Duration::from_millis(50);
/// 续订退避时间的上限。
const WATCH_BACKOFF_MAX: Duration = Duration::from_millis(500);
/// 单次断流最多续订尝试次数。
const WATCH_MAX_RETRIES: usize = 16;

/// 客户端共享状态；watch 流的生命周期可能超过 `watch` 的 `&self` 借用。
struct ClientInner {
    endpoints: Mutex<Vec<String>>,
    leader: Mutex<Option<String>>,
    metrics: std::sync::Mutex<Option<Arc<OpsMetrics>>>,
    /// 仅测试使用的故障注入。
    fault: Option<Arc<WatchTestFault>>,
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
                metrics: std::sync::Mutex::new(None),
                fault: None,
            }),
            limits: MetaLimits::phase0(),
        }
    }

    /// 注入可选指标；watch 每次成功续订时累加 `ferrolap_meta_raft_watch_reconnects_total`。
    #[must_use]
    pub fn with_metrics(self, metrics: Arc<OpsMetrics>) -> Self {
        *self
            .inner
            .metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(metrics);
        self
    }

    /// 仅测试使用：注入 watch 故障。
    #[doc(hidden)]
    #[must_use]
    pub fn with_watch_test_fault(mut self, fault: Arc<WatchTestFault>) -> Self {
        // 注入失败时直接失败，避免测试在客户端已被共享后悄悄失去故障注入。
        let inner = Arc::get_mut(&mut self.inner)
            .expect("with_watch_test_fault 必须在 MetaClient 被共享之前调用");
        inner.fault = Some(fault);
        self
    }

    /// `Now` 起点的线性一致读，属于首次注册的一部分，失败时绝不退回直接用 `Now` 注册。
    /// `Unavailable` / `Timeout` 按续订相同的退避重试：首次调用失败后最多再重试 16 次，即最多 17 次调用；轮换端点由 `call_with_redirect` 完成；
    /// 耗尽后返回末次错误。其他错误不重试，直接返回。失败时不注册 watch，也不递增重连计数。
    async fn linearizable_revision_with_retry(&self, range: &KeyRange) -> MetaResult<Revision> {
        let mut backoff = WATCH_BACKOFF_INITIAL;
        let mut last_err = MetaError::Unavailable;
        // 首次调用失败后最多再重试 16 次；每次重试前退避，末次失败后不再等待。
        for retry in 0..=WATCH_MAX_RETRIES {
            match self.linearizable_revision(range).await {
                Ok(revision) => return Ok(revision),
                // 只有 Unavailable / Timeout 进入退避重试，其他错误直接返回。
                Err(err @ (MetaError::Unavailable | MetaError::Timeout)) => last_err = err,
                Err(other) => return Err(other),
            }
            if retry < WATCH_MAX_RETRIES {
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(WATCH_BACKOFF_MAX);
            }
        }
        Err(last_err)
    }

    /// 线性一致读取范围首页，返回其修订号。
    async fn linearizable_revision(&self, range: &KeyRange) -> MetaResult<Revision> {
        if let Some(fault) = &self.inner.fault {
            let mut state = fault.lock();
            state.list_calls += 1;
            if let Some(err) = state.list_error.clone() {
                // 测试注入：Now 起点的线性一致 list 直接返回指定错误。
                return Err(err);
            }
        }
        let resp = self
            .call_with_redirect(KvRequest::List {
                start: range.start.as_slice().to_vec(),
                end: range.end.as_slice().to_vec(),
                limit: 1,
                cursor: None,
                opt: WireReadOptions::from(&ReadOptions {
                    consistency: ferrolap_catalog::ReadConsistency::Linearizable,
                    min_revision: None,
                }),
            })
            .await?;
        let page: WireListPage = Self::decode_response_body(resp)?;
        Ok(Revision(page.revision))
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

    /// 订阅范围内的变更，断流时按续订游标自动续订。
    ///
    /// 流中出现的任何 `WatchEvent::Compacted`（无论来自服务端，还是客户端在快照中途断流、
    /// 增量续订比对不一致时合成）都表示调用方必须丢弃已有状态，重新以
    /// `WatchStart::InitialSnapshot` 订阅或全量重读。合成的 `oldest_available` 只用于诊断，
    /// 不一定是服务端仍能重放的修订号，调用方不得把它当作续订起点。
    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        // `now` 首次注册前先线性一致读出 R0，改用 FromRevision(R0 + 1)，
        // 这样尚未交付任何事件时断流也能无遗漏地续订。
        let start = match start {
            WatchStart::Now => {
                let r0 = self.linearizable_revision_with_retry(&range).await?;
                WatchStart::FromRevision(Revision(r0.0.saturating_add(1)))
            }
            other => other,
        };
        // watch 可由任意副本提供，选择任一可达端点。
        let inner = Arc::clone(&self.inner);
        let (stream, addr) = open_watch(&inner, &range, start, None).await?;
        let session = WatchSession {
            inner,
            range,
            initial_start: start,
            stream: Some(stream),
            current_addr: Some(addr),
            cursor: ResumeCursor::NotStarted,
            delivered_at_revision: Vec::new(),
            skip_plan: VecDeque::new(),
            skipping: false,
            outbox: VecDeque::new(),
            done: false,
        };
        Ok(watch_stream_from_fn(session, |session| async move {
            step_watch(session).await
        }))
    }
}

type RawWatchStream =
    std::pin::Pin<Box<dyn futures::Stream<Item = Result<BytesMsg, tonic::Status>> + Send>>;

/// 仅测试使用的 watch 故障注入：按客户端已读取的 watch 消息数精确断流，或把下一条消息改成无法解码的内容。
#[doc(hidden)]
#[derive(Default)]
pub struct WatchTestFault {
    state: std::sync::Mutex<WatchTestFaultState>,
}

#[derive(Default)]
struct WatchTestFaultState {
    read: usize,
    cut_after: Vec<usize>,
    corrupt_next: bool,
    stream_error_next: bool,
    rewrite_next_put_key: bool,
    rewrite_next_put_revision: bool,
    watch_opened: usize,
    watch_addrs: Vec<String>,
    list_calls: usize,
    list_error: Option<MetaError>,
}

impl WatchTestFault {
    /// 新建未启用的故障注入。
    pub fn new() -> Self {
        Self::default()
    }

    /// 客户端已从服务端读取的 watch 消息总数。
    pub fn messages_read(&self) -> usize {
        self.lock().read
    }

    /// 已成功打开的 watch 流个数（含首次注册）。
    pub fn watch_opened(&self) -> usize {
        self.lock().watch_opened
    }

    /// 当已读取消息数达到 `n` 时，下一次读取注入一次传输错误。可登记多个断点。
    pub fn cut_after(&self, n: usize) {
        self.lock().cut_after.push(n);
    }

    /// 把下一条读到的 watch 消息改成无法解码的内容。
    pub fn corrupt_next(&self) {
        self.lock().corrupt_next = true;
    }

    /// 把下一条读到的 watch 消息换成服务端流内 `Internal` 错误。
    pub fn stream_error_next(&self) {
        self.lock().stream_error_next = true;
    }

    /// 把下一条读到的快照或增量 `Put` 的键改掉，用来制造续订比对不一致。
    pub fn rewrite_next_put_key(&self) {
        self.lock().rewrite_next_put_key = true;
    }

    /// 把下一条读到的 `Put` 的修订号加 1，用来制造修订号 `R` 的重放事件不足。
    pub fn rewrite_next_put_revision(&self) {
        self.lock().rewrite_next_put_revision = true;
    }

    /// 每次成功打开 watch 流时记录的端点，按打开顺序。
    pub fn watch_addrs(&self) -> Vec<String> {
        self.lock().watch_addrs.clone()
    }

    /// `Now` 起点首次注册前的线性一致 list 被调用的次数。
    pub fn list_calls(&self) -> usize {
        self.lock().list_calls
    }

    /// 让 `Now` 起点的线性一致 list 每次都返回 `err`。
    pub fn fail_list_with(&self, err: MetaError) {
        self.lock().list_error = Some(err);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, WatchTestFaultState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn wire_watch_start(start: WatchStart) -> WireWatchStart {
    match start {
        WatchStart::Now => WireWatchStart::Now,
        WatchStart::FromRevision(r) => WireWatchStart::FromRevision(r.0),
        WatchStart::InitialSnapshot => WireWatchStart::InitialSnapshot,
    }
}

/// 尝试打开 watch 流，优先选择 `avoid` 以外的端点。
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
            Ok(stream) => {
                if let Some(fault) = &inner.fault {
                    let mut state = fault.lock();
                    state.watch_opened += 1;
                    state.watch_addrs.push(addr.clone());
                }
                return Ok((Box::pin(stream), addr));
            }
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

/// 续订游标：只在事件交付给调用方之后更新。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ResumeCursor {
    /// 尚未交付任何事件。
    NotStarted,
    /// 已交付至少一个快照 Put，尚未交付 Synced。
    Snapshotting { snapshot_revision: u64 },
    /// 已交付 Synced，此后尚未交付增量事件。
    Synced { snapshot_revision: u64 },
    /// 最后交付的增量事件修订号，以及该修订号下已交付的事件个数。
    Incremental {
        revision: u64,
        delivered_at_revision: usize,
    },
}

/// 已交付增量事件的种类与键，用于续订后比对重放事件。
#[derive(Clone, Debug, PartialEq, Eq)]
enum DeliveredMark {
    Put(Vec<u8>),
    Delete(Vec<u8>),
}

impl DeliveredMark {
    fn of(event: &WatchEvent) -> Option<Self> {
        match event {
            WatchEvent::Put { key, .. } => Some(Self::Put(key.as_slice().to_vec())),
            WatchEvent::Delete { key, .. } => Some(Self::Delete(key.as_slice().to_vec())),
            _ => None,
        }
    }
}

/// 一个调用方可见的 watch 流在多次续订之间的状态。
struct WatchSession {
    inner: Arc<ClientInner>,
    range: KeyRange,
    /// 实际注册使用的起点（`now` 已换成 FromRevision）。
    initial_start: WatchStart,
    stream: Option<RawWatchStream>,
    current_addr: Option<String>,
    cursor: ResumeCursor,
    /// Incremental 状态下，该修订号已交付事件的种类与键，按交付顺序。
    delivered_at_revision: Vec<DeliveredMark>,
    /// 续订后仍需比对并丢弃的已交付事件。
    skip_plan: VecDeque<DeliveredMark>,
    skipping: bool,
    /// 待交付给调用方的元素队列。
    outbox: VecDeque<MetaResult<WatchEvent>>,
    done: bool,
}

async fn step_watch(mut session: WatchSession) -> Option<(MetaResult<WatchEvent>, WatchSession)> {
    loop_step(&mut session).await;
    if let Some(item) = session.outbox.pop_front() {
        return Some((item, session));
    }
    None
}

async fn loop_step(session: &mut WatchSession) {
    loop {
        if !session.outbox.is_empty() || session.done {
            return;
        }
        let Some(stream) = session.stream.as_mut() else {
            session.done = true;
            continue;
        };
        let cut_now = session.inner.fault.as_ref().is_some_and(|fault| {
            let mut state = fault.lock();
            if let Some(pos) = state.cut_after.iter().position(|n| state.read >= *n) {
                // 测试注入：在已读取 n 条消息后精确断流一次。
                state.cut_after.remove(pos);
                true
            } else {
                false
            }
        });
        if cut_now {
            session
                .on_disconnect(MetaError::Internal("watch stream: test cut".into()))
                .await;
            continue;
        }
        let item = match stream.next().await {
            None => {
                // 异常 EOF：watch 本身是长期流。
                session.on_disconnect(MetaError::Unavailable).await;
                continue;
            }
            Some(Err(status)) => {
                // 传输错误。
                session
                    .on_disconnect(MetaError::Internal(format!("watch stream: {status}")))
                    .await;
                continue;
            }
            Some(Ok(mut msg)) => {
                if let Some(fault) = &session.inner.fault {
                    let mut state = fault.lock();
                    state.read += 1;
                    if state.corrupt_next {
                        state.corrupt_next = false;
                        msg = BytesMsg::new(b"not a watch message".to_vec());
                    } else if state.stream_error_next {
                        state.stream_error_next = false;
                        msg = injected_stream_error();
                    } else if state.rewrite_next_put_key {
                        state.rewrite_next_put_key = false;
                        msg = rewrite_put_key(&msg);
                    } else if state.rewrite_next_put_revision {
                        state.rewrite_next_put_revision = false;
                        msg = rewrite_put_revision(&msg);
                    }
                }
                match decode_watch_msg(&msg) {
                    DecodedWatch::Event(event) => event,
                    DecodedWatch::StreamError(err) => {
                        // 服务端流内 Err 或 Redirect 按传输层断流处理，依游标退避续订。
                        session.on_disconnect(err).await;
                        continue;
                    }
                    DecodedWatch::DecodeFailure(err) => {
                        // 只有真正的解码失败不重连，交付错误后结束流。
                        session.stream = None;
                        session.done = true;
                        session.outbox.push_back(Err(err));
                        continue;
                    }
                }
            }
        };
        match item {
            WatchEvent::Compacted { oldest_available } => {
                // 压缩以流内事件送达；原样交给调用方后结束。
                session.stream = None;
                session.done = true;
                session
                    .outbox
                    .push_back(Ok(WatchEvent::Compacted { oldest_available }));
            }
            event => session.on_event(event),
        }
    }
}

impl WatchSession {
    fn on_event(&mut self, event: WatchEvent) {
        if self.skipping {
            let revision = match &event {
                WatchEvent::Put { revision, .. } | WatchEvent::Delete { revision, .. } => {
                    revision.0
                }
                _ => u64::MAX,
            };
            let expected_revision = match self.cursor {
                ResumeCursor::Incremental { revision, .. } => revision,
                _ => u64::MAX,
            };
            if revision == expected_revision
                && let Some(expected) = self.skip_plan.front()
            {
                if DeliveredMark::of(&event).as_ref() == Some(expected) {
                    self.skip_plan.pop_front();
                    if self.skip_plan.is_empty() {
                        self.skipping = false;
                    }
                    return;
                }
                // 种类或键与已交付事件不一致：需重新同步。
                self.need_resync(expected_revision);
                return;
            }
            if !self.skip_plan.is_empty() {
                // 修订号 R 的重放事件不足 n 个：需重新同步。
                self.need_resync(expected_revision);
                return;
            }
            self.skipping = false;
        }
        self.record_delivery(&event);
        self.outbox.push_back(Ok(event));
    }

    /// 交付“需重新同步”：Compacted { oldest_available: revision + 1 }，然后结束流。
    fn need_resync(&mut self, revision: u64) {
        self.skipping = false;
        self.skip_plan.clear();
        self.stream = None;
        self.done = true;
        self.outbox.push_back(Ok(WatchEvent::Compacted {
            oldest_available: Revision(revision.saturating_add(1)),
        }));
    }

    fn record_delivery(&mut self, event: &WatchEvent) {
        match event {
            WatchEvent::Put { revision, .. }
                if self.initial_start == WatchStart::InitialSnapshot
                    && matches!(
                        self.cursor,
                        ResumeCursor::NotStarted | ResumeCursor::Snapshotting { .. }
                    ) =>
            {
                self.cursor = ResumeCursor::Snapshotting {
                    snapshot_revision: revision.0,
                };
            }
            WatchEvent::Synced { revision }
                if self.initial_start == WatchStart::InitialSnapshot
                    && matches!(
                        self.cursor,
                        ResumeCursor::NotStarted | ResumeCursor::Snapshotting { .. }
                    ) =>
            {
                self.cursor = ResumeCursor::Synced {
                    snapshot_revision: revision.0,
                };
            }
            WatchEvent::Put { revision, .. } | WatchEvent::Delete { revision, .. } => {
                let mark = DeliveredMark::of(event);
                match self.cursor {
                    ResumeCursor::Incremental {
                        revision: r,
                        delivered_at_revision,
                    } if r == revision.0 => {
                        self.cursor = ResumeCursor::Incremental {
                            revision: r,
                            delivered_at_revision: delivered_at_revision + 1,
                        };
                    }
                    _ => {
                        self.cursor = ResumeCursor::Incremental {
                            revision: revision.0,
                            delivered_at_revision: 1,
                        };
                        self.delivered_at_revision.clear();
                    }
                }
                if let Some(mark) = mark {
                    self.delivered_at_revision.push(mark);
                }
            }
            _ => {}
        }
    }

    /// 传输错误或异常 EOF 时按游标状态处理。
    async fn on_disconnect(&mut self, err: MetaError) {
        self.stream = None;
        let start = match self.cursor {
            ResumeCursor::NotStarted => self.initial_start,
            ResumeCursor::Synced { snapshot_revision } => {
                WatchStart::FromRevision(Revision(snapshot_revision.saturating_add(1)))
            }
            ResumeCursor::Incremental { revision, .. } => {
                self.skip_plan = self.delivered_at_revision.iter().cloned().collect();
                self.skipping = true;
                WatchStart::FromRevision(Revision(revision))
            }
            ResumeCursor::Snapshotting { snapshot_revision } => {
                // 快照中途断流不续订，返回需重新同步。
                self.need_resync(snapshot_revision);
                return;
            }
        };
        self.resubscribe(start, err).await;
    }

    /// 按有上限的指数退避续订。
    async fn resubscribe(&mut self, start: WatchStart, err: MetaError) {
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
                    let metrics = self
                        .inner
                        .metrics
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .clone();
                    if let Some(metrics) = metrics {
                        metrics.record_meta_raft_watch_reconnect();
                    }
                    return;
                }
                Err(e) => last_err = e,
            }
        }
        self.done = true;
        self.outbox.push_back(Err(last_err));
    }
}

/// watch 消息的解码结果：事件、服务端流内错误、或真正的解码失败。
enum DecodedWatch {
    Event(WatchEvent),
    StreamError(MetaError),
    DecodeFailure(MetaError),
}

fn decode_watch_msg(msg: &BytesMsg) -> DecodedWatch {
    let resp: KvResponse = match msg.decode_json() {
        Ok(resp) => resp,
        Err(e) => {
            return DecodedWatch::DecodeFailure(MetaError::Internal(format!(
                "watch decode failure: {e}"
            )));
        }
    };
    match resp {
        KvResponse::Ok { body } => match serde_json::from_slice::<WireWatchEvent>(&body) {
            Ok(wire) => DecodedWatch::Event(WatchEvent::from(wire)),
            Err(e) => DecodedWatch::DecodeFailure(MetaError::Internal(format!(
                "watch decode failure: {e}"
            ))),
        },
        KvResponse::Err { body } => match serde_json::from_slice::<WireMetaError>(&body) {
            Ok(w) => DecodedWatch::StreamError(MetaError::from(w)),
            Err(e) => DecodedWatch::DecodeFailure(MetaError::Internal(format!(
                "watch decode failure: {e}"
            ))),
        },
        KvResponse::Redirect(_) => DecodedWatch::StreamError(MetaError::Unavailable),
    }
}

/// 测试注入：构造一条服务端流内 `Internal` 错误消息。
fn injected_stream_error() -> BytesMsg {
    let resp = KvResponse::Err {
        body: serde_json::to_vec(&WireMetaError::from(&MetaError::Internal(
            "injected stream error".into(),
        )))
        .unwrap_or_default(),
    };
    BytesMsg::encode_json(&resp).unwrap_or_else(|_| BytesMsg::new(Vec::new()))
}

/// 测试注入：把一条 `Put` 的键改成另一个键，修订号保持不变。
fn rewrite_put_key(msg: &BytesMsg) -> BytesMsg {
    let Ok(KvResponse::Ok { body }) = msg.decode_json::<KvResponse>() else {
        return msg.clone();
    };
    let Ok(mut wire) = serde_json::from_slice::<WireWatchEvent>(&body) else {
        return msg.clone();
    };
    if let WireWatchEvent::Put { key, .. } = &mut wire {
        *key = b"s1c4/mismatch/rewritten".to_vec();
    }
    let resp = KvResponse::Ok {
        body: serde_json::to_vec(&wire).unwrap_or_default(),
    };
    BytesMsg::encode_json(&resp).unwrap_or_else(|_| msg.clone())
}

/// 测试注入：把一条 `Put` 的修订号加 1，键保持不变。
fn rewrite_put_revision(msg: &BytesMsg) -> BytesMsg {
    let Ok(KvResponse::Ok { body }) = msg.decode_json::<KvResponse>() else {
        return msg.clone();
    };
    let Ok(mut wire) = serde_json::from_slice::<WireWatchEvent>(&body) else {
        return msg.clone();
    };
    if let WireWatchEvent::Put { revision, .. } = &mut wire {
        *revision = revision.saturating_add(1);
    }
    let resp = KvResponse::Ok {
        body: serde_json::to_vec(&wire).unwrap_or_default(),
    };
    BytesMsg::encode_json(&resp).unwrap_or_else(|_| msg.clone())
}
