//! In-process Exchange transport (S1-E2).
//!
//! [`LocalChannelExchange`] uses bounded `tokio::sync::mpsc` channels so producers
//! apply back-pressure when consumers lag. Channels and cancellation tokens are
//! keyed by `query_id` so concurrent queries never share state.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use ferrolap_common::{Error, ErrorKind, QueryId, Result};
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::CancellationToken;

use crate::distributed::fragment::InstanceId;

/// One RecordBatch on an exchange channel, or an end-of-stream marker.
#[derive(Clone, Debug)]
pub enum RecordBatchMessage {
    /// A data batch.
    Batch(RecordBatch),
    /// Producer finished successfully.
    Eos,
}

/// Transport used by fragment instances to exchange batches.
#[async_trait]
pub trait ExchangeTransport: Send + Sync {
    /// Opens (or returns) a bounded channel for `from -> to` on `partition`.
    async fn open_channel(
        &self,
        query_id: QueryId,
        from: InstanceId,
        to: InstanceId,
        partition: u32,
        capacity: usize,
    ) -> Result<LocalExchangeHandle>;

    /// Cancels every channel associated with `query_id` only.
    async fn cancel_query(&self, query_id: QueryId) -> Result<()>;
}

/// Handle to one side of a local exchange channel.
#[derive(Clone, Debug)]
pub struct LocalExchangeHandle {
    /// Sender half.
    pub tx: mpsc::Sender<RecordBatchMessage>,
    /// Receiver half wrapped for shared take-once semantics.
    receiver: Arc<Mutex<Option<mpsc::Receiver<RecordBatchMessage>>>>,
    /// Per-query cancellation token.
    pub cancel: CancellationToken,
    /// Owning query (for diagnostics).
    pub query_id: QueryId,
}

impl LocalExchangeHandle {
    /// Constructs a handle from externally wired bounded channel halves.
    pub(crate) fn from_parts(
        query_id: QueryId,
        tx: mpsc::Sender<RecordBatchMessage>,
        rx: Option<mpsc::Receiver<RecordBatchMessage>>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            tx,
            receiver: Arc::new(Mutex::new(rx)),
            cancel,
            query_id,
        }
    }

    /// Takes the receiver exactly once.
    pub async fn take_receiver(&self) -> Result<mpsc::Receiver<RecordBatchMessage>> {
        self.receiver
            .lock()
            .await
            .take()
            .ok_or_else(|| Error::internal("exchange receiver already taken"))
    }

    /// Sends a batch, honouring cancellation even while blocked on back-pressure.
    pub async fn send_batch(&self, batch: RecordBatch) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "exchange cancelled"));
        }
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                Err(Error::new(ErrorKind::Cancelled, "exchange cancelled"))
            }
            result = self.tx.send(RecordBatchMessage::Batch(batch)) => {
                result.map_err(|_| {
                    Error::new(ErrorKind::Cancelled, "exchange consumer dropped")
                })
            }
        }
    }

    /// Signals end-of-stream, honouring cancellation under back-pressure.
    pub async fn send_eos(&self) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "exchange cancelled"));
        }
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                Err(Error::new(ErrorKind::Cancelled, "exchange cancelled"))
            }
            result = self.tx.send(RecordBatchMessage::Eos) => {
                result.map_err(|_| {
                    Error::new(ErrorKind::Cancelled, "exchange consumer dropped")
                })
            }
        }
    }

    /// Receives the next message, honouring cancellation while waiting.
    pub async fn recv_message(
        &self,
        rx: &mut mpsc::Receiver<RecordBatchMessage>,
    ) -> Result<Option<RecordBatchMessage>> {
        if self.cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "exchange cancelled"));
        }
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                Err(Error::new(ErrorKind::Cancelled, "exchange cancelled"))
            }
            msg = rx.recv() => Ok(msg)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct ChannelKey {
    query_id: u64,
    from_fragment: u32,
    from_index: u32,
    to_fragment: u32,
    to_index: u32,
    partition: u32,
}

struct QueryExchangeState {
    cancel: CancellationToken,
}

/// Process-local [`ExchangeTransport`] backed by bounded mpsc channels.
pub struct LocalChannelExchange {
    channels: Mutex<HashMap<ChannelKey, LocalExchangeHandle>>,
    queries: Mutex<HashMap<u64, QueryExchangeState>>,
    default_capacity: usize,
    /// runtime 外丢弃清理过的 query_id（有界），用于拒绝之后才发生的 open_channel。
    detached_cancelled: std::sync::Mutex<(HashSet<u64>, VecDeque<u64>)>,
}

impl LocalChannelExchange {
    /// Creates an exchange with the given default channel capacity.
    pub fn new(default_capacity: usize) -> Self {
        Self {
            channels: Mutex::new(HashMap::new()),
            queries: Mutex::new(HashMap::new()),
            default_capacity: default_capacity.max(1),
            detached_cancelled: std::sync::Mutex::new((HashSet::new(), VecDeque::new())),
        }
    }

    fn mark_detached_cancelled(&self, query_id: QueryId) {
        let mut guard = self
            .detached_cancelled
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let (set, order) = &mut *guard;
        if set.insert(query_id.0) {
            order.push_back(query_id.0);
            if order.len() > 1024
                && let Some(old) = order.pop_front()
            {
                set.remove(&old);
            }
        }
    }

    fn is_detached_cancelled(&self, query_id: QueryId) -> bool {
        self.detached_cancelled
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .0
            .contains(&query_id.0)
    }

    /// 不依赖 runtime 的 `cancel_query`：只用 `try_lock`，全部完成返回 true。
    pub(crate) fn cancel_query_detached(&self, query_id: QueryId) -> bool {
        self.mark_detached_cancelled(query_id);
        let queries_done = match self.queries.try_lock() {
            Ok(mut queries) => {
                if let Some(state) = queries.remove(&query_id.0) {
                    state.cancel.cancel();
                }
                true
            }
            Err(_) => false,
        };
        let channels_done = match self.channels.try_lock() {
            Ok(mut channels) => {
                channels.retain(|key, _| key.query_id != query_id.0);
                true
            }
            Err(_) => false,
        };
        queries_done && channels_done
    }

    /// 当前登记的 channel 数（测试观察清理结果用）。
    pub(crate) fn channel_count(&self) -> usize {
        self.channels
            .try_lock()
            .map(|c| c.len())
            .unwrap_or(usize::MAX)
    }

    async fn token_for_query(&self, query_id: QueryId) -> CancellationToken {
        let mut guard = self.queries.lock().await;
        guard
            .entry(query_id.0)
            .or_insert_with(|| QueryExchangeState {
                cancel: CancellationToken::new(),
            })
            .cancel
            .clone()
    }
}

#[async_trait]
impl ExchangeTransport for LocalChannelExchange {
    async fn open_channel(
        &self,
        query_id: QueryId,
        from: InstanceId,
        to: InstanceId,
        partition: u32,
        capacity: usize,
    ) -> Result<LocalExchangeHandle> {
        let key = ChannelKey {
            query_id: query_id.0,
            from_fragment: from.fragment.0,
            from_index: from.index,
            to_fragment: to.fragment.0,
            to_index: to.index,
            partition,
        };
        if self.is_detached_cancelled(query_id) {
            return Err(Error::new(
                ErrorKind::Cancelled,
                format!("query {} already cancelled", query_id.0),
            ));
        }
        let cancel = self.token_for_query(query_id).await;
        if cancel.is_cancelled() {
            return Err(Error::new(
                ErrorKind::Cancelled,
                format!("query {} already cancelled", query_id.0),
            ));
        }
        let mut guard = self.channels.lock().await;
        if let Some(existing) = guard.get(&key) {
            return Ok(existing.clone());
        }
        let cap = if capacity == 0 {
            self.default_capacity
        } else {
            capacity
        };
        let (tx, rx) = mpsc::channel(cap);
        let handle = LocalExchangeHandle {
            tx,
            receiver: Arc::new(Mutex::new(Some(rx))),
            cancel,
            query_id,
        };
        guard.insert(key, handle.clone());
        // 与 runtime 外丢弃清理并发时，清理可能发生在上面的检查之后；插入后复查，
        // 若已清理则移除该 query 的 channel，避免清理之后又留下残留。
        if self.is_detached_cancelled(query_id) {
            guard.retain(|key, _| key.query_id != query_id.0);
            return Err(Error::new(
                ErrorKind::Cancelled,
                format!("query {} already cancelled", query_id.0),
            ));
        }
        Ok(handle)
    }

    async fn cancel_query(&self, query_id: QueryId) -> Result<()> {
        {
            let mut queries = self.queries.lock().await;
            if let Some(state) = queries.remove(&query_id.0) {
                state.cancel.cancel();
            }
        }
        let mut channels = self.channels.lock().await;
        channels.retain(|key, _| key.query_id != query_id.0);
        Ok(())
    }
}
