//! In-process Exchange transport (S1-E2).
//!
//! [`LocalChannelExchange`] uses bounded `tokio::sync::mpsc` channels so producers
//! apply back-pressure when consumers lag. No new crate dependencies.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use ferrolap_common::{Error, ErrorKind, Result};
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::CancellationToken;

use crate::distributed::fragment::{FragmentId, InstanceId};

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
        from: InstanceId,
        to: InstanceId,
        partition: u32,
        capacity: usize,
    ) -> Result<LocalExchangeHandle>;

    /// Cancels every channel associated with `query` fragments.
    async fn cancel_query(&self, query_fragment_ids: &[FragmentId]) -> Result<()>;
}

/// Handle to one side of a local exchange channel.
#[derive(Clone, Debug)]
pub struct LocalExchangeHandle {
    /// Sender half.
    pub tx: mpsc::Sender<RecordBatchMessage>,
    /// Receiver half wrapped for shared take-once semantics in tests.
    receiver: Arc<Mutex<Option<mpsc::Receiver<RecordBatchMessage>>>>,
    /// Cancellation token shared with the query.
    pub cancel: CancellationToken,
}

impl LocalExchangeHandle {
    /// Takes the receiver exactly once.
    pub async fn take_receiver(&self) -> Result<mpsc::Receiver<RecordBatchMessage>> {
        self.receiver
            .lock()
            .await
            .take()
            .ok_or_else(|| Error::internal("exchange receiver already taken"))
    }

    /// Sends a batch, honouring cancellation.
    pub async fn send_batch(&self, batch: RecordBatch) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "exchange cancelled"));
        }
        self.tx
            .send(RecordBatchMessage::Batch(batch))
            .await
            .map_err(|_| Error::new(ErrorKind::Cancelled, "exchange consumer dropped"))
    }

    /// Signals end-of-stream.
    pub async fn send_eos(&self) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "exchange cancelled"));
        }
        self.tx
            .send(RecordBatchMessage::Eos)
            .await
            .map_err(|_| Error::new(ErrorKind::Cancelled, "exchange consumer dropped"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct ChannelKey {
    from_fragment: u32,
    from_index: u32,
    to_fragment: u32,
    to_index: u32,
    partition: u32,
}

/// Process-local [`ExchangeTransport`] backed by bounded mpsc channels.
pub struct LocalChannelExchange {
    channels: Mutex<HashMap<ChannelKey, LocalExchangeHandle>>,
    cancel: CancellationToken,
    default_capacity: usize,
}

impl LocalChannelExchange {
    /// Creates an exchange with the given default channel capacity.
    pub fn new(default_capacity: usize) -> Self {
        Self {
            channels: Mutex::new(HashMap::new()),
            cancel: CancellationToken::new(),
            default_capacity: default_capacity.max(1),
        }
    }

    /// Cancellation token shared by all channels of this exchange.
    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }
}

#[async_trait]
impl ExchangeTransport for LocalChannelExchange {
    async fn open_channel(
        &self,
        from: InstanceId,
        to: InstanceId,
        partition: u32,
        capacity: usize,
    ) -> Result<LocalExchangeHandle> {
        let key = ChannelKey {
            from_fragment: from.fragment.0,
            from_index: from.index,
            to_fragment: to.fragment.0,
            to_index: to.index,
            partition,
        };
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
            cancel: self.cancel.child_token(),
        };
        guard.insert(key, handle.clone());
        Ok(handle)
    }

    async fn cancel_query(&self, _query_fragment_ids: &[FragmentId]) -> Result<()> {
        self.cancel.cancel();
        let mut guard = self.channels.lock().await;
        guard.clear();
        Ok(())
    }
}
