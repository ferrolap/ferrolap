//! Engine-owned background tasks.
//!
//! Every task that reads or writes the metadata store or object storage
//! outside a request future starts here: the persistent INSERT begin and
//! publish tasks today, and later GC, Manifest merge and snapshot expiry.
//! Dropping the engine cancels them. A task stops at its next await; an
//! operation already running inside the store finishes first, and the server
//! closes the store, which waits for such operations, before it releases the
//! data directory lock.

use std::future::Future;

use ferrolap_common::{Error, Result};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(crate) struct Background {
    shutdown: CancellationToken,
}

impl Background {
    /// Spawn a task that ends with an error once the engine shuts down.
    pub(crate) fn spawn<T: Send + 'static>(
        &self,
        task: impl Future<Output = Result<T>> + Send + 'static,
    ) -> JoinHandle<Result<T>> {
        let shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => Err(Error::internal("engine shut down")),
                result = task => result,
            }
        })
    }

    /// Cancel every task started by [`Background::spawn`].
    pub(crate) fn shut_down(&self) {
        self.shutdown.cancel();
    }
}
