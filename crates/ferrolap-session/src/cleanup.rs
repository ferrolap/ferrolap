//! Cleanup of persistent INSERT transactions outside the request's runtime.
//!
//! Dropping an open persistent transaction hands its abort to a worker thread
//! owned by the engine and returns at once. The worker has its own runtime, so
//! cleanup also runs without a current runtime or while the request runtime
//! shuts down. Dropping the engine drains the queue, so a server releases its
//! data directory lock only after queued aborts finish. A process that exits
//! abnormally leaves the rest to startup recovery.

use std::future::Future;
use std::pin::Pin;
use std::sync::mpsc;
use std::sync::{Mutex, PoisonError};
use std::thread;

type Job = Pin<Box<dyn Future<Output = ()> + Send>>;

#[derive(Default)]
pub(crate) struct Cleanup(Mutex<Option<Worker>>);

struct Worker {
    sender: mpsc::Sender<Job>,
    thread: thread::JoinHandle<()>,
}

/// Queue handle held by open persistent transactions.
#[derive(Clone)]
pub(crate) struct CleanupSender(mpsc::Sender<Job>);

impl Cleanup {
    /// Return a queue handle, starting the worker on first use.
    pub(crate) fn sender(&self) -> CleanupSender {
        let mut worker = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(worker) = worker.as_ref() {
            return CleanupSender(worker.sender.clone());
        }
        let (sender, receiver) = mpsc::channel::<Job>();
        let spawned = thread::Builder::new()
            .name("ferrolap-txn-cleanup".to_owned())
            .spawn(move || run_jobs(receiver));
        match spawned {
            Ok(thread) => {
                *worker = Some(Worker {
                    sender: sender.clone(),
                    thread,
                });
                CleanupSender(sender)
            }
            // Without a worker every job falls back to its own thread.
            Err(_) => CleanupSender(sender),
        }
    }

    /// Stop accepting jobs and wait for queued ones to finish.
    pub(crate) fn drain(&self) {
        let worker = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(Worker { sender, thread }) = worker {
            drop(sender);
            let _ = thread.join();
        }
    }
}

impl CleanupSender {
    /// Queue a cleanup job without blocking the caller.
    pub(crate) fn submit(&self, job: impl Future<Output = ()> + Send + 'static) {
        if let Err(mpsc::SendError(job)) = self.0.send(Box::pin(job)) {
            // The engine already drained its worker; finish on a detached thread.
            let _ = thread::Builder::new()
                .name("ferrolap-txn-cleanup".to_owned())
                .spawn(move || run_jobs_from(std::iter::once(job)));
        }
    }
}

fn run_jobs(receiver: mpsc::Receiver<Job>) {
    run_jobs_from(receiver.into_iter());
}

fn run_jobs_from(jobs: impl Iterator<Item = Job>) {
    // Jobs that cannot get a runtime are left to startup recovery.
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };
    for job in jobs {
        runtime.block_on(job);
    }
}
