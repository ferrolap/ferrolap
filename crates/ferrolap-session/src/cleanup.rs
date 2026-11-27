//! Cleanup of persistent INSERT transactions outside the request's runtime.
//!
//! Dropping an open persistent transaction hands its abort to a worker thread
//! owned by the engine and returns at once. The worker has its own runtime, so
//! cleanup also runs without a current runtime or while the request runtime
//! shuts down.
//!
//! Dropping the engine closes the queue and waits only for jobs queued before
//! the close. It does not wait for request tasks that still hold a queue
//! handle, because those may run on the runtime that is dropping the engine.
//! Jobs submitted after the close are not run, so no cleanup touches metadata
//! after a server releases its data directory lock. Their transactions stay
//! `PREPARE` until startup recovery aborts them, as after an abnormal exit.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::mpsc;
use std::sync::{Mutex, PoisonError};
use std::thread;

use futures::FutureExt;

type Job = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A queued job, or `None` to close the queue.
type Message = Option<Job>;

#[derive(Default)]
pub(crate) struct Cleanup(Mutex<State>);

#[derive(Default)]
enum State {
    #[default]
    Idle,
    Running {
        sender: mpsc::Sender<Message>,
        thread: thread::JoinHandle<()>,
    },
    Closed,
}

/// Queue handle held by open persistent transactions.
#[derive(Clone)]
pub(crate) struct CleanupSender(Option<mpsc::Sender<Message>>);

impl Cleanup {
    /// Return a queue handle, starting the worker on first use.
    pub(crate) fn sender(&self) -> CleanupSender {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match &*state {
            State::Running { sender, .. } => return CleanupSender(Some(sender.clone())),
            State::Closed => return CleanupSender(None),
            State::Idle => {}
        }
        let (sender, receiver) = mpsc::channel::<Message>();
        let spawned = thread::Builder::new()
            .name("ferrolap-txn-cleanup".to_owned())
            .spawn(move || run_jobs(receiver));
        match spawned {
            Ok(thread) => {
                *state = State::Running {
                    sender: sender.clone(),
                    thread,
                };
                CleanupSender(Some(sender))
            }
            // Without a worker, cleanup is left to startup recovery.
            Err(_) => CleanupSender(None),
        }
    }

    /// Close the queue and wait for the jobs queued before the close.
    pub(crate) fn drain(&self) {
        let state = std::mem::replace(
            &mut *self.0.lock().unwrap_or_else(PoisonError::into_inner),
            State::Closed,
        );
        if let State::Running { sender, thread } = state {
            let _ = sender.send(None);
            drop(sender);
            let _ = thread.join();
        }
    }
}

impl CleanupSender {
    /// Queue a cleanup job without blocking the caller. After the queue closes
    /// the job is dropped and left to startup recovery.
    pub(crate) fn submit(&self, job: impl Future<Output = ()> + Send + 'static) {
        if let Some(sender) = &self.0 {
            let _ = sender.send(Some(Box::pin(job)));
        }
    }
}

fn run_jobs(receiver: mpsc::Receiver<Message>) {
    // Without a runtime, queued cleanup is left to startup recovery.
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };
    while let Ok(Some(job)) = receiver.recv() {
        // One failing job must not stop the jobs queued behind it.
        let _ = runtime.block_on(AssertUnwindSafe(job).catch_unwind());
    }
}
