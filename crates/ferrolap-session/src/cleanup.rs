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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use futures::FutureExt;

type Job = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A queued job, or `None` to close the queue.
type Message = Option<Job>;

pub(crate) struct Cleanup {
    state: Mutex<State>,
    closed: Arc<AtomicBool>,
    drop_pending: Arc<AtomicBool>,
}

impl Default for Cleanup {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::Idle),
            closed: Arc::new(AtomicBool::new(false)),
            drop_pending: Arc::new(AtomicBool::new(false)),
        }
    }
}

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
pub(crate) struct CleanupSender {
    sender: Option<mpsc::Sender<Message>>,
    closed: Arc<AtomicBool>,
}

impl Cleanup {
    /// Return a queue handle, starting the worker on first use.
    pub(crate) fn sender(&self) -> CleanupSender {
        if self.closed.load(Ordering::SeqCst) {
            return CleanupSender {
                sender: None,
                closed: Arc::clone(&self.closed),
            };
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &*state {
            State::Running { sender, .. } => {
                return CleanupSender {
                    sender: Some(sender.clone()),
                    closed: Arc::clone(&self.closed),
                };
            }
            State::Closed => {
                return CleanupSender {
                    sender: None,
                    closed: Arc::clone(&self.closed),
                };
            }
            State::Idle => {}
        }
        let (sender, receiver) = mpsc::channel::<Message>();
        let drop_pending = Arc::clone(&self.drop_pending);
        let spawned = thread::Builder::new()
            .name("ferrolap-txn-cleanup".to_owned())
            .spawn(move || run_jobs(receiver, drop_pending));
        match spawned {
            Ok(thread) => {
                *state = State::Running {
                    sender: sender.clone(),
                    thread,
                };
                CleanupSender {
                    sender: Some(sender),
                    closed: Arc::clone(&self.closed),
                }
            }
            // Without a worker, cleanup is left to startup recovery.
            Err(_) => CleanupSender {
                sender: None,
                closed: Arc::clone(&self.closed),
            },
        }
    }

    /// 关闭队列并等待此前已入队的任务结束。
    pub(crate) fn drain(&self) {
        self.closed.store(true, Ordering::SeqCst);
        let state = std::mem::replace(
            &mut *self.state.lock().unwrap_or_else(PoisonError::into_inner),
            State::Closed,
        );
        if let State::Running { sender, thread } = state {
            let _ = sender.send(None);
            drop(sender);
            let _ = thread.join();
        }
    }

    /// 拒绝新的清理提交并通知工作线程停取新任务，但不 join。
    ///
    /// 供 [`crate::Engine`] 在 `Server` 的 Drop 兜底路径上调用：取消会话前
    /// 先封住队列，避免 abort 被送进仍在运行的清理线程而产生新写入。
    pub(crate) fn close_nowait(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.drop_pending.store(true, Ordering::SeqCst);
        let state = std::mem::replace(
            &mut *self.state.lock().unwrap_or_else(PoisonError::into_inner),
            State::Closed,
        );
        if let State::Running { sender, thread } = state {
            let _ = sender.send(None);
            drop(sender);
            drop(thread);
        }
    }
}

impl CleanupSender {
    /// Queue a cleanup job without blocking the caller. After the queue closes
    /// the job is dropped and left to startup recovery.
    pub(crate) fn submit(&self, job: impl Future<Output = ()> + Send + 'static) {
        if self.closed.load(Ordering::SeqCst) {
            return;
        }
        if let Some(sender) = &self.sender {
            let _ = sender.send(Some(Box::pin(job)));
        }
    }
}

fn run_jobs(receiver: mpsc::Receiver<Message>, drop_pending: Arc<AtomicBool>) {
    // Without a runtime, queued cleanup is left to startup recovery.
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };
    while let Ok(Some(job)) = receiver.recv() {
        if drop_pending.load(Ordering::SeqCst) {
            // Drop 兜底：丢弃尚未开始的任务，留给启动恢复。
            continue;
        }
        // One failing job must not stop the jobs queued behind it.
        let _ = runtime.block_on(AssertUnwindSafe(job).catch_unwind());
    }
}
