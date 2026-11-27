//! Engine-owned background tasks.
//!
//! Every task that reads or writes the metadata store or object storage
//! outside a request future starts here: the persistent INSERT begin and
//! publish tasks today, and later GC, Manifest merge and snapshot expiry.
//!
//! The tasks run on a runtime owned by the engine, on a thread of its own.
//! Dropping the engine shuts that runtime down and joins its thread: tokio
//! drops every task at its next await and waits for blocking operations that
//! are already running, such as a metadata write inside redb. When the engine
//! has been dropped, no background task is running or can start, so the
//! server may close the metadata store and release `<data_dir>/LOCK`.
//!
//! Joining the thread does not depend on the caller's runtime, so the engine
//! may be dropped on any thread, including inside a current-thread runtime.
//! A task stopped by shutdown loses its result. A transaction it left in
//! `PREPARE` is aborted by startup recovery, as after an abnormal exit.

use std::future::Future;
use std::sync::{Mutex, PoisonError};
use std::thread;

use ferrolap_common::{Error, Result};
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

#[derive(Default)]
pub(crate) struct Background(Mutex<State>);

#[derive(Default)]
enum State {
    #[default]
    Idle,
    Running {
        handle: Handle,
        stop: oneshot::Sender<()>,
        thread: thread::JoinHandle<()>,
    },
    Closed,
}

impl Background {
    /// Spawn a task on the engine's background runtime, starting it on first
    /// use. After shutdown, or if the runtime cannot start, the task is not
    /// run and the returned handle yields an error.
    ///
    /// Must be called from within a tokio runtime.
    pub(crate) fn spawn<T: Send + 'static>(
        &self,
        task: impl Future<Output = Result<T>> + Send + 'static,
    ) -> JoinHandle<Result<T>> {
        match self.handle() {
            Ok(handle) => handle.spawn(task),
            Err(error) => tokio::spawn(async move { Err(error) }),
        }
    }

    fn handle(&self) -> Result<Handle> {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match &*state {
            State::Running { handle, .. } => return Ok(handle.clone()),
            State::Closed => return Err(Error::internal("engine shut down")),
            State::Idle => {}
        }
        let (stop, stopped) = oneshot::channel::<()>();
        let (started, ready) = std::sync::mpsc::channel::<Result<Handle>>();
        let thread = thread::Builder::new()
            .name("ferrolap-background".to_owned())
            .spawn(move || run(started, stopped))
            .map_err(|err| Error::internal(format!("background thread: {err}")))?;
        let handle = match ready.recv() {
            Ok(Ok(handle)) => handle,
            Ok(Err(error)) => {
                let _ = thread.join();
                return Err(error);
            }
            Err(_) => {
                let _ = thread.join();
                return Err(Error::internal("background runtime did not start"));
            }
        };
        *state = State::Running {
            handle: handle.clone(),
            stop,
            thread,
        };
        Ok(handle)
    }

    /// Stop every background task and wait until none is running. Later
    /// spawns are refused.
    pub(crate) fn shut_down(&self) {
        let state = std::mem::replace(
            &mut *self.0.lock().unwrap_or_else(PoisonError::into_inner),
            State::Closed,
        );
        if let State::Running { stop, thread, .. } = state {
            let _ = stop.send(());
            let _ = thread.join();
        }
    }

    /// 拒绝后续 spawn 并通知后台运行时退出，但不 join 工作线程。
    ///
    /// 供 `Server` 的 Drop 兜底使用：不在析构路径上做阻塞等待。
    pub(crate) fn close_nowait(&self) {
        let state = std::mem::replace(
            &mut *self.0.lock().unwrap_or_else(PoisonError::into_inner),
            State::Closed,
        );
        if let State::Running { stop, thread, .. } = state {
            let _ = stop.send(());
            drop(thread);
        }
    }
}

fn run(started: std::sync::mpsc::Sender<Result<Handle>>, stopped: oneshot::Receiver<()>) {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("ferrolap-background-worker")
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            let _ = started.send(Err(Error::internal(format!("background runtime: {err}"))));
            return;
        }
    };
    if started.send(Ok(runtime.handle().clone())).is_err() {
        return;
    }
    let _ = runtime.block_on(stopped);
    // Dropping the runtime on this thread blocks until every task has been
    // dropped and every blocking operation has returned.
    drop(runtime);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::*;

    /// Shutdown waits for a blocking operation already running and drops a
    /// pending task, even when called inside a current-thread runtime.
    #[tokio::test(flavor = "current_thread")]
    async fn shut_down_joins_running_work_and_refuses_later_tasks() {
        let background = Background::default();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let finished = Arc::new(AtomicBool::new(false));
        let finished_in_task = finished.clone();
        let blocking = background.spawn(async move {
            tokio::task::spawn_blocking(move || {
                entered_tx.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(200));
                finished_in_task.store(true, Ordering::SeqCst);
            })
            .await
            .unwrap();
            Ok(())
        });
        let pending = background.spawn(std::future::pending::<Result<()>>());
        entered_rx.recv().unwrap();

        background.shut_down();
        assert!(
            finished.load(Ordering::SeqCst),
            "shutdown returned before the blocking operation finished"
        );
        assert!(pending.await.unwrap_err().is_cancelled());
        // The outer task is dropped at its await or has finished; either way
        // it is no longer running.
        assert!(blocking.is_finished());
        let refused = background.spawn(async { Ok(()) }).await.unwrap();
        assert!(refused.is_err());
        background.shut_down();
    }

    #[test]
    fn an_unused_background_starts_no_thread() {
        let background = Background::default();
        background.shut_down();
        assert!(matches!(*background.0.lock().unwrap(), State::Closed));
    }
}
