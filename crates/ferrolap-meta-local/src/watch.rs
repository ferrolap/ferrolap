use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};

use ferrolap_catalog::{
    KeyRange, MetaError, MetaResult, Revision, WatchEvent, WatchStart, WatchStream,
    watch_stream_from_fn,
};
use redb::Database;
use tokio::sync::broadcast;

use crate::kv_engine::{KvEngine, begin_read};

const HISTORY_CAPACITY: usize = 10_000;

pub(crate) struct Watches {
    // Serialize commits with subscription setup. The stream only locks the ring.
    publication: Mutex<()>,
    history: Arc<Mutex<History>>,
    changes: broadcast::Sender<()>,
}

impl Watches {
    pub(crate) fn new(revision: Revision) -> Self {
        Self {
            publication: Mutex::new(()),
            history: Arc::new(Mutex::new(History {
                events: VecDeque::new(),
                first_offset: 0,
                compacted_through: revision,
            })),
            // The ring owns the events. Broadcast only signals that it changed.
            changes: broadcast::channel(1).0,
        }
    }

    /// Drop watch history after a Raft snapshot install and mark everything
    /// through `revision` as compacted (subscribers observe Compacted).
    pub(crate) fn reset(&self, revision: Revision) -> MetaResult<()> {
        let publication = lock(&self.publication)?;
        {
            let mut history = lock(&self.history)?;
            history.events.clear();
            history.first_offset = 0;
            history.compacted_through = revision;
        }
        drop(publication);
        let _ = self.changes.send(());
        Ok(())
    }

    pub(crate) fn write<T>(
        &self,
        operation: impl FnOnce(&mut Vec<WatchEvent>) -> MetaResult<T>,
    ) -> MetaResult<T> {
        let publication = lock(&self.publication)?;
        let mut committed = Vec::new();
        let result = operation(&mut committed);
        let changed = !committed.is_empty();
        if changed {
            lock(&self.history)?.append(committed);
        }
        drop(publication);
        if changed {
            let _ = self.changes.send(());
        }
        result
    }

    pub(crate) fn subscribe(
        &self,
        db: &Database,
        range: KeyRange,
        start: WatchStart,
    ) -> MetaResult<WatchStream> {
        let _publication = lock(&self.publication)?;
        let history = lock(&self.history)?;
        let mut initial = VecDeque::new();
        let mut offset = history.end_offset();
        // The publication lock keeps the history and redb snapshot aligned.
        // Do not hold the history lock while reading the database.
        let mut changes = Some(self.changes.subscribe());
        let first_revision = match start {
            WatchStart::FromRevision(revision) => {
                if revision <= history.compacted_through {
                    initial.push_back(history.compacted());
                    changes = None;
                } else {
                    offset = history.first_offset
                        + history
                            .events
                            .partition_point(|event| event_revision(event) < revision);
                }
                revision
            }
            WatchStart::Now => {
                drop(history);
                let (_, revision) = begin_read(db, Default::default())?;
                Revision(revision.0.saturating_add(1))
            }
            WatchStart::InitialSnapshot => {
                drop(history);
                let page = KvEngine::list(db, range.clone(), usize::MAX, None, Default::default())?;
                initial.extend(page.pairs.into_iter().map(|(key, value)| WatchEvent::Put {
                    key,
                    value,
                    revision: page.revision,
                }));
                initial.push_back(WatchEvent::Synced {
                    revision: page.revision,
                });
                Revision(page.revision.0.saturating_add(1))
            }
        };
        Ok(watch_stream_from_fn(
            Subscription {
                history: Arc::clone(&self.history),
                changes,
                range,
                initial,
                first_revision,
                offset,
            },
            |mut subscription| async move {
                let item = subscription.next().await?;
                Some((item, subscription))
            },
        ))
    }
}

struct History {
    events: VecDeque<WatchEvent>,
    first_offset: usize,
    compacted_through: Revision,
}

impl History {
    fn append(&mut self, events: Vec<WatchEvent>) {
        self.events.extend(events);
        while self.events.len() > HISTORY_CAPACITY {
            let revision = event_revision(&self.events[0]);
            let count = self
                .events
                .partition_point(|event| event_revision(event) == revision);
            self.events.drain(..count);
            self.first_offset += count;
            self.compacted_through = revision;
        }
    }

    fn end_offset(&self) -> usize {
        self.first_offset + self.events.len()
    }

    fn compacted(&self) -> WatchEvent {
        WatchEvent::Compacted {
            oldest_available: Revision(self.compacted_through.0.saturating_add(1)),
        }
    }
}

struct Subscription {
    history: Arc<Mutex<History>>,
    changes: Option<broadcast::Receiver<()>>,
    range: KeyRange,
    initial: VecDeque<WatchEvent>,
    first_revision: Revision,
    offset: usize,
}

impl Subscription {
    async fn next(&mut self) -> Option<MetaResult<WatchEvent>> {
        if let Some(event) = self.initial.pop_front() {
            return Some(Ok(event));
        }
        self.changes.as_ref()?;
        let mut closed = false;
        loop {
            match self.next_in_history() {
                Ok(Some(event @ WatchEvent::Compacted { .. })) => {
                    self.changes = None;
                    return Some(Ok(event));
                }
                Ok(Some(event)) => return Some(Ok(event)),
                Err(err) => {
                    self.changes = None;
                    return Some(Err(err));
                }
                Ok(None) if closed => return None,
                Ok(None) => {}
            }
            // Recheck the ring on closure in case the last commit just landed.
            closed = matches!(
                self.changes.as_mut()?.recv().await,
                Err(broadcast::error::RecvError::Closed)
            );
        }
    }

    fn next_in_history(&mut self) -> MetaResult<Option<WatchEvent>> {
        let history = lock(&self.history)?;
        if self.offset < history.first_offset {
            if self.first_revision <= history.compacted_through {
                return Ok(Some(history.compacted()));
            }
            self.offset = history.first_offset;
        }
        for event in history
            .events
            .iter()
            .skip(self.offset - history.first_offset)
        {
            self.offset += 1;
            if event_revision(event) >= self.first_revision
                && let WatchEvent::Put { key, .. } | WatchEvent::Delete { key, .. } = event
                && self.range.contains(key.as_slice())
            {
                return Ok(Some(event.clone()));
            }
        }
        Ok(None)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MetaResult<MutexGuard<'_, T>> {
    mutex
        .lock()
        .map_err(|_| MetaError::Internal("metadata watch lock poisoned".into()))
}

fn event_revision(event: &WatchEvent) -> Revision {
    match event {
        WatchEvent::Put { revision, .. } | WatchEvent::Delete { revision, .. } => *revision,
        _ => unreachable!("only committed mutations enter watch history"),
    }
}
