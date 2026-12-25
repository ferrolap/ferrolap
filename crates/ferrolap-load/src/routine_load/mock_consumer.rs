//! In-process programmable Kafka consumer for Routine Load tests.
//!
//! Supports committed records, aborted transactional records (skipped under
//! `read_committed`), explicit offset gaps (control batches / compacted topics),
//! retention truncation (`low_offset`), and transient error injection.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use ferrolap_common::{Error, Result};

use crate::routine_load::consumer::{
    KafkaConnectConfig, KafkaConsumerSource, KafkaRecord, PartitionWatermark,
};

#[derive(Clone, Debug)]
struct MockEntry {
    offset: i64,
    payload: Vec<u8>,
    aborted: bool,
}

#[derive(Clone, Debug, Default)]
struct MockPartition {
    low_offset: i64,
    high_offset: i64,
    entries: Vec<MockEntry>,
}

#[derive(Default)]
struct MockState {
    topics: BTreeMap<String, BTreeMap<i32, MockPartition>>,
    injected_errors: VecDeque<Error>,
    connect_config: Option<KafkaConnectConfig>,
    poll_count: usize,
}

/// In-process [`KafkaConsumerSource`] for deterministic unit and integration tests.
#[derive(Default)]
pub struct MockKafkaConsumer {
    topic: String,
    state: Mutex<MockState>,
}

impl MockKafkaConsumer {
    /// Create a mock consumer bound to `topic`.
    pub fn new(topic: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            state: Mutex::new(MockState::default()),
        }
    }

    /// Create a mock consumer and record the [`KafkaConnectConfig`] passed to it.
    pub fn with_config(config: KafkaConnectConfig) -> Self {
        let topic = config.topic.clone();
        let state = MockState {
            connect_config: Some(config),
            ..MockState::default()
        };
        Self {
            topic,
            state: Mutex::new(state),
        }
    }

    /// Return the recorded connection config, if created via [`Self::with_config`].
    pub fn connect_config(&self) -> Option<KafkaConnectConfig> {
        self.state.lock().unwrap().connect_config.clone()
    }

    /// Return how many times `assign_and_poll` has been invoked.
    pub fn poll_count(&self) -> usize {
        self.state.lock().unwrap().poll_count
    }

    /// Ensure `partition` exists in `self.topic`.
    pub fn ensure_partition(&self, partition: i32) {
        let mut guard = self.state.lock().unwrap();
        guard
            .topics
            .entry(self.topic.clone())
            .or_default()
            .entry(partition)
            .or_default();
    }

    /// Append a committed record at the next sequential offset and return its offset.
    pub fn append(&self, partition: i32, payload: impl Into<Vec<u8>>) -> i64 {
        let mut guard = self.state.lock().unwrap();
        let part = guard
            .topics
            .entry(self.topic.clone())
            .or_default()
            .entry(partition)
            .or_default();
        let offset = part.high_offset;
        part.entries.push(MockEntry {
            offset,
            payload: payload.into(),
            aborted: false,
        });
        part.high_offset = offset + 1;
        offset
    }

    /// Append a committed record at an explicit `offset` (simulates control-batch
    /// or compacted-topic offset gaps).
    pub fn append_at(&self, partition: i32, offset: i64, payload: impl Into<Vec<u8>>) {
        let mut guard = self.state.lock().unwrap();
        let part = guard
            .topics
            .entry(self.topic.clone())
            .or_default()
            .entry(partition)
            .or_default();
        part.entries.push(MockEntry {
            offset,
            payload: payload.into(),
            aborted: false,
        });
        part.entries.sort_by_key(|e| e.offset);
        if offset + 1 > part.high_offset {
            part.high_offset = offset + 1;
        }
    }

    /// Append an aborted transactional record (skipped under `read_committed`).
    pub fn append_aborted(&self, partition: i32, payload: impl Into<Vec<u8>>) -> i64 {
        let mut guard = self.state.lock().unwrap();
        let part = guard
            .topics
            .entry(self.topic.clone())
            .or_default()
            .entry(partition)
            .or_default();
        let offset = part.high_offset;
        part.entries.push(MockEntry {
            offset,
            payload: payload.into(),
            aborted: true,
        });
        part.high_offset = offset + 1;
        offset
    }

    /// Advance a partition's `low_offset` (simulates Kafka retention truncation).
    pub fn set_low_offset(&self, partition: i32, low_offset: i64) {
        let mut guard = self.state.lock().unwrap();
        let part = guard
            .topics
            .entry(self.topic.clone())
            .or_default()
            .entry(partition)
            .or_default();
        part.low_offset = low_offset;
        if part.high_offset < low_offset {
            part.high_offset = low_offset;
        }
        part.entries.retain(|e| e.offset >= low_offset);
    }

    /// Queue a transient error to be returned by the next `assign_and_poll` call.
    pub fn inject_error(&self, error: Error) {
        self.state.lock().unwrap().injected_errors.push_back(error);
    }
}

#[async_trait]
impl KafkaConsumerSource for MockKafkaConsumer {
    async fn fetch_metadata(&self, topic: &str) -> Result<Vec<PartitionWatermark>> {
        let guard = self.state.lock().unwrap();
        let Some(parts) = guard.topics.get(topic) else {
            return Ok(Vec::new());
        };
        Ok(parts
            .iter()
            .map(|(&partition, part)| PartitionWatermark {
                partition,
                low_offset: part.low_offset,
                high_offset: part.high_offset,
            })
            .collect())
    }

    async fn assign_and_poll(
        &self,
        assignments: &[(i32, i64)],
        max_rows: usize,
        max_bytes: usize,
        _max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>> {
        let mut guard = self.state.lock().unwrap();
        guard.poll_count += 1;
        if let Some(err) = guard.injected_errors.pop_front() {
            return Err(err);
        }
        let Some(parts) = guard.topics.get(&self.topic) else {
            return Ok(Vec::new());
        };
        let mut records = Vec::new();
        let mut bytes_total = 0usize;
        for &(partition, start_offset) in assignments {
            let Some(part) = parts.get(&partition) else {
                continue;
            };
            for entry in &part.entries {
                if entry.offset < start_offset || entry.aborted {
                    continue;
                }
                if max_rows > 0 && records.len() >= max_rows {
                    return Ok(records);
                }
                if max_bytes > 0
                    && !records.is_empty()
                    && bytes_total + entry.payload.len() > max_bytes
                {
                    return Ok(records);
                }
                bytes_total += entry.payload.len();
                records.push(KafkaRecord {
                    partition,
                    offset: entry.offset,
                    payload: entry.payload.clone(),
                });
            }
        }
        Ok(records)
    }
}
