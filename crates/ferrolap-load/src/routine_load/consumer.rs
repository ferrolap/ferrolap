//! Kafka consumer abstraction for Routine Load.
//!
//! All routine automation tests use [`super::mock_consumer::MockKafkaConsumer`].
//! Real Kafka connectivity lives in `rdkafka_consumer` behind `#[cfg(feature = "kafka")]`.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use ferrolap_common::Result;

/// Watermark offsets for one Kafka topic partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionWatermark {
    /// Kafka partition id.
    pub partition: i32,
    /// Earliest available offset (retention floor).
    pub low_offset: i64,
    /// Next offset to be produced (high watermark).
    pub high_offset: i64,
}

/// One committed Kafka message returned by [`KafkaConsumerSource::assign_and_poll`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaRecord {
    /// Source partition id.
    pub partition: i32,
    /// Message offset within the partition.
    pub offset: i64,
    /// Raw message payload bytes.
    pub payload: Vec<u8>,
}

/// Validated plaintext Kafka connection configuration.
///
/// Phase 1 (S1-L7) only permits `security_protocol == "plaintext"` and never
/// carries SASL or TLS credentials.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaConnectConfig {
    /// Comma-separated broker list (`host:port`).
    pub brokers: String,
    /// Target Kafka topic.
    pub topic: String,
    /// Always `"plaintext"` in Phase 1.
    pub security_protocol: String,
    /// Additional non-security `property.*` entries (never contains `sasl.*`).
    pub extra_properties: BTreeMap<String, String>,
}

/// Abstraction over a Kafka consumer used by Routine Load tasks.
///
/// Implementations must enforce `enable.auto.commit = false` and
/// `isolation.level = read_committed`, skipping aborted transactional messages
/// and control batches.
#[async_trait]
pub trait KafkaConsumerSource: Send + Sync {
    /// Fetch per-partition low and high watermarks for `topic`.
    async fn fetch_metadata(&self, topic: &str) -> Result<Vec<PartitionWatermark>>;

    /// Assign explicit `(partition, start_offset)` pairs and poll committed
    /// records up to `max_rows`, `max_bytes`, or `max_wait`.
    async fn assign_and_poll(
        &self,
        assignments: &[(i32, i64)],
        max_rows: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>>;
}
