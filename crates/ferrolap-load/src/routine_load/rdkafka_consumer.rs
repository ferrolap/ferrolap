//! Optional `rdkafka` backend for Routine Load (`--features ferrolap-load/kafka`).
//!
//! Enforces `enable.auto.commit = false`, `isolation.level = read_committed`,
//! and `security.protocol = plaintext`. TLS and SASL are not enabled in Phase 1.

use std::time::{Duration, Instant};

use async_trait::async_trait;
use ferrolap_common::{Error, Result};
use rdkafka::Message;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

use crate::routine_load::consumer::{
    KafkaConnectConfig, KafkaConsumerSource, KafkaRecord, PartitionWatermark,
};

/// Real Kafka consumer backed by `rdkafka::consumer::StreamConsumer`.
pub struct RdkafkaConsumerSource {
    consumer: StreamConsumer,
    topic: String,
    metadata_timeout: Duration,
}

impl RdkafkaConsumerSource {
    /// Build a plaintext `StreamConsumer` with `read_committed` isolation and
    /// auto-commit disabled.
    pub fn connect(config: &KafkaConnectConfig) -> Result<Self> {
        if !config.security_protocol.eq_ignore_ascii_case("plaintext") {
            return Err(Error::unsupported(format!(
                "Kafka TLS / SASL is not enabled in this build: security.protocol '{}' is unsupported (only 'plaintext' is allowed)",
                config.security_protocol
            )));
        }
        for key in config.extra_properties.keys() {
            if key.starts_with("sasl.") || key.starts_with("ssl.") {
                return Err(Error::unsupported(format!(
                    "Kafka TLS / SASL is not enabled in this build: property '{key}' is unsupported"
                )));
            }
        }

        let mut client = ClientConfig::new();
        client
            .set("bootstrap.servers", &config.brokers)
            .set("group.id", format!("ferrolap-rl-{}", config.topic))
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("isolation.level", "read_committed")
            .set("security.protocol", "plaintext")
            .set("enable.partition.eof", "false");

        for (key, value) in &config.extra_properties {
            if key == "enable.auto.commit"
                || key == "isolation.level"
                || key == "security.protocol"
                || key == "bootstrap.servers"
            {
                continue;
            }
            client.set(key, value);
        }

        let consumer: StreamConsumer = client
            .create()
            .map_err(|e| Error::internal(format!("failed to create Kafka consumer: {e}")))?;

        Ok(Self {
            consumer,
            topic: config.topic.clone(),
            metadata_timeout: Duration::from_secs(10),
        })
    }
}

#[async_trait]
impl KafkaConsumerSource for RdkafkaConsumerSource {
    async fn fetch_metadata(&self, topic: &str) -> Result<Vec<PartitionWatermark>> {
        let metadata = self
            .consumer
            .fetch_metadata(Some(topic), self.metadata_timeout)
            .map_err(|e| Error::internal(format!("Kafka fetch_metadata failed: {e}")))?;

        let Some(topic_meta) = metadata.topics().iter().find(|t| t.name() == topic) else {
            return Ok(Vec::new());
        };
        if let Some(err) = topic_meta.error() {
            return Err(Error::internal(format!(
                "Kafka topic '{topic}' metadata error: {err:?}"
            )));
        }

        let mut out = Vec::with_capacity(topic_meta.partitions().len());
        for p in topic_meta.partitions() {
            let pid = p.id();
            let (low, high) = self
                .consumer
                .fetch_watermarks(topic, pid, self.metadata_timeout)
                .map_err(|e| {
                    Error::internal(format!(
                        "Kafka fetch_watermarks failed for {topic}[{pid}]: {e}"
                    ))
                })?;
            out.push(PartitionWatermark {
                partition: pid,
                low_offset: low,
                high_offset: high,
            });
        }
        out.sort_by_key(|w| w.partition);
        Ok(out)
    }

    async fn assign_and_poll(
        &self,
        assignments: &[(i32, i64)],
        max_rows: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<Vec<KafkaRecord>> {
        if assignments.is_empty() {
            return Ok(Vec::new());
        }
        let mut tpl = TopicPartitionList::new();
        for &(partition, offset) in assignments {
            tpl.add_partition_offset(&self.topic, partition, Offset::Offset(offset))
                .map_err(|e| {
                    Error::internal(format!(
                        "Kafka assign offset {offset} on partition {partition} failed: {e}"
                    ))
                })?;
        }
        self.consumer
            .assign(&tpl)
            .map_err(|e| Error::internal(format!("Kafka assign failed: {e}")))?;

        let deadline = Instant::now() + max_wait;
        let mut records = Vec::new();
        let mut bytes_total = 0usize;

        loop {
            if max_rows > 0 && records.len() >= max_rows {
                break;
            }
            if max_bytes > 0 && bytes_total >= max_bytes {
                break;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, self.consumer.recv()).await {
                Err(_) => break,
                Ok(Err(e)) => {
                    return Err(Error::internal(format!("Kafka poll failed: {e}")));
                }
                Ok(Ok(msg)) => {
                    let payload = msg.payload().unwrap_or_default().to_vec();
                    bytes_total += payload.len();
                    records.push(KafkaRecord {
                        partition: msg.partition(),
                        offset: msg.offset(),
                        payload,
                    });
                }
            }
        }
        Ok(records)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[tokio::test]
    #[ignore = "requires a local plaintext Kafka broker on 127.0.0.1:9092"]
    async fn live_kafka_plaintext_metadata_smoke() {
        let cfg = KafkaConnectConfig {
            brokers: "127.0.0.1:9092".to_owned(),
            topic: "ferrolap_smoke".to_owned(),
            security_protocol: "plaintext".to_owned(),
            extra_properties: BTreeMap::new(),
        };
        let consumer = RdkafkaConsumerSource::connect(&cfg).unwrap();
        let _ = consumer.fetch_metadata(&cfg.topic).await.unwrap();
    }
}
