//! Phase 1 Kafka Routine Load (S1-L7).
//!
//! Design: `docs/design/phase1-batch8-slices.md` §5 and
//! `docs/design/data-ingestion.md` §11.

pub mod consumer;
pub mod mock_consumer;
pub mod model;
#[cfg(feature = "kafka")]
pub mod rdkafka_consumer;
pub mod scheduler;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use ferrolap_catalog::TableMeta;
use ferrolap_common::{DbId, Error, Result};
use ferrolap_sql::CreateRoutineLoadStmt;

use crate::options::{parse_ratio_ppm, unescape};
pub use consumer::{KafkaConnectConfig, KafkaConsumerSource, KafkaRecord, PartitionWatermark};
pub use mock_consumer::MockKafkaConsumer;
pub use model::{
    DEFAULT_MAX_BATCH_BYTES, DEFAULT_MAX_BATCH_INTERVAL_MS, DEFAULT_MAX_BATCH_ROWS,
    DEFAULT_MAX_ERROR_NUMBER, DEFAULT_ROUTINE_LOAD_FILTER_RATIO_PPM, ROUTINE_LOAD_FORMAT_VERSION,
    RoutineLoadFormat, RoutineLoadJob, RoutineLoadProgress, RoutineLoadState,
    create_routine_load_job, find_routine_load_job_by_name, list_routine_load_jobs,
    list_routine_load_progress, load_partition_progress_raw, load_routine_load_job_raw,
    transition_routine_load_job,
};
#[cfg(feature = "kafka")]
pub use rdkafka_consumer::RdkafkaConsumerSource;
pub use scheduler::{
    RoutineLoadScheduler, RoutineLoadTaskEnv, TaskHook, TaskHooks, TaskOutcome,
    build_column_binding,
};

/// Whether this binary was built with the optional `ferrolap-load/kafka` feature.
pub const fn kafka_feature_enabled() -> bool {
    cfg!(feature = "kafka")
}

/// Validated Routine Load specification parsed from `CREATE ROUTINE LOAD`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedRoutineLoadSpec {
    /// Job metadata ready to persist (with `job_id = 0` until allocated).
    pub job: RoutineLoadJob,
    /// Plaintext Kafka connection config.
    pub connect: KafkaConnectConfig,
}

/// Validate a parsed `CREATE ROUTINE LOAD` statement against Phase 1 rules.
///
/// Security & Secret rules (batch 8 §5.2):
/// - Only `security.protocol = plaintext` is supported; `ssl`, `sasl_ssl`,
///   `sasl_plaintext`, and any `property.sasl.*` / `property.ssl.*` return
///   `ErrorKind::Unsupported` before touching `MetaStore`.
/// - Before S1-L6 (Secret) is merged, any `secret` property returns
///   `ErrorKind::Unsupported` before touching `MetaStore`.
pub fn validate_create_routine_load(
    stmt: &CreateRoutineLoadStmt,
    db: DbId,
    table: &TableMeta,
) -> Result<ValidatedRoutineLoadSpec> {
    // 1. Check security & secret properties first so unsupported auth never writes metadata.
    validate_security_and_secret(&stmt.properties, &stmt.kafka_properties)?;

    // 2. Validate required Kafka properties.
    let brokers = stmt
        .kafka_properties
        .get("kafka_broker_list")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            Error::invalid_argument(
                "CREATE ROUTINE LOAD requires FROM KAFKA property 'kafka_broker_list'",
            )
        })?
        .to_owned();
    let topic = stmt
        .kafka_properties
        .get("kafka_topic")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            Error::invalid_argument(
                "CREATE ROUTINE LOAD requires FROM KAFKA property 'kafka_topic'",
            )
        })?
        .to_owned();

    let partitions = match stmt.kafka_properties.get("kafka_partitions") {
        Some(raw) if !raw.trim().is_empty() => parse_partitions(raw)?,
        _ => Vec::new(),
    };

    let mut extra_properties = BTreeMap::new();
    for (key, value) in &stmt.kafka_properties {
        if let Some(prop) = key.strip_prefix("property.")
            && prop != "security.protocol"
        {
            extra_properties.insert(prop.to_owned(), value.clone());
        }
    }

    // 3. Validate format & job properties.
    let format = match stmt
        .properties
        .get("format")
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        None | Some("csv") => RoutineLoadFormat::Csv,
        Some("json") => RoutineLoadFormat::Json,
        Some(other) => {
            return Err(Error::unsupported(format!(
                "routine load format '{other}' is not supported in Phase 1 (only csv and json)"
            )));
        }
    };

    let column_separator = stmt
        .properties
        .get("column_separator")
        .cloned()
        .unwrap_or_else(|| ",".to_owned());
    let unescaped_sep = unescape(&column_separator)?;
    if unescaped_sep.is_empty() {
        return Err(Error::invalid_argument(
            "column_separator must not be empty",
        ));
    }

    // Validate column mapping against target table schema.
    let _ = build_column_binding(&stmt.columns, table)?;

    let strict_mode = match stmt.properties.get("strict_mode") {
        Some(raw) => parse_bool(raw, "strict_mode")?,
        None => false,
    };
    let max_filter_ratio_ppm = match stmt.properties.get("max_filter_ratio") {
        Some(raw) => parse_ratio_ppm(raw)?,
        None => DEFAULT_ROUTINE_LOAD_FILTER_RATIO_PPM,
    };
    let max_error_number = match stmt.properties.get("max_error_number") {
        Some(raw) => parse_u64_prop(raw, "max_error_number")?,
        None => DEFAULT_MAX_ERROR_NUMBER,
    };
    let max_batch_interval_ms = match stmt.properties.get("max_batch_interval") {
        Some(raw) => parse_interval_ms(raw)?,
        None => DEFAULT_MAX_BATCH_INTERVAL_MS,
    };
    let max_batch_rows = match stmt.properties.get("max_batch_rows") {
        Some(raw) => {
            let v = parse_u64_prop(raw, "max_batch_rows")?;
            if v == 0 {
                return Err(Error::invalid_argument("max_batch_rows must be positive"));
            }
            v
        }
        None => DEFAULT_MAX_BATCH_ROWS,
    };
    let max_batch_bytes = match stmt
        .properties
        .get("max_batch_size")
        .or_else(|| stmt.properties.get("max_batch_bytes"))
    {
        Some(raw) => {
            let v = parse_u64_prop(raw, "max_batch_size")?;
            if v == 0 {
                return Err(Error::invalid_argument("max_batch_size must be positive"));
            }
            v
        }
        None => DEFAULT_MAX_BATCH_BYTES,
    };

    let job = RoutineLoadJob {
        format_version: ROUTINE_LOAD_FORMAT_VERSION,
        job_id: 0,
        db_id: db.0,
        name: stmt.job.name.clone(),
        table_id: table.id.0,
        state: RoutineLoadState::Running,
        epoch: 1,
        topic: topic.clone(),
        brokers: brokers.clone(),
        partitions,
        format,
        column_separator,
        columns: stmt.columns.clone(),
        strict_mode,
        max_filter_ratio_ppm,
        max_error_number,
        max_batch_interval_ms,
        max_batch_rows,
        max_batch_bytes,
        secret_name: String::new(),
        created_at_ms: 0,
        paused_at_ms: 0,
        reason: String::new(),
    };
    let connect = KafkaConnectConfig {
        brokers,
        topic,
        security_protocol: "plaintext".to_owned(),
        extra_properties,
    };
    Ok(ValidatedRoutineLoadSpec { job, connect })
}

/// Validate Kafka security protocol, SASL/SSL properties, and Secret property.
pub fn validate_security_and_secret(
    properties: &BTreeMap<String, String>,
    kafka_properties: &BTreeMap<String, String>,
) -> Result<()> {
    // Reject non-plaintext security.protocol.
    if let Some(proto) = kafka_properties.get("property.security.protocol")
        && !proto.trim().eq_ignore_ascii_case("plaintext")
    {
        return Err(Error::unsupported(format!(
            "Kafka TLS / SASL is not enabled in this build: property.security.protocol = '{}' is unsupported (only 'plaintext' is supported)",
            proto.trim()
        )));
    }

    // Reject any property.sasl.* or property.ssl.*.
    for key in kafka_properties.keys() {
        if key.starts_with("property.sasl.") || key.starts_with("property.ssl.") {
            return Err(Error::unsupported(format!(
                "Kafka TLS / SASL is not enabled in this build: property '{key}' is unsupported"
            )));
        }
    }

    // S1-L6 (Secret) is not merged yet: reject `secret` property with Unsupported.
    if properties.contains_key("secret") || kafka_properties.contains_key("secret") {
        return Err(Error::unsupported(
            "Routine Load 'secret' property is not available yet: Secret management (S1-L6) is not enabled in this build",
        ));
    }

    Ok(())
}

/// Connect a real Kafka consumer if `ferrolap-load/kafka` is enabled;
/// otherwise return `ErrorKind::Unsupported`.
pub fn create_kafka_consumer(config: &KafkaConnectConfig) -> Result<Box<dyn KafkaConsumerSource>> {
    #[cfg(feature = "kafka")]
    {
        let consumer = RdkafkaConsumerSource::connect(config)?;
        Ok(Box::new(consumer))
    }
    #[cfg(not(feature = "kafka"))]
    {
        let _ = config;
        Err(Error::unsupported(
            "Kafka Routine Load consumer is not enabled in the default build; rebuild with `--features ferrolap-load/kafka`",
        ))
    }
}

fn parse_partitions(raw: &str) -> Result<Vec<i32>> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let pid: i32 = trimmed.parse().map_err(|_| {
            Error::invalid_argument(format!("invalid kafka_partitions entry '{trimmed}'"))
        })?;
        if pid < 0 {
            return Err(Error::invalid_argument(
                "kafka_partitions entries must be non-negative",
            ));
        }
        if !out.contains(&pid) {
            out.push(pid);
        }
    }
    out.sort_unstable();
    Ok(out)
}

fn parse_bool(raw: &str, name: &str) -> Result<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        other => Err(Error::invalid_argument(format!(
            "invalid boolean value '{other}' for {name}"
        ))),
    }
}

fn parse_u64_prop(raw: &str, name: &str) -> Result<u64> {
    raw.trim().parse::<u64>().map_err(|_| {
        Error::invalid_argument(format!("invalid integer value '{}' for {name}", raw.trim()))
    })
}

fn parse_interval_ms(raw: &str) -> Result<u64> {
    let s = raw.trim();
    let ms = if let Some(v) = s.strip_suffix("ms") {
        parse_u64_prop(v, "max_batch_interval")?
    } else if let Some(v) = s.strip_suffix('s') {
        parse_u64_prop(v, "max_batch_interval")?.saturating_mul(1000)
    } else {
        // Bare integer is seconds, matching Routine Load convention.
        parse_u64_prop(s, "max_batch_interval")?.saturating_mul(1000)
    };
    if ms == 0 {
        return Err(Error::invalid_argument(
            "max_batch_interval must be positive",
        ));
    }
    Ok(ms)
}
