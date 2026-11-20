//! Compact JSON for a transaction record and a label value.
//!
//! Both values start with `format_version`. Phase 0 writes 1. An unknown
//! version is an error and is not parsed as an older shape. No field is
//! optional and nothing uses `serde(default)`.

use serde::{Deserialize, Serialize};

use ferrolap_common::{DbId, Error, Result, TableId, TxnId};

use crate::TxnKind;

pub const TXN_RECORD_FORMAT_VERSION: u32 = 1;
pub const LABEL_RECORD_FORMAT_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnState {
    Prepared,
    Committed,
    Aborted,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedTableVersion {
    pub table: TableId,
    pub version: u64,
}

/// Transaction record stored under the txn key.
///
/// `format_version` is the encoding version. Every other field is always
/// present: an unused label, reason, or extension is an empty string, `0`, or
/// an empty array, not an absent key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnRecord {
    pub format_version: u32,
    pub txn_id: TxnId,
    pub db_id: DbId,
    pub tables: Vec<TableId>,
    pub label: String,
    pub kind: TxnKind,
    pub state: TxnState,
    pub created_at_ms: u64,
    pub deadline_ms: u64,
    pub finish_ms: u64,
    pub committed: Vec<CommittedTableVersion>,
    pub reason: String,
    pub ext: Vec<u8>,
}

impl TxnRecord {
    pub fn new(
        txn_id: TxnId,
        db_id: DbId,
        tables: Vec<TableId>,
        label: impl Into<String>,
        kind: TxnKind,
        state: TxnState,
    ) -> Self {
        Self {
            format_version: TXN_RECORD_FORMAT_VERSION,
            txn_id,
            db_id,
            tables,
            label: label.into(),
            kind,
            state,
            created_at_ms: 0,
            deadline_ms: 0,
            finish_ms: 0,
            committed: Vec::new(),
            reason: String::new(),
            ext: Vec::new(),
        }
    }
}

/// Label value. `format_version` is the encoding version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LabelRecord {
    pub format_version: u32,
    pub txn_id: TxnId,
}

impl LabelRecord {
    pub fn new(txn_id: TxnId) -> Self {
        Self {
            format_version: LABEL_RECORD_FORMAT_VERSION,
            txn_id,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CommittedWire {
    table: TableId,
    version: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TxnWire {
    format_version: u32,
    txn_id: TxnId,
    db_id: DbId,
    tables: Vec<TableId>,
    label: String,
    kind: String,
    state: String,
    created_at_ms: u64,
    deadline_ms: u64,
    finish_ms: u64,
    committed: Vec<CommittedWire>,
    reason: String,
    ext: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LabelWire {
    format_version: u32,
    txn_id: TxnId,
}

fn kind_name(kind: TxnKind) -> &'static str {
    match kind {
        TxnKind::Insert => "insert",
        TxnKind::StreamLoad => "stream_load",
        TxnKind::Files => "files",
        TxnKind::Copy => "copy",
        TxnKind::RoutineLoad => "routine_load",
        TxnKind::Compaction => "compaction",
        TxnKind::ManifestMerge => "manifest_merge",
        TxnKind::Upsert => "upsert",
        TxnKind::Delete => "delete",
        TxnKind::RowCompaction => "row_compaction",
    }
}

fn parse_kind(name: &str) -> Result<TxnKind> {
    Ok(match name {
        "insert" => TxnKind::Insert,
        "stream_load" => TxnKind::StreamLoad,
        "files" => TxnKind::Files,
        "copy" => TxnKind::Copy,
        "routine_load" => TxnKind::RoutineLoad,
        "compaction" => TxnKind::Compaction,
        "manifest_merge" => TxnKind::ManifestMerge,
        "upsert" => TxnKind::Upsert,
        "delete" => TxnKind::Delete,
        "row_compaction" => TxnKind::RowCompaction,
        other => {
            return Err(Error::internal(format!(
                "decode TxnRecord: unknown kind {other}"
            )));
        }
    })
}

fn state_name(state: TxnState) -> &'static str {
    match state {
        TxnState::Prepared => "prepared",
        TxnState::Committed => "committed",
        TxnState::Aborted => "aborted",
        TxnState::Unknown => "unknown",
    }
}

fn parse_state(name: &str) -> Result<TxnState> {
    Ok(match name {
        "prepared" => TxnState::Prepared,
        "committed" => TxnState::Committed,
        "aborted" => TxnState::Aborted,
        "unknown" => TxnState::Unknown,
        other => {
            return Err(Error::internal(format!(
                "decode TxnRecord: unknown state {other}"
            )));
        }
    })
}

fn format_version_of(bytes: &[u8], what: &str) -> Result<u32> {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|err| Error::internal(format!("decode {what}: {err}")))?;
    let Some(version_value) = value.get("format_version") else {
        return Err(Error::internal(format!(
            "decode {what}: missing format_version; refusing to parse it as an older format"
        )));
    };
    let Some(version) = version_value.as_u64() else {
        return Err(Error::internal(format!(
            "decode {what}: format_version is not an integer"
        )));
    };
    u32::try_from(version).map_err(|_| {
        Error::internal(format!(
            "unknown {what} format_version {version}; refusing to parse it as an older format"
        ))
    })
}

pub fn encode_txn_record(record: &TxnRecord) -> Result<Vec<u8>> {
    if record.format_version != TXN_RECORD_FORMAT_VERSION {
        return Err(Error::internal(format!(
            "unknown TxnRecord format_version {}; refusing to write it",
            record.format_version
        )));
    }
    let wire = TxnWire {
        format_version: TXN_RECORD_FORMAT_VERSION,
        txn_id: record.txn_id,
        db_id: record.db_id,
        tables: record.tables.clone(),
        label: record.label.clone(),
        kind: kind_name(record.kind).to_owned(),
        state: state_name(record.state).to_owned(),
        created_at_ms: record.created_at_ms,
        deadline_ms: record.deadline_ms,
        finish_ms: record.finish_ms,
        committed: record
            .committed
            .iter()
            .map(|row| CommittedWire {
                table: row.table,
                version: row.version,
            })
            .collect(),
        reason: record.reason.clone(),
        ext: record.ext.clone(),
    };
    serde_json::to_vec(&wire).map_err(|err| Error::internal(format!("encode TxnRecord: {err}")))
}

pub fn decode_txn_record(bytes: &[u8]) -> Result<TxnRecord> {
    let version = format_version_of(bytes, "TxnRecord")?;
    if version != TXN_RECORD_FORMAT_VERSION {
        return Err(Error::internal(format!(
            "unknown TxnRecord format_version {version}; refusing to parse it as an older format"
        )));
    }
    let wire: TxnWire = serde_json::from_slice(bytes)
        .map_err(|err| Error::internal(format!("decode TxnRecord: {err}")))?;
    Ok(TxnRecord {
        format_version: wire.format_version,
        txn_id: wire.txn_id,
        db_id: wire.db_id,
        tables: wire.tables,
        label: wire.label,
        kind: parse_kind(&wire.kind)?,
        state: parse_state(&wire.state)?,
        created_at_ms: wire.created_at_ms,
        deadline_ms: wire.deadline_ms,
        finish_ms: wire.finish_ms,
        committed: wire
            .committed
            .into_iter()
            .map(|row| CommittedTableVersion {
                table: row.table,
                version: row.version,
            })
            .collect(),
        reason: wire.reason,
        ext: wire.ext,
    })
}

pub fn encode_label_record(record: &LabelRecord) -> Result<Vec<u8>> {
    if record.format_version != LABEL_RECORD_FORMAT_VERSION {
        return Err(Error::internal(format!(
            "unknown LabelRecord format_version {}; refusing to write it",
            record.format_version
        )));
    }
    let wire = LabelWire {
        format_version: LABEL_RECORD_FORMAT_VERSION,
        txn_id: record.txn_id,
    };
    serde_json::to_vec(&wire).map_err(|err| Error::internal(format!("encode LabelRecord: {err}")))
}

pub fn decode_label_record(bytes: &[u8]) -> Result<LabelRecord> {
    let version = format_version_of(bytes, "LabelRecord")?;
    if version != LABEL_RECORD_FORMAT_VERSION {
        return Err(Error::internal(format!(
            "unknown LabelRecord format_version {version}; refusing to parse it as an older format"
        )));
    }
    let wire: LabelWire = serde_json::from_slice(bytes)
        .map_err(|err| Error::internal(format!("decode LabelRecord: {err}")))?;
    Ok(LabelRecord {
        format_version: wire.format_version,
        txn_id: wire.txn_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn txn_and_label_round_trip_is_byte_stable() {
        let labels = ["", "load-1", "say \"hi\"\n", "雪"];
        let kinds = [
            TxnKind::Insert,
            TxnKind::StreamLoad,
            TxnKind::Delete,
            TxnKind::RowCompaction,
        ];
        let states = [
            TxnState::Prepared,
            TxnState::Committed,
            TxnState::Aborted,
            TxnState::Unknown,
        ];
        for (i, ((label, kind), state)) in labels.into_iter().zip(kinds).zip(states).enumerate() {
            let mut record = TxnRecord::new(
                TxnId(i as u64),
                DbId(7),
                vec![TableId(1), TableId(2)],
                label,
                kind,
                state,
            );
            record.created_at_ms = 10;
            record.deadline_ms = 20;
            record.finish_ms = 30;
            record.reason = "done \"ok\"".to_owned();
            record.ext = vec![0, 255, 10];
            record.committed = vec![CommittedTableVersion {
                table: TableId(1),
                version: 4,
            }];
            let once = encode_txn_record(&record).unwrap();
            let decoded = decode_txn_record(&once).unwrap();
            let twice = encode_txn_record(&decoded).unwrap();
            assert_eq!(once, twice);
            assert_eq!(decoded, record);
            let text = std::str::from_utf8(&once).unwrap();
            let mut last = 0;
            for key in [
                "format_version",
                "txn_id",
                "db_id",
                "tables",
                "label",
                "kind",
                "state",
                "created_at_ms",
                "deadline_ms",
                "finish_ms",
                "committed",
                "reason",
                "ext",
            ] {
                let at = text.find(&format!("\"{key}\":")).unwrap();
                assert!(at >= last, "{key}");
                last = at;
            }
            assert!(!text.contains(": "));
            let value: serde_json::Value = serde_json::from_slice(&once).unwrap();
            assert_eq!(value["format_version"], serde_json::json!(1));

            let label_record = LabelRecord::new(TxnId(i as u64));
            let label_once = encode_label_record(&label_record).unwrap();
            let label_decoded = decode_label_record(&label_once).unwrap();
            assert_eq!(encode_label_record(&label_decoded).unwrap(), label_once);
            assert_eq!(label_decoded, label_record);
        }
    }

    #[test]
    fn unknown_or_missing_version_is_not_an_older_format() {
        let missing = br#"{"txn_id":1}"#;
        assert!(
            decode_label_record(missing)
                .unwrap_err()
                .message()
                .contains("missing format_version")
        );
        let future = br#"{"format_version":2,"txn_id":1,"legacy":true}"#;
        let err = decode_label_record(future).unwrap_err();
        assert!(
            err.message()
                .contains("unknown LabelRecord format_version 2")
        );
        assert!(err.message().contains("older format"));

        let txn_future = br#"{"format_version":9,"txn_id":1}"#;
        let err = decode_txn_record(txn_future).unwrap_err();
        assert!(err.message().contains("unknown TxnRecord format_version 9"));
    }
}
