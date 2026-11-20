//! Per design decision A, transaction and label records use compact JSON with `format_version = 1`.
//! Fields are written in deterministic order, starting with `format_version`.
//! The wire format uses no `Option` fields or `serde(default)`.

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};

use ferrolap_common::{DbId, Error, Result, TableId, TxnId, Version};

use crate::TxnKind;

const TXN_RECORD_FORMAT_VERSION: u32 = 1;
pub const LABEL_RECORD_FORMAT_VERSION: u32 = 1;

/// Transaction lifecycle state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnState {
    /// In-flight transaction.
    Prepare,
    /// First phase complete, reserved for two-phase commit.
    Prepared,
    /// Transaction committed and its results are visible.
    Visible,
    /// Transaction ended without committing.
    Aborted,
}

/// Node and process incarnation that own the transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TxnOwner {
    pub node_id: u64,
    pub incarnation: u64,
}

/// Transaction record stored under the txn key.
///
/// The v1 encoding writes every field in order, starting with `format_version`.
/// The `start_ms` timestamp follows `owner`.
/// An unset finish time is zero, an unset label or reason is an empty string,
/// and the extension is standard padded base64 (an empty string when unset).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TxnRecord {
    pub format_version: u32,
    pub txn_id: TxnId,
    pub db_id: DbId,
    pub tables: Vec<TableId>,
    pub label: String,
    pub kind: TxnKind,
    pub state: TxnState,
    pub owner: TxnOwner,
    pub start_ms: u64,
    pub deadline_ms: u64,
    pub finish_ms: u64,
    pub committed: Vec<(TableId, Version)>,
    pub reason: String,
    pub ext: Vec<u8>,
}

impl TxnRecord {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "used by the future MetaStore-backed transaction manager"
        )
    )]
    pub(crate) fn new(
        txn_id: TxnId,
        db_id: DbId,
        tables: Vec<TableId>,
        label: impl Into<String>,
        kind: TxnKind,
        state: TxnState,
        owner: TxnOwner,
    ) -> Self {
        Self {
            format_version: TXN_RECORD_FORMAT_VERSION,
            txn_id,
            db_id,
            tables,
            label: label.into(),
            kind,
            state,
            owner,
            start_ms: 0,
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
    version: Version,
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
    owner: TxnOwner,
    start_ms: u64,
    deadline_ms: u64,
    finish_ms: u64,
    committed: Vec<CommittedWire>,
    reason: String,
    ext: String,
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
        TxnKind::Internal => "internal",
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
        "internal" => TxnKind::Internal,
        other => {
            return Err(Error::internal(format!(
                "decode TxnRecord: unknown kind {other}"
            )));
        }
    })
}

fn state_name(state: TxnState) -> &'static str {
    match state {
        TxnState::Prepare => "PREPARE",
        TxnState::Prepared => "PREPARED",
        TxnState::Visible => "VISIBLE",
        TxnState::Aborted => "ABORTED",
    }
}

fn parse_state(name: &str) -> Result<TxnState> {
    Ok(match name {
        "PREPARE" => TxnState::Prepare,
        "PREPARED" => TxnState::Prepared,
        "VISIBLE" => TxnState::Visible,
        "ABORTED" => TxnState::Aborted,
        other => {
            return Err(Error::internal(format!(
                "decode TxnRecord: unknown state {other}"
            )));
        }
    })
}

fn format_version_of(bytes: &[u8], what: &str) -> Result<u64> {
    if bytes
        .iter()
        .copied()
        .find(|byte| !byte.is_ascii_whitespace())
        != Some(b'{')
    {
        return Err(Error::internal(format!(
            "decode {what}: expected a JSON object"
        )));
    }

    #[derive(Deserialize)]
    struct VersionProbe {
        format_version: u64,
    }

    let probe: VersionProbe = serde_json::from_slice(bytes).map_err(|err| {
        let message = err.to_string();
        let message = message.replace("missing field `format_version`", "missing format_version");
        Error::internal(format!("decode {what}: {message}"))
    })?;
    Ok(probe.format_version)
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "used by the future MetaStore-backed transaction manager"
    )
)]
pub(crate) fn encode_txn_record(record: &TxnRecord) -> Result<Vec<u8>> {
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
        owner: record.owner,
        start_ms: record.start_ms,
        deadline_ms: record.deadline_ms,
        finish_ms: record.finish_ms,
        committed: record
            .committed
            .iter()
            .map(|&(table, version)| CommittedWire { table, version })
            .collect(),
        reason: record.reason.clone(),
        ext: STANDARD.encode(&record.ext),
    };
    serde_json::to_vec(&wire).map_err(|err| Error::internal(format!("encode TxnRecord: {err}")))
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "used by the future MetaStore-backed transaction manager"
    )
)]
pub(crate) fn decode_txn_record(bytes: &[u8]) -> Result<TxnRecord> {
    let version = format_version_of(bytes, "TxnRecord")?;
    if version != u64::from(TXN_RECORD_FORMAT_VERSION) {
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
        owner: wire.owner,
        start_ms: wire.start_ms,
        deadline_ms: wire.deadline_ms,
        finish_ms: wire.finish_ms,
        committed: wire
            .committed
            .into_iter()
            .map(|row| (row.table, row.version))
            .collect(),
        reason: wire.reason,
        ext: STANDARD
            .decode(wire.ext)
            .map_err(|err| Error::internal(format!("decode TxnRecord ext: {err}")))?,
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
    if version != u64::from(LABEL_RECORD_FORMAT_VERSION) {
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
mod properties;

#[cfg(test)]
mod tests {
    use super::*;

    const OWNER: TxnOwner = TxnOwner {
        node_id: 5,
        incarnation: 8,
    };
    const GOLDEN_TXN: &str = concat!(
        r#"{"format_version":1,"txn_id":1,"db_id":7,"tables":[2],"label":"load-1","kind":"insert","#,
        r#""state":"VISIBLE","owner":{"node_id":5,"incarnation":8},"start_ms":10,"deadline_ms":20,"#,
        r#""finish_ms":15,"committed":[{"table":2,"version":4}],"reason":"","ext":"/w=="}"#,
    );

    #[test]
    fn records_reject_duplicate_keys() {
        let txn = GOLDEN_TXN.replace(
            r#""format_version":1"#,
            r#""format_version":2,"format_version":1"#,
        );
        let label = br#"{"format_version":1,"txn_id":1,"txn_id":2}"#;
        let duplicate_label_version = br#"{"format_version":2,"format_version":1,"txn_id":1}"#;
        let txn_payload = GOLDEN_TXN.replace(r#""txn_id":1"#, r#""txn_id":1,"txn_id":2"#);
        for err in [
            decode_txn_record(txn.as_bytes()).unwrap_err(),
            decode_txn_record(txn_payload.as_bytes()).unwrap_err(),
            decode_label_record(label).unwrap_err(),
            decode_label_record(duplicate_label_version).unwrap_err(),
        ] {
            assert!(err.message().contains("duplicate field"));
        }
    }

    #[test]
    fn txn_and_label_round_trip_is_byte_stable() {
        let labels = ["", "load-1", "say \"hi\"\n", "雪"];
        let kinds = [
            TxnKind::Insert,
            TxnKind::StreamLoad,
            TxnKind::Delete,
            TxnKind::RowCompaction,
            TxnKind::Internal,
        ];
        let states = [
            TxnState::Prepare,
            TxnState::Prepared,
            TxnState::Visible,
            TxnState::Aborted,
        ];
        for (i, ((label, kind), state)) in labels.into_iter().zip(kinds).zip(states).enumerate() {
            let mut record = TxnRecord::new(
                TxnId(i as u64),
                DbId(7),
                vec![TableId(1), TableId(2)],
                label,
                kind,
                state,
                OWNER,
            );
            record.start_ms = 10;
            record.deadline_ms = 20;
            record.finish_ms = 30;
            record.reason = "done \"ok\"".to_owned();
            record.ext = vec![0, 255, 10];
            record.committed = vec![(TableId(1), Version(4)), (TableId(2), Version(3))];
            let once = encode_txn_record(&record).unwrap();
            let decoded = decode_txn_record(&once).unwrap();
            let twice = encode_txn_record(&decoded).unwrap();
            assert_eq!(once, twice);
            assert_eq!(decoded, record);

            let label_record = LabelRecord::new(TxnId(i as u64));
            let label_once = encode_label_record(&label_record).unwrap();
            let label_decoded = decode_label_record(&label_once).unwrap();
            assert_eq!(encode_label_record(&label_decoded).unwrap(), label_once);
            assert_eq!(label_decoded, label_record);
        }
    }

    #[test]
    fn txn_record_matches_golden_bytes() {
        let mut record = TxnRecord::new(
            TxnId(1),
            DbId(7),
            vec![TableId(2)],
            "load-1",
            TxnKind::Insert,
            TxnState::Visible,
            OWNER,
        );
        record.start_ms = 10;
        record.deadline_ms = 20;
        record.finish_ms = 15;
        record.committed = vec![(TableId(2), Version(4))];
        for (ext, base64) in [(&[255][..], "/w=="), (&[1, 2, 3], "AQID"), (&[], "")] {
            record.ext = ext.to_vec();
            let expected = GOLDEN_TXN.replace("/w==", base64);
            let encoded = encode_txn_record(&record).unwrap();
            assert_eq!(encoded, expected.as_bytes());
            assert_eq!(decode_txn_record(&encoded).unwrap(), record);
        }
    }

    #[test]
    fn txn_record_rejects_noncanonical_base64_ext() {
        for ext in ["/w", "/x==", "/w==="] {
            let invalid = GOLDEN_TXN.replace("/w==", ext);
            let err = decode_txn_record(invalid.as_bytes()).unwrap_err();
            assert!(err.message().starts_with("decode TxnRecord ext:"), "{err}");
        }
    }

    #[test]
    fn label_record_matches_golden_bytes() {
        let record = LabelRecord::new(TxnId(7));
        let encoded = encode_label_record(&record).unwrap();
        assert_eq!(encoded, br#"{"format_version":1,"txn_id":7}"#);
        assert_eq!(decode_label_record(&encoded).unwrap(), record);
    }

    #[test]
    fn txn_record_rejects_missing_format_version() {
        let missing = GOLDEN_TXN.replace(r#""format_version":1,"#, "");
        let err = decode_txn_record(missing.as_bytes()).unwrap_err();
        assert!(err.message().contains("missing format_version"));
    }

    #[test]
    fn txn_record_rejects_old_state_names() {
        for state in ["prepared", "committed", "aborted", "unknown"] {
            let legacy = GOLDEN_TXN.replace("VISIBLE", state);
            let err = decode_txn_record(legacy.as_bytes()).unwrap_err();
            assert!(err.message().contains(&format!("unknown state {state}")));
        }
    }

    #[test]
    fn txn_record_rejects_missing_owner() {
        let missing = GOLDEN_TXN.replace(r#""owner":{"node_id":5,"incarnation":8},"#, "");
        let err = decode_txn_record(missing.as_bytes()).unwrap_err();
        assert!(err.message().contains("missing field `owner`"));
    }

    #[test]
    fn txn_record_rejects_unknown_owner_fields() {
        let extra = GOLDEN_TXN.replace(r#""incarnation":8"#, r#""incarnation":8,"extra":0"#);
        let err = decode_txn_record(extra.as_bytes()).unwrap_err();
        assert!(err.message().contains("unknown field `extra`"));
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
