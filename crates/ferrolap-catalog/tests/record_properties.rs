use base64::{Engine, engine::general_purpose::STANDARD};
use ferrolap_catalog::{
    LABEL_RECORD_FORMAT_VERSION, LabelRecord, TXN_RECORD_FORMAT_VERSION, TxnKind, TxnOwner,
    TxnRecord, TxnState, decode_label_record, decode_txn_record, encode_label_record,
    encode_txn_record,
};
use ferrolap_common::{DbId, ErrorKind, TableId, TxnId, Version};
use proptest::{
    collection::vec,
    prelude::*,
    test_runner::{TestCaseResult, TestRunner},
};

fn check<S: Strategy>(strategy: S, property: impl Fn(S::Value) -> TestCaseResult) {
    // The proptest! macro reapplies environment overrides to the explicit config.
    TestRunner::new(ProptestConfig {
        cases: 256,
        failure_persistence: None,
        ..ProptestConfig::default()
    })
    .run(&strategy, property)
    .unwrap();
}

fn txn_kind() -> impl Strategy<Value = TxnKind> {
    prop_oneof![
        Just(TxnKind::Insert),
        Just(TxnKind::StreamLoad),
        Just(TxnKind::Files),
        Just(TxnKind::Copy),
        Just(TxnKind::RoutineLoad),
        Just(TxnKind::Compaction),
        Just(TxnKind::ManifestMerge),
        Just(TxnKind::Upsert),
        Just(TxnKind::Delete),
        Just(TxnKind::RowCompaction),
        Just(TxnKind::Internal),
    ]
}

fn txn_state() -> impl Strategy<Value = TxnState> {
    prop_oneof![
        Just(TxnState::Prepare),
        Just(TxnState::Prepared),
        Just(TxnState::Visible),
        Just(TxnState::Aborted),
    ]
}

fn txn_record() -> impl Strategy<Value = TxnRecord> {
    (
        any::<u64>().prop_map(TxnId),
        any::<u64>().prop_map(DbId),
        vec(any::<u64>().prop_map(TableId), 0..=6),
        prop_oneof![Just(String::new()), "(?s:.{1,32})"],
        txn_kind(),
        txn_state(),
        (any::<u64>(), any::<u64>()),
        (any::<u64>(), any::<u64>(), any::<u64>()),
        vec(
            (
                any::<u64>().prop_map(TableId),
                any::<u64>().prop_map(Version),
            ),
            0..=6,
        ),
        "(?s:.{0,32})",
        vec(any::<u8>(), 0..=64),
    )
        .prop_map(
            |(
                txn_id,
                db_id,
                tables,
                label,
                kind,
                state,
                (node_id, incarnation),
                (start_ms, deadline_ms, finish_ms),
                committed,
                reason,
                ext,
            )| TxnRecord {
                format_version: TXN_RECORD_FORMAT_VERSION,
                txn_id,
                db_id,
                tables,
                label,
                kind,
                state,
                owner: TxnOwner {
                    node_id,
                    incarnation,
                },
                start_ms,
                deadline_ms,
                finish_ms,
                committed,
                reason,
                ext,
            },
        )
}

fn label_record() -> impl Strategy<Value = LabelRecord> {
    any::<u64>().prop_map(|txn_id| LabelRecord::new(TxnId(txn_id)))
}

#[test]
fn txn_record_round_trips_with_stable_bytes() {
    check(txn_record(), |record| {
        let bytes = encode_txn_record(&record).unwrap();
        let decoded = decode_txn_record(&bytes).unwrap();
        prop_assert_eq!(&decoded, &record);
        prop_assert_eq!(encode_txn_record(&decoded).unwrap(), bytes);
        Ok(())
    });
}

#[test]
fn label_record_round_trips_with_stable_bytes() {
    check(label_record(), |record| {
        let bytes = encode_label_record(&record).unwrap();
        let decoded = decode_label_record(&bytes).unwrap();
        prop_assert_eq!(&decoded, &record);
        prop_assert_eq!(encode_label_record(&decoded).unwrap(), bytes);
        Ok(())
    });
}

#[test]
fn records_reject_unknown_format_versions() {
    check(any::<u64>(), |candidate| {
        let version = if candidate == u64::from(TXN_RECORD_FORMAT_VERSION) {
            0
        } else {
            candidate
        };
        let bytes = serde_json::to_vec(&serde_json::json!({"format_version": version})).unwrap();
        let error = decode_txn_record(&bytes).unwrap_err();
        prop_assert_eq!(error.kind(), &ErrorKind::Internal);
        prop_assert!(
            error
                .message()
                .contains(&format!("unknown TxnRecord format_version {version}")),
            "{error}"
        );

        let version = if candidate == u64::from(LABEL_RECORD_FORMAT_VERSION) {
            0
        } else {
            candidate
        };
        let bytes = serde_json::to_vec(&serde_json::json!({"format_version": version})).unwrap();
        let error = decode_label_record(&bytes).unwrap_err();
        prop_assert_eq!(error.kind(), &ErrorKind::Internal);
        prop_assert!(
            error
                .message()
                .contains(&format!("unknown LabelRecord format_version {version}")),
            "{error}"
        );
        Ok(())
    });
}

#[test]
fn txn_record_rejects_generated_noncanonical_base64_ext() {
    check(
        (txn_record(), vec(any::<[u8; 3]>(), 0..=16), any::<u8>()),
        |(mut record, blocks, last_byte)| {
            // One leftover byte produces two padding characters and four unused bits.
            record.ext = blocks.into_iter().flatten().chain([last_byte]).collect();
            let canonical = STANDARD.encode(&record.ext);
            let mut wire: serde_json::Value =
                serde_json::from_slice(&encode_txn_record(&record).unwrap()).unwrap();
            prop_assert_eq!(wire["ext"].as_str(), Some(canonical.as_str()));

            let mut nonzero_tail = canonical.as_bytes().to_vec();
            let tail_index = nonzero_tail.len() - 3;
            let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            let sextet = alphabet
                .iter()
                .position(|&ch| ch == nonzero_tail[tail_index])
                .unwrap();
            nonzero_tail[tail_index] = alphabet[sextet | 1];

            for ext in [
                canonical.trim_end_matches('=').to_owned(),
                format!("{canonical}="),
                String::from_utf8(nonzero_tail).unwrap(),
            ] {
                wire["ext"] = ext.into();
                let error = decode_txn_record(&serde_json::to_vec(&wire).unwrap()).unwrap_err();
                prop_assert_eq!(error.kind(), &ErrorKind::Internal);
                prop_assert!(
                    error.message().starts_with("decode TxnRecord ext:"),
                    "{error}"
                );
            }
            Ok(())
        },
    );
}
