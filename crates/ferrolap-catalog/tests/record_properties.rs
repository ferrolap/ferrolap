use ferrolap_catalog::{
    LABEL_RECORD_FORMAT_VERSION, LabelRecord, decode_label_record, encode_label_record,
};
use ferrolap_common::{ErrorKind, TxnId};
use proptest::{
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

fn label_record() -> impl Strategy<Value = LabelRecord> {
    any::<u64>().prop_map(|txn_id| LabelRecord::new(TxnId(txn_id)))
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
fn label_records_reject_unknown_format_versions() {
    check(any::<u64>(), |candidate| {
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
