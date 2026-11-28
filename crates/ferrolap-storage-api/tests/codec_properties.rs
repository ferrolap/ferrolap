use base64::{Engine, engine::general_purpose::STANDARD};
use ferrolap_common::{ColumnId, ErrorKind, TableId, TxnId, Version};
use ferrolap_storage_api::{
    ColumnRange, ColumnStats, DataFileEntry, DeletionVectorRef, MANIFEST_FORMAT_VERSION, Manifest,
    ManifestKind, ManifestOrigin, ManifestRef, SNAPSHOT_FORMAT_VERSION, SegmentFormatId, Snapshot,
    SnapshotOp, StatValue, TABLE_HEAD_FORMAT_VERSION, TableHead, TableSummary, decode_manifest,
    decode_snapshot, decode_table_head, encode_manifest, encode_snapshot, encode_table_head,
};
use ferrolap_types::BUCKET_SCHEME_V1;
use proptest::{
    collection::{btree_map, vec},
    option,
    prelude::*,
    test_runner::{TestCaseResult, TestRunner},
};
use serde_json::json;
use uuid::Uuid;

const SNAPSHOT_PATH: &str = "snapshot/test.json";
const MANIFEST_PATH: &str = "manifest/test.json";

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

fn path() -> impl Strategy<Value = String> {
    "(?s:.{0,32})".prop_map(|name| format!("table/{name}.json"))
}

fn table_head() -> impl Strategy<Value = TableHead> {
    (any::<u64>(), path(), any::<u64>())
        .prop_map(|(version, path, epoch)| TableHead::new(Version(version), path, epoch))
}

fn stat_value() -> impl Strategy<Value = StatValue> {
    prop_oneof![
        Just(StatValue::Null),
        any::<bool>().prop_map(StatValue::Bool),
        any::<i64>().prop_map(StatValue::Int64),
        "-?[0-9]{1,18}(\\.[0-9]{1,9})?".prop_map(StatValue::Decimal),
        "(?s:.{0,24})".prop_map(StatValue::Utf8),
        vec(any::<u8>(), 0..=24).prop_map(StatValue::Bytes),
        any::<u64>()
            .prop_filter("F64 bounds must not be NaN", |bits| {
                let exp = (bits >> 52) & 0x7ff;
                let frac = bits & 0x000f_ffff_ffff_ffff;
                !(exp == 0x7ff && frac != 0)
            })
            .prop_map(StatValue::F64),
    ]
}

fn column_stats() -> impl Strategy<Value = ColumnStats> {
    (
        any::<u64>().prop_map(ColumnId),
        option::of(stat_value()),
        option::of(stat_value()),
        any::<u64>(),
        any::<u64>(),
        option::of(vec(any::<u8>(), 0..=32)),
    )
        .prop_map(
            |(column_id, min, max, null_count, uncompressed_bytes, ndv_sketch)| ColumnStats {
                column_id,
                min,
                max,
                null_count,
                uncompressed_bytes,
                ndv_sketch,
            },
        )
}

fn manifest_kind() -> impl Strategy<Value = ManifestKind> {
    prop_oneof![
        Just(ManifestKind::ColumnSegment),
        Just(ManifestKind::RowSegment),
        Just(ManifestKind::PkIndex),
    ]
}

fn manifest_ref() -> impl Strategy<Value = ManifestRef> {
    let column_range = (
        any::<u64>().prop_map(ColumnId),
        option::of(stat_value()),
        option::of(stat_value()),
    )
        .prop_map(|(column_id, min, max)| ColumnRange {
            column_id,
            min,
            max,
        });

    (
        path(),
        manifest_kind(),
        any::<u64>().prop_map(Version),
        any::<u32>(),
        any::<u64>(),
        any::<u64>(),
        vec(any::<u32>(), 0..=4),
        vec(column_range, 0..=4),
        vec(column_stats(), 0..=4),
    )
        .prop_map(
            |(
                path,
                kind,
                added_in_version,
                num_files,
                num_rows,
                bytes,
                buckets,
                column_ranges,
                columns,
            )| {
                ManifestRef {
                    path,
                    kind,
                    added_in_version,
                    num_files,
                    num_rows,
                    bytes,
                    buckets,
                    column_ranges,
                    columns,
                }
            },
        )
}

fn table_summary() -> impl Strategy<Value = TableSummary> {
    (
        any::<u64>(),
        any::<u64>(),
        any::<u32>(),
        any::<u32>(),
        vec(column_stats(), 0..=4),
    )
        .prop_map(
            |(num_rows, bytes, num_files, num_manifests, columns)| TableSummary {
                num_rows,
                bytes,
                num_files,
                num_manifests,
                columns,
            },
        )
}

fn snapshot() -> impl Strategy<Value = Snapshot> {
    let operation = prop_oneof![
        Just(SnapshotOp::Create),
        any::<u64>().prop_map(|id| SnapshotOp::Append { txn: TxnId(id) }),
        ("(?s:.{0,24})", any::<u64>()).prop_map(|(reason, id)| SnapshotOp::Replace {
            reason,
            txn: TxnId(id)
        }),
        Just(SnapshotOp::Truncate),
    ];
    (
        any::<u128>().prop_map(Uuid::from_u128),
        any::<u64>().prop_map(TableId),
        any::<u64>().prop_map(Version),
        option::of(any::<u64>().prop_map(Version)),
        option::of(path()),
        any::<u32>(),
        any::<i64>(),
        operation,
        vec(manifest_ref(), 0..=3),
        table_summary(),
        btree_map("(?s:.{1,12})", "(?s:.{0,24})", 0..=4),
    )
        .prop_map(
            |(
                snapshot_id,
                table_id,
                version,
                parent_version,
                parent_path,
                schema_version,
                timestamp_ms,
                operation,
                manifests,
                summary,
                properties,
            )| Snapshot {
                format_version: SNAPSHOT_FORMAT_VERSION,
                snapshot_id,
                table_id,
                version,
                parent_version,
                parent_path,
                schema_version,
                timestamp_ms,
                operation,
                manifests,
                summary,
                properties,
            },
        )
}

fn data_file_entry() -> impl Strategy<Value = DataFileEntry> {
    let format = prop_oneof![
        Just(SegmentFormatId::ParquetV0),
        Just(SegmentFormatId::NativeV1),
        Just(SegmentFormatId::RowSegmentV0),
        Just(SegmentFormatId::PkIndexV0),
        Just(SegmentFormatId::MemIpc),
        Just(SegmentFormatId::MemPkIndex),
    ];
    (
        path(),
        format,
        any::<u32>(),
        prop_oneof![Just(BUCKET_SCHEME_V1), any::<u32>()],
        option::of(any::<u64>()),
        (any::<u64>(), any::<u64>(), any::<u32>()),
        any::<i64>(),
        vec(column_stats(), 0..=4),
        vec(any::<u64>().prop_map(ColumnId), 0..=4),
        option::of(path().prop_map(|path| DeletionVectorRef { path })),
    )
        .prop_map(
            |(
                path,
                format,
                bucket_id,
                bucket_scheme_version,
                partition_id,
                (num_rows, file_size, footer_size),
                created_ms,
                columns,
                sort_key,
                deletion_vector,
            )| DataFileEntry {
                path,
                format,
                bucket_id,
                bucket_scheme_version,
                partition_id,
                num_rows,
                file_size,
                footer_size,
                created_ms,
                columns,
                sort_key,
                deletion_vector,
            },
        )
}

fn manifest() -> impl Strategy<Value = Manifest> {
    let origin = prop_oneof![
        any::<u64>().prop_map(|id| ManifestOrigin::Commit { txn: TxnId(id) }),
        Just(ManifestOrigin::Compaction),
        Just(ManifestOrigin::ManifestMerge),
        Just(ManifestOrigin::RowCompaction),
    ];
    (
        any::<u128>().prop_map(Uuid::from_u128),
        any::<u64>().prop_map(TableId),
        any::<u32>(),
        manifest_kind(),
        origin,
        vec(data_file_entry(), 0..=4),
    )
        .prop_map(
            |(manifest_id, table_id, schema_version, kind, created_by, files)| Manifest {
                format_version: MANIFEST_FORMAT_VERSION,
                manifest_id,
                table_id,
                schema_version,
                kind,
                created_by,
                files,
            },
        )
}

fn normalize_empty_sketches(columns: &mut [ColumnStats]) {
    for column in columns {
        if column.ndv_sketch.as_ref().is_some_and(Vec::is_empty) {
            column.ndv_sketch = None;
        }
    }
}

#[test]
fn table_head_round_trips_with_stable_bytes() {
    check(table_head(), |head| {
        let bytes = encode_table_head(&head).unwrap();
        let decoded = decode_table_head(&bytes).unwrap();
        prop_assert_eq!(&decoded, &head);
        prop_assert_eq!(encode_table_head(&decoded).unwrap(), bytes);
        Ok(())
    });
}

#[test]
fn snapshot_round_trips_with_stable_bytes() {
    check(snapshot(), |mut snapshot| {
        let bytes = encode_snapshot(&snapshot).unwrap();
        let decoded = decode_snapshot(SNAPSHOT_PATH, &bytes).unwrap();
        normalize_empty_sketches(&mut snapshot.summary.columns);
        for manifest in &mut snapshot.manifests {
            normalize_empty_sketches(&mut manifest.columns);
        }
        prop_assert_eq!(&decoded, &snapshot);
        prop_assert_eq!(encode_snapshot(&decoded).unwrap(), bytes);
        Ok(())
    });
}

#[test]
fn manifest_round_trips_with_stable_bytes() {
    check(manifest(), |mut manifest| {
        let bytes = encode_manifest(&manifest).unwrap();
        let decoded = decode_manifest(MANIFEST_PATH, &bytes).unwrap();
        for file in &mut manifest.files {
            normalize_empty_sketches(&mut file.columns);
        }
        prop_assert_eq!(&decoded, &manifest);
        prop_assert_eq!(encode_manifest(&decoded).unwrap(), bytes);
        Ok(())
    });
}

#[test]
fn storage_codecs_reject_unknown_format_versions() {
    check(any::<u64>(), |candidate| {
        let unknown_version = |current| {
            if candidate == u64::from(current) {
                0
            } else {
                candidate
            }
        };
        let wire = |version| serde_json::to_vec(&json!({"format_version": version})).unwrap();

        let head = unknown_version(TABLE_HEAD_FORMAT_VERSION);
        let snapshot = unknown_version(SNAPSHOT_FORMAT_VERSION);
        let manifest = unknown_version(MANIFEST_FORMAT_VERSION);
        for (name, version, error) in [
            (
                "TableHead",
                head,
                decode_table_head(&wire(head)).unwrap_err(),
            ),
            (
                "Snapshot",
                snapshot,
                decode_snapshot(SNAPSHOT_PATH, &wire(snapshot)).unwrap_err(),
            ),
            (
                "Manifest",
                manifest,
                decode_manifest(MANIFEST_PATH, &wire(manifest)).unwrap_err(),
            ),
        ] {
            prop_assert_eq!(error.kind(), &ErrorKind::Internal);
            prop_assert!(
                error
                    .message()
                    .contains(&format!("unknown {name} format_version {version}")),
                "{error}"
            );
        }
        Ok(())
    });
}

#[test]
fn binary_stats_reject_generated_noncanonical_base64() {
    check(
        (vec(any::<[u8; 3]>(), 0..=16), any::<u8>()),
        |(blocks, last_byte)| {
            // One leftover byte gives two padding characters and four unused bits.
            let bytes: Vec<_> = blocks.into_iter().flatten().chain([last_byte]).collect();
            let canonical = STANDARD.encode(bytes);
            let mut nonzero_tail = canonical.as_bytes().to_vec();
            let tail_index = nonzero_tail.len() - 3;
            let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            let sextet = alphabet
                .iter()
                .position(|&ch| ch == nonzero_tail[tail_index])
                .unwrap();
            nonzero_tail[tail_index] = alphabet[sextet | 1];

            for invalid in [
                canonical.trim_end_matches('=').to_owned(),
                format!("{canonical}="),
                String::from_utf8(nonzero_tail).unwrap(),
            ] {
                let binary_value = json!({"Bytes": invalid});
                prop_assert!(serde_json::from_value::<StatValue>(binary_value).is_err());
                let stats = json!({
                    "column_id": 1,
                    "min": null,
                    "max": null,
                    "null_count": 0,
                    "uncompressed_bytes": 0,
                    "ndv_sketch": invalid,
                });
                prop_assert!(serde_json::from_value::<ColumnStats>(stats).is_err());
            }
            Ok(())
        },
    );
}
