//! Compact JSON codecs for versioned Snapshot and Manifest files.

use std::path::Path;

use ferrolap_common::{Error, Result};
use serde::Deserialize;

use crate::{MANIFEST_FORMAT_VERSION, Manifest, SNAPSHOT_FORMAT_VERSION, Snapshot};

/// Encodes a Snapshot as compact JSON. Only the current Snapshot version can be written.
pub fn encode_snapshot(snapshot: &Snapshot) -> Result<Vec<u8>> {
    if snapshot.format_version != SNAPSHOT_FORMAT_VERSION {
        return Err(Error::internal(format!(
            "unknown Snapshot format_version {}; refusing to write it",
            snapshot.format_version
        )));
    }
    serde_json::to_vec(snapshot).map_err(|err| Error::internal(format!("encode Snapshot: {err}")))
}

/// Encodes a Manifest as compact JSON. Only the current Manifest version can be written.
pub fn encode_manifest(manifest: &Manifest) -> Result<Vec<u8>> {
    if manifest.format_version != MANIFEST_FORMAT_VERSION {
        return Err(Error::internal(format!(
            "unknown Manifest format_version {}; refusing to write it",
            manifest.format_version
        )));
    }
    serde_json::to_vec(manifest).map_err(|err| Error::internal(format!("encode Manifest: {err}")))
}

/// Decodes a Snapshot from a `.json` path, checking the format version before its fields.
pub fn decode_snapshot(path: &str, bytes: &[u8]) -> Result<Snapshot> {
    match json_version("Snapshot", path, bytes)? {
        1 => decode_snapshot_v1(path, bytes),
        other => Err(Error::internal(format!(
            "unknown Snapshot format_version {other}; refusing to parse it as an older format (path {path:?})"
        ))),
    }
}

/// Decodes a Manifest from a `.json` path, checking the format version before its fields.
pub fn decode_manifest(path: &str, bytes: &[u8]) -> Result<Manifest> {
    match json_version("Manifest", path, bytes)? {
        1 => decode_manifest_v1(path, bytes),
        other => Err(Error::internal(format!(
            "unknown Manifest format_version {other}; refusing to parse it as an older format (path {path:?})"
        ))),
    }
}

/// Reads the required version without interpreting the rest of the file's fields.
fn json_version(kind: &str, path: &str, bytes: &[u8]) -> Result<u64> {
    let filename = path.rsplit('/').next().unwrap_or_default();
    match Path::new(filename).extension().and_then(|ext| ext.to_str()) {
        Some("json") => {}
        extension => {
            return Err(Error::internal(format!(
                "decode {kind}: unsupported extension {:?} for {path:?}",
                extension
            )));
        }
    }

    let json = std::str::from_utf8(bytes)
        .map_err(|err| Error::internal(format!("decode {kind} (path {path:?}): {err}")))?;
    if !json
        .trim_start_matches([' ', '\t', '\r', '\n'])
        .starts_with('{')
    {
        return Err(Error::internal(format!(
            "decode {kind} (path {path:?}): expected a JSON object"
        )));
    }

    /// The version probe ignores every field except the required version.
    #[derive(Deserialize)]
    struct VersionProbe {
        /// Wide enough to report versions outside the supported model's `u32` range.
        format_version: u64,
    }

    let probe: VersionProbe = serde_json::from_str(json).map_err(|err| {
        let message = err
            .to_string()
            .replace("missing field `format_version`", "missing format_version");
        Error::internal(format!("decode {kind} (path {path:?}): {message}"))
    })?;
    Ok(probe.format_version)
}

/// Deserializes the Snapshot v1 schema.
fn decode_snapshot_v1(path: &str, bytes: &[u8]) -> Result<Snapshot> {
    serde_json::from_slice(bytes).map_err(|err| {
        Error::internal(format!(
            "decode Snapshot (path {path:?}, format_version 1): {err}"
        ))
    })
}

/// Deserializes the Manifest v1 schema.
fn decode_manifest_v1(path: &str, bytes: &[u8]) -> Result<Manifest> {
    serde_json::from_slice(bytes).map_err(|err| {
        Error::internal(format!(
            "decode Manifest (path {path:?}, format_version 1): {err}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ColumnStats, DataFileEntry, ManifestKind, ManifestOrigin, ManifestRef, SegmentFormatId,
        SnapshotOp, StatValue, TableSummary, Version,
    };
    use ferrolap_common::{ColumnId, TableId, TxnId};
    use ferrolap_types::BUCKET_SCHEME_V1;
    use serde_json::{Value, json};
    use uuid::Uuid;

    const SNAPSHOT_PATH: &str = "table/snapshot/00000000000000000003_xxx.json";
    const MANIFEST_PATH: &str = "manifest.json";

    fn snapshot() -> Snapshot {
        Snapshot {
            format_version: SNAPSHOT_FORMAT_VERSION,
            snapshot_id: Uuid::from_u128(1),
            table_id: TableId(2),
            version: Version(3),
            parent_version: Some(Version(2)),
            parent_path: Some("snapshot/2.json".into()),
            schema_version: 4,
            timestamp_ms: 500,
            operation: SnapshotOp::Append { txn: TxnId(6) },
            manifests: vec![ManifestRef {
                path: MANIFEST_PATH.into(),
                kind: ManifestKind::ColumnSegment,
                added_in_version: Version(3),
                num_files: 1,
                num_rows: 10,
                bytes: 20,
                buckets: vec![7],
                column_ranges: vec![],
                columns: vec![],
            }],
            summary: TableSummary {
                num_rows: 10,
                bytes: 20,
                num_files: 1,
                num_manifests: 1,
                columns: vec![],
            },
            properties: [("z".into(), "last".into()), ("a".into(), "first".into())].into(),
        }
    }

    fn manifest() -> Manifest {
        Manifest {
            format_version: MANIFEST_FORMAT_VERSION,
            manifest_id: Uuid::from_u128(2),
            table_id: TableId(2),
            schema_version: 4,
            kind: ManifestKind::ColumnSegment,
            created_by: ManifestOrigin::Commit { txn: TxnId(6) },
            files: vec![DataFileEntry {
                path: "data.parquet".into(),
                format: SegmentFormatId::ParquetV0,
                bucket_id: 7,
                bucket_scheme_version: BUCKET_SCHEME_V1,
                partition_id: None,
                num_rows: 10,
                file_size: 20,
                footer_size: 5,
                created_ms: 499,
                columns: vec![ColumnStats {
                    column_id: ColumnId(8),
                    min: Some(StatValue::Int64(-1)),
                    max: Some(StatValue::Int64(10)),
                    null_count: 0,
                    uncompressed_bytes: 80,
                    ndv_sketch: None,
                }],
                sort_key: vec![ColumnId(8)],
                deletion_vector: None,
            }],
        }
    }

    #[test]
    fn snapshot_matches_golden_bytes() {
        let snapshot = snapshot();
        let bytes = encode_snapshot(&snapshot).unwrap();
        assert_eq!(
            bytes,
            concat!(
                r#"{"format_version":1,"snapshot_id":"00000000-0000-0000-0000-000000000001","#,
                r#""table_id":2,"version":3,"parent_version":2,"parent_path":"snapshot/2.json","#,
                r#""schema_version":4,"timestamp_ms":500,"operation":{"Append":{"txn":6}},"#,
                r#""manifests":[{"path":"manifest.json","kind":"ColumnSegment","added_in_version":3,"#,
                r#""num_files":1,"num_rows":10,"bytes":20,"buckets":[7],"column_ranges":[],"columns":[]}],"#,
                r#""summary":{"num_rows":10,"bytes":20,"num_files":1,"num_manifests":1,"columns":[]},"#,
                r#""properties":{"a":"first","z":"last"}}"#,
            )
            .as_bytes()
        );
        let decoded = decode_snapshot(SNAPSHOT_PATH, &bytes).unwrap();
        assert_eq!(decoded, snapshot);
        assert_eq!(encode_snapshot(&decoded).unwrap(), bytes);
    }

    #[test]
    fn manifest_matches_golden_bytes() {
        let mut manifest = manifest();
        let column = &mut manifest.files[0].columns[0];
        column.min = Some(StatValue::Bytes(vec![0, 255]));
        column.max = Some(StatValue::Bytes(vec![]));
        column.ndv_sketch = Some(vec![251, 255]);
        let bytes = encode_manifest(&manifest).unwrap();
        assert_eq!(
            bytes,
            concat!(
                r#"{"format_version":1,"manifest_id":"00000000-0000-0000-0000-000000000002","#,
                r#""table_id":2,"schema_version":4,"kind":"ColumnSegment","created_by":{"Commit":{"txn":6}},"#,
                r#""files":[{"path":"data.parquet","format":"ParquetV0","bucket_id":7,"bucket_scheme_version":1,"#,
                r#""partition_id":null,"num_rows":10,"file_size":20,"footer_size":5,"created_ms":499,"#,
                r#""columns":[{"column_id":8,"min":{"Bytes":"AP8="},"max":{"Bytes":""},"null_count":0,"#,
                r#""uncompressed_bytes":80,"ndv_sketch":"+/8="}],"sort_key":[8],"deletion_vector":null}]}"#,
            )
            .as_bytes()
        );
        let decoded = decode_manifest(MANIFEST_PATH, &bytes).unwrap();
        assert_eq!(decoded, manifest);
        assert_eq!(encode_manifest(&decoded).unwrap(), bytes);
    }

    #[test]
    fn empty_ndv_sketch_normalizes_to_none_with_stable_bytes() {
        let expected = manifest();
        let mut manifest = expected.clone();
        manifest.files[0].columns[0].ndv_sketch = Some(vec![]);

        let bytes = encode_manifest(&manifest).unwrap();
        let wire: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(wire["files"][0]["columns"][0]["ndv_sketch"], json!(""));
        assert_eq!(encode_manifest(&expected).unwrap(), bytes);

        let decoded = decode_manifest(MANIFEST_PATH, &bytes).unwrap();
        assert_eq!(decoded, expected);
        assert_eq!(encode_manifest(&decoded).unwrap(), bytes);
    }

    #[test]
    fn file_codecs_reject_invalid_binary_stats_as_internal() {
        for invalid in [
            json!([0, 255]),
            json!("AP8"),
            json!("AP8=="),
            json!("-_8="),
            json!("AP8=\n"),
            json!("AP9="),
            json!(null),
            json!(123),
            json!(true),
            json!({}),
        ] {
            for (key, value) in [
                ("min", json!({"Bytes": invalid})),
                ("ndv_sketch", invalid.clone()),
            ] {
                let mut manifest_wire = serde_json::to_value(manifest()).unwrap();
                let column = &mut manifest_wire["files"][0]["columns"][0];
                column[key] = value;
                let mut snapshot_wire = serde_json::to_value(snapshot()).unwrap();
                snapshot_wire["summary"]["columns"] = json!([column]);

                let manifest_bytes = serde_json::to_vec(&manifest_wire).unwrap();
                let snapshot_bytes = serde_json::to_vec(&snapshot_wire).unwrap();
                for error in [
                    decode_manifest(MANIFEST_PATH, &manifest_bytes).unwrap_err(),
                    decode_snapshot(SNAPSHOT_PATH, &snapshot_bytes).unwrap_err(),
                ] {
                    assert_eq!(error.kind(), &ferrolap_common::ErrorKind::Internal);
                }
            }
        }
    }

    #[test]
    fn file_codecs_reject_illegal_or_nan_f64_stats_as_internal() {
        let illegal = [
            json!(1.0),
            json!("3FF0000000000000"),
            json!("3ff000000000000"),
            json!("Infinity"),
            json!("NaN"),
            json!("0x3ff0000000000000"),
            json!("7ff8000000000000"),
            json!("7ff0000000000001"),
        ];
        for invalid in illegal {
            let mut manifest_wire = serde_json::to_value(manifest()).unwrap();
            manifest_wire["files"][0]["columns"][0]["min"] = json!({"F64": invalid});
            let mut snapshot_wire = serde_json::to_value(snapshot()).unwrap();
            snapshot_wire["summary"]["columns"] = json!([manifest_wire["files"][0]["columns"][0]]);
            let manifest_bytes = serde_json::to_vec(&manifest_wire).unwrap();
            let snapshot_bytes = serde_json::to_vec(&snapshot_wire).unwrap();
            for error in [
                decode_manifest(MANIFEST_PATH, &manifest_bytes).unwrap_err(),
                decode_snapshot(SNAPSHOT_PATH, &snapshot_bytes).unwrap_err(),
            ] {
                assert_eq!(error.kind(), &ferrolap_common::ErrorKind::Internal);
            }
        }
    }

    #[test]
    fn file_codecs_round_trip_f64_bounds() {
        let mut manifest = manifest();
        manifest.files[0].columns[0].min = Some(StatValue::F64(1.0f64.to_bits()));
        manifest.files[0].columns[0].max = Some(StatValue::F64((-0.0f64).to_bits()));
        let bytes = encode_manifest(&manifest).unwrap();
        let wire: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            wire["files"][0]["columns"][0]["min"],
            json!({"F64": "3ff0000000000000"})
        );
        assert_eq!(
            wire["files"][0]["columns"][0]["max"],
            json!({"F64": "8000000000000000"})
        );
        assert_eq!(decode_manifest(MANIFEST_PATH, &bytes).unwrap(), manifest);
        let mut bad = manifest.clone();
        bad.files[0].columns[0].min = Some(StatValue::F64(0x7ff8_0000_0000_0000));
        assert_eq!(
            encode_manifest(&bad).unwrap_err().kind(),
            &ferrolap_common::ErrorKind::Internal
        );
    }

    fn remove_field(value: &mut Value, field: &str) {
        assert!(value.as_object_mut().unwrap().remove(field).is_some());
    }

    #[test]
    fn snapshot_defaults_missing_fields_and_drops_unknown_fields() {
        let mut expected = snapshot();
        let mut wire = serde_json::to_value(&expected).unwrap();
        remove_field(&mut wire, "properties");
        remove_field(&mut wire["manifests"][0], "kind");
        wire["extra"] = json!(true);
        wire["manifests"][0]["extra"] = json!({"future": 3});
        let decoded = decode_snapshot(SNAPSHOT_PATH, &serde_json::to_vec(&wire).unwrap()).unwrap();
        assert!(decoded.properties.is_empty());
        assert_eq!(decoded.manifests[0].kind, ManifestKind::ColumnSegment);
        expected.properties.clear();
        assert_eq!(
            encode_snapshot(&decoded).unwrap(),
            encode_snapshot(&expected).unwrap()
        );
    }

    #[test]
    fn manifest_defaults_missing_fields_and_drops_unknown_fields() {
        let expected = manifest();
        let mut wire = serde_json::to_value(&expected).unwrap();
        remove_field(&mut wire, "kind");
        remove_field(&mut wire["files"][0], "deletion_vector");
        remove_field(&mut wire["files"][0]["columns"][0], "ndv_sketch");
        wire["extra"] = json!(true);
        wire["files"][0]["extra"] = json!(["future"]);
        wire["files"][0]["columns"][0]["extra"] = json!({"future": 3});
        let decoded = decode_manifest(MANIFEST_PATH, &serde_json::to_vec(&wire).unwrap()).unwrap();
        assert_eq!(decoded.kind, ManifestKind::ColumnSegment);
        assert_eq!(decoded.files[0].deletion_vector, None);
        assert_eq!(decoded.files[0].columns[0].ndv_sketch, None);
        assert_eq!(
            encode_manifest(&decoded).unwrap(),
            encode_manifest(&expected).unwrap()
        );
    }

    #[test]
    fn snapshot_v2_is_rejected() {
        let mut future = snapshot();
        future.format_version = 2;
        for bytes in [
            serde_json::to_vec(&future).unwrap(),
            br#"{"snapshot_id":false,"operation":27,"format_version":2}"#.to_vec(),
        ] {
            let err = decode_snapshot(SNAPSHOT_PATH, &bytes).unwrap_err();
            assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Internal);
            assert_eq!(
                err.message(),
                format!(
                    "unknown Snapshot format_version 2; refusing to parse it as an older format (path {SNAPSHOT_PATH:?})"
                )
            );
        }
    }

    #[test]
    fn manifest_v2_is_rejected() {
        let mut future = manifest();
        future.format_version = 2;
        for bytes in [
            serde_json::to_vec(&future).unwrap(),
            br#"{"manifest_id":false,"files":"garbage","format_version":2}"#.to_vec(),
        ] {
            let err = decode_manifest(MANIFEST_PATH, &bytes).unwrap_err();
            assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Internal);
            assert_eq!(
                err.message(),
                format!(
                    "unknown Manifest format_version 2; refusing to parse it as an older format (path {MANIFEST_PATH:?})"
                )
            );
        }
    }

    #[test]
    fn v1_manifest_without_bucket_scheme_version_is_rejected() {
        // bucket_scheme_version is required in v1 and has no `serde(default)`.
        assert_eq!(manifest().format_version, 1);
        let mut wire = serde_json::to_value(manifest()).unwrap();
        remove_field(&mut wire["files"][0], "bucket_scheme_version");
        let err = decode_manifest(MANIFEST_PATH, &serde_json::to_vec(&wire).unwrap()).unwrap_err();
        assert!(
            err.message()
                .contains("missing field `bucket_scheme_version`")
        );
    }

    #[test]
    fn decode_errors_carry_path_and_version() {
        // v1 field error: path and the known version are reported.
        let err =
            decode_manifest(MANIFEST_PATH, br#"{"format_version":1,"files":"x"}"#).unwrap_err();
        assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Internal);
        assert!(err.message().contains(MANIFEST_PATH), "{}", err.message());
        assert!(
            err.message().contains("format_version 1"),
            "{}",
            err.message()
        );
        let err = decode_snapshot(SNAPSHOT_PATH, br#"{"format_version":1}"#).unwrap_err();
        assert!(err.message().contains(SNAPSHOT_PATH), "{}", err.message());
        // Version unreadable: the path is still reported.
        for err in [
            decode_snapshot(SNAPSHOT_PATH, b"{}").unwrap_err(),
            decode_snapshot(SNAPSHOT_PATH, b"[]").unwrap_err(),
            decode_snapshot(SNAPSHOT_PATH, &[0xff]).unwrap_err(),
        ] {
            assert!(err.message().contains(SNAPSHOT_PATH), "{}", err.message());
        }
    }

    #[test]
    fn missing_format_versions_are_rejected() {
        let mut snap = serde_json::to_value(snapshot()).unwrap();
        let mut man = serde_json::to_value(manifest()).unwrap();
        remove_field(&mut snap, "format_version");
        remove_field(&mut man, "format_version");
        let snap_err =
            decode_snapshot(SNAPSHOT_PATH, &serde_json::to_vec(&snap).unwrap()).unwrap_err();
        let man_err =
            decode_manifest(MANIFEST_PATH, &serde_json::to_vec(&man).unwrap()).unwrap_err();
        assert!(snap_err.message().contains("missing format_version"));
        assert!(man_err.message().contains("missing format_version"));
    }

    #[test]
    fn zero_and_out_of_range_format_versions_are_rejected() {
        for version in [0, 4_294_967_297_u64] {
            let bytes = serde_json::to_vec(&json!({"format_version": version})).unwrap();
            let snap_err = decode_snapshot(SNAPSHOT_PATH, &bytes).unwrap_err();
            let man_err = decode_manifest(MANIFEST_PATH, &bytes).unwrap_err();
            assert!(
                snap_err
                    .message()
                    .contains(&format!("unknown Snapshot format_version {version}"))
            );
            assert!(
                man_err
                    .message()
                    .contains(&format!("unknown Manifest format_version {version}"))
            );
        }
    }

    #[test]
    fn invalid_json_inputs_are_rejected() {
        for (bytes, message) in [
            (b"[1]".as_slice(), "expected a JSON object"),
            (b"null", "expected a JSON object"),
            (b"", "expected a JSON object"),
            (b"\xff", "invalid utf-8"),
            (
                b"{\"format_version\":1,\"unknown\":\"\xff\"}",
                "invalid utf-8",
            ),
        ] {
            let snap_err = decode_snapshot(SNAPSHOT_PATH, bytes).unwrap_err();
            let man_err = decode_manifest(MANIFEST_PATH, bytes).unwrap_err();
            assert!(snap_err.message().contains(message));
            assert!(man_err.message().contains(message));
        }
    }

    #[test]
    fn unsupported_extensions_are_rejected_before_parsing() {
        for path in ["table/file.bin", "table.json/file", "table/file.json/"] {
            let snap_err = decode_snapshot(path, b"").unwrap_err();
            let man_err = decode_manifest(path, b"").unwrap_err();
            assert!(snap_err.message().contains("unsupported extension"));
            assert!(man_err.message().contains("unsupported extension"));
        }
    }

    #[test]
    fn snapshot_and_manifest_schemas_are_distinct() {
        let snap = encode_snapshot(&snapshot()).unwrap();
        let man = encode_manifest(&manifest()).unwrap();
        assert!(
            decode_snapshot(SNAPSHOT_PATH, &man)
                .unwrap_err()
                .message()
                .contains("snapshot_id")
        );
        assert!(
            decode_manifest(MANIFEST_PATH, &snap)
                .unwrap_err()
                .message()
                .contains("manifest_id")
        );
    }

    #[test]
    fn encoders_refuse_v2() {
        let mut snap = snapshot();
        let mut man = manifest();
        snap.format_version = 2;
        man.format_version = 2;
        assert_eq!(
            encode_snapshot(&snap).unwrap_err().message(),
            "unknown Snapshot format_version 2; refusing to write it"
        );
        assert_eq!(
            encode_manifest(&man).unwrap_err().message(),
            "unknown Manifest format_version 2; refusing to write it"
        );
    }

    #[test]
    fn current_format_versions_are_one() {
        assert_eq!(SNAPSHOT_FORMAT_VERSION, 1);
        assert_eq!(MANIFEST_FORMAT_VERSION, 1);
    }

    #[test]
    fn snapshot_round_trips_every_operation() {
        for operation in [
            SnapshotOp::Create,
            SnapshotOp::Append { txn: TxnId(6) },
            SnapshotOp::Replace {
                reason: "compaction".into(),
                txn: TxnId(7),
            },
            SnapshotOp::Truncate,
        ] {
            let mut snapshot = snapshot();
            snapshot.operation = operation;
            let bytes = encode_snapshot(&snapshot).unwrap();
            assert_eq!(decode_snapshot(SNAPSHOT_PATH, &bytes).unwrap(), snapshot);
        }
    }

    #[test]
    fn manifest_round_trips_every_stat_value() {
        for value in [
            StatValue::Null,
            StatValue::Bool(true),
            StatValue::Int64(-7),
            StatValue::Decimal("123.450".into()),
            StatValue::Utf8("雪".into()),
            StatValue::Bytes(vec![0, 255]),
        ] {
            let mut manifest = manifest();
            manifest.files[0].columns[0].min = Some(value);
            let bytes = encode_manifest(&manifest).unwrap();
            assert_eq!(decode_manifest(MANIFEST_PATH, &bytes).unwrap(), manifest);
        }
    }
}
